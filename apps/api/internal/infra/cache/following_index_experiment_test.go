package infracache

import (
	domainfeed "GCFeed/internal/domain/feed"
	"context"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// The experiment uses unique IDs and removes only keys it creates.
func TestFollowingRedisExperiment(t *testing.T) {
	addr := os.Getenv("GCFEED_EXPERIMENT_REDIS")
	if addr == "" {
		t.Skip("set GCFEED_EXPERIMENT_REDIS to run against Redis")
	}
	ctx := context.Background()
	client := redis.NewClient(&redis.Options{Addr: addr})
	defer client.Close()
	cache := NewFeedCache(client)
	const authorCount, videosPerAuthor, followers, pages = 30, 12, 100, 1000
	base := time.Now().UnixMicro()
	at := time.Now().UTC().Truncate(time.Millisecond)
	var baseline []int64
	for arm, cap := range []int{0, followers} {
		t.Run(fmt.Sprintf("prepush_%d", cap), func(t *testing.T) {
			offset := base + int64(arm)*10000
			authors := make([]domainfeed.FollowingAuthor, authorCount)
			keys := make([]string, 0, 2*authorCount+followers)
			for n := range authors {
				id := offset + int64(n)
				authors[n] = domainfeed.FollowingAuthor{ID: id, Hybrid: true}
				keys = append(keys, followingAuthorOutboxKey(id), activeFollowersKey(id))
			}
			viewerID := offset + 100
			for n := range followers {
				id := viewerID + int64(n)
				keys = append(keys, followingInboxKey(id))
			}
			defer func() {
				if err := client.Del(ctx, keys...).Err(); err != nil {
					t.Error(err)
				}
			}()
			for n := range followers {
				if err := cache.RecordFollowingActivity(ctx, viewerID+int64(n), authors); err != nil {
					t.Fatal(err)
				}
			}

			publishTimes := make([]time.Duration, 0, authorCount*videosPerAuthor)
			for n := range videosPerAuthor {
				for a, author := range authors {
					item := &domainfeed.FeedPageItem{
						VideoID: int64(n*authorCount + a + 1), AuthorID: author.ID, PublishedAt: at,
					}
					start := time.Now()
					if err := cache.AddAuthorOutboxItem(ctx, author.ID, item, 500); err != nil {
						t.Fatal(err)
					}
					if cap > 0 {
						active, err := cache.ListActiveFollowers(ctx, author.ID, cap)
						if err != nil || len(active) != followers {
							t.Fatalf("active followers=%d err=%v", len(active), err)
						}
						if err := cache.AddInboxItems(ctx, author.ID, active, item, 1000); err != nil {
							t.Fatal(err)
						}
					}
					publishTimes = append(publishTimes, time.Since(start))
				}
			}

			first, ok, err := cache.ListFollowingIndexPage(ctx, viewerID, authors, nil, 11)
			if err != nil || !ok || len(first) != 11 {
				t.Fatalf("first page len=%d hit=%t err=%v", len(first), ok, err)
			}
			last := first[9]
			cursor := &domainfeed.TimelineCursor{PublishedAt: last.PublishedAt, VideoID: last.VideoID}
			second, ok, err := cache.ListFollowingIndexPage(ctx, viewerID, authors, cursor, 11)
			if err != nil || !ok || len(second) != 11 || second[0].VideoID != last.VideoID-1 {
				t.Fatalf("second page len=%d hit=%t err=%v", len(second), ok, err)
			}
			var ids []int64
			for _, page := range [][]*domainfeed.FeedPageItem{first[:10], second[:10]} {
				for _, item := range page {
					ids = append(ids, item.VideoID)
				}
			}
			for i, id := range ids {
				if want := int64(authorCount*videosPerAuthor - i); id != want {
					t.Fatalf("item %d = %d, want %d", i, id, want)
				}
			}
			if arm == 0 {
				baseline = ids
			} else if !slices.Equal(baseline, ids) {
				t.Fatalf("page contents differ: baseline=%v hybrid=%v", baseline, ids)
			}

			readTimes := make([]time.Duration, 0, pages)
			for n := range pages {
				start := time.Now()
				items, ok, err := cache.ListFollowingIndexPage(ctx, viewerID+int64(n%followers), authors, nil, 11)
				readTimes = append(readTimes, time.Since(start))
				if err != nil || !ok || items[0].VideoID != ids[0] {
					t.Fatalf("read failed: hit=%t err=%v", ok, err)
				}
			}
			slices.Sort(readTimes)
			slices.Sort(publishTimes)
			publishCount := len(publishTimes)
			t.Logf("publications=%d inbox_deliveries=%d outbox_reads_per_page=%d publish_p95=%v publish_p99=%v read_p95=%v read_p99=%v",
				publishCount, publishCount*cap, authorCount, publishTimes[publishCount*95/100-1],
				publishTimes[publishCount*99/100-1], readTimes[pages*95/100-1], readTimes[pages*99/100-1])
		})
	}
}
