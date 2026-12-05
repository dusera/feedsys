package infracache

import (
	domainfeed "GCFeed/internal/domain/feed"
	inframetrics "GCFeed/internal/infra/metrics"
	"container/heap"
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/redis/go-redis/v9"
)

const MaxActiveFollowers = 1000
const activeFollowerWindow = 24 * time.Hour
const activityThrottle = time.Minute
const followingIndexTimeFormat = "20060102T150405.000000000"

const recordActivityScript = `
local score = redis.call('ZSCORE', KEYS[1], ARGV[1])
local now = tonumber(ARGV[2])
if score and now - tonumber(score) < tonumber(ARGV[3]) then
  return 0
end
redis.call('ZADD', KEYS[1], now, ARGV[1])
redis.call('ZREMRANGEBYRANK', KEYS[1], 0, -tonumber(ARGV[4])-1)
redis.call('PEXPIRE', KEYS[1], ARGV[5])
return 1
`

func activeFollowersKey(authorID int64) string {
	return fmt.Sprintf("feed:following:active:v1:%d", authorID)
}

func (c *FeedCache) RecordFollowingActivity(ctx context.Context, viewerID int64, authors []domainfeed.FollowingAuthor) error {
	pipe := c.client.Pipeline()
	now := time.Now().UnixMilli()
	for _, author := range authors {
		if author.Hybrid {
			pipe.Eval(ctx, recordActivityScript, []string{activeFollowersKey(author.ID)},
				viewerID, now, activityThrottle.Milliseconds(), MaxActiveFollowers, activeFollowerWindow.Milliseconds())
		}
	}
	_, err := pipe.Exec(ctx)
	return err
}

func (c *FeedCache) ListActiveFollowers(ctx context.Context, authorID int64, limit int) ([]int64, error) {
	if limit <= 0 {
		return nil, nil
	}
	members, err := c.client.ZRevRangeByScore(ctx, activeFollowersKey(authorID), &redis.ZRangeBy{
		Max: "+inf", Min: strconv.FormatInt(time.Now().Add(-activeFollowerWindow).UnixMilli(), 10),
		Count: int64(min(limit, MaxActiveFollowers)),
	}).Result()
	if err != nil {
		return nil, err
	}
	followers := make([]int64, 0, len(members))
	for _, member := range members {
		if id, err := strconv.ParseInt(member, 10, 64); err == nil && id > 0 {
			followers = append(followers, id)
		}
	}
	return followers, nil
}

func (c *FeedCache) ListFollowingIndexPage(ctx context.Context, viewerID int64, authors []domainfeed.FollowingAuthor, cursor *domainfeed.TimelineCursor, limit int) ([]*domainfeed.FeedPageItem, bool, error) {
	if viewerID <= 0 || limit <= 0 {
		return nil, false, nil
	}
	allowed := make(map[int64]bool, len(authors))
	keys := []string{followingInboxKey(viewerID)}
	for _, author := range authors {
		allowed[author.ID] = true
		if author.Hybrid {
			keys = append(keys, followingAuthorOutboxKey(author.ID))
		}
	}

	maxMember := "+"
	if cursor != nil {
		maxMember = "(" + followingIndexPrefix(cursor.PublishedAt, cursor.VideoID)
	}
	pipe := c.client.Pipeline()
	commands := make([]*redis.StringSliceCmd, 0, len(keys))
	for _, key := range keys {
		commands = append(commands, pipe.ZRevRangeByLex(ctx, key, &redis.ZRangeBy{
			Min: "-", Max: maxMember, Count: int64(limit),
		}))
	}
	_, err := pipe.Exec(ctx)
	if err != nil {
		inframetrics.ObserveCacheRead("following_outbox", len(keys)-1, 0, err)
		return nil, false, err
	}

	streams := make(followingStreams, 0, len(commands))
	outboxHits := 0
	for index, command := range commands {
		members := command.Val()
		if len(members) > 0 {
			streams = append(streams, members)
			if index > 0 {
				outboxHits++
			}
		}
	}
	inframetrics.ObserveCacheRead("following_outbox", len(keys)-1, outboxHits, nil)
	// A missing source or a truncated inbox with stale follows needs SQL.
	if outboxHits < len(keys)-1 || len(commands[0].Val()) == 0 && len(authors) > len(keys)-1 {
		return nil, false, nil
	}
	inbox := commands[0].Val()
	if len(inbox) == limit {
		for _, member := range inbox {
			item, ok := feedPageItemFromFollowingMember(member)
			if !ok || !allowed[item.AuthorID] {
				return nil, false, nil
			}
		}
	}
	items := mergeFollowingStreams(streams, allowed, limit)
	if len(items) < limit {
		return nil, false, nil
	}
	last := items[len(items)-1]
	pageTail := followingIndexMember(last.VideoID, last.AuthorID, last.PublishedAt)
	for index, command := range commands {
		if index == 0 && len(authors) == len(keys)-1 {
			continue
		}
		members := command.Val()
		if len(members) < limit && members[len(members)-1] > pageTail {
			return nil, false, nil
		}
	}
	return items, true, nil
}

type followingStreams [][]string

func (h followingStreams) Len() int           { return len(h) }
func (h followingStreams) Less(i, j int) bool { return h[i][0] > h[j][0] }
func (h followingStreams) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *followingStreams) Push(value any)    { *h = append(*h, value.([]string)) }
func (h *followingStreams) Pop() any {
	last := len(*h) - 1
	stream := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return stream
}

func mergeFollowingStreams(streams followingStreams, allowed map[int64]bool, limit int) []*domainfeed.FeedPageItem {
	heap.Init(&streams)
	items := make([]*domainfeed.FeedPageItem, 0, limit)
	seen := make(map[int64]bool, limit)
	for streams.Len() > 0 && len(items) < limit {
		first := streams[0][0]
		if len(streams[0]) == 1 {
			heap.Pop(&streams)
		} else {
			streams[0] = streams[0][1:]
			heap.Fix(&streams, 0)
		}
		item, ok := feedPageItemFromFollowingMember(first)
		if ok && allowed[item.AuthorID] && !seen[item.VideoID] {
			items = append(items, item)
			seen[item.VideoID] = true
		}
	}
	return items
}

func followingIndexPrefix(publishedAt time.Time, videoID int64) string {
	return fmt.Sprintf("%s:%019d:", publishedAt.UTC().Format(followingIndexTimeFormat), videoID)
}

func followingIndexMember(videoID int64, authorID int64, publishedAt time.Time) string {
	return followingIndexPrefix(publishedAt, videoID) + strconv.FormatInt(authorID, 10)
}

func feedPageItemFromFollowingMember(member string) (*domainfeed.FeedPageItem, bool) {
	parts := strings.Split(member, ":")
	if len(parts) != 3 {
		return nil, false
	}
	publishedAt, timeErr := time.Parse(followingIndexTimeFormat, parts[0])
	videoID, videoErr := strconv.ParseInt(parts[1], 10, 64)
	authorID, authorErr := strconv.ParseInt(parts[2], 10, 64)
	if timeErr != nil || videoErr != nil || authorErr != nil || videoID <= 0 || authorID <= 0 {
		return nil, false
	}
	return &domainfeed.FeedPageItem{VideoID: videoID, AuthorID: authorID, PublishedAt: publishedAt}, true
}
