package infracache

import (
	domainfeed "GCFeed/internal/domain/feed"
	"testing"
	"time"
)

func TestHotStatCacheExpiresSnapshotAndBoundsAdmission(t *testing.T) {
	cache := &hotStatCache{entries: make(map[int64]*hotStatEntry)}
	at := time.Unix(0, 0)
	viewed := make([]int64, hotStatCapacity)
	for i := range viewed {
		viewed[i] = int64(i + 1)
	}
	cache.read(viewed, at)
	id := int64(hotStatCapacity + 1)
	for range 3 {
		cache.read([]int64{id}, at)
	}
	if len(cache.top) != hotStatCapacity || len(cache.entries) != hotStatCapacity {
		t.Fatalf("unbounded candidates: heap=%d map=%d", len(cache.top), len(cache.entries))
	}
	item := cache.entries[id]
	if item == nil {
		t.Fatal("repeatedly read video was not admitted")
	}
	item.stat = &domainfeed.FeedStat{VideoID: id, LikeCount: 42}
	item.expires = at.Add(hotStatTTL)
	got, missing := cache.read([]int64{id}, at.Add(hotStatTTL-time.Millisecond))
	if len(missing) != 0 || got[id] == nil || got[id].LikeCount != 42 {
		t.Fatalf("valid snapshot not returned: %+v / %v", got, missing)
	}
	got, missing = cache.read([]int64{id}, at.Add(hotStatTTL))
	if len(got) != 0 || len(missing) != 1 {
		t.Fatalf("expired snapshot was returned: %+v / %v", got, missing)
	}
	cache.read([]int64{id}, at.Add(hotStatWindow))
	if len(cache.top) != 1 || cache.entries[id].count != 1 {
		t.Fatal("old candidates or counts leaked into the new window")
	}
}
