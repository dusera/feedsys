package infracache

import (
	domainfeed "GCFeed/internal/domain/feed"
	inframetrics "GCFeed/internal/infra/metrics"
	"container/heap"
	"context"
	"sync"
	"time"
)

const hotStatCapacity = 100
const hotStatWindow = 10 * time.Second
const hotStatTTL = 500 * time.Millisecond
const sketchWidth = 4096

type hotStatEntry struct {
	id      int64
	count   uint32
	index   int
	stat    *domainfeed.FeedStat
	expires time.Time
}

type hotStatHeap []*hotStatEntry

func (h hotStatHeap) Len() int           { return len(h) }
func (h hotStatHeap) Less(i, j int) bool { return h[i].count < h[j].count }
func (h hotStatHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].index = i; h[j].index = j }
func (h *hotStatHeap) Push(value any) {
	entry := value.(*hotStatEntry)
	entry.index = len(*h)
	*h = append(*h, entry)
}
func (h *hotStatHeap) Pop() any {
	last := len(*h) - 1
	entry := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return entry
}

type hotStatCache struct {
	mu       sync.Mutex
	until    time.Time
	counters [3][sketchWidth]uint32
	top      hotStatHeap
	entries  map[int64]*hotStatEntry
}

func (c *FeedCache) EnableLocalHotStats() {
	c.localStats = &hotStatCache{entries: make(map[int64]*hotStatEntry, hotStatCapacity)}
}

func (c *FeedCache) getHotStats(ctx context.Context, ids []int64) (map[int64]*domainfeed.FeedStat, error) {
	start := time.Now()
	local := c.localStats
	results, missing := local.read(ids, start)
	inframetrics.ObserveCacheRead("stat_local", len(ids), len(ids)-len(missing), nil)
	if len(missing) == 0 {
		return results, nil
	}
	remote, err := getStats(ctx, c.client, missing)
	if err != nil {
		// Return any valid local snapshots. The feed service fills the rest from SQL.
		return results, nil
	}
	local.mu.Lock()
	defer local.mu.Unlock()
	if start.Before(local.until.Add(-hotStatWindow)) {
		for id, stat := range remote {
			results[id] = stat
		}
		return results, nil
	}
	for id, stat := range remote {
		results[id] = stat
		if entry := local.entries[id]; entry != nil && entry.expires.Before(start.Add(hotStatTTL)) {
			snapshot := *stat
			entry.stat = &snapshot
			entry.expires = start.Add(hotStatTTL)
		}
	}
	return results, nil
}

func (c *hotStatCache) read(ids []int64, now time.Time) (map[int64]*domainfeed.FeedStat, []int64) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if !now.Before(c.until) {
		c.counters = [3][sketchWidth]uint32{}
		clear(c.entries)
		clear(c.top)
		c.top = c.top[:0]
		c.until = now.Add(hotStatWindow)
	}
	results := make(map[int64]*domainfeed.FeedStat, len(ids))
	missing := make([]int64, 0, len(ids))
	for _, id := range ids {
		count := c.observe(id)
		entry := c.entries[id]
		if entry != nil {
			entry.count = count
			heap.Fix(&c.top, entry.index)
			if entry.stat != nil && now.Before(entry.expires) {
				snapshot := *entry.stat
				results[id] = &snapshot
				continue
			}
		} else if len(c.top) < hotStatCapacity || count > c.top[0].count {
			if len(c.top) == hotStatCapacity {
				victim := heap.Pop(&c.top).(*hotStatEntry)
				delete(c.entries, victim.id)
			}
			entry = &hotStatEntry{id: id, count: count}
			c.entries[id] = entry
			heap.Push(&c.top, entry)
		}
		missing = append(missing, id)
	}
	return results, missing
}

func (c *hotStatCache) observe(id int64) uint32 {
	smallest := ^uint32(0)
	for i := range c.counters {
		// Three independent seeds and a 64-bit mixing function.
		x := uint64(id) + uint64(i+1)*0x9e3779b97f4a7c15
		x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
		x = (x ^ (x >> 27)) * 0x94d049bb133111eb
		x ^= x >> 31
		slot := &c.counters[i][x&(sketchWidth-1)]
		if *slot < ^uint32(0) {
			*slot++
		}
		smallest = min(smallest, *slot)
	}
	return smallest
}
