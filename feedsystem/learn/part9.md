# Part 9: Feed 流（下）— 三级缓存、冷热分离、热度榜

> 覆盖阶段 10 的后半部分。读完你应该能理解：L1 → L2 → L3 三级缓存逐级穿透、冷热数据分离的水位线机制、singleflight 防击穿、分钟级热度窗口 + ZUnionStore 合并、关注流的缓存防击穿。

---

## 为什么 Part 9 是最难的一部分？

`feed/service.go` 包含了整个项目最复杂的代码：多级缓存穿透、冷热数据自动切换、窗口合并、分布式防击穿。每一步都有独立的策略和容错机制。

我们按数据访问的路径逐个拆解。

---

## 第一层：`GetVideoByIDs` — 三级缓存架构

### 整体结构

```
一组视频 ID [123, 456, 789, ...]
    │
    ▼
┌── L1: 本地内存 (go-cache) ───────────────────────┐
│  实现: github.com/patrickmn/go-cache              │
│  TTL:  3 秒（默认过期）, 5 秒（清理间隔）         │
│  速度: 纳秒级（进程内，无网络开销）                │
│  容量: 仅当前进程可见，重启后丢失                  │
│  命中率: 中等（API 服务内部的热点数据）            │
└──────────────────────────────────────────────────┘
    │ 未命中的 ID → missedL1
    ▼
┌── L2: Redis ─────────────────────────────────────┐
│  实现: go-redis MGet (批量查询，一次网络往返)      │
│  TTL:  1 小时                                     │
│  速度: 毫秒级（网络往返）                          │
│  容量: 所有 API 实例共享                          │
│  命中率: 高（热门视频被反复查看）                  │
└──────────────────────────────────────────────────┘
    │ 未命中的 ID → missedL2
    ▼
┌── L3: MySQL ──────────────────────────────────────┐
│  实现: GORM GetByIDs + singleflight               │
│  速度: 毫秒-十数毫秒                               │
│  容量: 全量数据                                    │
│  命中率: 100%（除非数据不存在）                     │
└──────────────────────────────────────────────────┘
```

### 数据结构

```go
type FeedService struct {
    repo         *FeedRepository
    likeRepo     *video.LikeRepository
    rediscache   *rediscache.Client
    localcache   *cache.Cache              // ★ L1 本地缓存
    cacheTTL     time.Duration             // Redis 缓存 TTL
    requestGroup singleflight.Group        // ★ 防击穿
}

func NewFeedService(...) *FeedService {
    return &FeedService{
        repo:       repo,
        likeRepo:   likeRepo,
        rediscache: rediscache,
        localcache: cache.New(3*time.Second, 5*time.Second), // 默认 3 秒过期，5 秒清理
        cacheTTL:   24 * time.Hour,                            // Redis 缓存 24 小时
    }
}
```

### L1: 本地缓存查询

```go
func (f *FeedService) GetVideoByIDs(ctx context.Context, videoIDs []uint) ([]*video.Video, error) {
    if len(videoIDs) == 0 {
        return []*video.Video{}, nil
    }

    videoMap := make(map[uint]*video.Video)  // 按 ID 索引结果
    var missedL1 []uint                       // L1 未命中的 ID

    for _, id := range videoIDs {
        cacheKey := f.rediscache.Key("video:entity:%d", id)  // "v1:video:entity:123"

        if f.localcache != nil {
            if v, found := f.localcache.Get(cacheKey); found {
                // ★ 类型断言：interface{} → video.Video
                if data, ok := v.(video.Video); ok {
                    videoMap[id] = &data
                    continue  // 命中！跳过后续
                }
            }
        }
        missedL1 = append(missedL1, id)  // 未命中，加入待查列表
    }

    if len(missedL1) == 0 {
        return buildOrderedResult(videoIDs, videoMap), nil  // 全部命中，直接返回
    }
    // ... 进入 L2
```

**L1 为什么是 3 秒 TTL？**
- 不是永久缓存：如果数据库数据变了（如视频被删除），3 秒后自动更新
- 比 Redis 短很多：L1 是"进程内"的，多实例之间不共享。如果 TTL 太长，实例 A 改了数据，实例 B 的 L1 还缓存着旧数据
- 3 秒足够拦住高并发：1000 QPS 时，3 秒 = 3000 次请求被拦住，只穿透 1 次到 Redis

### L2: Redis 批量查询

```go
    // ... 接上面
    var missedL2 []uint
    if len(missedL1) > 0 {
        // 构造批量 key 列表
        cacheKeys := make([]string, len(missedL1))
        for i, id := range missedL1 {
            cacheKeys[i] = f.rediscache.Key("video:entity:%d", id)
        }

        // ★ MGet: 一次网络往返查所有 key
        cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
        results, err := f.rediscache.MGet(cacheCtx, cacheKeys...)
        cancel()

        if err == nil {
            for i, res := range results {
                id := missedL1[i]
                if res != nil {  // Redis 返回的不是 nil → 命中
                    if str, ok := res.(string); ok {
                        var v video.Video
                        if err := json.Unmarshal([]byte(str), &v); err == nil {
                            videoMap[id] = &v

                            // ★ 回写 L1（下次查就快了）
                            if f.localcache != nil {
                                f.localcache.Set(cacheKeys[i], v, 5*time.Second)
                            }
                            continue
                        }
                    }
                }
                missedL2 = append(missedL2, id)  // 未命中
            }
        } else {
            // ★ Redis 不可用 → 全部降级到 L3
            missedL2 = missedL1
            log.Printf("L2 Redis MGet 失败，全部降级到 MySQL: %v", err)
        }
    }
    // ... 进入 L3
```

**MGet 的性能优势**：
- 20 个 key 逐个 GET = 20 次网络往返 = ~20ms
- 20 个 key 一次 MGET = 1 次网络往返 = ~1ms
- Feed 流每页 20 个视频，MGet 省了 19ms

**为什么存 JSON 字符串而不是 Hash 结构？** 因为 Video struct 有嵌套字段（复合索引也体现在 struct tag 里），拆成 Hash field 很麻烦。JSON 序列化/反序列化成本低（微秒级），用 JSON 字符串存最简单。

### L3: MySQL + singleflight 防击穿

```go
    if len(missedL2) == 0 {
        return buildOrderedResult(videoIDs, videoMap), nil
    }

    // ★ 并发处理：每个未命中的视频 ID 开一个 goroutine
    var wg sync.WaitGroup
    var mu sync.Mutex  // 保护 videoMap 并发写入

    for _, id := range missedL2 {
        wg.Add(1)
        go func(videoID uint) {
            defer wg.Done()

            // ★★★ singleflight: 核心防击穿机制
            sfKey := f.rediscache.Key("sf:entity:%d", videoID)

            v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
                // 这个闭包在同一时刻只会执行一次（相同 key 的并发请求共享结果）
                videoList, err := f.repo.GetByIDs(ctx, []uint{videoID})

                if err != nil || len(videoList) == 0 {
                    return nil, err
                }

                safeCopy := *videoList[0]  // 值拷贝，防止数据竞争

                // ★ 异步回写 Redis（不阻塞当前请求）
                cachekey := f.rediscache.Key("video:entity:%d", safeCopy.ID)
                if b, err := json.Marshal(safeCopy); err == nil {
                    go func(k string, b []byte) {
                        setCtx, setCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
                        defer setCancel()
                        f.rediscache.SetBytes(setCtx, k, b, time.Hour)
                    }(cachekey, b)
                }

                return videoList[0], err
            })

            if err == nil && v != nil {
                safeCopy := *(v.(*video.Video))
                mu.Lock()
                videoMap[videoID] = &safeCopy
                mu.Unlock()

                // ★ 回写 L1
                f.localcache.Set(f.rediscache.Key("video:entity:%d", safeCopy.ID), safeCopy, 5*time.Second)
            }
        }(id)
    }
    wg.Wait()
    return buildOrderedResult(videoIDs, videoMap), nil
}
```

### singleflight 原理图解

`singleflight.Group.Do(key, fn)` 是 Go 官方包 `golang.org/x/sync/singleflight` 提供的：

```
没有 singleflight 时:
  时间 →
  请求1: ────查MySQL(id=123)──── 返回
  请求2:    ────查MySQL(id=123)──── 返回  ← 和请求1同时查同一条
  请求3:       ────查MySQL(id=123)──── 返回
  → 数据库被打了 3 次

有 singleflight 时:
  时间 →
  请求1: ────查MySQL(id=123)──── 返回 → 同时告诉等待的 2 和 3
  请求2: 等待... 拿到请求1的结果 → 返回
  请求3: 等待... 拿到请求1的结果 → 返回
  → 数据库只被打 1 次
```

**`singleflight` 的去重 key**：`v1:sf:entity:123`。所有在同一时刻查同一个视频 ID 的请求共享一个数据库查询。

**为什么 L3 要开 goroutine 并发查？** L2 没命中时，可能有好几个视频 ID 需要查 MySQL。如果串行查 = N × 10ms = 慢；并行查 = max(10ms) = 快。

### buildOrderedResult — 保持顺序

```go
func buildOrderedResult(orderedIDs []uint, dataMap map[uint]*video.Video) []*video.Video {
    res := make([]*video.Video, 0, len(orderedIDs))
    for _, id := range orderedIDs {
        if v, exits := dataMap[id]; exits && v != nil {
            res = append(res, v)
        }
    }
    return res
}
```

确保返回值顺序和输入的 ID 列表一致。ZSET 返回的 ID 是按时间排序的，必须保持这个顺序。

---

## 第二层：`ListLatest` — 冷热数据分离

### 核心概念

Redis ZSET 里存**最近 1000 个视频的 ID**。用户刷 Feed 时：
- 请求的时间（游标）晚于 ZSET 最老的时间 → **热数据** → 查 Redis
- 请求的时间（游标）早于或等于 ZSET 最老的时间 → **冷数据** → 查 MySQL

### 完整实现

```go
func (f *FeedService) ListLatest(ctx context.Context, limit int, latestBefore time.Time, viewerAccountID uint) (ListLatestResponse, error) {
    // ==========================================
    // 阶段 A: 检查 ZSET 是否为空
    // ==========================================
    zsetTail, err := f.rediscache.ZRangeWithScores(ctx, f.rediscache.Key("feed:global_timeline"), 0, 0)
    // ZRangeWithScores 取 [0, 0] → 取第一个元素（score 最小的 = 最老的）

    if err != nil {
        return ListLatestResponse{}, err
    }

    isZsetEmpty := len(zsetTail) == 0

    // ==========================================
    // 阶段 B: ZSET 为空 → 全局重建（只允许一个请求执行）
    // ==========================================
    if isZsetEmpty {
        // ★ singleflight 保护：多个请求同时发现 ZSET 为空，只允许一个去 MySQL 捞数据
        sfKey := f.rediscache.Key("sf:fallback:global_timeline_rebuild")
        v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
            // 无视游标，直接取最新的 1000 条视频
            dbVideos, err := f.repo.ListLatest(ctx, 1000, time.Time{})
            if err != nil {
                return nil, err
            }
            if len(dbVideos) == 0 {
                return "EMPTY_DB", nil  // ★ 特殊标记：数据库也是空的，防止无限递归
            }

            // 批量写入 ZSET
            bgCtx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
            defer cancel()
            var zElements []redis.Z
            for _, vid := range dbVideos {
                zElements = append(zElements, redis.Z{
                    Score:  float64(vid.CreateTime.UnixMilli()),  // 发布时间作为 score
                    Member: fmt.Sprintf("%d", vid.ID),
                })
            }
            f.rediscache.ZAdd(bgCtx, f.rediscache.Key("feed:global_timeline"), zElements...)
            return "SUCCESS", nil
        })

        if err != nil {
            return ListLatestResponse{}, err
        }
        if v == "EMPTY_DB" {
            return ListLatestResponse{HasMore: false}, nil  // 数据库是空的，返回空列表
        }

        // 重建完成 → 递归调用自己（此时 ZSET 不为空了，走正常流程）
        return f.ListLatest(ctx, limit, latestBefore, viewerAccountID)
    }

    // ==========================================
    // 阶段 C: 判断冷热
    // ==========================================
    watermark := int64(zsetTail[0].Score)  // ZSET 中最老视频的时间戳
    reqTime := time.Now().UnixMilli()       // 默认：当前时间
    if !latestBefore.IsZero() {
        reqTime = latestBefore.UnixMilli()  // 翻页请求：用游标时间
    }

    var baseVideos []*video.Video

    if reqTime <= watermark {
        // ==========================================
        // ★ 冷数据路径 → 直接查 MySQL
        // ==========================================

        // singleflight 保护（冷数据流量小，可以按 limit+游标 做 key）
        sfKey := f.rediscache.Key("sf:cold:listLatest:%d:%d", limit, reqTime)
        v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
            return f.repo.ListLatest(ctx, limit, latestBefore)
        })
        if err != nil {
            return ListLatestResponse{}, err
        }
        baseVideos = v.([]*video.Video)
        // ★ 不回写 ZSET——防止冷数据污染热点时间线

    } else {
        // ==========================================
        // ★ 热数据路径 → 查 Redis ZSET
        // ==========================================

        maxScore := "+inf"  // 默认查最新的
        if !latestBefore.IsZero() {
            maxScore = fmt.Sprintf("%d", reqTime-1)  // 翻页：查比游标更早的
            // reqTime-1 防止重复：上一页最后一条的时间是 reqTime，这一页从 reqTime-1 开始
        }

        // ZRevRangeByScore: score 在 (-inf, maxScore] 区间，从大到小取前 limit 条
        videoIDsStr, err := f.rediscache.ZRevRangeByScore(ctx,
            f.rediscache.Key("feed:global_timeline"),
            maxScore, "-inf",  // 范围: (maxScore, -inf]
            0, int64(limit),   // offset=0, count=limit
        )
        if err != nil {
            return ListLatestResponse{}, err
        }

        // 字符串 → uint
        var videoIDs []uint
        for _, idStr := range videoIDsStr {
            if id, err := strconv.ParseUint(idStr, 10, 64); err == nil {
                videoIDs = append(videoIDs, uint(id))
            }
        }

        // 通过三级缓存查详情
        if len(videoIDs) > 0 {
            baseVideos, err = f.GetVideoByIDs(ctx, videoIDs)
            if err != nil {
                return ListLatestResponse{}, err
            }
        }

        // ==========================================
        // ★ 冷热边界击穿处理
        // ==========================================
        if len(baseVideos) < limit {
            // ZSET 里的视频不够一页（比如只要到 5 条但需要 20 条）
            remainLimit := limit - len(baseVideos)

            var coldCursor time.Time
            if len(baseVideos) > 0 {
                coldCursor = baseVideos[len(baseVideos)-1].CreateTime  // 从最后一条的时间继续
            } else {
                coldCursor = latestBefore
            }

            // singleflight 保护冷数据补充查询
            sfKey := f.rediscache.Key("sf:stitch:listLatest:%d:%d", remainLimit, coldCursor.UnixMilli())
            v, err, _ := f.requestGroup.Do(sfKey, func() (interface{}, error) {
                return f.repo.ListLatest(ctx, remainLimit, coldCursor)
            })

            if err == nil {
                coldVideos := v.([]*video.Video)
                baseVideos = append(baseVideos, coldVideos...)
            }
        }
    }

    // ==========================================
    // 阶段 D: 组装响应
    // ==========================================
    var nextTime int64
    if len(baseVideos) > 0 {
        nextTime = baseVideos[len(baseVideos)-1].CreateTime.UnixMilli()
    }
    hasMore := len(baseVideos) == limit

    feedVideos, err := f.buildFeedVideos(ctx, baseVideos, viewerAccountID)
    if err != nil {
        return ListLatestResponse{}, err
    }

    return ListLatestResponse{
        VideoList: feedVideos,
        NextTime:  nextTime,
        HasMore:   hasMore,
    }, nil
}
```

### 冷热分离时间轴图解

```
时间轴 →  现在                              过去
         ├──────┬─────────────────────────────┤
         │ ZSET │  更早的视频(只在MySQL中)      │
         │ 1000条│                             │
         │      │                             │
         │      │  watermark = ZSET中最老的时间  │
         │      │ ↗                            │
         ├──────┼─────────────────────────────┤
         热数据   冷数据

请求1: latestTime = now → 肯定 > watermark → 热 → Redis
请求2: latestTime = 3天前 → 肯定 < watermark → 冷 → MySQL
请求3: latestTime ≈ watermark → Redis 返回了 15 条(<20) → Redis + MySQL 拼接
```

---

## 第三层：`ListByPopularity` — 分钟级热度窗口合并

### 核心算法

热度不是存在一个全局 ZSET 里，而是按**分钟**分成独立的窗口。查询时才合并。

**为什么？**
- 全局 ZSET 有热点争用：每个点赞都修改它，高并发下成为瓶颈
- 分钟窗口：每个写入只修改当前分钟的窗口，查询时用 `ZUnionStore` 合并

```go
func (f *FeedService) ListByPopularity(ctx context.Context, limit int, reqAsOf int64, offset int,
    viewerAccountID uint, latestPopularity int64, latestBefore time.Time, latestIDBefore uint) (ListByPopularityResponse, error) {

    if f.rediscache != nil {
        // ==========================================
        // 路径 A: Redis 热度榜
        // ==========================================

        // 1. 确定基准时间（截断到分钟）
        asOf := time.Now().UTC().Truncate(time.Minute)
        //      "2026-05-17 14:35:00"
        if reqAsOf > 0 {
            asOf = time.Unix(reqAsOf, 0).UTC().Truncate(time.Minute)
        }

        // 2. 构造最近 60 个分钟窗口的 key
        const win = 60  // 过去 60 分钟 = 1 小时
        keys := make([]string, 0, win)
        for i := 0; i < win; i++ {
            keys = append(keys, f.rediscache.Key("hot:video:1m:%s",
                asOf.Add(-time.Duration(i)*time.Minute).Format("200601021504")))
            // i=0: "v1:hot:video:1m:202605171435" (当前分钟)
            // i=1: "v1:hot:video:1m:202605171434" (上一分钟)
            // ...
            // i=59: "v1:hot:video:1m:202605171336" (60 分钟前)
        }

        // 3. 合并快照 key
        dest := f.rediscache.Key("hot:video:merge:1m:%s", asOf.Format("200601021504"))
        //     "v1:hot:video:merge:1m:202605171435"

        opCtx, cancel := context.WithTimeout(ctx, 80*time.Millisecond)
        defer cancel()

        // 4. 快照不存在 → 创建（同一 asOf 内的翻页复用同一快照）
        exists, _ := f.rediscache.Exists(opCtx, dest)
        if !exists {
            _ = f.rediscache.ZUnionStore(opCtx, dest, keys, "SUM")
            // 把 60 个窗口的 score（相同 member 的 score 相加）合并到一个 ZSET
            _ = f.rediscache.Expire(opCtx, dest, 2*time.Minute)  // 2 分钟后过期
        }

        // 5. 分页查询
        start := int64(offset)
        stop := start + int64(limit) - 1
        members, err := f.rediscache.ZRevRange(opCtx, dest, start, stop)
        // 取排名 [offset, offset+limit-1] 的 member（视频 ID）

        if err == nil && len(members) == 0 {
            if offset > 0 {
                // 翻页翻完了
                return ListByPopularityResponse{
                    VideoList:  []FeedVideoItem{},
                    AsOf:       asOf.Unix(),
                    NextOffset: offset,
                    HasMore:    false,
                }, nil
            }
            // offset=0 且没数据 → 热度榜为空，降到 MySQL
        }

        if err == nil && len(members) > 0 {
            // 6. 查详情 → buildFeedVideos
            ids := make([]uint, 0, len(members))
            for _, m := range members {
                u, _ := strconv.ParseUint(m, 10, 64)
                if u > 0 { ids = append(ids, uint(u)) }
            }

            videos, _ := f.repo.GetByIDs(ctx, ids)
            // 按 ZSET 顺序排序（不能按数据库返回顺序）
            byID := make(map[uint]*video.Video)
            for _, v := range videos { byID[v.ID] = v }
            ordered := make([]*video.Video, 0, len(ids))
            for _, id := range ids {
                if v := byID[id]; v != nil { ordered = append(ordered, v) }
            }

            items, _ := f.buildFeedVideos(ctx, ordered, viewerAccountID)

            resp := ListByPopularityResponse{
                VideoList:  items,
                AsOf:       asOf.Unix(),        // 快照时间戳
                NextOffset: offset + len(items), // 下次请求的 offset
                HasMore:    len(items) == limit,
            }
            // 设置 DB fallback 游标（如果 Redis 挂了，下页可以在 MySQL 上继续）
            if len(ordered) > 0 {
                last := ordered[len(ordered)-1]
                resp.NextLatestPopularity = &last.Popularity
                resp.NextLatestBefore = &last.CreateTime
                resp.NextLatestIDBefore = &last.ID
            }
            return resp, nil
        }
    }

    // ==========================================
    // 路径 B: MySQL 兜底（Redis 不可用 / 热度榜为空）
    // ==========================================
    videos, _ := f.repo.ListByPopularity(ctx, limit, latestPopularity, latestBefore, latestIDBefore)
    items, _ := f.buildFeedVideos(ctx, videos, viewerAccountID)
    return ListByPopularityResponse{VideoList: items, HasMore: len(items) == limit}, nil
}
```

### 分钟窗口合并图解

```
每分钟一个 ZSET:
  hot:video:1m:202605171435:  视频A(+1), 视频B(+3), 视频C(+1)
  hot:video:1m:202605171434:  视频A(+2), 视频C(+1), 视频D(+5)
  hot:video:1m:202605171433:  视频A(+1), 视频B(+2), 视频E(+1)
  ...
  hot:video:1m:202605171336:  视频B(+1), 视频D(+1)

                ↓ ZUnionStore("SUM")

  hot:video:merge:1m:202605171435:
    视频A: 1+2+1+... = 过去 60 分钟的总热度增量
    视频B: 3+0+2+... = 过去 60 分钟的总热度增量
    视频C: 1+1+0+... = ...
    视频D: 0+5+0+... = ...
    视频E: 0+0+1+... = ...

                ↓ ZRevRange [0, 19]

    返回热度最高的 20 个视频 ID
```

**每分钟窗口 2 小时后自动过期**（在 `UpdatePopularityCache` 中设了 `Expire(2h)`）。这样 60 分钟之外的窗口自然消失，不需要手动清理。

### 为什么快照缓存 2 分钟？

```go
_ = f.rediscache.Expire(opCtx, dest, 2*time.Minute)
```

同一个 `asOf`（同一分钟）内的多次翻页复用同一个快照。2 分钟后快照过期，下一页请求会触发新的合并（此时 asOf 也可能已经变了）。

---

## 第四层：`ListByFollowing` — 关注流缓存防击穿

```go
func (f *FeedService) ListByFollowing(ctx context.Context, limit int, latestBefore time.Time, viewerAccountID uint) (ListByFollowingResponse, error) {
    // ==========================================
    // 1. 构造缓存 key（含 accountID，每个人不同）
    // ==========================================
    var cacheKey string
    if viewerAccountID != 0 && f.rediscache != nil {
        before := int64(0)
        if !latestBefore.IsZero() { before = latestBefore.Unix() }
        cacheKey = f.rediscache.Key("feed:listByFollowing:limit=%d:accountID=%d:before=%d", limit, viewerAccountID, before)
    }

    if cacheKey != "" {
        // ==========================================
        // 2. 尝试读缓存
        // ==========================================
        cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
        defer cancel()

        b, err := f.rediscache.GetBytes(cacheCtx, cacheKey)
        if err == nil {
            // 缓存命中 → 直接返回
            var cached ListByFollowingResponse
            if err := json.Unmarshal(b, &cached); err == nil {
                return cached, nil
            }
        } else if rediscache.IsMiss(err) {
            // ==========================================
            // 3. 缓存未命中 → 分布式锁
            // ==========================================
            lockKey := "lock:" + cacheKey

            token, locked, _ := f.rediscache.Lock(cacheCtx, lockKey, 500*time.Millisecond)
            if locked {
                // 3a. ★ 拿到锁 → 双检 + 查库 + 回写
                defer func() { _ = f.rediscache.Unlock(context.Background(), lockKey, token) }()

                // 双检：可能其他实例已经写入缓存了
                if b, err := f.rediscache.GetBytes(cacheCtx, cacheKey); err == nil {
                    var cached ListByFollowingResponse
                    if json.Unmarshal(b, &cached) == nil {
                        return cached, nil
                    }
                }

                // 查数据库
                resp, err := doListByFollowingFromDB()
                if err != nil {
                    return ListByFollowingResponse{}, err
                }

                // 回写缓存
                if b, err := json.Marshal(resp); err == nil {
                    _ = f.rediscache.SetBytes(cacheCtx, cacheKey, b, f.cacheTTL)
                }
                return resp, nil
            } else {
                // 3b. ★ 没拿到锁 → 轮询等待缓存被回写（最多等 100ms）
                for i := 0; i < 5; i++ {
                    time.Sleep(20 * time.Millisecond)
                    if b, err := f.rediscache.GetBytes(cacheCtx, cacheKey); err == nil {
                        var cached ListByFollowingResponse
                        if json.Unmarshal(b, &cached) == nil {
                            return cached, nil
                        }
                    }
                }
                // 100ms 后还没等到 → 降级查库
            }
        }
    }

    // ==========================================
    // 4. 兜底：直接查数据库
    // ==========================================
    resp, err := doListByFollowingFromDB()
    if err != nil {
        return ListByFollowingResponse{}, err
    }

    // 异步回写缓存
    if cacheKey != "" {
        if b, err := json.Marshal(resp); err == nil {
            cacheCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
            defer cancel()
            _ = f.rediscache.SetBytes(cacheCtx, cacheKey, b, f.cacheTTL)
        }
    }

    return resp, nil
}
```

### 为什么关注流和公共 Feed 的缓存策略不同？

| | 公共 Feed（ListLatest） | 关注流（ListByFollowing） |
|------|------|------|
| 数据特点 | 所有人看到的一样 | 每个人看到的不同（个性化） |
| 缓存 key | `feed:global_timeline` | `feed:listByFollowing:accountID=42:...` |
| 缓存命中率 | 高（所有用户共享） | 中等（取决于用户活跃度） |
| 防击穿方式 | singleflight（请求合并） | 分布式锁 + 轮询等待 |

---

## 第五层：`buildFeedVideos` — 个性化组装

```go
func (f *FeedService) buildFeedVideos(ctx context.Context, videos []*video.Video, viewerAccountID uint) ([]FeedVideoItem, error) {
    feedVideos := make([]FeedVideoItem, 0, len(videos))

    // 1. 提取所有视频 ID
    videoIDs := make([]uint, len(videos))
    for i, v := range videos { videoIDs[i] = v.ID }

    // 2. ★ 批量查询当前用户是否已点赞
    likedMap, err := f.likeRepo.BatchGetLiked(ctx, videoIDs, viewerAccountID)
    if err != nil {
        return nil, err
    }

    // 3. 组装响应
    for _, video := range videos {
        feedVideos = append(feedVideos, FeedVideoItem{
            ID:          video.ID,
            Author:      FeedAuthor{ID: video.AuthorID, Username: video.Username},
            Title:       video.Title,
            Description: video.Description,
            PlayURL:     video.PlayURL,
            CoverURL:    video.CoverURL,
            CreateTime:  video.CreateTime.Unix(),  // time.Time → Unix 时间戳
            LikesCount:  video.LikesCount,
            IsLiked:     likedMap[video.ID],       // ★ 个性化数据
        })
    }
    return feedVideos, nil
}
```

---

## Part 9 自测题

1. 三级缓存中，L1 的 TTL 为什么是 3 秒而不是更长？L2 为什么是 24 小时？
2. `singleflight` 的去重 key 是什么？如果 100 个请求同时查同一个视频，MySQL 会被打几次？
3. L3 中为什么用 goroutine 并发查，而不是 for 循环串行查？
4. `watermark` 的值是怎么来的？如果 ZSET 为空，`watermark` 是多少？
5. 冷数据查出来后为什么不回写 ZSET？
6. 热度榜为什么用 60 个分钟窗口而不是一个全局 ZSET？
7. 合并快照的 TTL 是 2 分钟，为什么是这个值？如果设成 10 秒会有什么影响？
8. 关注流缓存为什么先双检再查库？
9. 如果关注流缓存没拿到分布式锁，代码做了什么？
10. `buildFeedVideos` 中为什么要批量查点赞记录？能不能在组装每个视频时单独查？
