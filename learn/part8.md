# Part 8: Feed 流（上）— 数据模型、游标分页、四种查询

> 覆盖阶段 10 的前半部分。读完你应该能理解：Feed 流有哪些排序方式和各自的请求/响应结构、游标分页和 offset 分页的完整 SQL 对比、单字段/双字段/三字段复合游标的设计原理、四种 Feed 查询的 GORM 实现和对应的 SQL 翻译。

---

## Feed 流是什么？为什么它最难？

Feed 流就是用户打开 App 首页看到的视频列表。这个功能之所以是整个项目最难的部分，原因有三：

1. **数据量和并发量极大** — 几百万个视频，每个用户每秒都在刷
2. **需要多种排序和过滤** — 最新、最热、关注的人、按标签，每种都有不同的查询方式
3. **分页方式必须高效** — 翻到第 100 页不能变慢，不能遗漏也不能重复

解决这些挑战的技术栈：游标分页、复合索引、多级缓存、ZSET 时间线、分钟级热度窗口合并。Part 8 讲前四个，Part 9 讲后两个。

---

## 第一步：读 feed/entity.go — 对比 video.Video

**路径**: `internal/feed/entity.go`

### 为什么 Feed 不直接返回 video.Video？

```go
// video.Video — 数据库映射（内部使用）
type Video struct {
    ID          uint      `gorm:"primaryKey"`
    AuthorID    uint      // 只存储 ID
    Username    string    // 冗余存储
    Title       string
    PlayURL     string
    CoverURL    string
    CreateTime  time.Time // Go 的 time.Time 类型
    LikesCount  int64
    Popularity  int64
}

// feed.FeedVideoItem — API 响应（面向前端）
type FeedVideoItem struct {
    ID          uint       `json:"id"`
    Author      FeedAuthor `json:"author"`       // 嵌套对象
    Title       string     `json:"title"`
    Description string     `json:"description,omitempty"`
    PlayURL     string     `json:"play_url"`
    CoverURL    string     `json:"cover_url"`
    CreateTime  int64      `json:"create_time"`  // Unix 时间戳
    LikesCount  int64      `json:"likes_count"`
    IsLiked     bool       `json:"is_liked"`     // ★ 个性化
}
```

字段逐项对比：

| 字段 | video.Video | feed.FeedVideoItem | 转换原因 |
|------|------------|-------------------|---------|
| 作者信息 | `AuthorID uint` + `Username string` 分开存 | `Author FeedAuthor` 嵌套对象 `{id, username}` | 前端期望嵌套结构，便于渲染 |
| 时间 | `time.Time` (Go 内部类型) | `int64` (Unix 时间戳) | JSON 传时间戳比字符串更利于前端处理 |
| 点赞状态 | 无 | `IsLiked bool` | 需要根据**当前登录用户**实时查询 |
| 描述 | 有 | `omitempty` 可选 | 减少响应体积 |

**`FeedAuthor` 只返回 ID + Username** — Feed 流追求最小数据传输。头像和简介在用户点进个人主页时才加载。

### 所有请求/响应结构体详解

#### 1. 按时间排序 — 单字段游标

```go
type ListLatestRequest struct {
    Limit      int   `json:"limit"`
    LatestTime int64 `json:"latest_time"`  // ★ 游标：上一页最后一条视频的发布时间（毫秒）
}
// 第一页: {"limit": 20, "latest_time": 0}
// 第二页: {"limit": 20, "latest_time": 1715932800000}

type ListLatestResponse struct {
    VideoList []FeedVideoItem `json:"video_list"`
    NextTime  int64           `json:"next_time"`  // ★ 本页最后一条的时间（作为下一页的游标）
    HasMore   bool            `json:"has_more"`
}
```

**游标分页的使用流程**：

```
用户进入首页:
  请求: {"limit": 20, "latest_time": 0}
  响应: {"video_list": [20 条], "next_time": 1715932700000, "has_more": true}
  ↓ 前端保存 next_time

用户继续下滑:
  请求: {"limit": 20, "latest_time": 1715932700000}
  响应: {"video_list": [20 条], "next_time": 1715931000000, "has_more": true}
  ↓

用户刷到底:
  请求: {...}
  响应: {"video_list": [5 条], "next_time": 1715900000000, "has_more": false}
```

#### 2. 按点赞数排序 — 双字段游标

```go
type ListLikesCountRequest struct {
    Limit            int    `json:"limit"`
    LikesCountBefore *int64 `json:"likes_count_before,omitempty"`  // 游标1
    IDBefore         *uint  `json:"id_before,omitempty"`           // 游标2
}

type LikesCountCursor struct {
    LikesCount int64
    ID         uint
}

type ListLikesCountResponse struct {
    VideoList            []FeedVideoItem `json:"video_list"`
    NextLikesCountBefore *int64           `json:"next_likes_count_before,omitempty"`
    NextIDBefore         *uint            `json:"next_id_before,omitempty"`
    HasMore              bool             `json:"has_more"`
}
```

**为什么用指针 `*int64` / `*uint`？**

`nil` 表示"第一页，没有游标"。如果用零值 `0`，会和 `likes_count = 0` 的真实视频冲突：
```go
// 用指针: cursor == nil → 第一页; cursor != nil → 翻页
// 用零值: likes_count == 0 → 无法区分"第一页"和"游标值是 0"
```

#### 3. 按热度排序 — 三字段游标

```go
type ListByPopularityRequest struct {
    Limit             int       `json:"limit"`
    AsOf              int64     `json:"as_of"`               // 热度榜快照时间（分钟级 Unix 时间戳）
    Offset            int       `json:"offset"`              // 快照内部偏移量
    LatestPopularity  int64     `json:"latest_popularity"`   // DB fallback 游标1
    LatestBefore      time.Time `json:"latest_before"`       // DB fallback 游标2
    LatestIDBefore    *uint     `json:"latest_id_before"`    // DB fallback 游标3
}

type ListByPopularityResponse struct {
    VideoList            []FeedVideoItem `json:"video_list"`
    AsOf                 int64           `json:"as_of"`         // 快照时间
    NextOffset           int             `json:"next_offset"`   // 下次请求的 offset
    HasMore              bool            `json:"has_more"`
    NextLatestPopularity *int64          `json:"next_latest_popularity,omitempty"`  // DB fallback
    NextLatestBefore     *time.Time      `json:"next_latest_before,omitempty"`
    NextLatestIDBefore   *uint           `json:"next_latest_id_before,omitempty"`
}
```

**双重分页机制**：

热度榜有两种分页方式：
1. **Redis 路径**（正常）：`AsOf` + `Offset` — 从合并快照 ZSET 里按排名分页
2. **MySQL 路径**（Redis 不可用时的 fallback）：`LatestPopularity` + `LatestBefore` + `LatestIDBefore` — 三字段游标

响应中同时返回了两套游标，前端不论服务端用哪条路径都能正常翻页。

#### 4. 关注流 — 按时间排序但过滤作者

```go
type ListByFollowingRequest struct {
    Limit      int   `json:"limit"`
    LatestTime int64 `json:"latest_time"`  // 和 ListLatest 一样的游标
}

type ListByFollowingResponse struct {
    VideoList []FeedVideoItem `json:"video_list"`
    NextTime  int64           `json:"next_time"`
    HasMore   bool            `json:"has_more"`
}
```

---

## 第二步：offset 分页 vs 游标分页 — 完整 SQL 对比

### offset 分页的问题

```sql
-- 第 1 页: 快
SELECT * FROM videos ORDER BY create_time DESC LIMIT 20 OFFSET 0;
-- 执行: 扫描 20 行，返回 20 行

-- 第 100 页: 还行
SELECT * FROM videos ORDER BY create_time DESC LIMIT 20 OFFSET 2000;
-- 执行: 扫描 2020 行，丢弃前 2000 行，返回 20 行

-- 第 5000 页: 极慢
SELECT * FROM videos ORDER BY create_time DESC LIMIT 20 OFFSET 100000;
-- 执行: 扫描 100020 行，丢弃前 100000 行，返回 20 行
```

MySQL 执行 `OFFSET 100000` 时，即使走索引，也必须**逐行扫描并丢弃**前 10 万行。翻页越深越慢。

### 用 EXPLAIN 看差异

```sql
-- offset 分页
EXPLAIN SELECT * FROM videos ORDER BY create_time DESC LIMIT 20 OFFSET 100000;
-- type: index, rows: 100020  ← 必须扫描 10 万行

-- 游标分页
EXPLAIN SELECT * FROM videos WHERE create_time < 1715932800 ORDER BY create_time DESC LIMIT 20;
-- type: range, rows: 20       ← 索引直接定位，只扫描需要的行
```

### 游标分页的正确实现

```sql
-- 第一页（无游标）:
SELECT * FROM videos ORDER BY create_time DESC LIMIT 20;

-- 第二页（游标 = 上一页最后一条的 create_time = 1715932800）:
SELECT * FROM videos
WHERE create_time < 1715932800
ORDER BY create_time DESC
LIMIT 20;
```

`WHERE create_time < ?` 直接走 `idx_videos_create_time` 索引的前缀定位，MySQL 不需要扫描前面的行。

### 游标分页的局限

- **不能跳页** — 用户不能直接跳到第 10 页
- **需要前端保存状态** — 必须记录 `nextTime`
- **适合无限滚动** — 短视频 App 的交互模式正好匹配

---

## 第三步：复合游标的数学原理

### 单字段游标失效的场景

排序条件只有 `create_time DESC` 时，一个时间戳对应唯一视频吗？不一定——两个视频可能在同一毫秒发布。但在这个项目里，create_time 是在 `Publish` 时由 Go 设置的（`time.Now()`），毫秒级重复概率极低，所以单字段游标够用。

但**点赞数**和**热度值**不同——几十个视频可以有完全相同的点赞数。

### 双字段游标 — 为什么需要 ID 作为 tiebreaker

```
ZSET 按 (likes_count DESC, id DESC) 排序:
  视频A: likes=100, id=50
  视频B: likes=100, id=40  ← 上一页的最后一条
  视频C: likes=100, id=30
  视频D: likes=99,  id=60
```

如果只用 `(likes_count < 100)`：
```sql
-- ❌ 下一页只返回视频D，丢失了视频C！
SELECT * FROM videos
WHERE likes_count < 100
ORDER BY likes_count DESC, id DESC
LIMIT 20;
```

如果加上 `id` tiebreaker：
```sql
-- ✅ 视频C 被正确包含
SELECT * FROM videos
WHERE (likes_count < 100) OR (likes_count = 100 AND id < 40)
ORDER BY likes_count DESC, id DESC
LIMIT 20;
```

逻辑分解：
- `likes_count < 100` → 所有点赞数更少的（视频D）
- `likes_count = 100 AND id < 40` → 点赞数相同但 ID 更小的（视频C）

### 三字段游标 — 热度排序的三个 tiebreaker 级别

热度排序需要三个字段：`popularity > create_time > id`。

```sql
SELECT * FROM videos
WHERE
    (popularity < 50)                                                   -- 热度更低
    OR (popularity = 50 AND create_time < '2026-05-17 12:00:00')        -- 热度相同但更早
    OR (popularity = 50 AND create_time = '2026-05-17 12:00:00' AND id < 100)  -- 都相同但ID更小
ORDER BY popularity DESC, create_time DESC, id DESC
LIMIT 20;
```

这三个条件对应复合索引 `idx_videos_popularity_time_id (popularity DESC, create_time DESC, id DESC)` 的前缀匹配。MySQL 可以高效利用这个索引。

**三字段取值与 WHERE 条件匹配规则**：

| popularity | create_time | id | 匹配的 WHERE 子句 |
|:---:|------|:---:|---|
| 40 | ... | ... | `popularity < 50` |
| 50 | 2026-05-16 | ... | `popularity = 50 AND create_time < '...'` |
| 50 | 2026-05-17 12:00:00 | 50 | `popularity = 50 AND create_time = '...' AND id < 100` |

---

## 第四步：逐方法详解 feed/repo.go

**路径**: `internal/feed/repo.go`

```go
type FeedRepository struct {
    db *gorm.DB
}

func NewFeedRepository(db *gorm.DB) *FeedRepository {
    return &FeedRepository{db: db}
}
```

### 1. ListLatest — 按时间倒序

```go
func (repo *FeedRepository) ListLatest(ctx context.Context, limit int, latestBefore time.Time) ([]*video.Video, error) {
    var videos []*video.Video
    query := repo.db.WithContext(ctx).Model(&video.Video{}).
        Order("create_time DESC")

    if !latestBefore.IsZero() {
        // ★ time.Time 的零值是 January 1, year 1 → IsZero() = true
        //   第一页时 latestBefore 是零值 → 不加 WHERE
        //   第二页开始 latestBefore 是有效值 → 加 WHERE 条件
        query = query.Where("create_time < ?", latestBefore)
    }

    if err := query.Limit(limit).Find(&videos).Error; err != nil {
        return nil, err
    }
    return videos, nil
}
```

**返回值是 `[]*video.Video`**，不是 `FeedVideoItem`。`buildFeedVideos` 负责转换。

### 2. ListLikesCountWithCursor — 按点赞数倒序

```go
func (repo *FeedRepository) ListLikesCountWithCursor(ctx context.Context, limit int, cursor *LikesCountCursor) ([]*video.Video, error) {
    var videos []*video.Video
    query := repo.db.WithContext(ctx).Model(&video.Video{}).
        Order("likes_count DESC, id DESC")  // ★ 双字段排序，id 是 tiebreaker

    if cursor != nil {
        // cursor == nil → 第一页 → 不加 WHERE，直接取最高的
        // cursor != nil → 翻页 → 加复合 WHERE
        query = query.Where(
            "(likes_count < ?) OR (likes_count = ? AND id < ?)",
            cursor.LikesCount,
            cursor.LikesCount, cursor.ID,
        )
    }

    if err := query.Limit(limit).Find(&videos).Error; err != nil {
        return nil, err
    }
    return videos, nil
}
```

走的索引：`idx_videos_likes_count_id (likes_count DESC, id DESC)`。

**cursor 的构造**（来自上一页响应的 `NextLikesCountBefore` 和 `NextIDBefore`）：
```go
// feed/service.go 第 305-310 行
if len(videos) > 0 {
    last := videos[len(videos)-1]
    nextLikesCount := last.LikesCount
    nextID := last.ID
    resp.NextLikesCountBefore = &nextLikesCount
    resp.NextIDBefore = &nextID
}
```

### 3. ListByFollowing — 关注流（子查询）

```go
func (repo *FeedRepository) ListByFollowing(ctx context.Context, limit int, viewerAccountID uint, latestBefore time.Time) ([]*video.Video, error) {
    var videos []*video.Video
    query := repo.db.WithContext(ctx).Model(&video.Video{}).
        Order("create_time DESC")

    // ★ 子查询: SELECT vlogger_id FROM socials WHERE follower_id = ?
    if viewerAccountID > 0 {
        followingSubQuery := repo.db.WithContext(ctx).
            Model(&social.Social{}).
            Select("vlogger_id").
            Where("follower_id = ?", viewerAccountID)

        query = query.Where("author_id IN (?)", followingSubQuery)
    }

    if !latestBefore.IsZero() {
        query = query.Where("create_time < ?", latestBefore)
    }

    if err := query.Limit(limit).Find(&videos).Error; err != nil {
        return nil, err
    }
    return videos, nil
}
```

生成的 SQL（`viewerAccountID=1`, `latestBefore=2026-05-17T12:00:00Z`, `limit=20`）：
```sql
SELECT * FROM videos
WHERE author_id IN (
    SELECT vlogger_id FROM socials WHERE follower_id = 1
)
AND create_time < '2026-05-17 12:00:00'
ORDER BY create_time DESC
LIMIT 20;
```

**为什么用子查询而不是先查再传？**

方案 A（子查询，一次数据库往返）:
```go
db.Where("author_id IN (SELECT vlogger_id FROM socials WHERE follower_id = ?)", userID)
```

方案 B（先查再传，两次数据库往返）:
```go
vloggerIDs := []uint{1, 5, 8, 12, 99, 234, ...}  // 可能 200 个 ID
db.Where("author_id IN ?", vloggerIDs)
```

方案 B 的问题：
- 两次网络往返（查 socials → 查 videos）
- 如果关注了 200 个人，IN 列表很长（SQL 语句膨胀，可能超 `max_allowed_packet`）
- 子查询让 MySQL 优化器选择更优的执行计划（可能把子查询物化到临时表）

### 4. ListByPopularity — 热度排序（三字段游标）

```go
func (repo *FeedRepository) ListByPopularity(ctx context.Context, limit int,
    popularityBefore int64, timeBefore time.Time, idBefore uint) ([]*video.Video, error) {

    var videos []*video.Video
    query := repo.db.WithContext(ctx).Model(&video.Video{}).
        Order("popularity DESC, create_time DESC, id DESC")

    // ★ 只有当游标参数完整时才加 WHERE（第一页不加）
    if !timeBefore.IsZero() && idBefore > 0 {
        query = query.Where(
            "(popularity < ?) OR (popularity = ? AND create_time < ?) OR (popularity = ? AND create_time = ? AND id < ?)",
            popularityBefore,
            popularityBefore, timeBefore,
            popularityBefore, timeBefore, idBefore,
        )
    }

    if err := query.Limit(limit).Find(&videos).Error; err != nil {
        return nil, err
    }
    return videos, nil
}
```

**为什么是 `!timeBefore.IsZero() && idBefore > 0`？**

两个条件同时满足才认为有有效的游标。如果只检查一个，可能游标只被部分设置，导致错误的分页。

### 5. GetByIDs — 批量按 ID 查（最基础但最常用）

```go
func (repo *FeedRepository) GetByIDs(ctx context.Context, ids []uint) ([]*video.Video, error) {
    var videos []*video.Video
    if len(ids) == 0 {
        return videos, nil  // 返回空切片（不是 nil），JSON 输出 []
    }

    if err := repo.db.WithContext(ctx).Model(&video.Video{}).
        Where("id IN ?", ids).Find(&videos).Error; err != nil {
        return nil, err
    }
    return videos, nil
}
```

SQL：`SELECT * FROM videos WHERE id IN (123, 456, 789, ...);`

Feed 流在 Redis ZSET 中拿到的是一页 ID 列表，然后用这个方法查详细信息。这是整个 Feed 流的最下游——前面的缓存和排序都是为了生成这个 ID 列表。

### 6. ListByTag — 三表 JOIN

```go
func (repo *FeedRepository) ListByTag(ctx context.Context, tagName string, limit int) ([]*video.Video, error) {
    var videos []*video.Video
    err := repo.db.WithContext(ctx).Model(&video.Video{}).Table("videos").
        Joins("JOIN video_tags ON video_tags.video_id = videos.id").
        Joins("JOIN tags ON tags.id = video_tags.tag_id").
        Where("tags.name = ?", tagName).
        Order("videos.create_time desc").
        Limit(limit).
        Find(&videos).Error
    return videos, err
}
```

SQL：
```sql
SELECT videos.* FROM videos
JOIN video_tags ON video_tags.video_id = videos.id
JOIN tags ON tags.id = video_tags.tag_id
WHERE tags.name = '美食'
ORDER BY videos.create_time DESC
LIMIT 20;
```

数据流：`tag_name → tags.id → video_tags.video_id → videos.* → 按时间排序 → 限制条数`

---

## 第五步：逐方法详解 feed/handler.go

**路径**: `internal/feed/handler.go`

### 结构体

```go
type FeedHandler struct {
    service *FeedService
}
```

有 6 个端点方法。每个都遵循同样的模式，但参数处理各有细节。

### ListLatest — 最完整的 Handler 示例

```go
func (f *FeedHandler) ListLatest(c *gin.Context) {
    // 第 1 步: 解析 JSON 请求体
    var req ListLatestRequest
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
        return
    }

    // 第 2 步: ★ 参数限制（防止恶意请求打爆数据库）
    if req.Limit <= 0 || req.Limit > 50 {
        req.Limit = 10  // 默认 10 条
    }
    // 如果用户传 limit=100000，会被强制改为 10
    // 正常客户端应该传 20 左右

    // 第 3 步: ★ 毫秒时间戳 → time.Time
    var latestTime time.Time
    if req.LatestTime > 0 {
        latestTime = time.UnixMilli(req.LatestTime)
        // 1715932800000 → 2026-05-17 12:00:00 +0000 UTC
    }
    // LatestTime == 0 → latestTime 是零值 → 第一页

    // 第 4 步: ★ 获取 viewer（可能是 0 = 游客）
    viewerAccountID, err := jwt.GetAccountID(c)
    if err != nil {
        viewerAccountID = 0
    }
    // SoftJWTAuth 允许游客访问 → GetAccountID 可能返回 error

    // 第 5 步: 调用 Service
    feedItems, err := f.service.ListLatest(
        c.Request.Context(), req.Limit, latestTime, viewerAccountID)

    // 第 6 步: nil → 空数组
    feedItems.VideoList = nonNilFeedVideoItems(feedItems.VideoList)

    c.JSON(200, feedItems)
}
```

### ListLikesCount — 游标验证逻辑

```go
func (f *FeedHandler) ListLikesCount(c *gin.Context) {
    var req ListLikesCountRequest
    c.ShouldBindJSON(&req)

    if req.Limit <= 0 || req.Limit > 50 { req.Limit = 10 }

    // ★ 游标校验：两个字段要么都传，要么都不传
    var cursor *LikesCountCursor
    if req.LikesCountBefore != nil || req.IDBefore != nil {
        if req.LikesCountBefore == nil || req.IDBefore == nil {
            // 只传了一个 → 参数错误
            c.JSON(400, gin.H{"error": "likes_count_before and id_before must be provided together"})
            return
        }
        // 两个都有 → 构造游标
        cursor = &LikesCountCursor{
            LikesCount: *req.LikesCountBefore,
            ID:         *req.IDBefore,
        }
    }

    viewerAccountID, _ := jwt.GetAccountID(c)
    resp, _ := f.service.ListLikesCount(ctx, req.Limit, cursor, viewerAccountID)
    resp.VideoList = nonNilFeedVideoItems(resp.VideoList)
    c.JSON(200, resp)
}
```

### ListByFollowing — 关注流

```go
func (f *FeedHandler) ListByFollowing(c *gin.Context) {
    var req ListByFollowingRequest
    c.ShouldBindJSON(&req)

    if req.Limit <= 0 || req.Limit > 50 { req.Limit = 10 }

    viewerAccountID, _ := jwt.GetAccountID(c)

    var latestTime time.Time
    if req.LatestTime > 0 {
        latestTime = time.Unix(req.LatestTime, 0)  // ★ 注意：这里是秒，不是毫秒
    }

    resp, _ := f.service.ListByFollowing(ctx, req.Limit, latestTime, viewerAccountID)
    resp.VideoList = nonNilFeedVideoItems(resp.VideoList)
    c.JSON(200, resp)
}
```

### ListByPopularity — 最复杂的参数处理

```go
func (f *FeedHandler) ListByPopularity(c *gin.Context) {
    var req ListByPopularityRequest
    c.ShouldBindJSON(&req)

    if req.Limit <= 0 || req.Limit > 50 { req.Limit = 10 }
    viewerAccountID, _ := jwt.GetAccountID(c)

    // ★ 参数校验和游标构造
    var latestPopularity int64
    var latestBefore time.Time
    var latestIDBefore uint

    // 热度值允许为 0（新视频热度就是 0），所以不能像时间那样检查 IsZero()
    if req.LatestPopularity < 0 {
        c.JSON(400, gin.H{"error": "latest_popularity must be >= 0"})
        return
    }

    // 游标参数要么全传，要么全不传
    anyCursor := !req.LatestBefore.IsZero() || req.LatestIDBefore != nil
    if anyCursor {
        if req.LatestBefore.IsZero() || req.LatestIDBefore == nil || *req.LatestIDBefore == 0 {
            c.JSON(400, gin.H{"error": "latest_before and latest_id_before must be provided together"})
            return
        }
        latestPopularity = req.LatestPopularity  // 允许为 0
        latestBefore = req.LatestBefore
        latestIDBefore = *req.LatestIDBefore
    }

    resp, _ := f.service.ListByPopularity(ctx,
        req.Limit, req.AsOf, req.Offset, viewerAccountID,
        latestPopularity, latestBefore, latestIDBefore,
    )
    resp.VideoList = nonNilFeedVideoItems(resp.VideoList)
    c.JSON(200, resp)
}
```

### ListByTag — 最简单的查询

```go
func (h *FeedHandler) ListByTag(c *gin.Context) {
    var req struct {
        TagName string `json:"tag_name"`
        Limit   int    `json:"limit"`
    }
    c.ShouldBindJSON(&req)

    if req.TagName == "" {
        c.JSON(400, gin.H{"error": "tag_name is required"})
        return
    }
    if req.Limit <= 0 || req.Limit > 50 { req.Limit = 10 }

    viewerAccountID, _ := jwt.GetAccountID(c)
    items, _ := h.service.ListByTag(ctx, req.TagName, req.Limit, viewerAccountID)
    c.JSON(200, gin.H{"video_list": nonNilFeedVideoItems(items)})
}
```

### nonNilFeedVideoItems — nil 安全

```go
func nonNilFeedVideoItems(items []FeedVideoItem) []FeedVideoItem {
    if items == nil {
        return []FeedVideoItem{}  // nil → 空数组 (JSON: [])
    }
    return items
}
```

Go 的 JSON 编码行为：
- `nil` 切片 → `null`
- 空切片 `[]FeedVideoItem{}` → `[]`

前端 JavaScript 期望数组：
```javascript
// response.video_list === null → 报错
response.video_list.map(v => render(v))
// TypeError: Cannot read properties of null (reading 'map')

// response.video_list === [] → 正常
response.video_list.map(v => render(v))
// 空循环，不报错
```

### buildFeedVideos — 个性化组装

```go
func (f *FeedService) buildFeedVideos(ctx context.Context, videos []*video.Video, viewerAccountID uint) ([]FeedVideoItem, error) {
    feedVideos := make([]FeedVideoItem, 0, len(videos))

    // 1. 批量查点赞状态
    videoIDs := make([]uint, len(videos))
    for i, v := range videos { videoIDs[i] = v.ID }
    likedMap, _ := f.likeRepo.BatchGetLiked(ctx, videoIDs, viewerAccountID)
    // viewerAccountID == 0 → BatchGetLiked 直接返回空 map

    // 2. 组装
    for _, video := range videos {
        feedVideos = append(feedVideos, FeedVideoItem{
            ID:          video.ID,
            Author:      FeedAuthor{ID: video.AuthorID, Username: video.Username},
            Title:       video.Title,
            Description: video.Description,
            PlayURL:     video.PlayURL,
            CoverURL:    video.CoverURL,
            CreateTime:  video.CreateTime.Unix(),
            LikesCount:  video.LikesCount,
            IsLiked:     likedMap[video.ID],  // 不存在时默认为 false
        })
    }
    return feedVideos, nil
}
```

---

## Part 8 自测题

1. 游标分页和 offset 分页在 MySQL 层面有什么区别？用 EXPLAIN 输出解释。
2. 点赞榜为什么用双字段游标而不是单一游标？如果只用 `likes_count` 会丢失什么数据？
3. 热度榜的三字段游标优先级为什么是 `popularity > create_time > id`？
4. `ListByFollowing` 用子查询而不是先查关注列表。如果改用 JOIN 怎么写？各有什么优劣？
5. `cursor != nil` 代表什么意思？第一个请求的 cursor 应该传什么？
6. `nonNilFeedVideoItems` 解决什么问题？如果没有它，前端会收到什么？
7. Feed 路由为什么用 `SoftJWTAuth`？如果改成 `JWTAuth`，游客体验会怎样？
8. `buildFeedVideos` 中的 `BatchGetLiked` 为什么要批量查？循环查会怎样？
9. `ListByTag` 涉及三张表的 JOIN。如果要支持"排除某个标签"，WHERE 条件应该怎么写？
10. `req.Limit > 50` 时为什么强制改成 10 而不是 50？这体现了什么设计原则？
