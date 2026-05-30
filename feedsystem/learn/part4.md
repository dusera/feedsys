# Part 4: video 模块 — 事务、Outbox 模式、标签系统、文件上传

> 覆盖阶段 6。读完你应该能理解：视频发布的完整事务流程、Outbox 模式如何保证数据一致性、标签从文本中提取并存储、文件上传的校验和安全考虑、分片上传的断点续传机制。

---

## video 模块是第一个"复杂"模块

account 只是单表 CRUD，social 有了双表关系。video 模块引入了：

1. **事务** — 一次发布操作涉及三张表（videos、outbox_msgs、tags、video_tags），必须原子执行
2. **Outbox 模式** — 保证视频写入和 Feed 时间线更新的一致性
3. **热度联动** — 发布视频也会触发初始热度写入
4. **文件上传** — 完整文件 + 分片上传（断点续传）
5. **缓存策略** — 视频详情有独立的缓存穿透保护

涉及的 8 个文件：

| 文件 | 职责 |
|------|------|
| `video_entity.go` | Video、OutboxMsg、请求/响应体 |
| `tag_entity.go` | Tag、VideoTag 结构体 + 提取函数 |
| `video_repo.go` | 视频 CRUD + 计数 + 原子更新 |
| `video_service.go` | **核心**：Publish (事务)、GetDetail (缓存保护)、UpdatePopularity |
| `video_handler.go` | 视频上传、封面上传、发布、查询 |
| `chunk_entity.go` | 分片上传会话的数据结构 |
| `chunk_handler.go` | 分片上传的 4 个端点（init/upload/status/complete） |
| `popularity_cache.go` | 热度缓存更新（ZSET + 详情失效） |

---

## 第一步：读 video_entity.go — 核心数据模型

**路径**: `internal/video/video_entity.go`

### Video 结构体

```go
type Video struct {
    ID          uint      `gorm:"primaryKey" json:"id"`
    AuthorID    uint      `gorm:"index;not null" json:"author_id"`
    Username    string    `gorm:"type:varchar(255);not null" json:"username"`
    Title       string    `gorm:"type:varchar(255);not null" json:"title"`
    Description string    `gorm:"type:varchar(255);" json:"description,omitempty"`
    PlayURL     string    `gorm:"type:varchar(255);not null" json:"play_url"`
    CoverURL    string    `gorm:"type:varchar(255);not null" json:"cover_url"`
    CreateTime  time.Time `gorm:"autoCreateTime;index:idx_videos_create_time,sort:desc;index:idx_videos_popularity_time_id,priority:2,sort:desc" json:"create_time"`
    LikesCount  int64     `gorm:"column:likes_count;not null;default:0;index:idx_videos_likes_count_id,priority:1,sort:desc" json:"likes_count"`
    Popularity  int64     `gorm:"column:popularity;not null;default:0;index:idx_videos_popularity_time_id,priority:1,sort:desc" json:"popularity"`
}
```

逐字段解读：

| 字段 | 类型 | 为什么这样设计 |
|------|------|---------------|
| `ID` | uint | 自增主键，GORM 默认行为 |
| `AuthorID` | uint, index | 有索引，因为经常按作者查视频（`ListByAuthorID`） |
| `Username` | string, 冗余 | 存用户名，不用每次 JOIN accounts 表。缺点：用户改名后旧视频还显示旧名 |
| `Title` | varchar(255) | 标题，255 字符足够 |
| `Description` | varchar(255), omitempty | 可选的描述，空时不输出到 JSON |
| `PlayURL` | varchar(255) | 视频文件的访问 URL |
| `CoverURL` | varchar(255) | 封面图的访问 URL |
| `CreateTime` | autoCreateTime | 插入时自动填当前时间 |

**重点看 `CreateTime` 的索引标签**：

```go
index:idx_videos_create_time,sort:desc                           // ① 单字段索引（按时间排序）
index:idx_videos_popularity_time_id,priority:2,sort:desc        // ② 复合索引的一部分（热度榜用）
```

这里定义了**两个索引**。`priority:2` 表示在 `idx_videos_popularity_time_id` 这个复合索引中排第 2 位。

实际数据库中的索引结构：
```sql
-- ① 单字段索引（用于按时间排序的 Feed 查询）
CREATE INDEX idx_videos_create_time ON videos (create_time DESC);

-- ② 复合索引（用于热度榜的游标分页）
--    字段顺序: popularity DESC, create_time DESC, id DESC
CREATE INDEX idx_videos_popularity_time_id ON videos (popularity DESC, create_time DESC, id DESC);
```

复合索引中的字段顺序很重要。`(popularity, create_time, id)` 这个顺序意味着：
- 可以高效查询 `WHERE popularity = X AND create_time < Y`（前缀匹配）
- 不能高效查询 `WHERE create_time < Y`（跳过了 popularity，不走这个索引）

### LikesCount 和 Popularity 的索引

```go
LikesCount int64 `gorm:"index:idx_videos_likes_count_id,priority:1,sort:desc"`
Popularity int64 `gorm:"index:idx_videos_popularity_time_id,priority:1,sort:desc"`
```

这两个字段是**冗余计数器**——点赞数和热度值直接存在 videos 表里，而不是每次实时 COUNT。

为什么冗余？如果每次都 `SELECT COUNT(*) FROM likes WHERE video_id = 123`，热门视频有 10 万点赞时这个查询会很慢。冗余存储让"显示点赞数"变成 O(1) 的操作。

代价：需要维护一致性。每次点赞/取消赞都要同步更新这个计数值。

### OutboxMsg 结构体

```go
type OutboxMsg struct {
    ID         uint      `gorm:"primaryKey"`
    VideoID    uint      `gorm:"index"`                        // 关联的视频 ID
    EventType  string    `gorm:"type:varchar(50)"`             // "video_published"
    CreateTime time.Time `gorm:"autoCreateTime"`               // 视频的发布时间（用于 ZSET score）
    Status     string    `gorm:"type:varchar(50);index"`       // "pending" 或（删除后不存在）
}
```

这张表是 Outbox 模式的核心。它和 videos 表在同一个数据库，所以**同一个事务**可以同时写入两张表。

Status 的取值：
- `"pending"` — 等待被 OutboxPoller 扫描并投递到 MQ
- （不存在） — 投递成功后直接 DELETE，不留 done 记录

### 请求/响应体

```go
// 发布视频 — 前端只需要传标题、描述、文件 URL（先上传拿到 URL，再发布）
type PublishVideoRequest struct {
    Title       string `json:"title"`
    Description string `json:"description"`
    PlayURL     string `json:"play_url"`
    CoverURL    string `json:"cover_url"`
}

// 删除视频（只需 ID）
type DeleteVideoRequest struct {
    ID uint `json:"id"`
}

// 查看某个作者的所有视频
type ListByAuthorIDRequest struct {
    AuthorID uint `json:"author_id"`
}

// 查看视频详情
type GetDetailRequest struct {
    ID uint `json:"id"`
}
```

**注意**：`PublishVideoRequest` 里没有 AuthorID 和 Username——这些从 JWT Token 中提取，不由前端传入。

---

## 第二步：读 tag_entity.go — 标签系统

**路径**: `internal/video/tag_entity.go`

### 数据模型

```go
type Tag struct {
    ID   uint   `gorm:"primaryKey" json:"id"`
    Name string `gorm:"uniqueIndex;type:varchar(100);not null" json:"name"`
}

type VideoTag struct {
    ID      uint `gorm:"primaryKey"`
    VideoID uint `gorm:"index;not null"`
    TagID   uint `gorm:"index;not null"`
}
```

这是经典的多对多关系中间表模式：

```
Video ──→ VideoTag ←── Tag
 1          N:M          1

一个视频可以有多个标签: 视频123 → [#美食, #旅行, #东京]
一个标签可以关联多个视频: #美食 → [视频123, 视频456, 视频789]
```

对应的 SQL 表结构：
```sql
CREATE TABLE tags (
    id   BIGINT PRIMARY KEY AUTO_INCREMENT,
    name VARCHAR(100) NOT NULL UNIQUE
);

CREATE TABLE video_tags (
    id       BIGINT PRIMARY KEY AUTO_INCREMENT,
    video_id BIGINT NOT NULL,
    tag_id   BIGINT NOT NULL,
    INDEX idx_video (video_id),
    INDEX idx_tag (tag_id)
);
```

### 标签提取函数

```go
var tagRegex = regexp.MustCompile(`#([\p{L}\p{N}_]+)`)

func ExtractTags(text string) []string {
    matches := tagRegex.FindAllStringSubmatch(text, -1)
    seen := make(map[string]bool)  // 去重用
    var tags []string
    for _, m := range matches {
        tag := m[1]
        if !seen[tag] {
            seen[tag] = true
            tags = append(tags, tag)
        }
    }
    return tags
}
```

正则 `#([\p{L}\p{N}_]+)` 逐字符解析：
- `#` — 井号开头
- `(` ... `)` — 捕获组，提取 `#` 后面的内容
- `\p{L}` — Unicode 字母（包括中文、日文、韩文、拉丁字母等）
- `\p{N}` — Unicode 数字
- `_` — 下划线
- `+` — 至少一个

**为什么用 `\p{L}` 而不是 `[a-zA-Z]`？**

`[a-zA-Z]` 只匹配英文字母。如果视频标题是"今天去了#富士山"，用 `[a-zA-Z]+` 会匹配不到，因为"富士山"是中文。`\p{L}` 是 Unicode 属性，匹配所有语言的字母。

**去重逻辑**：`seen` map 确保 `"#美食 #旅行 #美食"` 只提取出 `["美食", "旅行"]`，不会重复。

**举例**：
```
输入: "今天去了#富士山，吃了#美食 #美食 很好吃"
输出: ["富士山", "美食"]
```

---

## 第三步：读 video_repo.go — 数据库操作层

**路径**: `internal/video/video_repo.go`

### 结构体和构造函数

```go
type VideoRepository struct {
    db *gorm.DB
}

func NewVideoRepository(db *gorm.DB) *VideoRepository {
    return &VideoRepository{db: db}
}
```

标准模式，和 account、social 完全一样。

### 基础 CRUD

```go
// CreateVideo — 创建视频记录
func (vr *VideoRepository) CreateVideo(ctx context.Context, video *Video) error {
    return vr.db.WithContext(ctx).Create(video).Error
}
// SQL: INSERT INTO videos (author_id, username, title, ...) VALUES (1, 'zhangsan', '我的视频', ...);

// CreateMsg — 创建 Outbox 消息（和 CreateVideo 在同一个事务里调用）
func (vr *VideoRepository) CreateMsg(ctx context.Context, Msg *OutboxMsg) error {
    return vr.db.WithContext(ctx).Create(Msg).Error
}
// SQL: INSERT INTO outbox_msgs (video_id, event_type, status, create_time) VALUES (123, 'video_published', 'pending', '2026-05-17 14:35:00');

// DeleteVideo — 删除视频（按主键 ID）
func (vr *VideoRepository) DeleteVideo(ctx context.Context, id uint) error {
    return vr.db.WithContext(ctx).Delete(&Video{}, id).Error
}
// SQL: DELETE FROM videos WHERE id = 123;
```

### ListByAuthorID — 按作者查询

```go
func (vr *VideoRepository) ListByAuthorID(ctx context.Context, authorID int64) ([]Video, error) {
    var videos []Video
    if err := vr.db.WithContext(ctx).
        Where("author_id = ?", authorID).
        Order("create_time desc").  // 最新的在前面
        Limit(200).                 // 最多返回 200 条
        Find(&videos).Error; err != nil {
        return nil, err
    }
    return videos, nil
}
```

`Limit(200)` 防止一个高产作者发了几千个视频时一次性拉取全量。如果需要更多，应该在 API 层加分页。

### GetByID — 按主键查

```go
func (vr *VideoRepository) GetByID(ctx context.Context, id uint) (*Video, error) {
    var video Video
    if err := vr.db.WithContext(ctx).First(&video, id).Error; err != nil {
        return (*Video)(nil), err  // 返回 nil 指针 + err（可能是 RecordNotFound）
    }
    return &video, nil
}
```

`First(&video, id)` 是 GORM 的快捷方式，等价于 `First(&video, id)` → `WHERE id = ? LIMIT 1`。

### IsExist — 判断视频是否存在

```go
func (vr *VideoRepository) IsExist(ctx context.Context, id uint) (bool, error) {
    var video Video
    if err := vr.db.WithContext(ctx).First(&video, id).Error; err != nil {
        if errors.Is(err, gorm.ErrRecordNotFound) {
            return false, nil  // 不存在是正常情况，不算错误
        }
        return false, err  // 数据库连接失败才是错误
    }
    return true, nil
}
```

**为什么不用 `Count` 而用 `First`？** 两种方式性能差不多（都是走主键索引）。`First` 会加载整行数据但这里只需要知道存不存在（用 `Select("id")` 优化更好）。不过数据量小的时候差异可以忽略。

### ★ 原子更新 — ChangeLikesCount / ChangePopularity

```go
// ChangeLikesCount — 原子地更新点赞数
func (vr *VideoRepository) ChangeLikesCount(ctx context.Context, id uint, change int64) error {
    return vr.db.WithContext(ctx).Model(&Video{}).
        Where("id = ?", id).
        UpdateColumn("likes_count", gorm.Expr("GREATEST(likes_count + ?, 0)", change)).Error
}
// SQL: UPDATE videos SET likes_count = GREATEST(likes_count + 1, 0) WHERE id = 123;

// ChangePopularity — 原子地更新热度
func (vr *VideoRepository) ChangePopularity(ctx context.Context, id uint, change int64) error {
    return vr.db.WithContext(ctx).Model(&Video{}).
        Where("id = ?", id).
        UpdateColumn("popularity", gorm.Expr("GREATEST(popularity + ?, 0)", change)).Error
}
// SQL: UPDATE videos SET popularity = GREATEST(popularity + 1, 0) WHERE id = 123;
```

**`gorm.Expr` 是什么？** — GORM 的表达式功能，让你直接写 SQL 片段而不是传 Go 值。`gorm.Expr("GREATEST(likes_count + ?, 0)", change)` 会被原样放入 SQL 中，`?` 由 GORM 安全转义。

**为什么用表达式而不是先查再改？**

```
// ❌ 有并发问题的方式：
video := repo.GetByID(123)       // 读到 likes_count = 100
video.LikesCount = video.LikesCount + 1  // 修改为 101
repo.Save(video)                  // UPDATE SET likes_count = 101 WHERE id = 123

// 问题：线程 A 和 B 同时读到 100
//   A: video.LikesCount = 101 → UPDATE SET likes_count = 101
//   B: video.LikesCount = 101 → UPDATE SET likes_count = 101
//   最终结果: 101（正确应该是 102，丢失了一次点赞）

// ✅ 原子方式：
UPDATE videos SET likes_count = GREATEST(likes_count + 1, 0) WHERE id = 123;
// 数据库自己处理并发，不会丢失更新
```

**`GREATEST(x, 0)` 的作用**：防止负数。如果取消赞操作被多执行了一次（如 MQ 重复消费），`likes_count` 不会变成 -1。

### CountByAuthor / TotalLikesByAuthor

```go
func (vr *VideoRepository) CountByAuthor(ctx context.Context, authorID uint) (int64, error) {
    var count int64
    vr.db.Model(&Video{}).Where("author_id = ?", authorID).Count(&count)
    return count, nil
}
// SQL: SELECT COUNT(*) FROM videos WHERE author_id = 1;

func (vr *VideoRepository) TotalLikesByAuthor(ctx context.Context, authorID uint) (int64, error) {
    var total int64
    vr.db.Model(&Video{}).Where("author_id = ?", authorID).
        Select("COALESCE(SUM(likes_count), 0)").Scan(&total)
    return total, nil
}
// SQL: SELECT COALESCE(SUM(likes_count), 0) FROM videos WHERE author_id = 1;
```

`COALESCE(SUM(...), 0)` — 如果作者还没有视频（SUM 返回 NULL），则返回 0。这两个方法在获取用户个人主页时用：

```go
// router.go 中的 /account/getProfile
videoCount, _ := videoRepository.CountByAuthor(ctx, accountID)
totalLikes, _ := videoRepository.TotalLikesByAuthor(ctx, accountID)
```

---

## 第四步：★ 精读 video_service.go — 核心业务

**路径**: `internal/video/video_service.go`

### 结构体

```go
type VideoService struct {
    repo         *VideoRepository        // 视频表操作
    cache        *rediscache.Client      // Redis 缓存（详情缓存、热度缓存）
    cacheTTL     time.Duration           // 缓存过期时间：5 分钟
    popularityMQ *rabbitmq.PopularityMQ  // 热度更新消息队列
}

func NewVideoService(repo *VideoRepository, cache *rediscache.Client, popularityMQ *rabbitmq.PopularityMQ) *VideoService {
    return &VideoService{repo: repo, cache: cache, cacheTTL: 5 * time.Minute, popularityMQ: popularityMQ}
}
```

### ★★★ Publish — 整个项目最重要的函数之一

```go
func (vs *VideoService) Publish(ctx context.Context, video *Video) error {
    // ==========================================
    // 第一关：空值校验
    // ==========================================
    if video == nil {
        return errors.New("video is nil")
    }

    // ==========================================
    // 第二关：Trim + 非空校验
    // ==========================================
    video.Title = strings.TrimSpace(video.Title)
    video.PlayURL = strings.TrimSpace(video.PlayURL)
    video.CoverURL = strings.TrimSpace(video.CoverURL)

    if video.Title == "" {
        return errors.New("title is required")
    }
    if video.PlayURL == "" {
        return errors.New("play url is required")
    }
    if video.CoverURL == "" {
        return errors.New("cover url is required")
    }

    // ==========================================
    // ★★★ 第三关：事务写入
    // ==========================================
    err := vs.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
        // --- 步骤 1: 创建视频记录 ---
        if err := tx.Create(video).Error; err != nil {
            return err  // 返回 error → 整个事务回滚
        }
        // video.ID 现在被数据库自动填充了（自增主键）

        // --- 步骤 2: 创建 Outbox 消息（保证 Feed 时间线一定会更新）---
        msg := OutboxMsg{
            VideoID:    video.ID,
            EventType:  "video_published",
            Status:     "pending",
            CreateTime: video.CreateTime,
        }
        if err := tx.Create(&msg).Error; err != nil {
            return err  // 回滚（包括已创建的 video 记录）
        }

        // --- 步骤 3: 提取标签并写入 ---
        tags := ExtractTags(video.Title + " " + video.Description)
        // 把标题和描述拼接后提取所有 #tag
        for _, tagName := range tags {
            var tag Tag
            // FirstOrCreate: 如果标签已存在就查出来，不存在就创建
            if err := tx.Where("name = ?", tagName).FirstOrCreate(&tag, Tag{Name: tagName}).Error; err != nil {
                return err  // 回滚
            }
            // 写入关联表
            if err := tx.Create(&VideoTag{VideoID: video.ID, TagID: tag.ID}).Error; err != nil {
                return err  // 回滚
            }
        }

        return nil  // ★ 返回 nil → GORM 执行 COMMIT，以上所有操作同时生效
    })

    return err
}
```

### 事务的三个关键属性

1. **原子性 (Atomicity)**：tx 内的所有操作（CREATE video + CREATE outbox_msg + CREATE/UPDATE tags + CREATE video_tags）**要么全成功，要么全失败**。不会出现"视频写入了但 Outbox 消息没写入"的半成功状态。

2. **GORM 事务 API**：
   - `db.Transaction(func(tx *gorm.DB) error { ... })` 
   - 闭包返回 `nil` → GORM 自动 `COMMIT`
   - 闭包返回 `error` → GORM 自动 `ROLLBACK`

3. **关联写入时序**：
   - 先创建 video（拿到自增 ID）
   - 用 video.ID 创建 OutboxMsg
   - 用 video.ID 创建 VideoTag
   - 这个顺序不能乱（外键依赖）

### 为什么 Publish 不直接发 TimelineMQ，而是走 Outbox？

如果直接在 Publish 中发 MQ：
```go
// ❌ 有问题的实现
db.Create(video)            // 步骤1: 写视频 → 成功
mq.PublishVideo(video)      // 步骤2: 发 MQ → 失败（网络问题）
// 结果: 数据库有视频，但 Feed 时间线里永远看不到它
```

**Outbox 模式**把"发 MQ"变成了"写数据库"：
```go
// ✅ Outbox 模式
db.Transaction(func(tx) {
    tx.Create(video)        // 写视频
    tx.Create(outboxMsg)    // 写待发消息（同事务）
})
// 事务提交后：OutboxPoller 独立扫描 outbox_msgs 表
// → 找到 pending 消息 → 发 MQ → 删除 outbox 记录
// → 即使 MQ 暂时不可用，OutboxPoller 会在 1 秒后重试
```

### GetDetail — 缓存穿透保护

```go
func (vs *VideoService) GetDetail(ctx context.Context, id uint) (*Video, error) {
    cacheKey := vs.cache.Key("video:detail:id=%d", id)  // "v1:video:detail:id=123"

    // ==========================================
    // 辅助函数：尝试从缓存读取
    // ==========================================
    getCached := func() (*Video, bool) {
        opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
        defer cancel()
        b, err := vs.cache.GetBytes(opCtx, cacheKey)
        if err != nil {
            return nil, false  // 缓存未命中或出错
        }
        var cached Video
        if err := json.Unmarshal(b, &cached); err != nil {
            return nil, false  // 数据损坏
        }
        return &cached, true
    }

    // ==========================================
    // 辅助函数：写入缓存
    // ==========================================
    setCached := func(video *Video) {
        b, err := json.Marshal(video)
        if err != nil { return }
        opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
        defer cancel()
        _ = vs.cache.SetBytes(opCtx, cacheKey, b, vs.cacheTTL)
    }

    // ==========================================
    // 第一次尝试：直接读缓存
    // ==========================================
    if vs.cache != nil {
        if v, ok := getCached(); ok {
            return v, nil  // 命中 → 直接返回
        }

        // ==========================================
        // 第二次尝试：读缓存（二次确认）
        // ==========================================
        opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
        b, err := vs.cache.GetBytes(opCtx, cacheKey)
        cancel()

        if err == nil {
            // 二次确认命中 → 反序列化返回
            var cached Video
            if json.Unmarshal(b, &cached) == nil {
                return &cached, nil
            }
        } else if rediscache.IsMiss(err) {
            // ★ 缓存确定未命中 → 尝试获取分布式锁

            lockKey := "lock:" + cacheKey
            lockCtx, lockCancel := context.WithTimeout(ctx, 50*time.Millisecond)
            token, locked, lockErr := vs.cache.Lock(lockCtx, lockKey, 2*time.Second)
            lockCancel()

            if lockErr == nil && locked {
                // ==================================
                // ★ 拿到锁 → 查库 + 回写
                // ==================================
                defer func() { _ = vs.cache.Unlock(context.Background(), lockKey, token) }()

                // 双检：可能其他实例已经回写了
                if v, ok := getCached(); ok {
                    return v, nil
                }

                // 查数据库
                video, err := vs.repo.GetByID(ctx, id)
                if err != nil { return nil, err }

                // 回写缓存
                setCached(video)
                return video, nil
            }

            // ==================================
            // ★ 没拿到锁 → 轮询等待（100ms）
            // ==================================
            for i := 0; i < 5; i++ {
                select {
                case <-ctx.Done():
                    return nil, ctx.Err()
                case <-time.After(20 * time.Millisecond):
                }
                if v, ok := getCached(); ok {
                    return v, nil  // 缓存已被回写
                }
            }
        }
    }

    // ==========================================
    // 兜底：直接查数据库
    // ==========================================
    video, err := vs.repo.GetByID(ctx, id)
    if err != nil { return nil, err }

    // 回写缓存（能写就写，写不成功也无所谓）
    if vs.cache != nil {
        setCached(video)
    }
    return video, nil
}
```

**为什么 GetDetail 有两次读缓存？**

```
第一次 getCached → 最简单的快速路径
第二次 GetBytes  → 二次确认（在拿锁之前再试一次）
```

这是为了防止"时间窗口"问题：第一次 getCached 时缓存刚好过期，但在申请锁的过程中，另一个实例已经把锁释放并回写了缓存。第二次读可以捕获到这种情况，避免不必要的锁争用。

### UpdatePopularity — 热度联动

```go
func (vs *VideoService) UpdatePopularity(ctx context.Context, id uint, change int64) error {
    // 1. 更新 MySQL 中的热度值（原子操作）
    if err := vs.repo.UpdatePopularity(ctx, id, change); err != nil {
        return err
    }

    // 2. 优先通过 MQ 更新 Redis（异步）
    if vs.popularityMQ != nil {
        if err := vs.popularityMQ.Update(ctx, id, change); err == nil {
            return nil  // MQ 发送成功，Worker 会异步更新 Redis
        }
    }

    // 3. MQ 不可用 → 直接操作 Redis（同步兜底）
    if vs.cache != nil {
        // 失效详情缓存（热度变了，详情缓存里的旧热度值已过时）
        _ = vs.cache.Del(context.Background(), vs.cache.Key("video:detail:id=%d", id))

        // 更新时间窗 ZSET
        now := time.Now().UTC().Truncate(time.Minute)
        windowKey := vs.cache.Key("hot:video:1m:%s", now.Format("200601021504"))
        member := strconv.FormatUint(uint64(id), 10)

        opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
        defer cancel()

        _ = vs.cache.ZincrBy(opCtx, windowKey, member, float64(change))
        _ = vs.cache.Expire(opCtx, windowKey, 2*time.Hour)
    }
    return nil
}
```

### Delete — 权限校验

```go
func (vs *VideoService) Delete(ctx context.Context, id uint, authorID uint) error {
    video, err := vs.repo.GetByID(ctx, id)
    if err != nil {
        return err
    }
    if video == nil {
        return errors.New("video not found")
    }
    // ★ 只有作者能删除自己的视频
    if video.AuthorID != authorID {
        return apierror.ErrUnauthorized
    }

    // 删除视频
    if err := vs.repo.DeleteVideo(ctx, id); err != nil {
        return err
    }

    // 失效缓存
    if vs.cache != nil {
        _ = vs.cache.Del(context.Background(), vs.cache.Key("video:detail:id=%d", id))
    }
    return nil
}
```

---

## 第五步：读 video_handler.go — HTTP 层

**路径**: `internal/video/video_handler.go`

### 结构体

```go
type VideoHandler struct {
    service        *VideoService
    accountService *account.AccountService  // ← 跨模块依赖，用于获取用户信息
}
```

### PublishVideo — 发布视频

```go
func (vh *VideoHandler) PublishVideo(c *gin.Context) {
    // 1. 解析请求体
    var req PublishVideoRequest
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
        return
    }

    // 2. 从 JWT 获取作者信息
    authorId, err := jwt.GetAccountID(c)
    if err != nil { /* 401 */ return }

    username, err := jwt.GetUsername(c)
    if err != nil { /* 401 */ return }

    // 3. 构造 Video 对象
    video := &Video{
        AuthorID:    authorId,      // ← 从 Token 来
        Username:    username,      // ← 从 Token 来
        Title:       req.Title,     // ← 从请求体来
        Description: req.Description,
        PlayURL:     req.PlayURL,
        CoverURL:    req.CoverURL,
        CreateTime:  time.Now(),
    }

    // 4. 调用 Service
    if err := vh.service.Publish(c.Request.Context(), video); err != nil {
        c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
        return
    }

    // 5. 返回视频（包含数据库自动生成的 ID）
    c.JSON(200, video)
}
```

### ★ UploadVideo — 文件上传完整流程

```go
func (vh *VideoHandler) UploadVideo(c *gin.Context) {
    // ==========================================
    // 1. 身份验证
    // ==========================================
    authorId, err := jwt.GetAccountID(c)
    if err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": err.Error()})
        return
    }

    // ==========================================
    // 2. 接收文件
    // ==========================================
    f, err := c.FormFile("file")  // multipart/form-data 中的 "file" 字段
    if err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": "missing file"})
        return
    }

    // ==========================================
    // 3. 大小校验（最大 200MB）
    // ==========================================
    const maxSize = 200 << 20  // 200 * 1024 * 1024 = 209715200 字节
    if f.Size <= 0 || f.Size > maxSize {
        c.JSON(http.StatusBadRequest, gin.H{"error": "invalid file size"})
        return
    }

    // ==========================================
    // 4. 扩展名校验（只允许 .mp4）
    // ==========================================
    ext := strings.ToLower(filepath.Ext(f.Filename))
    if ext != ".mp4" {
        c.JSON(http.StatusBadRequest, gin.H{"error": "only .mp4 is allowed"})
        return
    }
    // ★ 安全：不能信任客户端传来的文件名和扩展名

    // ==========================================
    // 5. 生成存储路径
    // ==========================================
    date := time.Now().Format("20060102")  // "20260517"
    relDir := filepath.Join("videos", fmt.Sprintf("%d", authorId), date)
    // → "videos/1/20260517"
    root := filepath.Join(".run", "uploads")
    absDir := filepath.Join(root, relDir)
    // → ".run/uploads/videos/1/20260517"

    if err := os.MkdirAll(absDir, 0o755); err != nil {
        // 权限: rwxr-xr-x (owner 可读写执行，其他人可读可执行)
        c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }

    // ==========================================
    // 6. 生成随机文件名（防止冲突和路径遍历攻击）
    // ==========================================
    filename, err := randHex(16)  // 16 字节随机 → 32 字符十六进制
    if err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": "failed to generate filename"})
        return
    }
    filename = filename + ext
    // → "a1b2c3d4e5f6789012345678abcdef01.mp4"
    absPath := filepath.Join(absDir, filename)

    // ==========================================
    // 7. 保存文件
    // ==========================================
    if err := c.SaveUploadedFile(f, absPath); err != nil {
        c.JSON(http.StatusInternalServerError, gin.H{"error": err.Error()})
        return
    }

    // ==========================================
    // 8. 返回访问 URL
    // ==========================================
    urlPath := path.Join("/static", "videos", fmt.Sprintf("%d", authorId), date, filename)
    // → "/static/videos/1/20260517/a1b2c3d4e5f6789012345678abcdef01.mp4"

    c.JSON(http.StatusOK, gin.H{
        "url":      buildAbsoluteURL(c, urlPath),
        "play_url": buildAbsoluteURL(c, urlPath),
    })
}
```

**安全要点**：
1. 限制文件大小（200MB），防止磁盘被撑爆
2. 限制文件类型（.mp4），防止上传可执行文件
3. 用随机文件名，防止用户通过文件名猜测其他人的文件、或进行路径遍历攻击
4. 文件保存在 `.run/uploads/` 下（非公开可访问目录），通过 `/static/` 路径提供访问

### UploadCover — 封面图上传

和 UploadVideo 几乎一样，区别：
- 最大大小 10MB（封面图不需要 200MB）
- 允许的扩展名：`.jpg`, `.jpeg`, `.png`, `.webp`
- 存储目录：`covers/{authorId}/{date}/`

### buildAbsoluteURL — 智能 URL 构造

```go
func buildAbsoluteURL(c *gin.Context, p string) string {
    scheme := "http"
    if c.Request.TLS != nil {
        scheme = "https"  // 直接 TLS 连接
    }
    if xf := c.GetHeader("X-Forwarded-Proto"); xf != "" {
        scheme = xf  // 反向代理告诉真实协议
    }
    return fmt.Sprintf("%s://%s%s", scheme, c.Request.Host, p)
}
// → "https://api.example.com/static/videos/1/20260517/xxx.mp4"
```

这个函数处理三种部署场景：
- 本地开发：`http://localhost:8080/static/...`
- 直接 HTTPS：`https://api.example.com/static/...`
- 反向代理后面（Nginx 做 HTTPS，后端是 HTTP）：读取 `X-Forwarded-Proto: https` 头

---

## 第六步：读 chunk_handler.go — 分片上传

**路径**: `internal/video/chunk_handler.go`

### 为什么需要分片上传？

大文件一次上传容易失败：
- 200MB 的视频，上传到 80% 时网络断了 → 从头开始
- 移动网络不稳定 → 用户体验极差

分片上传把 200MB 切成 40 个 5MB 的小块：
- 每个小块独立上传，失败只重传那一块
- 支持断点续传：网络恢复后，查询哪些块已上传，继续传剩下的
- 可以并行上传多块（虽然当前实现是串行的）

### 数据结构

```go
const ChunkSize = 5 << 20 // 5 MB

type ChunkUploadSession struct {
    UploadID     string   `json:"upload_id"`     // 唯一会话 ID
    AccountID    uint     `json:"account_id"`    // 谁在上传
    Filename     string   `json:"filename"`      // 原始文件名
    FileSize     int64    `json:"file_size"`     // 文件总大小
    ChunkSize    int64    `json:"chunk_size"`    // 每片大小（默认 5MB）
    TotalChunks  int      `json:"total_chunks"`  // 总片数
    FileHash     string   `json:"file_hash"`     // 文件 hash（用于断点续传匹配旧会话）
    UploadedBits []bool   `json:"uploaded_bits"` // [true, false, true, ...] 每片是否已上传
}
```

### InitChunkUpload — 初始化上传

```go
func (h *ChunkUploadHandler) InitChunkUpload(c *gin.Context) {
    var req InitChunkUploadRequest
    c.ShouldBindJSON(&req)

    accountID, _ := jwt.GetAccountID(c)

    // 1. 大小上限检查
    if req.FileSize > 200<<20 {
        c.JSON(400, gin.H{"error": "file size exceeds 200MB limit"})
        return
    }

    // 2. ★ 断点续传：通过 fileHash 检查是否已有进行中的会话
    hashKey := h.hashKey(accountID, req.FileHash)  // "v1:chunk_upload_hash:1:abc123"
    existingID, err := h.cache.GetBytes(ctx, hashKey)
    if err == nil && len(existingID) > 0 {
        // 找到了旧会话 → 返回已有进度（断点续传）
        session, _ := h.getSession(c, string(existingID))
        if session != nil {
            // 刷新 TTL
            h.cache.SetBytes(ctx, hashKey, existingID, sessionTTL)
            h.saveSession(c, session)
            c.JSON(200, gin.H{
                "upload_id":       session.UploadID,
                "uploaded_chunks": session.UploadedChunks(),  // 返回已上传的分片索引
            })
            return
        }
    }

    // 3. 创建新会话
    id, _ := randHex(16)
    uploadID := id + fmt.Sprintf("%d", time.Now().UnixNano())
    // ← 16字节随机 + 纳秒时间戳，保证唯一

    session := &ChunkUploadSession{
        UploadID:     uploadID,
        AccountID:    accountID,
        Filename:     req.Filename,
        FileSize:     req.FileSize,
        ChunkSize:    req.ChunkSize,
        TotalChunks:  req.TotalChunks,
        FileHash:     req.FileHash,
        UploadedBits: make([]bool, req.TotalChunks),  // 初始全是 false
    }

    // 4. 存入 Redis（24 小时过期）
    h.saveSession(c, session)
    h.cache.SetBytes(ctx, hashKey, []byte(uploadID), sessionTTL)

    c.JSON(200, gin.H{"upload_id": uploadID, "uploaded_chunks": []int{}})
}
```

### UploadChunk — 上传单个分片

```go
func (h *ChunkUploadHandler) UploadChunk(c *gin.Context) {
    // 1. 获取会话
    session, _ := h.getSession(c, req.UploadID)  // 从 Redis 读

    // 2. 权限校验
    if session.AccountID != accountID {
        c.JSON(403, gin.H{"error": "forbidden"})
        return
    }

    // 3. 分片索引校验
    if req.ChunkIndex < 0 || req.ChunkIndex >= session.TotalChunks {
        c.JSON(400, gin.H{"error": "invalid chunk_index"})
        return
    }

    // 4. ★ 幂等：已上传的分片直接返回成功
    if session.UploadedBits[req.ChunkIndex] {
        c.JSON(200, gin.H{"chunk_index": req.ChunkIndex})
        return
    }

    // 5. 接收分片文件
    f, _ := c.FormFile("file")

    // 6. ★ 完整性校验：计算分片的 MD5 并比对
    chunkFile, _ := f.Open()
    hash := md5.New()
    io.Copy(hash, chunkFile)
    actualHash := fmt.Sprintf("%x", hash.Sum(nil))
    if actualHash != req.ChunkHash {
        c.JSON(400, gin.H{"error": "chunk hash mismatch"})
        return  // 数据在传输过程中损坏了
    }

    // 7. 保存分片到临时目录
    tmpDir := filepath.Join(".run", "uploads", "tmp", req.UploadID)
    os.MkdirAll(tmpDir, 0o755)
    chunkPath := filepath.Join(tmpDir, fmt.Sprintf("%d", req.ChunkIndex))
    // → ".run/uploads/tmp/{uploadID}/0", ".../{uploadID}/1", ...

    chunkFile.Seek(0, io.SeekStart)  // 重置读取位置（刚才 MD5 时读完了）
    dst, _ := os.Create(chunkPath)
    io.Copy(dst, chunkFile)

    // 8. 更新会话状态
    session.UploadedBits[req.ChunkIndex] = true
    h.saveSession(c, session)

    c.JSON(200, gin.H{"chunk_index": req.ChunkIndex})
}
```

### CompleteChunkUpload — 合并分片

```go
func (h *ChunkUploadHandler) CompleteChunkUpload(c *gin.Context) {
    session, _ := h.getSession(c, req.UploadID)

    // 1. 检查所有分片是否已上传
    if !session.IsComplete() {
        c.JSON(400, gin.H{"error": "not all chunks uploaded"})
        return
    }

    // 2. 创建最终文件
    finalPath := filepath.Join(absDir, filename+".mp4")
    finalFile, _ := os.Create(finalPath)

    // 3. ★ 按顺序拼接所有分片
    tmpDir := filepath.Join(".run", "uploads", "tmp", req.UploadID)
    for i := 0; i < session.TotalChunks; i++ {
        chunkPath := filepath.Join(tmpDir, fmt.Sprintf("%d", i))
        cf, _ := os.Open(chunkPath)
        io.Copy(finalFile, cf)
        cf.Close()
    }
    finalFile.Close()

    // 4. 清理：删除临时分片 + Redis 会话
    os.RemoveAll(tmpDir)
    h.cache.Del(ctx, h.sessionKey(req.UploadID))
    h.cache.Del(ctx, h.hashKey(accountID, session.FileHash))

    // 5. 返回最终视频 URL
    c.JSON(200, gin.H{"url": playURL, "play_url": playURL})
}
```

### ChunkStatus — 查询上传进度

```go
func (h *ChunkUploadHandler) ChunkStatus(c *gin.Context) {
    session, _ := h.getSession(c, req.UploadID)
    c.JSON(200, gin.H{
        "upload_id":       session.UploadID,
        "uploaded_chunks": session.UploadedChunks(),  // [0, 1, 2, 5] 表示 0,1,2,5 号分片已上传
        "total_chunks":    session.TotalChunks,        // 40
    })
}
```

前端可以调用这个接口显示进度条：`已上传: 15/40 (37.5%)`。

---

## 第七步：读 popularity_cache.go — 热度缓存更新

**路径**: `internal/video/popularity_cache.go`

```go
func UpdatePopularityCache(ctx context.Context, cache *rediscache.Client, id uint, change int64) {
    if cache == nil || id == 0 || change == 0 {
        return  // 缓存不可用、ID 无效、变更量为 0 → 跳过
    }

    // 1. ★ 失效详情缓存（热度变了，缓存里的旧热度值已过时）
    _ = cache.Del(context.Background(), cache.Key("video:detail:id=%d", id))

    // 2. ★ 更新当前分钟的热度窗口 ZSET
    now := time.Now().UTC().Truncate(time.Minute)
    //   "2026-05-17 14:35:00"
    windowKey := cache.Key("hot:video:1m:%s", now.Format("200601021504"))
    //           "v1:hot:video:1m:202605171435"

    member := strconv.FormatUint(uint64(id), 10)  // "123"

    opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
    defer cancel()

    _ = cache.ZincrBy(opCtx, windowKey, member, float64(change))
    // ZINCRBY v1:hot:video:1m:202605171435 1 "123" → 视频 123 在当前分钟的热度 +1

    _ = cache.Expire(opCtx, windowKey, 2*time.Hour)
    // 2 小时后这个窗口自动过期，不再参与热度榜合并
}
```

**为什么热度窗口 2 小时过期，但热度榜只合并 60 个窗口？**

热度榜合并最近 60 个分钟窗口 = 1 小时。窗口保留 2 小时是为了安全裕量 —— 不会刚好 60 分钟就没数据了。

---

## Part 4 自测题

1. Publish 函数的事务中创建了哪些记录？如果创建标签时失败了，视频记录和 Outbox 记录会怎样？
2. Outbox 模式和直接发 MQ 有什么区别？为什么选择 Outbox 模式？
3. `UpdateColumn` 和 `Update` 的区别是什么？为什么变更计数时用 `UpdateColumn`？
4. `GREATEST(x, 0)` 在什么情况下起作用？
5. UploadVideo 中做了哪些安全校验？各自防止什么攻击？
6. 上传文件和发布视频为什么要分成两步？
7. 分片上传的断点续传是怎么实现的？`fileHash` 的作用是什么？
8. `ChunkHash` 校验是干什么的？如果上传过程中数据损坏但在 TCP 层面没检测到，会发生什么？
9. `buildAbsoluteURL` 为什么读 `X-Forwarded-Proto` 头？
10. 热度缓存更新中为什么先删除详情缓存再更新 ZSET？
