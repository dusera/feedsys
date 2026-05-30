# Part 5: like 和 comment 模块 — 异步写入、幂等性、热度联动

> 覆盖阶段 7。读完你应该能理解：点赞的双通道（MQ + 直接写库）架构逐行逻辑、幂等性在数据库唯一索引和代码层面的双重实现、评论的 @ 提及正则提取和通知写入、热度值与缓存的联动更新。

---

## 为什么 like/comment 一起学

这两个模块有高度相似的结构：
- 都是"用户对视频的操作"
- 都有**双通道架构**：MQ（异步优先）+ 直接写库（同步兜底）
- 都触发**两条 MQ 消息**：操作 MQ（写入记录）+ 热度 MQ（更新排名）
- 都需要**幂等保护**

看完 like 的结构，comment 就是同样的模板换了表名和字段名。但 comment 多了 @ 提及和删除权限校验。

---

## 第一步：读 like_entity.go — 最简单的实体

**路径**: `internal/video/like_entity.go`

```go
type Like struct {
    ID        uint      `gorm:"primaryKey" json:"id"`
    VideoID   uint      `gorm:"uniqueIndex:idx_like_video_account;not null" json:"video_id"`
    AccountID uint      `gorm:"uniqueIndex:idx_like_video_account;not null" json:"account_id"`
    CreatedAt time.Time `json:"created_at"`
}

type LikeRequest struct {
    VideoID uint `json:"video_id"`
}
```

**核心设计**：`uniqueIndex:idx_like_video_account` — 组合 `(video_id, account_id)` 的联合唯一索引。

翻译成 DDL：
```sql
CREATE TABLE likes (
    id         BIGINT UNSIGNED PRIMARY KEY AUTO_INCREMENT,
    video_id   BIGINT UNSIGNED NOT NULL,
    account_id BIGINT UNSIGNED NOT NULL,
    created_at DATETIME,
    UNIQUE INDEX idx_like_video_account (video_id, account_id)
);
```

这个索引是**幂等性的数据库层面保证**——同一个人对同一个视频只能有一条记录。任何尝试插入重复记录的 SQL 都会报 `Error 1062: Duplicate entry`。

**为什么 LikeRequest 只有一个字段？**

```go
type LikeRequest struct {
    VideoID uint `json:"video_id"`  // ← 前端传
}
// AccountID 不在请求体里，而是从 JWT Token 提取 ← 安全设计
```

用户不能通过修改请求体来替别人点赞。`AccountID` 由 JWT 中间件注入，无法伪造。

---

## 第二步：逐方法详解 like_repo.go

**路径**: `internal/video/like_repo.go`

```go
type LikeRepository struct {
    db *gorm.DB
}
```

### Like — 直接插入

```go
func (r *LikeRepository) Like(ctx context.Context, like *Like) error {
    return r.db.WithContext(ctx).Create(like).Error
}
// SQL: INSERT INTO likes (video_id, account_id, created_at) VALUES (123, 42, NOW());
// 如果 (123, 42) 已存在 → Error 1062
```

### Unlike — 条件删除

```go
func (r *LikeRepository) Unlike(ctx context.Context, like *Like) error {
    return r.db.WithContext(ctx).
        Where("video_id = ? AND account_id = ?", like.VideoID, like.AccountID).
        Delete(&Like{}).Error
}
// SQL: DELETE FROM likes WHERE video_id = 123 AND account_id = 42;
// 如果记录不存在 → RowsAffected = 0（不是错误）
```

### ★ isDupKey — 判断是否唯一索引冲突

```go
func isDupKey(err error) bool {
    var me *mysql.MySQLError
    return errors.As(err, &me) && me.Number == 1062
}
```

`errors.As` 是 Go 1.13+ 的错误解包函数——从错误链中提取出 `*mysql.MySQLError` 类型的值，然后检查错误码是否是 `1062`。

**为什么需要这个函数？** 1062 在正常业务流程中不是"错误"——它是幂等性的信号。需要把"重复插入"和"真正的数据库故障"区分开。

### ★★★ LikeIgnoreDuplicate — 最精妙的方法

```go
func (r *LikeRepository) LikeIgnoreDuplicate(ctx context.Context, like *Like) (created bool, err error) {
    // 参数校验
    if like == nil || like.VideoID == 0 || like.AccountID == 0 {
        return false, nil
    }

    // ★ 尝试插入
    err = r.db.WithContext(ctx).Create(like).Error
    if err == nil {
        return true, nil  // 插入成功 → 是一个新的点赞
    }

    // ★ 判断是否是唯一索引冲突
    var mysqlErr *mysql.MySQLError
    if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
        return false, nil  // 已存在 → created=false, err=nil（不是错误！）
    }

    // 真正的数据库错误（如连接断开）
    return false, err
}
```

**返回值语义**：

| 情况 | `created` | `err` | 含义 |
|------|:---:|:---:|------|
| 插入成功 | true | nil | 新点赞，需要更新视频的 likes_count +1 |
| 唯一索引冲突（1062） | false | nil | 已存在，不需要更新计数 |
| 数据库连接断开 | false | error | 重试 |

**Worker 中的使用方式**：

```go
// likeworker.go:103
created, err := w.likes.LikeIgnoreDuplicate(ctx, &Like{...})
if err != nil {
    return err  // 数据库错误 → 重试
}
if !created {
    return nil  // 已存在（重复消费）→ 不更新计数，直接返回成功
}
// created == true → 新点赞 → 更新计数
w.videos.ChangeLikesCount(ctx, videoID, 1)
```

### DeleteByVideoAndAccount — 安全的删除方法

```go
func (r *LikeRepository) DeleteByVideoAndAccount(ctx context.Context, videoID, accountID uint) (deleted bool, err error) {
    if videoID == 0 || accountID == 0 {
        return false, nil
    }

    res := r.db.WithContext(ctx).
        Where("video_id = ? AND account_id = ?", videoID, accountID).
        Delete(&Like{})

    return res.RowsAffected > 0, res.Error
}
```

**为什么不是 `r.db.Delete(&Like{ID: id})`？**

Worker 收到的 MQ 消息里没有 like 记录的 ID，只有 `VideoID` 和 `AccountID`。所以用组合条件删除。

**返回值 `deleted` 的妙用**：如果 `RowsAffected = 0`，说明记录已被之前的重复消费删除过，Worker 不应该再去减点赞数。否则会重复减，把计数变成负数。

### IsLiked — 判断是否已点赞

```go
func (r *LikeRepository) IsLiked(ctx context.Context, videoID, accountID uint) (bool, error) {
    var count int64
    err := r.db.WithContext(ctx).Model(&Like{}).
        Where("video_id = ? AND account_id = ?", videoID, accountID).
        Count(&count).Error
    return count > 0, err
}
// SQL: SELECT COUNT(*) FROM likes WHERE video_id = 123 AND account_id = 42;
```

为什么不 `Find` 而用 `Count`？——只需要知道"有没有"，不需要整条记录的数据。`Count` 只返回一个数字，开销更小。

### ★★★ BatchGetLiked — Feed 流的性能关键

```go
func (r *LikeRepository) BatchGetLiked(ctx context.Context, videoIDs []uint, accountID uint) (map[uint]bool, error) {
    likeMap := make(map[uint]bool)

    // 快速返回路径
    if len(videoIDs) == 0 { return likeMap, nil }
    if accountID == 0 { return likeMap, nil }  // 游客 → 全部 false

    var likes []Like
    err := r.db.WithContext(ctx).Model(&Like{}).
        Where("video_id IN ? AND account_id = ?", videoIDs, accountID).
        Find(&likes).Error
    if err != nil {
        return nil, err
    }

    // 构造 O(1) 查找的 map
    for _, like := range likes {
        likeMap[like.VideoID] = true
    }
    return likeMap, nil
}
```

翻译成 SQL（假设一页 20 个视频）：
```sql
SELECT * FROM likes
WHERE video_id IN (123, 456, 789, 1001, 1002, 1003, 1004, 1005, 1006, 1007,
                   1008, 1009, 1010, 1011, 1012, 1013, 1014, 1015, 1016, 1017)
AND account_id = 42;
```

**性能对比**：

```go
// ❌ 逐个查 — 20 次数据库查询 + 20 次网络往返
for _, v := range videos {
    db.Where("video_id = ? AND account_id = ?", v.ID, viewerID).Count(&c)
}

// ✅ 批量查 — 1 次数据库查询 + 1 次网络往返
db.Where("video_id IN ? AND account_id = ?", allIDs, viewerID).Find(&likes)
```

20 倍的网络往返差异在 Feed 流每秒数万请求的情况下是致命的。

### ListLikedVideos — 我点赞过的视频列表

```go
func (r *LikeRepository) ListLikedVideos(ctx context.Context, accountID uint) ([]Video, error) {
    var videos []Video
    if accountID == 0 { return videos, nil }

    err := r.db.WithContext(ctx).
        Model(&Video{}).
        Joins("JOIN likes ON likes.video_id = videos.id").
        Where("likes.account_id = ?", accountID).
        Order("likes.created_at desc").
        Limit(200).
        Find(&videos).Error
    return videos, err
}
```

SQL：
```sql
SELECT videos.* FROM videos
JOIN likes ON likes.video_id = videos.id
WHERE likes.account_id = 42
ORDER BY likes.created_at DESC
LIMIT 200;
```

`Order("likes.created_at desc")` — 按点赞时间排序，而不是视频发布时间。用户想看"我最新点赞的视频"，不是"最新发布的视频中我点过赞的"。

`Limit(200)` — 防御性限制，防止用户点赞了数千个视频时一次性拉全量。

---

## 第三步：★ 逐行精读 like_service.go — 双通道架构

**路径**: `internal/video/like_service.go`

### 结构体和依赖注入

```go
type LikeService struct {
    repo         *LikeRepository          // 点赞表操作
    VideoRepo    *VideoRepository         // 视频表操作（查是否存在、更新计数）
    cache        *rediscache.Client       // Redis（热度缓存 fallback）
    likeMQ       *rabbitmq.LikeMQ         // MQ 通道1：异步写库
    popularityMQ *rabbitmq.PopularityMQ   // MQ 通道2：异步更新热度
}
```

这个 Service 依赖 **5 个组件** — 是项目中最复杂的 Service。

### ★★★ Like — 完整实现逐行解析

```go
func (s *LikeService) Like(ctx context.Context, like *Like) error {
```

#### 第一段：参数校验（第 32-37 行）

```go
    if like == nil {
        return errors.New("like is nil")
    }
    if like.VideoID == 0 || like.AccountID == 0 {
        return errors.New("video_id and account_id are required")
    }
```

#### 第二段：视频存在性校验（第 39-46 行）

```go
    if s.VideoRepo != nil {
        ok, err := s.VideoRepo.IsExist(ctx, like.VideoID)
        if err != nil { return err }
        if !ok { return errors.New("video not found") }
    }
```

#### 第三段：防重复点赞（第 48-55 行）

```go
    isLiked, err := s.repo.IsLiked(ctx, like.VideoID, like.AccountID)
    if err != nil { return err }
    if isLiked {
        return errors.New("user has liked this video")
    }
```

这三段校验的顺序有意义：先校验最基本的数据完整性，再校验外部实体的存在，最后校验业务规则。如果视频不存在，就没必要再查"是否已点赞"了。

#### ★ 第四段：双通道发送（第 57-78 行）

```go
    like.CreatedAt = time.Now()

    mysqlEnqueued := false   // 写库消息投递成功？
    redisEnqueued := false   // 热度更新消息投递成功？

    // 通道 1: 异步写库
    if s.likeMQ != nil {
        if err := s.likeMQ.Like(ctx, like.AccountID, like.VideoID); err == nil {
            mysqlEnqueued = true
        }
        // ★ 注意：MQ 发送失败时 err != nil，mysqlEnqueued 保持 false
        //   → 后面会走 Fallback A
    }

    // 通道 2: 异步热度更新
    if s.popularityMQ != nil {
        if err := s.popularityMQ.Update(ctx, like.VideoID, 1); err == nil {
            redisEnqueued = true
        }
        //   → 失败时 redisEnqueued 保持 false → 后面走 Fallback B
    }
```

#### 第五段：双通道都成功 → 直接返回（第 80-83 行）

```go
    if mysqlEnqueued && redisEnqueued {
        return nil  // ★ 完美路径：用户只需等待两条 MQ 消息发送完成（~5-10ms）
    }
```

#### ★ 第六段 Fallback A：写库 MQ 失败时的同步事务（第 86-102 行）

```go
    if !mysqlEnqueued {
        err := s.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
            // ★ 二次确认视频存在（可能在 MQ 发送期间被删除了）
            if err := tx.Select("id").First(&Video{}, like.VideoID).Error; err != nil {
                if errors.Is(err, gorm.ErrRecordNotFound) {
                    return errors.New("video not found")
                }
                return err
            }

            // 写入点赞记录
            if err := tx.Create(like).Error; err != nil {
                if isDupKey(err) {
                    return errors.New("user has liked this video")  // 幂等
                }
                return err
            }

            // 原子更新点赞数
            if err := tx.Model(&Video{}).Where("id = ?", like.VideoID).
                UpdateColumn("likes_count", gorm.Expr("likes_count + 1")).Error; err != nil {
                return err
            }
            // SQL: UPDATE videos SET likes_count = likes_count + 1 WHERE id = 123;

            // 原子更新热度
            return tx.Model(&Video{}).Where("id = ?", like.VideoID).
                UpdateColumn("popularity", gorm.Expr("popularity + 1")).Error
            // SQL: UPDATE videos SET popularity = popularity + 1 WHERE id = 123;
        })
        if err != nil {
            return err
        }
    }
```

**这个回退事务有三个关键操作，在 GORM 的 Transaction 闭包中原子执行**：
1. `First` 二次确认视频存在（防止在 MQ 发送期间被删除）
2. `Create` 写入点赞记录（带 1062 幂等判断）
3. `UpdateColumn` 原子更新计数

任何一步失败 → 整个事务回滚 → 返回错误给用户。

#### 第七段 Fallback B：热度 MQ 失败时的直接 Redis 写入（第 106-108 行）

```go
    if !redisEnqueued {
        UpdatePopularityCache(ctx, s.cache, like.VideoID, 1)
    }

    return nil
}
```

### 四种场景的行为矩阵

| 场景 | mysqlEnqueued | redisEnqueued | 结果 | 响应时间 |
|------|:---:|:---:|------|------|
| MQ 正常 | true | true | 纯异步，Worker 处理后续 | ~5ms |
| 写库 MQ 故障 | false | true | 同步写 MySQL + 异步更新 Redis | ~50ms |
| 热度 MQ 故障 | true | false | 异步写 MySQL + 同步更新 Redis | ~10ms |
| MQ 全挂 | false | false | 全同步，功能正常 | ~50ms |

**关键特性**：无论 MQ 状态如何，用户的操作一定成功（或返回明确错误），不存在"MQ 不可用导致功能不可用"的情况。

### ★★★ Unlike — 取消赞的完整对称实现

```go
func (s *LikeService) Unlike(ctx context.Context, like *Like) error {
    // 1. 参数校验
    if like == nil {
        return errors.New("like is nil")
    }
    if like.VideoID == 0 || like.AccountID == 0 {
        return errors.New("video_id and account_id are required")
    }

    // 2. 视频存在性校验
    if s.VideoRepo != nil {
        ok, err := s.VideoRepo.IsExist(ctx, like.VideoID)
        if err != nil { return err }
        if !ok { return errors.New("video not found") }
    }

    // 3. ★ 必须点过赞才能取消
    isLiked, err := s.repo.IsLiked(ctx, like.VideoID, like.AccountID)
    if err != nil { return err }
    if !isLiked {
        return errors.New("user has not liked this video")
    }

    // 4. 双通道发送
    mysqlEnqueued := false
    redisEnqueued := false

    if s.likeMQ != nil {
        if err := s.likeMQ.Unlike(ctx, like.AccountID, like.VideoID); err == nil {
            mysqlEnqueued = true
        }
    }
    if s.popularityMQ != nil {
        if err := s.popularityMQ.Update(ctx, like.VideoID, -1); err == nil {
            redisEnqueued = true  // ★ 注意：传的是 -1
        }
    }

    if mysqlEnqueued && redisEnqueued {
        return nil
    }

    // 5. Fallback A: MQ 失败 → 同步删除 + 减计数（事务）
    if !mysqlEnqueued {
        err := s.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
            // 删除点赞记录
            del := tx.Where("video_id = ? AND account_id = ?",
                like.VideoID, like.AccountID).Delete(&Like{})
            if del.Error != nil {
                return del.Error
            }
            if del.RowsAffected == 0 {
                return errors.New("user has not liked this video")
            }

            // ★ 减点赞数，用 GREATEST 防负数
            if err := tx.Model(&Video{}).Where("id = ?", like.VideoID).
                UpdateColumn("likes_count",
                    gorm.Expr("GREATEST(likes_count - 1, 0)")).Error; err != nil {
                return err
            }

            // ★ 减热度，用 GREATEST 防负数
            return tx.Model(&Video{}).Where("id = ?", like.VideoID).
                UpdateColumn("popularity",
                    gorm.Expr("GREATEST(popularity - 1, 0)")).Error
        })
        if err != nil {
            return err
        }
    }

    // 6. Fallback B: 热度 MQ 失败 → 直接更新 Redis
    if !redisEnqueued {
        UpdatePopularityCache(ctx, s.cache, like.VideoID, -1)
    }

    return nil
}
```

**`GREATEST(x - 1, 0)` 的必要性**：两个取消赞请求并发执行且 `likes_count = 1` 时：
- 线程 A 执行 `likes_count - 1 = 0`（正确）
- 线程 B 执行 `likes_count - 1 = -1`（❌ 负数）
- 但两个 DELETE 只会有一个成功（RowsAffected=1），另一个 RowsAffected=0 并返回 `"user has not liked this video"` 错误，不会进 Fallback 事务。

所以 `GREATEST` 更多是兜底保护，正常流程不应该触发。

### IsLiked — 查询方法（纯同步）

```go
func (s *LikeService) IsLiked(ctx context.Context, videoID, accountID uint) (bool, error) {
    return s.repo.IsLiked(ctx, videoID, accountID)
}
```

查询操作不需要 MQ——直接查数据库即可。同步查询的响应时间通常 < 10ms。

---

## 第四步：逐方法详解 comment_repo.go

**路径**: `internal/video/comment_repo.go`

```go
type CommentRepository struct {
    db *gorm.DB
}
```

### CreateComment

```go
func (r *CommentRepository) CreateComment(ctx context.Context, comment *Comment) error {
    return r.db.WithContext(ctx).Create(comment).Error
}
// SQL: INSERT INTO comments (username, video_id, author_id, content, created_at)
//      VALUES ('zhangsan', 123, 42, '好视频！', NOW());
```

**没有幂等保护** — comment 表没有联合唯一索引（同一个视频下可以发多条评论）。如果 MQ 消息被重复消费，会创建两条相同的评论。这是当前实现的一个不完善之处。改进方案：给 MQ 消息加 EventID，在 comment 表加 `event_id` 唯一索引。

### DeleteComment

```go
func (r *CommentRepository) DeleteComment(ctx context.Context, comment *Comment) error {
    return r.db.WithContext(ctx).Delete(comment).Error
}
// SQL: DELETE FROM comments WHERE id = 123;
```

### GetAllComments — 按视频查所有评论

```go
func (r *CommentRepository) GetAllComments(ctx context.Context, videoID uint) ([]Comment, error) {
    var comments []Comment
    err := r.db.WithContext(ctx).
        Where("video_id = ?", videoID).
        Order("created_at asc").   // 最早的在前（时间正序）
        Limit(200).
        Find(&comments).Error
    return comments, err
}
```

`Order("created_at asc")` — 评论按时间正序（最早的在上面），和抖音/YouTube 一样。

### IsExist / GetByID

```go
func (r *CommentRepository) IsExist(ctx context.Context, id uint) (bool, error) {
    var comment Comment
    if err := r.db.WithContext(ctx).First(&comment, id).Error; err != nil {
        if err == gorm.ErrRecordNotFound { return false, nil }
        return false, err
    }
    return true, nil
}

func (r *CommentRepository) GetByID(ctx context.Context, id uint) (*Comment, error) {
    var comment Comment
    if err := r.db.WithContext(ctx).First(&comment, id).Error; err != nil {
        if err == gorm.ErrRecordNotFound { return nil, nil }  // 不存在 → nil
        return nil, err
    }
    return &comment, nil
}
```

`GetByID` 和 `IsExist` 的区别：
- `IsExist` 返回 bool — 只需知道"有没有"
- `GetByID` 返回完整的 Comment 对象 — 需要数据（如删除时校验 AuthorID）

---

## 第五步：★ 逐行详解 comment_service.go

**路径**: `internal/video/comment_service.go`

### 结构体

```go
type CommentService struct {
    repo            *CommentRepository       // 评论表操作
    VideoRepository *VideoRepository         // 视频表操作
    cache           *rediscache.Client       // Redis
    commentMQ       *rabbitmq.CommentMQ      // MQ 通道1：异步写评论
    popularityMQ    *rabbitmq.PopularityMQ   // MQ 通道2：异步更新热度
}
```

和 LikeService 的结构一模一样，只是把 `likeMQ` 换成了 `commentMQ`。

### ★ Publish — 双通道 + @ 提及

```go
func (s *CommentService) Publish(ctx context.Context, comment *Comment) error {
    // ===== 校验 =====
    if comment == nil {
        return errors.New("comment is nil")
    }
    comment.Username = strings.TrimSpace(comment.Username)
    comment.Content = strings.TrimSpace(comment.Content)
    if comment.VideoID == 0 || comment.AuthorID == 0 {
        return errors.New("video_id and author_id are required")
    }
    if comment.Content == "" {
        return errors.New("content is required")
    }

    // ===== 验证视频存在 =====
    exists, err := s.VideoRepository.IsExist(ctx, comment.VideoID)
    if err != nil { return err }
    if !exists { return errors.New("video not found") }

    // ===== 双通道发送（和 LikeService 完全一样的模式）=====
    mysqlEnqueued := false
    redisEnqueued := false

    if s.commentMQ != nil {
        if err := s.commentMQ.Publish(ctx, comment.Username, comment.VideoID,
            comment.AuthorID, comment.Content); err == nil {
            mysqlEnqueued = true
        }
    }
    if s.popularityMQ != nil {
        if err := s.popularityMQ.Update(ctx, comment.VideoID, 1); err == nil {
            redisEnqueued = true
        }
    }

    if mysqlEnqueued && redisEnqueued {
        // ★ 双通道成功 → @提及通知（不影响主流程）
        s.notifyMentions(ctx, comment)
        return nil
    }

    // ===== Fallback A: 同步写 MySQL =====
    if !mysqlEnqueued {
        err := s.repo.db.WithContext(ctx).Transaction(func(tx *gorm.DB) error {
            // 二次确认视频存在
            if err := tx.Select("id").First(&Video{}, comment.VideoID).Error; err != nil {
                if errors.Is(err, gorm.ErrRecordNotFound) {
                    return errors.New("video not found")
                }
                return err
            }
            // 写入评论
            if err := tx.Create(comment).Error; err != nil {
                return err
            }
            // 更新热度
            return tx.Model(&Video{}).Where("id = ?", comment.VideoID).
                UpdateColumn("popularity", gorm.Expr("popularity + 1")).Error
        })
        if err != nil { return err }
    }

    // ===== Fallback B: 同步写 Redis =====
    if !redisEnqueued {
        UpdatePopularityCache(ctx, s.cache, comment.VideoID, 1)
    }

    // ===== @ 提及通知 =====
    s.notifyMentions(ctx, comment)
    return nil
}
```

### ★ notifyMentions — @ 用户通知正则提取

```go
var mentionRegex = regexp.MustCompile(`@(\w+)`)

func (s *CommentService) notifyMentions(ctx context.Context, comment *Comment) {
    // 第 1 步: 正则提取所有 @用户名
    matches := mentionRegex.FindAllStringSubmatch(comment.Content, -1)
    // 输入: "这个视频太棒了 @张三 @李四 你们看看 @张三"
    // 输出: [["@张三", "张三"], ["@李四", "李四"], ["@张三", "张三"]]
    //       ↑ 第一个元素是完整匹配，第二个是捕获组

    if len(matches) == 0 { return }

    // 第 2 步: 去重 + 排除评论作者自己
    seen := make(map[string]bool)
    for _, m := range matches {
        username := m[1]  // 捕获组 = "@" 后面的用户名
        if seen[username] || username == comment.Username {
            continue  // 已处理过 或 不能 @自己
        }
        seen[username] = true

        // 第 3 步: 查用户名 → 用户 ID
        var accID uint
        err := s.repo.db.WithContext(ctx).
            Table("accounts").
            Where("username = ?", username).
            Select("id").
            Scan(&accID).Error
        if err != nil || accID == 0 {
            continue  // 用户不存在 → 跳过（静默失败）
        }

        // 第 4 步: 直接写入 notifications 表（不走 MQ）
        notif := struct {
            RecipientID uint
            SenderID    uint
            Type        string
            TargetID    uint
            Content     string
        }{
            RecipientID: accID,
            SenderID:    comment.AuthorID,
            Type:        "mention",
            TargetID:    comment.VideoID,
            Content:     comment.Username + " 在评论中提到了你",
        }
        s.repo.db.WithContext(ctx).Table("notifications").Create(&notif)
    }
}
```

**为什么 @ 通知不走 MQ？**
1. @ 提及是附加功能，不是核心业务路径
2. 丢失一两条 @ 通知比通知延迟更可接受
3. 直接写入简单快速

缺点是如果通知量极大（明星发评论 @了几百个粉丝），会同步写入几百条通知记录。改进：走 Outbox 模式异步处理。

### Delete — 权限校验

```go
func (s *CommentService) Delete(ctx context.Context, commentID uint, accountID uint) error {
    // 1. 查出评论
    comment, err := s.repo.GetByID(ctx, commentID)
    if err != nil { return err }
    if comment == nil { return errors.New("comment not found") }

    // 2. ★ 权限校验：只能删自己的评论
    if comment.AuthorID != accountID {
        return apierror.ErrUnauthorized
    }

    // 3. 优先走 MQ
    if s.commentMQ != nil {
        if err := s.commentMQ.Delete(ctx, commentID); err == nil {
            return nil
        }
    }

    // 4. MQ 失败 → Fallback 直接删
    return s.repo.DeleteComment(ctx, comment)
}
```

**为什么权限校验在 Service 而不是 Handler？** 权限规则是业务逻辑的一部分。未来如果要支持"管理员可以删任何人的评论"，改 Service 即可，不需要动 Handler。

---

## 第六步：读 comment_entity.go — 冗余设计

**路径**: `internal/video/comment_entity.go`

```go
type Comment struct {
    ID        uint      `gorm:"primaryKey" json:"id"`
    Username  string    `gorm:"index" json:"username"`       // ★ 冗余存储用户名
    VideoID   uint      `gorm:"index" json:"video_id"`
    AuthorID  uint      `gorm:"index" json:"author_id"`
    Content   string    `gorm:"type:text" json:"content"`    // text 类型支持 65535 字符
    CreatedAt time.Time `gorm:"autoCreateTime" json:"created_at"`
}
```

**为什么冗余 Username？** 如果只有 AuthorID，每次显示评论列表都 JOIN：
```sql
-- 有冗余: 只查 comments 表
SELECT * FROM comments WHERE video_id = 123 ORDER BY created_at ASC;

-- 无冗余: JOIN accounts 表
SELECT c.*, a.username FROM comments c
JOIN accounts a ON a.id = c.author_id
WHERE c.video_id = 123 ORDER BY c.created_at ASC;
```

热门视频几千条评论，每次都 JOIN 开销大。冗余 = 空间换时间。代价：用户改名后历史评论还显示旧名（和抖音一样）。

**Comment 表没有唯一索引** — 同一个人可以在同一个视频下发多条评论（和 Like 不同）。

---

## 第七步：读 popularity_cache.go — 热度写入 Redis

**路径**: `internal/video/popularity_cache.go`

```go
func UpdatePopularityCache(ctx context.Context, cache *rediscache.Client, id uint, change int64) {
    if cache == nil || id == 0 || change == 0 {
        return  // 条件不满足 → 静默跳过
    }

    // 1. 失效详情缓存
    _ = cache.Del(context.Background(), cache.Key("video:detail:id=%d", id))
    // DEL v1:video:detail:id=123
    // ★ 详情里存了旧的热度值 → 删除后下次查询重新从 MySQL 加载

    // 2. 更新时间窗 ZSET
    now := time.Now().UTC().Truncate(time.Minute)  // 2026-05-17 14:35:00
    windowKey := cache.Key("hot:video:1m:%s", now.Format("200601021504"))
    // → "v1:hot:video:1m:202605171435"
    member := strconv.FormatUint(uint64(id), 10)  // "123"

    opCtx, cancel := context.WithTimeout(ctx, 50*time.Millisecond)
    defer cancel()

    _ = cache.ZincrBy(opCtx, windowKey, member, float64(change))
    // ZINCRBY v1:hot:video:1m:202605171435 1 "123"  (change=1)
    // ZINCRBY v1:hot:video:1m:202605171435 -1 "123" (change=-1)

    _ = cache.Expire(opCtx, windowKey, 2*time.Hour)
    // EXPIRE v1:hot:video:1m:202605171435 7200
}
```

**三个步骤的语义**：

| 步骤 | 做什么 | 为什么 |
|------|--------|------|
| `Del` 详情缓存 | 删除 `v1:video:detail:id=123` | 查详情时缓存命中了旧热度值，必须让下次加载最新数据 |
| `ZincrBy` 窗口 | `v1:hot:video:1m:{分钟}` +1/-1 | 当前分钟的热度变化累加到窗口中 |
| `Expire` 2h | 窗口 2 小时后自动删除 | 热度榜只合并最近 60 个分钟窗口（1 小时），2 小时有安全裕量 |

**为什么用 ZincrBy 而不是 ZAdd？** 同一分钟内可能多次点赞同一视频 → 热度需要累加。`ZAdd` 每次都覆盖 score，会导致前面的变化丢失。

**为什么用单独的 goroutine (`context.Background()`) 删详情缓存？** 即使请求上下文已超时（用户断开连接），热度更新仍需完成。详情缓存的失效不能因为前端超时而跳过。

---

## Part 5 自测题

1. `LikeIgnoreDuplicate` 如何实现幂等？MySQL 的 1062 错误码是从哪里捕获的？
2. 双通道架构中，如果 `likeMQ` 成功但 `popularityMQ` 失败，哪些代码会执行？
3. 如果两个 MQ 都失败，Like 方法走的是什么路径？Fallback A 的事务里做了哪三件事？
4. 取消赞的 Fallback 里为什么用 `GREATEST(x - 1, 0)`？什么场景下会触达这个保护？
5. 评论表为什么冗余 Username？为什么没有唯一索引？
6. `BatchGetLiked` 为什么传了 `accountID == 0` 就直接返回空 map？这会影响到什么功能？
7. @ 提及的正则 `@(\w+)` 能匹配中文用户名吗？如果不能，应该怎么改？
8. `UpdatePopularityCache` 里三步操作如果是异步的（`go func()` 包装），会出现什么顺序问题？
9. 热度窗口 ZSET 的 TTL 是 2 小时，但热度榜合并只取 60 个窗口。为什么 TTL 是 2 小时？
10. 如果要支持"视频评论点赞"，需要新增哪些表和字段？复用哪些现有的 MQ 和 Worker？
