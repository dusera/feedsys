# Part 7: Worker 与后台任务

> 覆盖阶段 9。读完你应该能理解：Worker 进程的启动流程、如何从 RabbitMQ 消费消息、每个 Worker 的具体处理逻辑、重试机制和死信队列的协作、Outbox 轮询器如何补全数据链路、SSE 如何实现服务器推送通知。

---

## Worker 体系概览

这个项目有一个独立的 Worker 进程（`cmd/worker/main.go`），启动后会并发运行多个 Worker：

```
Worker 进程
├── SocialWorker       — 消费 social.events 队列 → 写入关注/取关记录
├── LikeWorker         — 消费 like.events 队列 → 写入点赞记录 + 更新计数
├── CommentWorker      — 消费 comment.events 队列 → 写入评论记录 + 更新热度
├── PopularityWorker   — 消费 video.popularity.events 队列 → 更新 Redis 热度缓存
├── OutboxPoller       — 轮询 outbox_msgs 表 → 投递 TimelineMQ 消息
└── Timeline Consumer  — 消费 video.timeline.* → 写入 Redis ZSET

此外，在 API 进程中还有：
├── NotificationWorker × 3 — 消费通知队列 → 写入 notifications 表 + SSE 推送
└── SSEHub             — 管理 SSE 客户端连接 → 实时推送通知
```

---

## 第一步：读 cmd/worker/main.go — Worker 启动全流程

**路径**: `cmd/worker/main.go`

### 常量 — 拓扑定义

```go
const (
    socialExchange   = "social.events"
    socialQueue      = "social.events"
    socialBindingKey = "social.*"

    likeExchange   = "like.events"
    likeQueue      = "like.events"
    likeBindingKey = "like.*"

    commentExchange   = "comment.events"
    commentQueue      = "comment.events"
    commentBindingKey = "comment.*"

    popularityExchange   = "video.popularity.events"
    popularityQueue      = "video.popularity.events"
    popularityBindingKey = "video.popularity.*"
)
```

这些常量和 `rabbitmq/*MQ.go` 文件中的常量是**重复的**。Worker 进程直接操作 RabbitMQ Channel（不经过 MQ 封装层），所以需要单独声明。

### connectWithRetry — 指数退避重连

```go
func connectWithRetry(name string, maxRetries int, fn func() error) {
    for i := 0; i < maxRetries; i++ {
        if err := fn(); err == nil {
            return  // 连接成功，退出
        }
        // 指数退避：1s, 2s, 4s, 8s, 16s, 30s, 30s...
        wait := time.Duration(1<<i) * time.Second
        if wait > 30*time.Second {
            wait = 30 * time.Second  // 上限 30 秒
        }
        log.Printf("%s 不可用，%v 后重试 (%d/%d)...", name, wait, i+1, maxRetries)
        time.Sleep(wait)
    }
    log.Fatalf("%s: 超过最大重试次数", name)  // 10 次后还是失败 → 退出
}
```

**指数退避的行为**：

| 重试次数 | 等待时间 | 累计等待 |
|:---:|------|------|
| 1 | 1s | 1s |
| 2 | 2s | 3s |
| 3 | 4s | 7s |
| 4 | 8s | 15s |
| 5 | 16s | 31s |
| 6-10 | 30s | ~3 分钟 |

这样设计的原因：
- 服务刚启动时，如果 MySQL 还没起来（容器编排场景），等几秒就恢复了
- 如果长时间恢复不了，等待间隔逐渐增大，不疯狂重试打爆服务器
- 10 次后退出（总共等了约 3 分钟），Docker/K8s 会重启容器，重新开始

### main — 启动流程

```go
func main() {
    // === 阶段 1: 加载配置 ===
    configPath := os.Getenv("CONFIG_PATH")
    if configPath == "" { configPath = "configs/config.yaml" }
    cfg, usedDefault, err := config.LoadLocalDev(configPath)

    // === 阶段 2: 连接 MySQL（带重试） ===
    var sqlDB *gorm.DB
    connectWithRetry("MySQL", 10, func() error {
        var err error
        sqlDB, err = db.NewDB(cfg.Database)
        return err
    })
    defer db.CloseDB(sqlDB)

    // === 阶段 3: 连接 Redis（可选） ===
    cache, err := rediscache.NewFromEnv(&cfg.Redis)
    if err != nil {
        cache = nil  // Redis 不可用 → PopularityWorker 不启动
    } else {
        pingCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
        defer cancel()
        if err := cache.Ping(pingCtx); err != nil {
            cache.Close()
            cache = nil
        }
    }

    // === 阶段 4: 连接 RabbitMQ（带重试） ===
    url := "amqp://" + cfg.RabbitMQ.Username + ":" + cfg.RabbitMQ.Password + "@" + cfg.RabbitMQ.Host + ":" + strconv.Itoa(cfg.RabbitMQ.Port) + "/"
    var conn *amqp.Connection
    connectWithRetry("RabbitMQ", 10, func() error {
        var err error
        conn, err = amqp.Dial(url)
        return err
    })
    defer conn.Close()

    // 打开 Channel
    ch, err := conn.Channel()
    defer ch.Close()

    // === 阶段 5: 声明拓扑 ===
    declareSocialTopology(ch)
    declareLikeTopology(ch)
    declareCommentTopology(ch)
    if cache != nil {
        declarePopularityTopology(ch)  // 需要 Redis 才声明（否则热度消费不了）
    }

    // === 阶段 6: 设置 QoS ===
    ch.Qos(50, 0, false)
    // prefetchCount=50 → 每次从队列预取 50 条消息
    // prefetchSize=0 → 不按字节限制
    // global=false → 仅当前 Channel

    // === 阶段 7: 创建 Worker 实例 ===
    repo := social.NewSocialRepository(sqlDB)
    socialWorker := worker.NewSocialWorker(ch, repo, socialQueue)

    videoRepo := video.NewVideoRepository(sqlDB)
    likeRepo := video.NewLikeRepository(sqlDB)
    commentRepo := video.NewCommentRepository(sqlDB)

    likeWorker := worker.NewLikeWorker(ch, likeRepo, videoRepo, likeQueue)
    commentWorker := worker.NewCommentWorker(ch, commentRepo, videoRepo, commentQueue)

    var popularityWorker *worker.PopularityWorker
    if cache != nil {
        popularityWorker = worker.NewPopularityWorker(ch, cache, popularityQueue)
    }

    // === 阶段 8: 优雅退出 ===
    ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
    defer stop()

    // === 阶段 9: 并发运行 ===
    errCh := make(chan error, 4)  // 缓冲 4 个错误
    go func() { errCh <- socialWorker.Run(ctx) }()
    go func() { errCh <- likeWorker.Run(ctx) }()
    go func() { errCh <- commentWorker.Run(ctx) }()
    if popularityWorker != nil {
        go func() { errCh <- popularityWorker.Run(ctx) }()
    }

    // === 阶段 10: 主线程等待 ===
    err = <-errCh  // 阻塞，直到任意一个 Worker 退出
    if err != nil && err != context.Canceled {
        log.Fatalf("Worker stopped: %v", err)
    }
    log.Printf("Worker stopped")
}
```

### declareXxxTopology — 拓扑声明函数

每个函数的结构都一样（以 `declareSocialTopology` 为例）：

```go
func declareSocialTopology(ch *amqp.Channel) error {
    // 1. 声明 Exchange
    ch.ExchangeDeclare(socialExchange, "topic", true, false, false, false, nil)

    // 2. 声明 Queue（持久化，带 DLX）
    q, _ := ch.QueueDeclare(socialQueue, true, false, false, false,
        amqp.Table{"x-dead-letter-exchange": mqrabbit.DLXExchange},
    )

    // 3. 绑定
    ch.QueueBind(q.Name, socialBindingKey, socialExchange, false, nil)

    return nil
}
```

**Worker 进程里声明拓扑是防御性设计** — 如果 RabbitMQ 重启了，所有 Exchange/Queue 都丢失了，Worker 重启时会重新创建。即使 API 服务还没有启动，Worker 自己就能恢复拓扑。

---

## 第二步：Worker 的共同模式

每个 Worker 都遵循完全一致的结构。以 SocialWorker 为例解剖：

### 结构体

```go
type SocialWorker struct {
    ch    *amqp.Channel              // RabbitMQ Channel
    repo  *social.SocialRepository   // 数据库操作
    queue string                     // 要消费的队列名
}
```

### Run — 消费循环

```go
func (w *SocialWorker) Run(ctx context.Context) error {
    // 1. 前置校验
    if w == nil || w.ch == nil || w.repo == nil {
        return errors.New("social worker is not initialized")
    }
    if w.queue == "" {
        return errors.New("queue is required")
    }

    // 2. 注册消费者
    deliveries, err := w.ch.Consume(
        w.queue,   // 队列名: "social.events"
        "",        // consumer tag（空 = 自动生成）
        false,     // autoAck: false → 手动确认（消息不会自动删除）
        false,     // exclusive: false → 不被独占
        false,     // noLocal: false
        false,     // noWait: false
        nil,       // 额外参数
    )
    if err != nil {
        return err
    }

    // 3. ★ 无限循环消费
    for {
        select {
        case <-ctx.Done():
            // ★ 收到退出信号（Ctrl+C / SIGTERM）
            return ctx.Err()

        case d, ok := <-deliveries:
            if !ok {
                // Channel 被关闭（RabbitMQ 断连）
                return errors.New("deliveries channel closed")
            }
            // ★ 处理一条消息
            w.handleDelivery(ctx, d)
        }
    }
}
```

**为什么 autoAck = false？**

如果 `autoAck = true`，消息一从队列取出来就自动确认删除。如果 Worker 在处理时崩溃了，消息已经丢了。

`autoAck = false` 时，只有显式调用 `d.Ack()` 才会删除消息。如果在 `Ack` 之前崩溃了，RabbitMQ 检测到连接断开，会把消息重新放回队列。

### handleDelivery — 重试逻辑

```go
func (w *SocialWorker) handleDelivery(ctx context.Context, d amqp.Delivery) {
    if err := w.process(ctx, d.Body); err != nil {
        // ========== 处理失败 ==========

        retryCount := rabbitmq.GetRetryCount(d)  // 从 x-death header 读取重试次数

        if retryCount >= rabbitmq.MaxRetryCount {  // 3 次重试后
            log.Printf("social worker: max retries exceeded (%d), moving to DLX: %v", retryCount, err)
            _ = d.Ack(false)       // ★ Ack → RabbitMQ 认为消息"已消费"
                                   //   但因为设置了 x-dead-letter-exchange，
                                   //   消息会被转发到 DLX 队列
            return
        }

        // 还没到最大重试次数
        log.Printf("social worker: failed (retry %d/%d): %v", retryCount+1, rabbitmq.MaxRetryCount, err)
        _ = d.Nack(false, true)  // ★ Nack + requeue=true → 消息放回队列头部
        return
    }

    // ========== 处理成功 ==========
    _ = d.Ack(false)  // 确认消费 → 消息从队列中删除
}
```

**重试流程**：

```
消息首次投递 → process 失败 → Nack requeue
  ↓
第 2 次投递 → process 失败 → Nack requeue
  ↓
第 3 次投递 → process 失败 → Nack requeue
  ↓
第 4 次投递 → process 失败 → retryCount=3 >= 3 → Ack → 消息进入 DLX
  ↓
DLX 队列保留消息，等待人工处理或定时任务清理
```

---

## 第三步：SocialWorker — 最简单的 Worker

**路径**: `internal/worker/socialworker.go`

```go
func (w *SocialWorker) process(ctx context.Context, body []byte) error {
    // 1. 反序列化 JSON
    var evt rabbitmq.SocialEvent
    if err := json.Unmarshal(body, &evt); err != nil {
        return nil  // ★ 解析失败 → 直接丢弃（不是临时错误，重试也没用）
    }

    // 2. 参数校验
    if evt.FollowerID == 0 || evt.VloggerID == 0 {
        return nil  // 无效数据 → 丢弃
    }

    // 3. 根据 Action 执行
    switch evt.Action {
    case "follow":
        err := w.repo.Follow(ctx, &social.Social{
            FollowerID: evt.FollowerID,
            VloggerID:  evt.VloggerID,
        })
        if err == nil {
            return nil  // 成功
        }
        // ★ 幂等：1062 重复键 → 不算错误
        var mysqlErr *mysql.MySQLError
        if errors.As(err, &mysqlErr) && mysqlErr.Number == 1062 {
            return nil  // 已关注，当作成功
        }
        return err  // 其他错误 → 触发重试

    case "unfollow":
        return w.repo.Unfollow(ctx, &social.Social{
            FollowerID: evt.FollowerID,
            VloggerID:  evt.VloggerID,
        })

    default:
        return nil  // 未知 Action → 丢弃
    }
}
```

**为什么 JSON 解析失败返回 nil 而不是 error？**

返回 nil → `Ack` → 消息从队列删除。返回 error → `Nack` → 重新投递 → 再次解析失败 → 死循环。

**坏消息**（格式错误、数据无效）应该直接丢弃（Ack），**好消息处理失败**（数据库暂时连不上）应该重试（Nack）。

---

## 第四步：LikeWorker — 最关键的 Worker

**路径**: `internal/worker/likeworker.go`

### 结构体

```go
type LikeWorker struct {
    ch     *amqp.Channel
    likes  *video.LikeRepository   // 操作 likes 表
    videos *video.VideoRepository  // 操作 videos 表（更新计数）
    queue  string
}
```

### process — 根据 Action 分发

```go
func (w *LikeWorker) process(ctx context.Context, body []byte) error {
    var evt rabbitmq.LikeEvent
    if err := json.Unmarshal(body, &evt); err != nil {
        return nil  // JSON 错误 → 丢弃
    }
    if evt.UserID == 0 || evt.VideoID == 0 {
        return nil  // 无效数据 → 丢弃
    }

    switch evt.Action {
    case "like":
        return w.applyLike(ctx, evt.UserID, evt.VideoID)
    case "unlike":
        return w.applyUnlike(ctx, evt.UserID, evt.VideoID)
    default:
        return nil
    }
}
```

### applyLike — ★ 点赞的原子操作链

```go
func (w *LikeWorker) applyLike(ctx context.Context, userID, videoID uint) error {
    // === 步骤 1: 验证视频存在 ===
    ok, err := w.videos.IsExist(ctx, videoID)
    if err != nil {
        return err  // 数据库错误 → 重试
    }
    if !ok {
        return nil  // 视频不存在 → 丢弃（可能是被删除了）
    }

    // === 步骤 2: ★ 幂等写入点赞记录 ===
    created, err := w.likes.LikeIgnoreDuplicate(ctx, &video.Like{
        VideoID:   videoID,
        AccountID: userID,
        CreatedAt: time.Now(),
    })
    if err != nil {
        return err  // 数据库错误 → 重试
    }
    if !created {
        // ★ 已存在（1062 或幂等判断）→ 不更新计数
        return nil
    }

    // === 步骤 3: 更新视频点赞数 ===
    if err := w.videos.ChangeLikesCount(ctx, videoID, 1); err != nil {
        return err  // 重试
    }

    // === 步骤 4: 更新视频热度 ===
    return w.videos.ChangePopularity(ctx, videoID, 1)
}
```

**为什么步骤 2、3、4 不放在事务里？**

它们确实应该放在事务里保证原子性——但当前实现在 Worker 层面，步骤 2 和步骤 3/4 是分开调用的。如果步骤 2 成功、步骤 3 失败，会 Nack 重试。重试时步骤 2 的 `LikeIgnoreDuplicate` 会返回 `created=false`，然后跳过步骤 3/4。

**但这有个问题**：如果步骤 3 失败但重试时网络断开，那么点赞记录写入了但 `likes_count` 没加。这是一个已知的不一致窗口。

改进方案：在 Worker 里也开事务：
```go
db.Transaction(func(tx *gorm.DB) error {
    // 使用 tx 而不是 repo 进行所有操作
})
```

### applyUnlike — 对称的取消赞流程

```go
func (w *LikeWorker) applyUnlike(ctx context.Context, userID, videoID uint) error {
    // 1. 验证视频存在
    ok, _ := w.videos.IsExist(ctx, videoID)
    if !ok { return nil }

    // 2. ★ 删除点赞记录（RowsAffected=0 说明已不存在 → 幂等）
    deleted, err := w.likes.DeleteByVideoAndAccount(ctx, videoID, userID)
    if err != nil { return err }
    if !deleted { return nil }  // 已删除 → 不更新计数

    // 3. 更新视频点赞数（-1，GREATEST 防负数）
    w.videos.ChangeLikesCount(ctx, videoID, -1)

    // 4. 更新视频热度（-1，GREATEST 防负数）
    return w.videos.ChangePopularity(ctx, videoID, -1)
}
```

---

## 第五步：CommentWorker — 评论处理

**路径**: `internal/worker/commentworker.go`

### 结构体

```go
type CommentWorker struct {
    ch       *amqp.Channel
    comments *video.CommentRepository
    videos   *video.VideoRepository  // 更新热度用
    queue    string
}
```

### applyPublish — 发布评论

```go
func (w *CommentWorker) applyPublish(ctx context.Context, evt *rabbitmq.CommentEvent) error {
    if evt == nil || evt.VideoID == 0 || evt.AuthorID == 0 || strings.TrimSpace(evt.Content) == "" {
        return nil  // 无效事件 → 丢弃
    }

    // 1. 验证视频存在
    ok, _ := w.videos.IsExist(ctx, evt.VideoID)
    if !ok { return nil }

    // 2. 创建评论
    c := &video.Comment{
        Username: strings.TrimSpace(evt.Username),
        VideoID:  evt.VideoID,
        AuthorID: evt.AuthorID,
        Content:  strings.TrimSpace(evt.Content),
    }
    if err := w.comments.CreateComment(ctx, c); err != nil {
        return err
    }

    // 3. 更新热度（评论对热度的贡献和点赞一样，都是 +1）
    return w.videos.ChangePopularity(ctx, evt.VideoID, 1)
}
```

**注意**：评论没有幂等保护（没有联合唯一索引 + `LikeIgnoreDuplicate` 这样的机制）。如果同一条评论消息被消费两次，会创建两条相同的评论。这是当前实现的一个不完善之处。

### applyDelete — 删除评论

```go
func (w *CommentWorker) applyDelete(ctx context.Context, evt *rabbitmq.CommentEvent) error {
    if evt == nil || evt.CommentID == 0 {
        return nil
    }
    // 先查出来再删（因为 DeleteComment 需要传入 Comment 对象）
    c, err := w.comments.GetByID(ctx, evt.CommentID)
    if err != nil { return err }
    if c == nil { return nil }  // 已删除 → 幂等

    return w.comments.DeleteComment(ctx, c)
}
```

**为什么对 Delete 做幂等处理，但对 Create 不做？**

因为 Delete 操作天然支持幂等（多次删除同一条记录，第一次成功，之后 RowsAffected=0）。Create 需要额外的去重机制（唯一索引或业务逻辑）。

---

## 第六步：PopularityWorker — 最轻量的 Worker

**路径**: `internal/worker/popularityworker.go`

```go
type PopularityWorker struct {
    ch    *amqp.Channel
    cache *rediscache.Client  // ← 不依赖数据库！
    queue string
}

func (w *PopularityWorker) process(ctx context.Context, body []byte) error {
    var evt rabbitmq.PopularityEvent
    if err := json.Unmarshal(body, &evt); err != nil {
        return nil
    }
    if evt.VideoID == 0 || evt.Change == 0 {
        return nil
    }

    // 只做一件事：更新 Redis 热度缓存
    video.UpdatePopularityCache(ctx, w.cache, evt.VideoID, evt.Change)
    return nil
}
```

PopularityWorker 是唯一**不依赖数据库的 Worker**——只操作 Redis。这也是它可以单独判断要不要启动的原因：

```go
// worker/main.go
if cache != nil {
    popularityWorker = worker.NewPopularityWorker(ch, cache, popularityQueue)
}
// cache == nil → 不启动 PopularityWorker → popularity.events 队列积压消息
// → 但无所谓，因为 API 服务在 like_service.go 里有 fallback 直接写 Redis
```

---

## 第七步：OutboxPoller + Timeline Consumer — 补全数据链路

**路径**: `internal/worker/outboxworker.go`

### OutboxPoller — 轮询 outbox 表

```go
func StartOutboxPoller(db *gorm.DB, tmq *rabbitmq.TimelineMQ) {
    if db == nil || tmq == nil || tmq.RabbitMQ == nil || tmq.Ch == nil {
        log.Printf("Outbox poller disabled: timeline mq is not initialized")
        return
    }

    go func() {
        for {
            // 1. 查找待发送的 Outbox 消息
            var messages []video.OutboxMsg
            err := db.Where("status = ?", "pending").
                Order("create_time ASC").  // 按时间顺序处理（先发布的先入时间线）
                Limit(100).                // 每次最多 100 条
                Find(&messages).Error

            if err != nil || len(messages) == 0 {
                time.Sleep(1 * time.Second)  // 没消息就等 1 秒
                continue
            }

            // 2. 逐条发送到 TimelineMQ
            for _, msg := range messages {
                err := tmq.PublishVideo(context.Background(), msg.VideoID, msg.CreateTime)
                if err == nil {
                    // ★ 发送成功 → 直接删除 Outbox 记录
                    db.Delete(&msg)
                } else {
                    log.Printf("投递MQ失败: VideoID: %d, err: %v", msg.VideoID, err)
                    // 失败 → 保留记录，下轮重试
                }
            }
        }
    }()
}
```

**为什么发送成功是 DELETE 而不是 UPDATE status='done'？**

两种方案：
- `UPDATE status='done'` → 保留历史，可以审计，但表会越来越大
- `DELETE` → 清理干净，表不会膨胀

这个项目选了 DELETE —— 简单直接。如果删除了但 Timeline Consumer 没收到（极端情况），消息永久丢失。这是"at-most-once"的权衡。

### Timeline Consumer — 写入 ZSET

```go
func StartConsumer(tmq *rabbitmq.TimelineMQ, queueName string, redisClient *redis.Client) {
    if tmq == nil || tmq.RabbitMQ == nil || tmq.Ch == nil {
        return
    }
    if redisClient == nil {
        return
    }

    msgs, _ := tmq.Ch.Consume(queueName, "", false, false, false, false, nil)

    go func() {
        for msg := range msgs {
            var event rabbitmq.TimelineEvent
            json.Unmarshal(msg.Body, &event)

            ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)

            // ★ 写入 ZSET：score = 视频发布时间，member = 视频 ID
            timelineKey := redisClient.Key("feed:global_timeline")
            redisClient.ZAdd(ctx, timelineKey, oredis.Z{
                Score:  float64(event.CreateTime),
                Member: fmt.Sprintf("%d", event.VideoID),
            })

            // ★ 只保留最新 1000 条
            redisClient.ZRemRangeByRank(ctx, timelineKey, 0, -1001)
            // ZRemRangeByRank 0 -1001 → 删除排名 [0, 1000] 的元素
            // 保留排名 [-1, -2, ...] 的（score 最高的 1000 条）

            msg.Ack(false)
            cancel()
        }
    }()
}
```

**`ZREMRANGEBYRANK 0 -1001` 的含义**：

```
ZSET 中有 1001 个元素（按 score 从低到高排列）:
  排名 0:     score=100 (最老的)
  排名 1:     score=200
  ...
  排名 999:   score=50000
  排名 1000:  score=50100 (最新的)

ZREMRANGEBYRANK 0 -1001:
  → 删除排名 0 到 (总数-1001) 的元素
  → 如果总数=1001: 删除排名 0 的元素 → 剩余 1000 条
  → 如果总数=1000: 删除排名 0 到 -1 (负数后排) → 不删除任何元素
  → 如果总数=1500: 删除排名 0 到 499 → 保留 1000 条
```

结果是：**Reddit ZSET 始终保留最新（score 最大）的 1000 个视频**。

### OutboxPoller + Consumer 在 router.go 中的调用

```go
// router.go 中：
timelineMQ, err := rabbitmq.NewTimelineMQ(rmq)
worker.StartOutboxPoller(db, timelineMQ)                              // 启动轮询器
worker.StartConsumer(timelineMQ, "video.timeline.update.queue", cache) // 启动消费者
```

这两个函数在 API 服务中启动，而不是 Worker 进程中。因为它们依赖 TimelineMQ（通过 rabbitmq 封装层初始化），且在主进程中也能跑。

---

## 第八步：NotificationWorker + SSE Hub — 实时通知

**路径**: `internal/worker/notificationworker.go`, `internal/worker/ssehub.go`

### 通知消息路由

在 router.go 中，为通知声明了三个独立队列：

```go
rmq.DeclareTopic("like.events", "notification.like", "like.like")
rmq.DeclareTopic("comment.events", "notification.comment", "comment.publish")
rmq.DeclareTopic("social.events", "notification.social", "social.follow")
```

这三个队列和业务队列是**独立的**，各自接收 Exchange 中匹配的消息。

### Notification 结构体

```go
type Notification struct {
    ID          uint      `gorm:"primaryKey"`
    RecipientID uint      `gorm:"index;not null"`        // 接收通知的人
    SenderID    uint      `gorm:"not null"`              // 触发通知的人
    Type        string    `gorm:"type:varchar(50);not null"`  // "like"|"comment"|"follow"|"mention"
    TargetID    uint                                       // 关联的视频/评论 ID
    Content     string    `gorm:"type:varchar(255)"`       // 通知内容
    IsRead      bool      `gorm:"default:false"`           // 是否已读
    CreatedAt   time.Time `gorm:"autoCreateTime"`
}
```

### NotificationWorker — 根据路由键判断通知类型

```go
func (w *NotificationWorker) process(ctx context.Context, d amqp.Delivery) error {
    routingKey := d.RoutingKey  // ★ 利用 routing key 区分消息来源
    var notif *Notification

    switch {
    case routingKey == "like.like":
        // 反序列化 LikeEvent
        var evt rabbitmq.LikeEvent
        json.Unmarshal(d.Body, &evt)

        // ★ 查视频作者 ID（通知给被点赞视频的作者）
        var authorID uint
        w.db.Table("videos").Where("id = ?", evt.VideoID).Select("author_id").Scan(&authorID)

        if authorID == 0 || authorID == evt.UserID {
            return nil  // 自己给自己点赞 → 不通知
        }

        notif = &Notification{
            RecipientID: authorID,           // 视频作者收到通知
            SenderID:    evt.UserID,         // 点赞的人
            Type:        "like",
            TargetID:    evt.VideoID,
            Content:     "点赞了你的视频",
        }

    case routingKey == "comment.publish":
        var evt rabbitmq.CommentEvent
        json.Unmarshal(d.Body, &evt)
        // 查视频作者 → 构造 "评论了你的视频" 通知

    case routingKey == "social.follow":
        var evt rabbitmq.SocialEvent
        json.Unmarshal(d.Body, &evt)
        // 构造 "关注了你" 通知（RecipientID = evt.VloggerID）
    }

    if notif == nil { return nil }

    // 1. 写入 notifications 表
    w.db.Create(notif)

    // 2. ★ SSE 实时推送
    if w.hub != nil {
        w.hub.Push(notif.RecipientID, notif)
    }

    return nil
}
```

### SSEHub — SSE 连接管理

```go
type SSEHub struct {
    mu      sync.RWMutex
    clients map[uint][]chan *Notification  // userID → 该用户的所有 SSE 通道
    db      *gorm.DB
}
```

**Subscribe — 客户端连接时注册**

```go
func (h *SSEHub) Subscribe(userID uint) chan *Notification {
    ch := make(chan *Notification, 20)  // 缓冲 20 条（消费慢时不阻塞推送方）
    h.mu.Lock()
    h.clients[userID] = append(h.clients[userID], ch)
    h.mu.Unlock()
    return ch
}
```

**Push — 推送通知到所有通道**

```go
func (h *SSEHub) Push(userID uint, n *Notification) {
    h.mu.RLock()
    chs, ok := h.clients[userID]
    h.mu.RUnlock()
    if !ok { return }

    for _, ch := range chs {
        select {
        case ch <- n:
            // 推送成功
        default:
            // ★ channel 满了 → 丢弃这条通知（不阻塞）
        }
    }
}
```

**SSEHandler — HTTP 长连接**

```go
func (h *SSEHub) SSEHandler(c *gin.Context) {
    accountID, _ := c.Get("accountID")
    userID := accountID.(uint)

    // 1. 设置 SSE 响应头
    c.Writer.Header().Set("Content-Type", "text/event-stream")
    c.Writer.Header().Set("Cache-Control", "no-cache")
    c.Writer.Header().Set("Connection", "keep-alive")
    c.Writer.WriteHeader(http.StatusOK)

    // 2. 订阅
    ch := h.Subscribe(userID)
    defer h.Unsubscribe(userID, ch)

    flusher, _ := c.Writer.(http.Flusher)
    ctx := c.Request.Context()

    // 3. 循环等待通知或心跳
    for {
        select {
        case <-ctx.Done():
            return  // 客户端断开连接

        case n, ok := <-ch:
            if !ok { return }
            b, _ := json.Marshal(n)
            fmt.Fprintf(c.Writer, "data: %s\n\n", b)  // SSE 格式
            if flusher != nil {
                flusher.Flush()  // 立即推送（不缓冲）
            }

        case <-time.After(30 * time.Second):
            // ★ 心跳：防止代理/Nginx 因为超时断开连接
            fmt.Fprintf(c.Writer, ": keepalive\n\n")
            if flusher != nil {
                flusher.Flush()
            }
        }
    }
}
```

**SSE 数据格式**：
```
data: {"id":1,"type":"like","content":"点赞了你的视频"}

data: {"id":2,"type":"follow","content":"关注了你"}

: keepalive   ← 心跳（客户端忽略以冒号开头的行）
```

前端 JavaScript 接收：
```javascript
const es = new EventSource('/notification/stream?token=xxx');
es.onmessage = (event) => {
    const notification = JSON.parse(event.data);
    showNotification(notification.content);
};
```

---

## Part 7 自测题

1. Worker 的 `Run` 方法中 `select` 监听了哪两个 channel？各自代表什么？
2. `autoAck = false` 的含义是什么？如果改成 `true` 会有什么风险？
3. `d.Ack(false)` 和 `d.Nack(false, true)` 的区别是什么？
4. LikeWorker 的 `applyLike` 中，如果步骤 2 成功但步骤 3 失败，消息会被怎么处理？
5. 为什么 JSON 解析失败时 Worker 返回 `nil`（丢弃），而数据库错误返回 `error`（重试）？
6. PopularityWorker 为什么不依赖数据库？如果 Redis 不可用会发生什么？
7. OutboxPoller 的轮询间隔是多少？发送成功的消息怎么处理？
8. `ZREMRANGEBYRANK 0 -1001` 的含义是什么？为什么不是删除多余的而是保留 score 最大的？
9. SSE 的心跳机制是干什么的？隔多久发一次？
10. NotificationWorker 如何处理"自己点赞自己"的情况？如果不处理会怎样？
