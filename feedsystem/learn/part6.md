# Part 6: 消息队列体系

> 覆盖阶段 8。读完你应该能理解：Topic Exchange 的路由规则、5 种 MQ 各自的消息格式和用途、死信队列的容错机制、消息如何在 Exchange → Queue → Consumer 之间流转。

---

## 为什么需要消息队列？

先对比两种处理方式：

**同步方式（没有 MQ）**：
```
用户点赞 → API 收到请求
  → 校验参数
  → INSERT likes记录
  → UPDATE videos SET likes_count = likes_count + 1
  → UPDATE videos SET popularity = popularity + 1
  → 更新 Redis 热度 ZSET
  → 写通知
  → 返回"点赞成功"
  响应时间: ~200ms（用户必须等所有这些步骤完成）
```

**异步方式（有 MQ）**：
```
用户点赞 → API 收到请求
  → 校验参数
  → 发送两条 MQ 消息（~5ms）
  → 返回"点赞成功"
  响应时间: ~10ms

  后台 Worker 异步消费消息:
  → INSERT likes
  → UPDATE videos counts
  → 更新 Redis
  → 写通知
```

MQ 的核心价值：**削峰填谷**（高并发时消息排队，Worker 匀速处理）、**解耦**（API 不关心后续处理）、**异步化**（用户不用等）。

---

## 第一步：读 rabbitmq/rabbitMQ.go — 基础封装

**路径**: `internal/middleware/rabbitmq/rabbitMQ.go`

### 核心结构体

```go
type RabbitMQ struct {
    Conn *amqp.Connection    // 到 RabbitMQ 服务器的 TCP 连接
    Ch   *amqp.Channel       // 虚拟通道（一个连接上可以开多个 Channel）
}
```

**Connection vs Channel**：
- Connection = 一个 TCP 连接（重量级，创建/销毁开销大）
- Channel = 连接内的虚拟通道（轻量级，可以有很多个）
- 实际生产中：一个 Connection + 多个 Channel（每个 Channel 处理不同的队列）

### NewRabbitMQ — 创建连接

```go
func NewRabbitMQ(cfg *config.RabbitMQConfig) (*RabbitMQ, error) {
    if cfg == nil {
        return nil, errors.New("rabbitmq config is nil")
    }
    // 构造 AMQP URL
    url := "amqp://" + cfg.Username + ":" + cfg.Password + "@" + cfg.Host + ":" + strconv.Itoa(cfg.Port) + "/"
    //   "amqp://admin:password123@localhost:5672/"

    conn, err := amqp.Dial(url)    // 建立 TCP 连接
    if err != nil {
        return nil, err
    }

    ch, err := conn.Channel()      // 打开一个 Channel
    if err != nil {
        return nil, err
    }

    return &RabbitMQ{Conn: conn, Ch: ch}, nil
}
```

### Close — 清理资源

```go
func (r *RabbitMQ) Close() error {
    if r == nil || r.Ch == nil || r.Conn == nil {
        return nil  // 没初始化就不需要关
    }
    if err := r.Ch.Close(); err != nil {   // 先关 Channel
        return err
    }
    if err := r.Conn.Close(); err != nil { // 再关 Connection
        return err
    }
    return nil
}
```

**顺序很重要**：先关 Channel 再关 Connection。如果反过来，Channel 还在用但 Connection 已经没了，会报错。

### DeclareTopic — ★ 声明拓扑

```go
func (r *RabbitMQ) DeclareTopic(exchange string, queue string, bindingKey string) error {
    // 1. 声明 Exchange（交换机）
    if err := r.Ch.ExchangeDeclare(
        exchange,    // 名称，如 "like.events"
        "topic",     // 类型：topic（支持按模式匹配路由）
        true,        // durable: RabbitMQ 重启后 Exchange 还存在
        false,       // autoDelete: 没有队列绑定时不自动删除
        false,       // internal: 不是内部交换机
        false,       // noWait: 等待服务器确认
        nil,         // 额外参数
    ); err != nil {
        return err
    }

    // 2. 声明 Queue（队列）
    q, err := r.Ch.QueueDeclare(
        queue,       // 名称，如 "like.events"
        true,        // durable: 队列持久化
        false,       // autoDelete
        false,       // exclusive: 不被独占
        false,       // noWait
        amqp.Table{"x-dead-letter-exchange": DLXExchange},  // ★ 死信交换机
    )
    if err != nil {
        return err
    }

    // 3. 绑定 Queue 到 Exchange
    if err := r.Ch.QueueBind(
        q.Name,      // 队列名
        bindingKey,  // 绑定键，如 "like.*"
        exchange,    // 交换机名
        false,       // noWait
        nil,
    ); err != nil {
        return err
    }

    // 4. 声明死信队列（处理失败的消息）
    if err := DeclareDLX(r.Ch, queue); err != nil {
        log.Printf("DLX declare failed for %s: %v", queue, err)
    }

    return nil
}
```

### Topic Exchange 的路由规则

Topic Exchange 用 `.` 分隔的字符串做路由匹配：

```
bindingKey = "like.*"
  → 匹配: "like.like", "like.unlike"
  → 不匹配: "like.like.extra", "comment.like"

bindingKey = "video.popularity.*"
  → 匹配: "video.popularity.update"

bindingKey = "#"
  → 匹配: 所有 routing key
```

- `*` = 匹配一个词（以 `.` 分隔）
- `#` = 匹配零个或多个词

### PublishJSON — 发送消息

```go
func (r *RabbitMQ) PublishJSON(ctx context.Context, exchange string, routingKey string, payload any) error {
    if r == nil || r.Ch == nil {
        return errors.New("rabbitmq is not initialized")
    }
    if exchange == "" || routingKey == "" {
        return errors.New("exchange and routingKey are required")
    }

    // 序列化为 JSON
    b, err := json.Marshal(payload)
    if err != nil {
        return err
    }

    // 发送到 Exchange
    return r.Ch.PublishWithContext(ctx, exchange, routingKey, false, false, amqp.Publishing{
        ContentType:  "application/json",      // 内容类型
        DeliveryMode: amqp.Persistent,         // ★ 持久化：消息写入磁盘
        Timestamp:    time.Now(),              // 发送时间
        Body:         b,                       // JSON 字节
    })
}
```

关键参数解释：

| 参数 | 值 | 含义 |
|------|------|------|
| `mandatory` | false | 如果消息无法路由到任何队列，不返回给发送者（直接丢弃） |
| `immediate` | false | 不要求立即投递 |
| `DeliveryMode` | `Persistent` | 消息写入磁盘，RabbitMQ 重启后不丢失 |
| `ContentType` | `application/json` | 消费者知道这是 JSON |

### newEventID — 生成唯一事件 ID

```go
func newEventID(n int) (string, error) {
    b := make([]byte, n)
    if _, err := rand.Read(b); err != nil {
        return "", err
    }
    return hex.EncodeToString(b), nil  // 16 字节随机 → 32 字符十六进制
}
```

每条 MQ 消息都有一个唯一的 EventID，**用于日志追踪和去重**。虽然在当前实现中没有做去重（依赖数据库唯一索引），但 EventID 可以用于：
- 排查问题时定位具体消息："event_id=abc123 有没有被处理？"
- 未来实现消费者去重（用 Redis 记录已处理的 EventID）

---

## 第二步：读 likeMQ.go — 点赞消息

**路径**: `internal/middleware/rabbitmq/likeMQ.go`

### 常量定义

```go
type LikeMQ struct {
    *RabbitMQ  // 嵌入父结构体，继承所有方法
}

const (
    likeExchange   = "like.events"      // Exchange 名称
    likeQueue      = "like.events"      // Queue 名称（和生产队列同名）
    likeBindingKey = "like.*"           // 绑定键：匹配所有 like.* 消息

    likeLikeRK   = "like.like"          // ★ Routing Key: 点赞事件
    likeUnlikeRK = "like.unlike"        // ★ Routing Key: 取消赞事件
)
```

**Exchange 和 Queue 同名**：`like.events` 既是 Exchange 名也是 Queue 名。这是常见做法——一个业务域一个 Exchange。

### 消息体

```go
type LikeEvent struct {
    EventID    string    `json:"event_id"`     // 唯一事件 ID
    Action     string    `json:"action"`       // "like" 或 "unlike"
    UserID     uint      `json:"user_id"`      // 谁点的
    VideoID    uint      `json:"video_id"`     // 对哪个视频
    OccurredAt time.Time `json:"occurred_at"`  // 事件发生时间
}
```

### 构造函数

```go
func NewLikeMQ(base *RabbitMQ) (*LikeMQ, error) {
    if base == nil {
        return nil, errors.New("rabbitmq base is nil")
    }
    // ★ 在初始化时就声明拓扑（Exchange + Queue + Binding + DLX）
    if err := base.DeclareTopic(likeExchange, likeQueue, likeBindingKey); err != nil {
        return nil, err
    }
    return &LikeMQ{RabbitMQ: base}, nil
}
```

**为什么在构造时就声明拓扑？** 如果 Exchange 还不存在，第一条消息发不出去。在构造时声明保证 Exchange/Queue 一定存在。

### 发送方法

```go
// Like — 发送点赞事件
func (l *LikeMQ) Like(ctx context.Context, userID, videoID uint) error {
    return l.publish(ctx, "like", likeLikeRK, userID, videoID)
}

// Unlike — 发送取消赞事件
func (l *LikeMQ) Unlike(ctx context.Context, userID, videoID uint) error {
    return l.publish(ctx, "unlike", likeUnlikeRK, userID, videoID)
}

// publish — 内部实现
func (l *LikeMQ) publish(ctx context.Context, action, routingKey string, userID, videoID uint) error {
    if l == nil || l.RabbitMQ == nil {
        return errors.New("like mq is not initialized")
    }
    if userID == 0 || videoID == 0 {
        return errors.New("userID and videoID are required")
    }

    id, _ := newEventID(16)

    event := LikeEvent{
        EventID:    id,
        Action:     action,
        UserID:     userID,
        VideoID:    videoID,
        OccurredAt: time.Now(),
    }

    return l.PublishJSON(ctx, likeExchange, routingKey, event)
}
```

**完整消息流转**：

```
LikeService.Like()
  → LikeMQ.Like(ctx, userID=1, videoID=2)
  → 构造 LikeEvent{Action:"like", UserID:1, VideoID:2, ...}
  → JSON 序列化
  → PublishJSON("like.events", "like.like", jsonBytes)
  → RabbitMQ:
       Exchange "like.events" 收到消息，routingKey = "like.like"
       匹配 bindingKey "like.*" ✓
       路由到 Queue "like.events"
  → LikeWorker.Consume("like.events")
  → 反序列化 → 处理
```

### 在 router.go 中的使用

```go
likeMQ, err := rabbitmq.NewLikeMQ(rmq)
if err != nil {
    log.Printf("LikeMQ init failed (mq disabled): %v", err)
    likeMQ = nil  // MQ 不可用，Service 层走 fallback
}
```

---

## 第三步：读 commentMQ.go — 评论消息

**路径**: `internal/middleware/rabbitmq/commentMQ.go`

### 常量

```go
const (
    commentExchange   = "comment.events"
    commentQueue      = "comment.events"
    commentBindingKey = "comment.*"

    commentPublishRK = "comment.publish"  // 发评论
    commentDeleteRK  = "comment.delete"   // 删评论
)
```

### 消息体（和 LikeEvent 对比）

```go
type CommentEvent struct {
    EventID    string    `json:"event_id"`
    Action     string    `json:"action"`          // "publish" | "delete"
    CommentID  uint      `json:"comment_id,omitempty"`  // 删评论时用
    Username   string    `json:"username,omitempty"`    // 发评论时用（冗余）
    VideoID    uint      `json:"video_id,omitempty"`    // 发评论时用
    AuthorID   uint      `json:"author_id,omitempty"`   // 发评论时用
    Content    string    `json:"content,omitempty"`     // 发评论时用
    OccurredAt time.Time `json:"occurred_at"`
}
```

**`omitempty` 的使用**：发评论和删评论用的字段不同，用 `omitempty` 忽略不相关的字段。删除事件只需要 CommentID。

### 发送方法

```go
// Publish — 发布评论
func (c *CommentMQ) Publish(ctx context.Context, username string, videoID, authorID uint, content string) error {
    return c.publish(ctx, "publish", commentPublishRK, CommentEvent{
        Username: username,
        VideoID:  videoID,
        AuthorID: authorID,
        Content:  content,
    })
}

// Delete — 删除评论
func (c *CommentMQ) Delete(ctx context.Context, commentID uint) error {
    return c.publish(ctx, "delete", commentDeleteRK, CommentEvent{
        CommentID: commentID,
    })
}
```

**两个方法填充的字段完全不同**——publish 填 Username/VideoID/AuthorID/Content，delete 只填 CommentID。Worker 端根据 `Action` 字段判断怎么处理。

---

## 第四步：读 socialMQ.go — 社交消息

**路径**: `internal/middleware/rabbitmq/socialMQ.go`

```go
const (
    socialExchange   = "social.events"
    socialQueue      = "social.events"
    socialBindingKey = "social.*"

    socialFollowRK   = "social.follow"
    socialUnfollowRK = "social.unfollow"
)

type SocialEvent struct {
    EventID    string    `json:"event_id"`
    Action     string    `json:"action"`        // "follow" | "unfollow"
    FollowerID uint      `json:"follower_id"`   // 谁点了关注
    VloggerID  uint      `json:"vlogger_id"`    // 关注了谁
    OccurredAt time.Time `json:"occurred_at"`
}
```

SocialMQ 的结构和 LikeMQ 几乎一样，只是字段名不同（FollowerID/VloggerID 代替了 UserID/VideoID）。

**注意一个细节**：和 LikeMQ 不同的是，SocialMQ 的 Service 层调用方式特殊——

```go
// social/service.go
func (s *SocialService) Follow(ctx context.Context, social *Social) error {
    // ... 校验 ...
    if s.socialMQ != nil {
        s.socialMQ.Follow(ctx, social.FollowerID, social.VloggerID)
        // ★ 不检查返回值！
    }
    return s.repo.Follow(ctx, social)  // 同时直接写库
}
```

MQ 发送失败不报错，因为后面有兜底的直接写库。

---

## 第五步：读 popularityMQ.go — 热度更新消息

**路径**: `internal/middleware/rabbitmq/popularityMQ.go`

```go
const (
    popularityExchange   = "video.popularity.events"
    popularityQueue      = "video.popularity.events"
    popularityBindingKey = "video.popularity.*"

    popularityUpdateRK = "video.popularity.update"
)

type PopularityEvent struct {
    EventID    string    `json:"event_id"`
    VideoID    uint      `json:"video_id"`
    Change     int64     `json:"change"`      // +1 或 -1
    OccurredAt time.Time `json:"occurred_at"`
}
```

**PopularityMQ 和其他 MQ 的本质区别**：

| | LikeMQ / CommentMQ / SocialMQ | PopularityMQ |
|------|------|------|
| 含义 | "执行某个操作" | "某个值变了" |
| 消息类型 | 命令（Command） | 事件（Event） |
| 消费者做什么 | INSERT / DELETE 记录 | 更新 Redis ZSET，失效详情缓存 |
| 幂等性 | 依赖数据库唯一索引 | change 值累加（ZINCRBY +1 执行两次 = +2，不是幂等） |

PopularityMQ 不是幂等的——如果同一消息被消费两次，ZINCRBY 会 +2。但在这个项目的实际场景中：点赞 Service 已经保证了幂等（不重复点赞），所以 PopularityMQ 的消费也是事实上的幂等。

### Update 方法

```go
func (p *PopularityMQ) Update(ctx context.Context, videoID uint, change int64) error {
    if p == nil || p.RabbitMQ == nil {
        return errors.New("popularity mq is not initialized")
    }
    if videoID == 0 || change == 0 {
        return errors.New("videoID and change are required")
    }

    id, _ := newEventID(16)
    event := PopularityEvent{
        EventID:    id,
        VideoID:    videoID,
        Change:     change,
        OccurredAt: time.Now().UTC(),
    }
    return p.PublishJSON(ctx, popularityExchange, popularityUpdateRK, event)
}
```

---

## 第六步：读 timelineMQ.go — 时间线消息

**路径**: `internal/middleware/rabbitmq/timelineMQ.go`

```go
const (
    timelineExchange   = "video.timeline.events"
    timelineQueue      = "video.timeline.update.queue"
    timelineBindingKey = "video.timeline.*"
    timelinePublishRK  = "video.timeline.publish"
)

type TimelineEvent struct {
    EventID    string    `json:"event_id"`
    VideoID    uint      `json:"video_id"`
    CreateTime int64     `json:"create_time"`   // Unix 毫秒时间戳 → 作为 ZSET 的 score
    OccurredAt time.Time `json:"occurred_at"`
}
```

**TimelineMQ 的独特之处**：不是由 Service 层直接发送，而是由 **OutboxPoller** 发送：

```
VideoService.Publish()
  → 事务: INSERT video + INSERT outbox_msg (status=pending)
  → OutboxPoller (每 1 秒轮询):
      SELECT * FROM outbox_msgs WHERE status='pending'
      → TimelineMQ.PublishVideo(videoID, createTime)
      → DELETE FROM outbox_msgs
  → Timeline Consumer:
      ZADD feed:global_timeline score=createTime member=videoID
      ZRemRangeByRank (保留最近 1000 条)
```

通过 Outbox 保证：视频写入数据库 → Feed 时间线更新，不会丢。

---

## 第七步：读 dlx.go — 死信队列

**路径**: `internal/middleware/rabbitmq/dlx.go`

### 什么是死信队列？

当消息满足以下任一条件时，会被转发到死信交换机（DLX）：
1. 消息被消费者显式拒绝（`Nack` 且 `requeue=false`）
2. 消息在队列中过期（TTL 到期）
3. 队列满了，最早的消息被挤出

### 常量定义

```go
const (
    DLXExchange   = "dlx.events"   // 死信交换机
    MaxRetryCount = 3              // 最大重试次数
)
```

### DeclareDLX — 为每个队列声明对应的死信队列

```go
func DeclareDLX(ch *amqp.Channel, queueName string) error {
    if ch == nil { return nil }

    // 1. 声明死信交换机
    ch.ExchangeDeclare(DLXExchange, "topic", true, false, false, false, nil)

    // 2. 为当前队列创建对应的死信队列: "like.events.dlx"
    dlxQueue := queueName + ".dlx"
    ch.QueueDeclare(dlxQueue, true, false, false, false, nil)

    // 3. ★ "#" 绑定 → 接收所有路由到 DLX 的消息
    ch.QueueBind(dlxQueue, "#", DLXExchange, false, nil)

    return nil
}
```

**`#` 的含义**：匹配所有 routing key。死信队列不关心原始 routing key 是什么，全部接收。

### 死信队列体系

每个业务队列都有一个对应的 DLX 队列：

| 业务队列 | DLX 队列 | 存什么 |
|---------|---------|--------|
| `like.events` | `like.events.dlx` | 处理失败的点赞消息 |
| `comment.events` | `comment.events.dlx` | 处理失败的评论消息 |
| `social.events` | `social.events.dlx` | 处理失败的关注消息 |
| `video.popularity.events` | `video.popularity.events.dlx` | 处理失败的热度消息 |
| `video.timeline.update.queue` | `video.timeline.update.queue.dlx` | 处理失败的时间线消息 |

### GetRetryCount — 获取当前消息已重试次数

```go
func GetRetryCount(d amqp.Delivery) int {
    // RabbitMQ 自动在消息 header 中添加 x-death 字段
    // 记录了消息被"杀死"（拒绝/过期）的历史
    deaths, ok := d.Headers["x-death"].([]interface{})
    if !ok || len(deaths) == 0 {
        return 0  // 第一次消费
    }

    death, ok := deaths[0].(amqp.Table)
    if !ok {
        return 0
    }

    count, ok := death["count"].(int64)
    if !ok {
        return 0
    }

    return int(count)
}
```

**`x-death` header** 是 RabbitMQ 自动维护的，不需要手动设置。每次消息被拒绝或过期时，RabbitMQ 会在重新投递前更新这个字段。

### 重试逻辑（在 Worker 中使用）

每篇 Worker 的 `handleDelivery` 都用同样的模板：

```go
func (w *XXXWorker) handleDelivery(ctx context.Context, d amqp.Delivery) {
    if err := w.process(ctx, d.Body); err != nil {
        retryCount := rabbitmq.GetRetryCount(d)

        if retryCount >= rabbitmq.MaxRetryCount {  // 已经重试 3 次了
            log.Printf("max retries exceeded (%d), moving to DLX: %v", retryCount, err)
            _ = d.Ack(false)  // ★ Ack → 告诉 RabbitMQ 这条消息"已消费"
                              //    RabbitMQ 会把它转到 DLX（因为设置了 x-dead-letter-exchange）
            return
        }

        // 还没到最大次数 → Nack 并重新入队
        log.Printf("failed (retry %d/%d): %v", retryCount+1, MaxRetryCount, err)
        _ = d.Nack(false, true)   // requeue=true → 放回队列头部，稍后重新投递
        return
    }

    // 处理成功 → Ack
    _ = d.Ack(false)
}
```

**Ack vs Nack 的语义**：

| 操作 | 含义 | 消息去哪了 |
|------|------|-----------|
| `Ack` | 已确认消费（成功或达到最大重试） | 从队列删除（如果在 DLX 设置下，超过重试的会进 DLX） |
| `Nack(requeue=true)` | 消费失败，重新入队 | 放回队列头部 |
| `Nack(requeue=false)` | 消费失败，不入队 | 进入 DLX（如果设置了） |

---

## 第八步：在 router.go 中看额外队列的声明

除了 5 种 MQ 声明的拓扑，router.go 中还为通知声明了额外的队列：

```go
// router.go 中的通知队列声明
rmq.DeclareTopic("like.events", "notification.like", "like.like")
rmq.DeclareTopic("comment.events", "notification.comment", "comment.publish")
rmq.DeclareTopic("social.events", "notification.social", "social.follow")
```

**这意味着同一个 Exchange 下有多个队列接收消息**：

```
like.events Exchange
  ├─→ like.events Queue（binding: "like.*"）
  │     → LikeWorker 消费（写库）
  │
  └─→ notification.like Queue（binding: "like.like"）
        → NotificationWorker 消费（发通知）
```

RabbitMQ 的 Topic Exchange 会把消息**复制**到所有匹配的队列，而不是只发给一个。所以 `like.events` 下的两个队列都会收到 `routingKey="like.like"` 的消息，但各自独立消费。

---

## 完整拓扑全景图

```
┌──────────────────────────────────────────────────────────────────────┐
│                         RabbitMQ 拓扑                                 │
├───────────────┬──────────────┬───────────────────┬───────────────────┤
│ Exchange      │ Binding Key  │ Queue             │ 对应的 DLX Queue  │
├───────────────┼──────────────┼───────────────────┼───────────────────┤
│ like.events   │ like.*       │ like.events       │ like.events.dlx   │
│ like.events   │ like.like    │ notification.like │ notification.like │
│               │              │                   │ .dlx              │
│ comment.events│ comment.*    │ comment.events    │ comment.events    │
│               │              │                   │ .dlx              │
│ comment.events│ comment.     │ notification.     │ notification.     │
│               │ publish      │ comment           │ comment.dlx       │
│ social.events │ social.*     │ social.events     │ social.events.dlx │
│ social.events │ social.follow│ notification.     │ notification.     │
│               │              │ social            │ social.dlx        │
│ video.        │ video.       │ video.popularity. │ video.popularity. │
│ popularity.   │ popularity.* │ events            │ events.dlx        │
│ events        │              │                   │                   │
│ video.        │ video.       │ video.timeline.   │ video.timeline.   │
│ timeline.     │ timeline.*   │ update.queue      │ update.queue.dlx  │
│ events        │              │                   │                   │
│ dlx.events    │ #            │ like.events.dlx   │ -                 │
│               │              │ comment.events.dlx│                   │
│               │              │ social.events.dlx │                   │
│               │              │ video.popularity. │                   │
│               │              │ events.dlx        │                   │
│               │              │ video.timeline.   │                   │
│               │              │ update.queue.dlx  │                   │
└───────────────┴──────────────┴───────────────────┴───────────────────┘
```

### 生产者和消费者对应关系

```
生产者（谁发消息）             → Exchange              → 消费者（谁处理）
────────────────────────────────────────────────────────────────────
LikeMQ.Like()           → like.events           → LikeWorker (写库)
LikeMQ.Unlike()         → like.events           → LikeWorker
                            like.events           → NotificationWorker (发通知)
CommentMQ.Publish()     → comment.events        → CommentWorker (写库)
CommentMQ.Delete()      → comment.events        → CommentWorker
                            comment.events        → NotificationWorker (发通知)
SocialMQ.Follow()       → social.events         → SocialWorker (写库)
SocialMQ.UnFollow()     → social.events         → SocialWorker
                            social.events         → NotificationWorker (发通知)
PopularityMQ.Update()   → video.popularity.*    → PopularityWorker (更新 Redis)
TimelineMQ.Publish()    → video.timeline.*      → Timeline Consumer (更新 ZSET)
```

---

## Part 6 自测题

1. Connection 和 Channel 有什么区别？为什么可以一个 Connection 上开多个 Channel？
2. `DeliveryMode: Persistent` 的作用是什么？如果没有这个设置消息会丢吗？
3. `bindingKey = "like.*"` 匹配哪些 routing key？不匹配哪些？
4. LikeMQ 和 PopularityMQ 有什么区别？一个是命令一个是事件——这意味着什么？
5. 死信队列解决什么问题？消息在什么情况下进入 DLX？
6. `GetRetryCount` 通过什么判断重试次数？`x-death` header 是谁添加的？
7. `d.Ack(false)` 和 `d.Nack(false, true)` 的区别是什么？
8. 同一个 Exchange 下为什么可以绑多个 Queue？它们收到的消息一样吗？
9. CommentEvent 中有 `omitempty` 标签，为什么 publish 和 delete 事件用不同的字段？
10. 如果一条"坏消息"（JSON 格式错误）进入队列，会发生什么？
