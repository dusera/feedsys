# Part 10: 架构全景回顾与进阶方向

> 总结篇。读完前 9 个 Part 后，这里把所有知识点串成一张完整的图，讨论项目的优缺点和可以改进的地方，以及后续的学习方向。

---

## 一、架构全景图

### 进程架构

```
┌─────────────────────────────────────────────────────┐
│                    Nginx / CDN                       │
│         (静态文件服务 + 反向代理 + HTTPS)              │
└────────┬────────────────────────────┬───────────────┘
         │                            │
         ▼                            ▼
┌──────────────────┐       ┌──────────────────┐
│   API Service    │       │  Worker Service  │
│   cmd/main.go    │       │ cmd/worker/main  │
│   (端口 8080)    │       │  (后台进程)      │
└───┬────┬────┬────┘       └──┬────┬────┬────┘
    │    │    │              │    │    │
    ▼    ▼    ▼              ▼    ▼    ▼
┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐ ┌──────┐
│MySQL │ │Redis │ │ RMQ  │ │MySQL │ │Redis │ │ RMQ  │
│(GORM)│ │(go-  │ │      │ │(GORM)│ │(go-  │ │      │
│      │ │redis)│ │      │ │      │ │redis)│ │      │
└──────┘ └──────┘ └──────┘ └──────┘ └──────┘ └──────┘
```

两个独立进程，共享同一套 MySQL/Redis/RabbitMQ。API 进程处理 HTTP 请求，Worker 进程消费消息队列。

---

## 二、完整数据流

### 写入路径（用户做什么操作）

```
用户注册/登录:
  POST /account/register → AccountHandler → AccountService → MySQL(accounts)
                          → 生成 JWT Token → 写入 Redis(account:ID)

发布视频:
  POST /video/publish → VideoHandler → VideoService.Publish()
    → 事务: INSERT videos + INSERT outbox_msgs + INSERT tags
    → OutboxWorker(每1秒轮询) → TimelineMQ → TimelineConsumer → ZADD Redis ZSET

点赞:
  POST /like/like → LikeHandler → LikeService.Like()
    ├→ likeMQ.Like() → RabbitMQ → LikeWorker → MySQL(likes + likes_count+1 + popularity+1)
    ├→ popularityMQ.Update() → RabbitMQ → PopularityWorker → Redis(ZINCRBY + invalidate cache)
    └→ (MQ失败) 事务直接写 MySQL + 直接写 Redis

评论:
  POST /comment/publish → CommentHandler → CommentService.Publish()
    ├→ commentMQ.Publish() → RabbitMQ → CommentWorker → MySQL(comments + popularity+1)
    ├→ popularityMQ.Update() → RabbitMQ → PopularityWorker → Redis
    ├→ notifyMentions() → MySQL(notifications) → SSEHub.Push()
    └→ (MQ失败) 事务直接写 MySQL + 直接写 Redis

关注:
  POST /social/follow → SocialHandler → SocialService.Follow()
    ├→ socialMQ.Follow() → RabbitMQ → SocialWorker → MySQL (1062 幂等)
    └→ repo.Follow() → MySQL (双写兜底)
```

### 读取路径（用户看到什么）

```
刷 Feed（按时间）:
  POST /feed/listLatest → FeedHandler → FeedService.ListLatest()
    ├→ 热数据: ZREVRANGEBYSCORE feed:global_timeline
    │   └→ GetVideoByIDs → L1(go-cache, 3s) → L2(Redis, 24h) → L3(MySQL)
    ├→ 冷数据: MySQL 直接 ListLatest (走 idx_videos_create_time 索引)
    └→ buildFeedVideos → BatchGetLiked (个性化 is_liked 状态)

刷 Feed（按热度）:
  POST /feed/listByPopularity → FeedHandler → FeedService.ListByPopularity()
    ├→ 合并 60 个分钟热度窗口: ZUnionStore(60 keys, "SUM")
    ├→ 快照分页: ZRevRange (同一 as_of 内翻页使用同一快照)
    └→ GetByIDs → buildFeedVideos

刷 Feed（关注流）:
  POST /feed/listByFollowing → FeedHandler → FeedService.ListByFollowing()
    ├→ Redis 缓存 (key 含 accountID，个性化)
    ├→ 缓存未命中 → 分布式锁 → MySQL 子查询 → 回写 Redis
    └→ buildFeedVideos

看视频详情:
  POST /video/getDetail → VideoHandler → VideoService.GetDetail()
    ├→ Redis 缓存命中 → 直接返回
    ├→ 缓存未命中 → 分布式锁 → MySQL → 回写 Redis
    └→ (缓冲击穿时) 等 100ms 轮询缓存

JWT 验证:
  每个需要登录的请求:
    ├→ auth.ParseToken(token) → 验证签名 + 过期时间
    ├→ Redis: GET account:ID == token? → 匹配则放行
    └→ Redis 不可用 → MySQL: accounts.token == token? → 匹配则放行 + 回写 Redis
```

### 通知路径

```
点赞/评论/关注 触发 → MQ 消息 → NotificationWorker
  ├→ INSERT notifications 表
  └→ SSEHub.Push(userID, notification)
      └→ SSEHandler → 逐通道广播 → 客户端 EventSource 收到事件
```

---

## 三、项目技术亮点总结

### 1. 三层架构一致

每个业务模块（account/video/social/feed/message）都遵循 `Entity → Repo → Service → Handler` 四层。依赖方向单向：

```
Handler → Service → Repository → Entity
  ↓         ↓          ↓
 HTTP    业务逻辑    数据库操作    数据结构
```

### 2. 优雅降级

**每个外部依赖都是可选的**。代码中遍布 `if xxx != nil` 模式：

```go
if cache != nil {
    // Redis 可用 → 使用缓存
} else {
    // Redis 不可用 → 查数据库
}

if rmq != nil {
    // RabbitMQ 可用 → 异步处理
} else {
    // RabbitMQ 不可用 → 同步兜底
}
```

降级后的行为：

| 依赖 | 不可用时 | 后果 |
|------|---------|------|
| MySQL | 服务启动失败 | 致命（数据必须落盘） |
| Redis | cache = nil | 缓存失效，全走 MySQL，速度变慢但不影响功能 |
| RabbitMQ | rmq = nil | 异步变同步，响应变慢但不影响功能 |

### 3. Outbox 模式保证一致性

发布视频时，视频记录和 Outbox 消息在同一个事务中写入：
```
Transaction {
    INSERT INTO videos (...);
    INSERT INTO outbox_msgs (video_id, status='pending');
}
→ COMMIT (两条记录同时生效)

OutboxPoller (独立轮询):
    SELECT * FROM outbox_msgs WHERE status = 'pending';
    → TimelineMQ.PublishVideo();
    → DELETE FROM outbox_msgs WHERE id = ?;
```

这样发布视频和更新 Feed 时间线之间的"断档"被 Outbox 补上了。

### 4. 多级缓存策略

```
热点访问路径:
  L1 内存 → L2 Redis → L3 MySQL

防击穿:
  singleflight (合并相同 key 的并发请求)
  分布式锁 (多实例互斥重建缓存)

冷热分离:
  ZSET 存热数据（最近 1000 条）→ Redis 查
  更早的数据（冷数据）→ MySQL 查
```

### 5. 幂等设计

所有写入操作都考虑了重复执行：
- **Like**: 联合唯一索引 `(video_id, account_id)` + `LikeIgnoreDuplicate(捕获 1062)`
- **Social**: 联合唯一索引 `(follower_id, vlogger_id)` + 捕获 1062
- **LikeCount**: `GREATEST(likes_count + delta, 0)` 防负数
- **Worker 消息**: 重试 3 次后进入 DLX（不丢不死循环）

### 6. 游标分页替代 offset 分页

Feed 流是高并发分页场景，游标分页保证了**翻到任意深度性能不变**：
```sql
WHERE create_time < 1715932800 ORDER BY create_time DESC LIMIT 20
-- 走索引直接定位，不管游标值是多少，查询时间一样
```

---

## 四、可以改进的地方

### 1. 热度算法过于简单

**现状**：每次点赞/评论 +1 热度，取消 -1。
```go
popularity = likes_count + comments_count  // 简化版
```

**改进方向**：
- **时间衰减**：1 小时前的点赞权重 < 1 分钟前的点赞
- **操作权重**：评论 > 点赞，完播 > 评论
- **用户权重**：高粉丝用户的互动权重更大

实现方式：可以在 PopularityWorker 中应用衰减公式：
```go
// 伪代码
popularity = base_popularity + likes * weight_like + comments * weight_comment
// + 时间衰减: score = score * exp(-lambda * age_in_hours)
```

### 2. 关注流缓存一致性问题

**现状**：关注流缓存了整页结果，TTL 24 小时。

**问题**：如果 A 关注了 B，B 刚发了一个新视频，A 刷关注流在 24 小时内看不到这个新视频。

**改进方向**：
- **推模式**：B 发视频时，遍历 B 的所有粉丝，主动失效他们的关注流缓存
- **混合模式**：最近 1 小时用推模式（实时），更早的用拉模式（缓存 + 分布式锁）

### 3. MQ 双写策略

**现状**：Service 层同时发 MQ 和直接写库。

**问题**：两条路径可能都成功，导致数据库有重复记录（虽然唯一索引兜底）。

**改进方向**：统一用 Outbox 模式——点赞/关注/评论都先写 Outbox 表，再异步投递。

### 4. 限流算法

**现状**：固定窗口计数器，存在边界问题。

**改进方向**：滑动窗口（用 Redis ZSET 记录每次请求的时间戳，判断时只统计最近 N 秒）：
```lua
-- 滑动窗口限流 Lua 脚本
local now = tonumber(ARGV[1])
local window = tonumber(ARGV[2])
local maxRequests = tonumber(ARGV[3])
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)  -- 删除过期记录
local count = redis.call('ZCARD', KEYS[1])
if count < maxRequests then
    redis.call('ZADD', KEYS[1], now, now .. '-' .. math.random())
    return 1  -- 放行
end
return 0  -- 限流
```

### 5. 数据库索引管理

**现状**：依赖 GORM AutoMigrate 自动建索引。

**改进方向**：为高频查询手动评估是否需要复合索引：
- `ListByFollowing` 的子查询 `WHERE follower_id = ?` 走 `idx_social_follower`（已有）
- `ListByTag` 的三表 JOIN 可能需要 `(tag_id, video_id)` 复合索引
- `ListLikesCountWithCursor` 走 `idx_videos_likes_count_id`（已有）

### 6. 测试覆盖

**现状**：只有 3 个测试文件（redis_test, chunk_handler_test, pprof_test），覆盖率很低。

**应该补充的测试**：
- `account/service_test.go` — 注册、登录、改密码
- `video/service_test.go` — Publish 事务、Outbox 消息生成
- `like/service_test.go` — 双通道逻辑、fallback 路径
- `feed/service_test.go` — 冷热分离、缓存回写

---

## 五、如果要继续深入

### 可以在本项目上练习的任务

1. **新加"视频收藏"模块**
   - 类似 like 模块的结构，新建 `internal/favorite/` 包
   - 涉及 entity、repo、service、handler、router
   - 在 Feed 流中增加"我的收藏"过滤选项

2. **改进热度算法**
   - 修改 `PopularityWorker`，引入时间衰减权重
   - 修改 `UpdatePopularityCache`，让不同操作有不同权重

3. **添加滑动窗口限流**
   - 替换 `ratelimit/ratelimit.go`
   - 用 Redis Lua 脚本实现

4. **给核心模块写单元测试**
   - 用 `miniredis` mock Redis（项目已引入）
   - 用 `go-sqlmock` 或 SQLite 内存库 mock MySQL

5. **实现"共同关注"推荐**
   - 查询"用户 A 和用户 B 都关注了谁"
   - `SELECT vlogger_id FROM socials WHERE follower_id IN (A, B) GROUP BY vlogger_id HAVING COUNT(*) = 2`

### 推荐扩展阅读

| 主题 | 关键词 | 与项目关联 |
|------|--------|-----------|
| 分布式事务 | Saga, Outbox, 2PC | Outbox 模式的进一步优化 |
| 缓存策略 | Cache-Aside, Read-Through, Write-Behind, Write-Around | Feed 三级缓存的理论基础 |
| 消息投递语义 | At-Most-Once, At-Least-Once, Exactly-Once | Worker 幂等性为什么必须 |
| 限流算法 | Token Bucket, Leaky Bucket, Sliding Window | 改进限流 |
| 分页模式 | Cursor/Keyset Pagination | Feed 游标分页 |
| 实时推送 | SSE vs WebSocket vs Long Polling | 通知系统 |
| 推荐系统 | Collaborative Filtering, Content-Based | 作为 Feed 的下一步 |

---

## 六、项目文件速查表

| 要找什么功能 | 看哪个文件 |
|------------|-----------|
| 项目入口、启动流程 | `cmd/main.go`, `cmd/worker/main.go` |
| 所有 API 路由 | `internal/http/router.go` |
| 用户注册/登录/改名 | `internal/account/handler.go` → `service.go` → `repo.go` |
| JWT 生成和解析 | `internal/auth/jwt.go` |
| JWT 验证中间件 | `internal/middleware/jwt/jwt.go` |
| 视频发布（事务+Outbox） | `internal/video/video_service.go::Publish` |
| 文件上传 | `internal/video/video_handler.go::UploadVideo` |
| 分片上传（断点续传） | `internal/video/chunk_handler.go` |
| 标签提取 | `internal/video/tag_entity.go::ExtractTags` |
| 点赞/取消赞（双通道） | `internal/video/like_service.go` |
| 评论/@提及 | `internal/video/comment_service.go` |
| 关注/取关 | `internal/social/service.go` |
| Feed 按时间排序 | `internal/feed/service.go::ListLatest` |
| Feed 按热度排序 | `internal/feed/service.go::ListByPopularity` |
| Feed 关注流 | `internal/feed/service.go::ListByFollowing` |
| 三级缓存 | `internal/feed/service.go::GetVideoByIDs` |
| 热度缓存更新 | `internal/video/popularity_cache.go` |
| 限流中间件 | `internal/middleware/ratelimit/ratelimit.go` |
| Redis 操作封装 | `internal/middleware/redis/*` |
| 消息队列封装（5种） | `internal/middleware/rabbitmq/*MQ.go` |
| 死信队列 | `internal/middleware/rabbitmq/dlx.go` |
| 后台 Worker 消费 | `internal/worker/{socialworker,likeworker,...}.go` |
| Outbox 轮询 | `internal/worker/outboxworker.go` |
| SSE 实时通知 | `internal/worker/ssehub.go`, `notificationworker.go` |
| 错误码分类 | `internal/apierror/errors.go` |
| 性能监控 | `internal/observability/pprof.go` |

---

## 恭喜！

如果你从头到尾读完了这 10 个 Part，理解了 80% 以上的内容，你已经掌握了：

- Go Web 开发的标准三层架构（Handler → Service → Repository）
- GORM 数据库操作、事务、索引设计
- Gin 框架的路由、中间件、文件上传、参数绑定
- Redis 做缓存、计数器、排行榜（ZSET）、分布式锁
- RabbitMQ 的 Topic Exchange、死信队列、at-least-once 语义
- JWT 认证、RefreshToken 机制、SoftJWTAuth
- 游标分页 vs offset 分页、复合游标（tiebreaker）
- 三级缓存（L1 内存 → L2 Redis → L3 MySQL）+ 冷热分离
- SSE 实时推送
- Outbox 模式保证分布式事务一致性
- 优雅降级、容错设计、幂等性

**这已经是一个中级 Go 后端工程师的知识面了。** 剩下的是通过实际写代码来巩固这些知识——动手比阅读更重要。建议挑一个练习题（加收藏功能、改进限流、写测试），亲自把这个项目跑起来并修改。
