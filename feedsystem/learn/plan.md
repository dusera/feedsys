# FeedSystem 阅读计划

## 前置知识

在开始阅读代码之前，需要了解以下概念。

### Go 语言基础

| 概念 | 一句话解释 | 代码中哪里用到 |
|------|-----------|---------------|
| `package` | Go 的代码组织单位，每个 `.go` 文件第一行声明它属于哪个包 | 所有文件 |
| `import` | 引入其他包的代码 | 所有文件开头 |
| `struct` | 结构体，类似"自定义的数据类型"，把多个字段组合在一起 | 所有 `entity.go` |
| `func (s *Service) Do()` | 方法，给某个 struct 绑定的函数 | 所有 `service.go` |
| `interface` | 接口，只定义"能做什么"，不定义"怎么做" | repo 层 |
| `error` | Go 的错误处理方式，函数返回值里带着 error | 到处都有 |
| `*` 和 `&` | 指针。`*T` 是指向 T 类型的指针，`&x` 是取 x 的地址 | 到处都有 |

### Gin 框架基础

Gin 是本项目使用的 Web 框架。你需要理解这几个核心概念：

**1. 路由 (Route)**
```go
r := gin.Default()                          // 创建 Gin 引擎
r.POST("/account/login", handler.Login)    // 注册路由: POST /account/login → 调 handler.Login
r.GET("/video/list", handler.ListVideo)    // GET 请求
r.Run(":8080")                              // 启动服务器，监听 8080 端口
```

**2. 上下文 (Context)**
```go
func (h *Handler) Login(c *gin.Context) {  // c 就是上下文，贯穿整个请求生命周期
    c.ShouldBindJSON(&req)                  // 从请求 Body 解析 JSON
    accountID := c.Get("accountID")         // 读取中间件存入的值
    c.JSON(200, response)                   // 返回 JSON 响应
    c.AbortWithStatusJSON(401, ...)        // 中止并返回错误
}
```

**3. 路由分组 (Group)**
```go
publicGroup := r.Group("/account")                    // 公开路由组
publicGroup.POST("/login", handler.Login)

protectedGroup := r.Group("/video")                   // 需要登录的路由组
protectedGroup.Use(jwt.JWTAuth(...))                  //   ↑ 组级别的中间件
protectedGroup.POST("/upload", handler.UploadVideo)
```

**4. 中间件 (Middleware)**
```go
func SomeMiddleware() gin.HandlerFunc {
    return func(c *gin.Context) {
        // 请求到达 Handler 之前执行
        c.Next()           // 放行，调用下一个中间件或 Handler
        // Handler 执行完之后回到这里
    }
}
```
执行顺序：`请求 → Middleware1 → Middleware2 → Handler → Middleware2 → Middleware1 → 响应`

### GORM 基础

GORM 是本项目使用的 Go ORM（对象关系映射）。类比：你写 Go 代码操控 struct，GORM 自动翻译成 SQL。

```go
// 定义模型 = 定义数据库表
type Account struct {
    ID       uint   `gorm:"primaryKey"`
    Username string `gorm:"unique"`
    Password string `json:"-"`          // json:"-" 表示返回 JSON 时忽略此字段
}

// CRUD 操作
db.Create(&account)                     // INSERT
db.First(&account, id)                  // SELECT ... WHERE id = ?
db.Where("username = ?", name).Find(&accounts)  // SELECT ... WHERE username = ?
db.Save(&account)                       // UPDATE
db.Delete(&account)                     // DELETE

// 事务
db.Transaction(func(tx *gorm.DB) error {
    tx.Create(&video)
    tx.Create(&outboxMsg)
    return nil  // 返回 nil 提交，返回 error 回滚
})
```

### Redis 基础

```go
SET key value           // 存字符串
GET key                 // 取字符串
SET key value EX 60     // 存字符串，60 秒后过期
ZADD key score member   // 存有序集合（按 score 排序）
ZREVRANGE key 0 19      // 取 score 最高的 20 条
ZINCRBY key N member    // member 的 score +N
DEL key                 // 删除
```

### RabbitMQ 基础

```
Producer → Exchange → Queue → Consumer
(发消息)   (交换机)   (队列)   (收消息)

Exchange 类型:
  - topic: 按路由键模式匹配（本项目使用的方式）
    例如: bindingKey = "video.*" 匹配 "video.published"、"video.deleted"

死信队列 (DLX): 消息处理失败后自动转发到死信队列，防止丢失
```

### 项目中用到的代码约定

| 约定 | 示例 | 含义 |
|------|------|------|
| `json:"field_name"` | `json:"username"` | JSON 序列化时的字段名 |
| `json:"-"` | `json:"-"` | 忽略此字段，不输出到 JSON |
| `gorm:"primaryKey"` | 主键 | 数据库主键 |
| `gorm:"unique"` | 唯一约束 | 此列值不能重复 |
| `gorm:"index"` | 索引 | 加速此列的查询 |
| `gorm:"not null"` | 非空 | 此列不能为 NULL |
| `gorm:"autoCreateTime"` | 自动创建时间 | 插入时自动填当前时间 |

---

## 阅读计划：10 个阶段（含详细讲解文件）

> 每个阶段都有对应的 `partN.md` 逐文件详解。建议阅读顺序：先看本 plan 了解概要，再打开对应的 part 文件逐行精读代码。

| 阶段 | Part 文件 | 阅读用时 |
|------|----------|---------|
| 1~3: 基础设施 + account + JWT | `part1.md` | ~2 小时 |
| 4: social 模块 | `part2.md` | ~1 小时 |
| 5: 限流与 Redis | `part3.md` | ~1 小时 |
| 6: video 模块 | `part4.md` | ~2 小时 |
| 7: like & comment | `part5.md` | ~1.5 小时 |
| 8: MQ 体系 | `part6.md` | ~1.5 小时 |
| 9: Worker 后台任务 | `part7.md` | ~1.5 小时 |
| 10a: Feed 基础查询 | `part8.md` | ~1 小时 |
| 10b: Feed 缓存策略 | `part9.md` | ~2 小时 |
| 总结: 架构全景回顾 | `part10.md` | ~0.5 小时 |

### 阶段 1 — 基础设施（了解骨架）

**复杂度**: ★☆☆☆☆

**目标**: 知道项目是怎么启动的，有哪些模块和表。

| 文件 | 看什么 |
|------|--------|
| `internal/config/loadconfig.go` | 配置结构体定义、从 YAML 加载、环境变量覆盖、默认值 |
| `internal/db/db.go` | 数据库连接、AutoMigrate 自动建表（从这里看到所有数据表） |
| `internal/http/router.go` | 扫一遍全部路由，了解有哪些 API 模块（先不用深入） |

**读完后回答**: 这个项目有哪几个业务模块？每个模块对应什么 URL 前缀？

---

### 阶段 2 — account 模块（最简单的完整链路）

**复杂度**: ★★☆☆☆

**目标**: 掌握三层架构（Entity → Repo → Service → Handler）的标准写法。

| 文件 | 看什么 |
|------|--------|
| `internal/account/entity.go` | Account 结构体、各种 Request/Response 结构体 |
| `internal/auth/jwt.go` | Token 的生成和解析 |
| `internal/account/repo.go` | 数据库操作的封装：按 ID 查、按用户名查、创建、更新 |
| `internal/account/service.go` | 业务逻辑：注册校验、密码加密、登录验证、Token 管理 |
| `internal/account/handler.go` | HTTP 层的参数解析和响应组装 |

**重点关注的写法**:
- 密码用 `bcrypt` 加密（绝对不能存明文）
- 登录成功生成两个 Token：`Token`（短期有效）和 `RefreshToken`（长期有效，用来换新 Token）
- Handler 中 `c.Get("accountID")` 是从 JWT 中间件拿当前用户 ID 的标准方式

**读完后回答**: 如果要加一个"用邮箱注册"，需要改哪几个文件？

---

### 阶段 3 — JWT 认证中间件

**复杂度**: ★★☆☆☆

**目标**: 理解中间件的工作原理。

| 文件 | 看什么 |
|------|--------|
| `internal/middleware/jwt/jwt.go` | 两种认证中间件的完整流程 |

**重点理解的逻辑**:
1. 从 `Authorization: Bearer <token>` 头提取 Token
2. 解析 Token 获取 AccountID
3. 先查 Redis 校验 Token 是否有效（快）
4. Redis 挂了则降级查 MySQL（兜底）
5. `JWTAuth`（强制登录）vs `SoftJWTAuth`（可选登录，游客也能访问）的区别

**读完后回答**: `JWTAuth` 和 `SoftJWTAuth` 的区别是什么？什么场景用哪个？

---

### 阶段 4 — social 模块（多对多关系）

**复杂度**: ★★☆☆☆

**目标**: 看"关注/取关"这种双主体关系怎么建模。

| 文件 | 看什么 |
|------|--------|
| `internal/social/entity.go` | 联合唯一索引 `idx_social_follower_vlogger` |
| `internal/social/repo.go` | 关注增删、查询粉丝列表、查询关注列表、计数 |
| `internal/social/service.go` | 校验不能关注自己、不能重复关注、通过 MQ 异步写入 |
| `internal/social/handler.go` | 参数解析 + 调用 Service |

**重点关注的写法**:
- FollowerID + VloggerID 组成**联合唯一索引**，保证不会出现重复关注
- 关注操作是写入 MQ 而不是直接写库（异步解耦）

**读完后回答**: 如果两个人同时互相关注，数据库层面如何保证数据不会错？

---

### 阶段 5 — 限流和 Redis 基础

**复杂度**: ★★★☆☆

**目标**: 理解 Redis 在项目中的角色。

| 文件 | 看什么 |
|------|--------|
| `internal/middleware/ratelimit/ratelimit.go` | 固定窗口限流算法 |
| `internal/middleware/redis/redis.go` | Redis 客户端初始化和连接 |
| `internal/middleware/redis/cache.go` | GET/SET/DEL/Lock/Unlock/Key 等封装 |
| `internal/middleware/redis/zset.go` | ZADD/ZREVRANGE/ZREVRANGEBYSCORE 等有序集合操作 |

**重点理解的逻辑**:
- 限流：用 Redis 的自增命令 + 过期时间实现"每分钟最多 N 次"
- 两种限流维度：`KeyByIP`（按请求 IP 限流）vs `KeyByAccount`（按用户 ID 限流）
- Cache 层的 Key 命名规范：`模块:子模块:%d占位符` 如 `video:detail:id=123`

**读完后回答**: 为什么登录接口用 IP 限流，而点赞接口用用户 ID 限流？

---

### 阶段 6 — video 模块（事务 + Outbox 模式）

**复杂度**: ★★★☆☆

**目标**: 理解数据库事务和 Outbox 模式如何保证数据一致性。

| 文件 | 看什么 |
|------|--------|
| `internal/video/video_entity.go` | Video、OutboxMsg 结构体 |
| `internal/video/tag_entity.go` | Tag、VideoTag 结构体（多对多标签系统） |
| `internal/video/video_repo.go` | 视频的 CRUD + 计数查询 |
| `internal/video/video_service.go` | **Publish** 函数的事务逻辑（★核心） |
| `internal/video/video_handler.go` | 视频上传、发布、查询的处理 |

**重点看的代码** — `Publish` 函数的事务：
```go
db.Transaction(func(tx *gorm.DB) error {
    tx.Create(&video)       // ① 写视频记录
    tx.Create(&outboxMsg)   // ② 同时写一条 outbox 消息
    // ③ 提取标签写入
    // 返回 nil → 提交（① ② ③ 要么全成功，要么全失败）
})
```

**读完后回答**: 如果把"写视频"和"发 MQ 消息"分开做，中间崩溃了会有什么问题？

---

### 阶段 7 — like 和 comment（异步写入 + 热度联动）

**复杂度**: ★★★☆☆

**目标**: 理解点赞不只是写一条数据，还要更新热度和触发通知。

| 文件 | 看什么 |
|------|--------|
| `internal/video/like_entity.go` | Like 结构体和请求体 |
| `internal/video/like_repo.go` | 点赞 CRUD + 批量查询是否点赞 |
| `internal/video/like_service.go` | 点赞后同时发送 likeMQ + popularityMQ |
| `internal/video/like_handler.go` | 点赞/取消赞/是否点赞/我的赞列表 |
| `internal/video/comment_entity.go` | Comment 结构体 |
| `internal/video/comment_repo.go` | 评论 CRUD |
| `internal/video/comment_service.go` | 评论后同时发送 commentMQ + popularityMQ |
| `internal/video/comment_handler.go` | 评论发布/删除/列表 |
| `internal/video/popularity_cache.go` | 热度值的 Redis 缓存更新策略 |

**重点看的逻辑**:
- 点赞一条操作触发两条消息：`likeMQ`（异步写库）+ `popularityMQ`（更新热度）
- 热度 = f(点赞数, 评论数, 时间衰减)，更新到 Redis ZSET + MySQL
- 取消点赞时 LikeRepository 的 Delete 是物理删除还是软删除

**读完后回答**: 用户连续点赞-取消赞-再点赞，MQ 消息的时序如何保证最终一致？

---

### 阶段 8 — 消息队列体系

**复杂度**: ★★★★☆

**目标**: 理解整个消息体系的拓扑结构和容错机制。

| 文件 | 看什么 |
|------|--------|
| `internal/middleware/rabbitmq/rabbitMQ.go` | RabbitMQ 连接、Topic 声明、消息发送封装 |
| `internal/middleware/rabbitmq/likeMQ.go` | LikeMQ 的消息格式和发送方法 |
| `internal/middleware/rabbitmq/commentMQ.go` | CommentMQ |
| `internal/middleware/rabbitmq/socialMQ.go` | SocialMQ |
| `internal/middleware/rabbitmq/popularityMQ.go` | PopularityMQ |
| `internal/middleware/rabbitmq/timelineMQ.go` | TimelineMQ（Feed 时间线更新） |
| `internal/middleware/rabbitmq/dlx.go` | 死信队列的定义和处理 |

**重点理解**:
- Topic Exchange 的路由规则：`bindingKey = "like.*"` 匹配 `like.like`、`like.unlike`
- 每条消息标记 `Persistent`，RabbitMQ 重启后消息不丢
- 死信队列：消息被拒绝或超时后进入 DLX，不会直接丢弃

**消息流转全貌**:
```
用户操作            API 服务                      RabbitMQ                  Worker 服务
────────           ────────                      ────────                  ──────────
点赞    → LikeMQ.Publish → "like.events" exchange → "like.events" queue  → LikeWorker
评论    → CommentMQ.Publish → "comment.events"     → "comment.events"    → CommentWorker
关注    → SocialMQ.Publish → "social.events"       → "social.events"     → SocialWorker
任何互动 → PopularityMQ.Update → "video.popularity.events" → popularity → PopularityWorker
发布视频 → OutboxWorker 轮询 → "video.timeline.update"      → timeline  → TimelineWorker
```

**读完后回答**: 如果 RabbitMQ 挂了，这个项目会怎样？哪些功能还能用，哪些不行？

---

### 阶段 9 — Worker 和后台任务

**复杂度**: ★★★★☆

**目标**: 理解 Worker 怎么消费消息，以及异步链路如何闭合。

| 文件 | 看什么 |
|------|--------|
| `cmd/worker/main.go` | ★ 核心 — Worker 程序的完整启动流程和 RabbitMQ 拓扑声明 |
| `internal/worker/socialworker.go` | 从 social 队列消费，调 Repo 写库 |
| `internal/worker/likeworker.go` | 从 like 队列消费，批量写入防抖 |
| `internal/worker/commentworker.go` | 从 comment 队列消费 |
| `internal/worker/popularityworker.go` | 从 popularity 队列消费，更新 Redis ZSET + MySQL |
| `internal/worker/outboxworker.go` | 定期轮询 outbox 表 → 发 MQ 消息 → 标为 done |
| `internal/worker/notificationworker.go` | 消费通知消息 → 查数据库拼通知 → 推送给 SSE |
| `internal/worker/ssehub.go` | SSE 连接管理：注册客户端、广播消息、心跳保活 |

**重点看 `cmd/worker/main.go` 中的**:
- `connectWithRetry`：指数退避重连（1s → 2s → 4s → 8s...最大 30s）
- Topology 声明：每个 Worker 的 Exchange + Queue + Binding
- `Qos(50, 0, false)`：每次最多取 50 条消息，处理完再取新的
- 优雅退出：监听 `SIGTERM` 信号，不丢正在处理的消息

**读完后回答**: OutboxWorker 的轮询间隔是多少？如果一条消息处理失败了会发生什么？

---

### 阶段 10 — Feed 流（最复杂的查询逻辑）

**复杂度**: ★★★★★

**目标**: 理解大数据量下的多级缓存策略和游标分页。

| 文件 | 看什么 |
|------|--------|
| `internal/feed/entity.go` | Feed 的请求/响应体，特别是游标分页的设计 |
| `internal/feed/repo.go` | 各种排序查询 + 关注流查询 |
| `internal/feed/service.go` | ★ 整个项目最难的文件 |
| `internal/feed/handler.go` | 参数解析 + 调用 Service |

**核心知识点逐一拆解**:

**① 三级缓存** (`GetVideoByIDs`):
```
请求 → L1 本地内存 (3s TTL) → L2 Redis (1h TTL) → L3 MySQL
       ←              回写               ←       回写
```

**② 冷热分离** (`ListLatest`):
```
Redis ZSET 存的是最近发布的视频 ID + 时间戳 score
  - 用户请求时间 > ZSET 最老时间 → 热数据，查 Redis
  - 用户请求时间 ≤ ZSET 最老时间 → 冷数据，降级 MySQL
  - 刚好跨边界（Redis 不够一页）→ Redis + MySQL 拼接
```

**③ 游标分页** (替代传统的 `OFFSET/LIMIT`):
```
第一页: 传 limit=20, latestTime=0
      返回 20 条 + nextTime=1715932800000
第二页: 传 limit=20, latestTime=1715932800000
      返回"比这个时间更早"的 20 条
```
为什么要用游标不用 offset？因为 `OFFSET 100000` 时数据库需要跳过 10 万行，性能极差。游标用索引直接定位。

**④ 防击穿**：
- `singleflight`：合并同一时刻的重复请求，只执行一次
- Redis 分布式锁：多个服务实例竞争锁，拿到锁的负责查库回写缓存

**⑤ 热度榜** (`ListByPopularity`):
```
每分钟生成一个 ZSET: hot:video:1m:202605171435
查热度榜时合并最近 60 个分钟窗口: ZUnionStore 60个key
合并结果存为快照: hot:video:merge:1m:202605171435
翻页在同一个快照上分页（保证一致性）
```

**读完后回答**: 
1. 为什么热度榜要合并 60 个分钟窗口而不是直接用一个全局 ZSET？
2. 如果 L1、L2 同时挂了，用户还能刷 Feed 吗？

---

## 阅读节奏建议

```
第 1 周: 阶段 1-2-3   (基础设施 + account + JWT)
第 2 周: 阶段 4-5     (social + 限流/Redis)
第 3 周: 阶段 6-7     (video + like + comment)
第 4 周: 阶段 8-9     (MQ 体系 + Worker)
第 5 周: 阶段 10      (Feed 流，慢慢啃)
```

## 检验标准

每个阶段读完，问自己这个问题：

> "如果我要新加一个功能，需要在哪些文件里写代码？"

| 功能 | 涉及的模块 |
|------|-----------|
| 用户收藏视频 | account(不改)/video(不改)/social(不改) — 新建 favorite 模块 |
| 视频分享到外部 | video entity + handler + service |
| 添加话题挑战 | 改造 tag 系统，新建 challenge 模块 |
| 举报功能 | 新建 report 模块 + notification worker |

能准确说出每个功能需要改哪些文件、新增哪些文件，说明真正理解了架构。
