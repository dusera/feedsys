# Part 3: 限流与 Redis 基础

> 覆盖阶段 5。读完 part3 后你应该能理解：限流算法怎么实现、Redis 的四种角色（缓存/计数器/排行榜/分布式锁）、ZSET 每个命令的具体行为、Lua 脚本为什么能保证原子性、中间件的通用写法。

---

## 为什么在 video 之前学 Redis？

video 模块大量使用 Redis：
- 视频详情缓存（`GET/SET/DEL`）
- 热度榜单（`ZINCRBY/ZUNIONSTORE`）
- 分布式锁（`SETNX/Lua`）

如果不先理解这些 Redis 操作，看 video 代码时会被各种缓存操作淹没。

另外，限流是你能读到的最简单的中间件——只有 70 行代码，非常适合作为"中间件"的入门。限流中间件的代码结构和其他中间件（JWT、SoftJWTAuth）一模一样。

---

## 第一步：读 redis/redis.go — Redis 客户端封装

**路径**: `internal/middleware/redis/redis.go`

打开文件，一共有 116 行。我们逐段拆解。

### Client 结构体

```go
type Client struct {
    rdb       *redis.Client  // 底层 go-redis 库的客户端
    keyPrefix string         // ★ 所有 key 的统一前缀，如 "v1:"
}

const defaultKeyPrefix = "v1:"
```

`keyPrefix` 是什么？——所有 Redis key 的前面都会加上这个前缀。真正的 Redis key = `keyPrefix + 业务 key`：

```
"v1:" + "account:123"              = "v1:account:123"
"v1:" + "video:detail:id=45"       = "v1:video:detail:id=45"
"v1:" + "feed:global_timeline"     = "v1:feed:global_timeline"
"v1:" + "hot:video:1m:202605171435" = "v1:hot:video:1m:202605171435"
```

**为什么需要前缀？**
1. **版本隔离**：未来 v2 API 上线时可以用 `v2:` 前缀，新旧缓存互不干扰
2. **多项目共享**：测试环境和开发环境用同一个 Redis 时，不会覆盖对方的 key
3. **方便清理**：`redis-cli KEYS "v1:*" | xargs redis-cli DEL` 一键清空当前项目的所有缓存
4. **安全**：不会意外删除其他项目的数据

### NewFromEnv — 从配置创建客户端

```go
func NewFromEnv(cfg *config.RedisConfig) (*Client, error) {
    rdb := redis.NewClient(&redis.Options{
        Addr:     cfg.Host + ":" + strconv.Itoa(cfg.Port),  // "localhost:6379"
        Password: cfg.Password,                              // "123456"
        DB:       cfg.DB,  // Redis 数据库编号（0-15），默认 0
    })
    return &Client{rdb: rdb, keyPrefix: defaultKeyPrefix}, nil
}
```

Redis 支持 16 个逻辑数据库（编号 0-15），通过 `SELECT 0` / `SELECT 1` 命令切换。但实际生产中通常不用这个特性——因为 Redis Cluster 模式下不支持多 DB。大部分项目默认用 DB 0。

### Key 方法 — 统一生成 key

```go
func (c *Client) Key(format string, args ...any) string {
    prefix := ""
    if c != nil {
        prefix = c.keyPrefix
    }
    return prefix + fmt.Sprintf(format, args...)
}
```

这个方法是整个 Redis 封装层的**命名入口**。项目中所有 Redis key 都通过它生成，确保前缀一致、格式规范。

调用方代码示例（来自项目中其他文件）：
```go
// account/service.go
c.Key("account:%d", accountID)           // → "v1:account:42"

// video/service.go  
c.Key("video:detail:id=%d", videoID)     // → "v1:video:detail:id=123"

// feed/service.go
c.Key("feed:global_timeline")            // → "v1:feed:global_timeline"
c.Key("hot:video:1m:%s", timeStr)        // → "v1:hot:video:1m:202605171435"
c.Key("feed:listByFollowing:limit=%d:accountID=%d:before=%d", 20, 42, 1000)
// → "v1:feed:listByFollowing:limit=20:accountID=42:before=1000"

// jwt middleware
c.Key("account:%d", claims.AccountID)    // → "v1:account:42"
```

**命名规范的好处**：
- 见名知意：一看 key 就知道是哪个模块的什么数据
- 便于调试：`redis-cli KEYS "v1:video:*"` 找到所有视频相关的缓存
- 防冲突：`account` 和 `video` 模块各用自己的命名空间，不会覆盖

### Ping — 连接检查

```go
func (c *Client) Ping(ctx context.Context) error {
    if c == nil || c.rdb == nil {
        return nil  // 客户端未初始化 = 视为 Redis 不可用，但不报错
    }
    return c.rdb.Ping(ctx).Err()
}
```

在 `main.go` 中的使用：
```go
cache, err := rediscache.NewFromEnv(&cfg.Redis)
pingCtx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
defer cancel()
if err := cache.Ping(pingCtx); err != nil {
    log.Printf("Redis not available (cache disabled): %v", err)
    _ = cache.Close()
    cache = nil  // ← 置空，后续代码通过 if cache != nil 判断
}
```

Ping 超时 300ms——不会因为 Redis 不可用而让整个服务启动变得很慢。

### IsMiss — 判断"缓存未命中"

```go
func IsMiss(err error) bool {
    return err == redis.Nil
}
```

`redis.Nil` 是 go-redis 库定义的特殊错误值，表示 **key 不存在**。它**不是**网络错误、不是权限错误、不是 Redis 宕机。

在代码中的典型用法：
```go
b, err := cache.GetBytes(ctx, key)
if err == nil {
    // 缓存命中
    return parseCache(b)
} else if rediscache.IsMiss(err) {
    // ★ 缓存未命中（正常情况）→ 去数据库查
    return queryDatabase()
} else {
    // ★ Redis 连接失败等真正的错误 → 可能需要降级处理
    log.Printf("Redis error: %v", err)
    return queryDatabase()  // 也降级到查数据库
}
```

区分"缓存没命中"和"Redis 出问题"很重要——前者正常（冷数据），后者需要告警。

---

## 第二步：分布式锁 — Lock / Unlock

### 分布式锁到底是什么？

多个 API 服务实例同时运行。当缓存失效时，如果所有实例都去查数据库然后回写缓存，数据库会被打爆。分布式锁的作用：**同一时刻只允许一个实例去查数据库**，其他实例等它完成后直接用缓存。

```
实例A: 发现缓存过期 → 获取锁 → 成功 → 查DB → 回写缓存 → 释放锁
实例B: 发现缓存过期 → 获取锁 → 失败 → 等待... → 读取A回写的缓存 → 返回
实例C: 发现缓存过期 → 获取锁 → 失败 → 等待... → 读取A回写的缓存 → 返回
```

### Lock — 获取锁

```go
func (c *Client) Lock(ctx context.Context, key string, ttl time.Duration) (token string, ok bool, err error) {
    if c == nil || c.rdb == nil {
        return "", false, nil  // ★ Redis 不可用 → 返回 ok=false，不阻塞业务
    }

    // 1. 生成随机 token（32 字符十六进制），作为"锁的主人凭证"
    token, err = randToken(16)  // 16 字节 → hex 32 字符
    if err != nil {
        return "", false, err
    }

    // 2. SET key token NX EX ttl
    //    NX = 只在 key 不存在时设置（获取锁）
    //    EX = 过期时间（秒）
    ok, err = c.rdb.SetNX(ctx, key, token, ttl).Result()
    return token, ok, err
}
```

`SetNX` = **SET** if **N**ot e**X**ists。这是 Redis 的**原子命令**。Redis 单线程执行模型保证"判断 key 不存在 → 设置 key"是一个不可分割的步骤。

返回三个值：

| 参数 | 含义 | 使用方式 |
|------|------|---------|
| `token` | 随机字符串（32 字符十六进制） | 解锁时传回，Redis 验证"这把锁是不是我的" |
| `ok` | `true` = 加锁成功；`false` = key 已存在（别人持有锁） | 拿到 `ok=true` 的去查数据库 |
| `err` | 网络错误等 | 有 error 时也当作没拿到锁 |

在业务代码中的用法：
```go
token, locked, _ := cache.Lock(ctx, lockKey, 2*time.Second)
if locked {
    defer cache.Unlock(ctx, lockKey, token)
    // 我是唯一执行者 → 查数据库 → 回写缓存
} else {
    // 别人在处理 → 轮询等缓存
}
```

### 为什么需要 token？— 时间窗口攻击

**没有 token 的场景**（不安全）：

```
时间轴:
  0s:  进程A 获取锁，TTL=5s，key="lock:detail:123"
  4s:  进程A 还在查数据库（慢查询）
  5s:  ★ 锁自动过期！Redis 里 key 被删了
  6s:  进程B 获取锁成功（因为 key 不存在了），开始查数据库
  7s:  进程A 查库完毕 → 执行 DEL "lock:detail:123"
       ★ 删掉的是进程B 的锁！进程C 可以获取锁了
       → B 和 C 同时在查库，缓存击穿发生！
```

**有 token 的场景**（安全）：

```
时间轴:
  0s:  进程A 获取锁，token="abc123"，TTL=5s
  5s:  锁自动过期
  6s:  进程B 获取锁，token="xyz789"
  7s:  进程A 执行 Unlock("lock:detail:123", "abc123")
      → Lua 脚本: IF GET(key) == "abc123" → "abc123" != "xyz789" → 不删除
      ★ 进程B 的锁安全！
```

### Unlock — 用 Lua 脚本原子释放

```go
var unlockScript = redis.NewScript(`
if redis.call("GET", KEYS[1]) == ARGV[1] then
  return redis.call("DEL", KEYS[1])
else
  return 0
end
`)

func (c *Client) Unlock(ctx context.Context, key string, token string) error {
    if c == nil || c.rdb == nil {
        return nil
    }
    _, err := unlockScript.Run(ctx, c.rdb, []string{key}, token).Result()
    return err
}
```

**为什么必须用 Lua 脚本，而不是两条命令？**

两条命令的方式有一个原子性间隙：
```go
// ❌ 不安全：
value := GET key        // 进程A: value = "abc123" — 是我的锁！
//    ↑ 这一纳秒之间，锁可能已经过期，进程B 获取了新锁
DEL key                 // 进程A: 删掉了进程B 的锁！
```

Lua 脚本在 Redis 内部**单线程原子执行**——整个脚本从第一行到最后一行执行完毕之前，Redis 不会处理任何其他命令。所以 GET 和 DEL 之间**绝对不会有其他命令插入**。

```lua
-- Lua 脚本逐行解读:
if redis.call("GET", KEYS[1]) == ARGV[1] then  -- KEYS[1] = "lock:detail:123", ARGV[1] = "abc123"
                                                -- 先用 GET 取出当前 key 的 token
                                                -- 和传入的 token 比较
  return redis.call("DEL", KEYS[1])             -- 匹配！说明锁还是我的 → 删除
else
  return 0                                      -- 不匹配！锁已经换主人了 → 不动
end
```

---

## 第三步：限流计数器 — IncrementWithExpire

### 自增并带过期时间

```go
var incrementWithExpireScript = redis.NewScript(`
local count = redis.call("INCR", KEYS[1])
if count == 1 then
  redis.call("PEXPIRE", KEYS[1], ARGV[1])
end
return count
`)

func (c *Client) IncrementWithExpire(ctx context.Context, key string, expire time.Duration) (int64, error) {
    if c == nil || c.rdb == nil {
        return 0, nil  // Redis 不可用 → 返回 0，不阻塞业务
    }
    return incrementWithExpireScript.Run(
        ctx,
        c.rdb,
        []string{key},                // KEYS[1] = "feedsystem:ratelimit:login:192.168.1.1"
        expire.Milliseconds(),        // ARGV[1] = 60000 (1 分钟，毫秒)
    ).Int64()
}
```

**Lua 脚本逐行解读**：

```
第一次请求（key 不存在）:
  INCR key → Redis 自动创建 key，值为 0，然后 +1 → count = 1
  count == 1 → true → PEXPIRE key 60000 (设置 60 秒过期)
  return 1

第二次请求（key 已存在，未过期）:
  INCR key → count = 2
  count == 1 → false (2 != 1) → 跳过，不重新设置过期时间
  return 2

...

第 11 次请求:
  INCR key → count = 11
  count == 1 → false → 跳过
  return 11  → 限流中间件判断 11 > 10 → 429
```

**为什么在 count == 1 时才设置过期时间？**

如果每次都重新设置过期时间（`EXPIRE key 60`），那么窗口会被无限延长：
```
第 1 次: INCR → 1, EXPIRE 60s
第 10 次(第 59 秒): INCR → 10, EXPIRE 60s → 过期时间被重置为 60 秒后！
第 11 次(第 65 秒): INCR → 11 → 本该在新窗口了，但因为第 10 次重置了过期，
                  这个计数器还没清除 → 误判为超限
```

只在第一次设置过期时间 = 窗口严格从"第一个请求"开始计算，60 秒后必定过期。

**为什么用 Lua 脚本而不是两条命令 `INCR` + `EXPIRE`？**

```
// ❌ 不安全：
INCR key        → count = 1 (第一次访问)
// ← 如果进程在这里崩溃（OOM、kill -9、断电）
EXPIRE key 60   → 永远不会执行！
// 结果：这个 key 永远不会过期，计数器一直累加，最终占满 Redis 内存
```

Lua 脚本在 Redis 内部是**原子执行**的。INCR 和 PEXPIRE 要么都生效，要么都不生效（key 都不会被创建）。不存在"只执行了一半"的情况。

---

## 第四步：读 redis/cache.go — 基础缓存操作

**路径**: `internal/middleware/redis/cache.go`

这个文件只有 23 行，是最简单的封装。

```go
// GetBytes — 从缓存读取值（返回原始字节）
func (c *Client) GetBytes(ctx context.Context, key string) ([]byte, error) {
    return c.rdb.Get(ctx, key).Bytes()
}
// Redis: GET v1:video:detail:id=123 → 返回 JSON 字节

// SetBytes — 写入缓存（带过期时间）
func (c *Client) SetBytes(ctx context.Context, key string, value []byte, ttl time.Duration) error {
    return c.rdb.Set(ctx, key, value, ttl).Err()
}
// Redis: SET v1:video:detail:id=123 '{"id":123,...}' EX 300

// Del — 删除缓存
func (c *Client) Del(ctx context.Context, key string) error {
    return c.rdb.Del(ctx, key).Err()
}
// Redis: DEL v1:video:detail:id=123

// MGet — 批量获取（一次网络往返拿多个 key）
func (c *Client) MGet(cacheCtx context.Context, cacheKeys ...string) ([]interface{}, error) {
    return c.rdb.MGet(cacheCtx, cacheKeys...).Result()
}
// Redis: MGET v1:video:entity:1 v1:video:entity:2 v1:video:entity:3 ...
```

**所有值都用 `[]byte`** — 缓存层不关心数据格式。JSON 序列化/反序列化由调用方（业务层）负责。这让缓存层保持纯粹——只管存取，不管内容。

**`MGet` 的性能优势**（Feed 流每秒调用）：
```
逐条 GET:
  GET v1:video:entity:1   → 网络往返1  0.1ms
  GET v1:video:entity:2   → 网络往返2  0.1ms
  ...
  GET v1:video:entity:20  → 网络往返20 0.1ms
  总计: 20 × 0.1ms = 2ms

批量 MGET:
  MGET v1:video:entity:1 v1:video:entity:2 ... v1:video:entity:20
  → 网络往返1  0.1ms
  总计: 1 × 0.1ms = 0.1ms
```

---

## 第五步：逐方法详解 ZSET 操作

**路径**: `internal/middleware/redis/zset.go`

### ZSET 和普通 SET 的本质区别

```
SET (无序集合):
  SADD myset "alice" "bob" "charlie"
  SMEMBERS myset → ["charlie", "alice", "bob"]  (无序！)
  用途: 去重、标签集合

ZSET (有序集合):
  ZADD scores 95 "alice" 87 "bob" 92 "charlie"
  ZRANGE scores 0 -1 WITHSCORES → ["bob", 87, "charlie", 92, "alice", 95]
  用途: 排行榜、时间线、优先级队列
```

ZSET 的每个 member 都有一个 score，Redis 内部用跳表（skiplist）+ 哈希表实现，插入/查询/范围查询都是 O(log N)。

### ZincrBy — 累加分数（最常用于热度）

```go
func (c *Client) ZincrBy(ctx context.Context, key string, member string, score float64) error {
    if c == nil || c.rdb == nil {
        return nil  // Redis 不可用 → 静默跳过
    }
    return c.rdb.ZIncrBy(ctx, key, score, member).Err()
}
```

**具体行为示例**：

```
初始状态: ZSET 为空

第一次: ZINCRBY hot:video:1m:202605171500 1 "123"
  结果: ZSET = {("123", 1)}  (member=123, score=1)

第二次: ZINCRBY hot:video:1m:202605171500 1 "123"
  结果: ZSET = {("123", 2)}  (同一个视频又被点赞，热度累加)

第三次: ZINCRBY hot:video:1m:202605171500 3 "456"
  结果: ZSET = {("456", 3), ("123", 2)}  (按 score 排序)
```

**为什么用 `ZincrBy` 而不是 `ZAdd`？**

`ZAdd` 是"设置 score"，会覆盖旧值。如果一个视频在一分钟内被点赞 3 次：
- `ZincrBy`: 1 + 1 + 1 = 3 ✅ 正确累加
- `ZAdd`: 最后一次调用覆盖为 1 ❌ 前两次丢失

### ZAdd — 设置 score（用于时间线初始插入）

```go
func (c *Client) ZAdd(ctx context.Context, key string, members ...redis.Z) error {
    if c == nil || c.rdb == nil {
        return nil
    }
    return c.rdb.ZAdd(ctx, key, members...).Err()
}
```

使用方式：
```go
// outboxworker.go — 新视频插入时间线 ZSET
redisClient.ZAdd(ctx, "v1:feed:global_timeline", redis.Z{
    Score:  float64(video.CreateTime.UnixMilli()),  // 发布时间作为 score
    Member: fmt.Sprintf("%d", video.ID),             // "123"
})
```

**ZAdd vs ZincrBy 的使用场景判断**：

| 场景 | 用哪个 | 原因 |
|------|--------|------|
| 新视频加入时间线 | ZAdd | 每个视频只出现一次，score 是唯一的（发布时间） |
| 视频热度累加 | ZincrBy | 同一个视频多次点赞，热度需要累加 |

### ZRevRange — 按 score 从高到低取排名

```go
func (c *Client) ZRevRange(ctx context.Context, key string, start, stop int64) ([]string, error) {
    if c == nil || c.rdb == nil {
        return nil, nil
    }
    return c.rdb.ZRevRange(ctx, key, start, stop).Result()
}
```

**名字解析**: Z + **Rev** (Reverse = 从大到小) + Range (范围)。

**具体行为示例**：

```
ZSET: {("100", 10), ("200", 25), ("300", 5), ("400", 20)}
按 score 从大到小: (200,25), (400,20), (100,10), (300,5)

ZRevRange 0 1  → ["200", "400"]       (第 0-1 名，score 最大的两个)
ZRevRange 0 -1 → ["200","400","100","300"]  (全部)
ZRevRange 2 3  → ["100", "300"]       (第 2-3 名)
```

在热度榜分页中使用：
```go
// 第 1 页（排名 0-19）
members := ZRevRange("v1:hot:video:merge:1m:...", 0, 19)

// 第 2 页（排名 20-39）
members := ZRevRange("v1:hot:video:merge:1m:...", 20, 39)
```

### ZRevRangeByScore — 按 score 范围取（游标分页）

```go
func (c *Client) ZRevRangeByScore(ctx context.Context, key string, max, min string, offset, count int64) ([]string, error) {
    if c == nil || c.rdb == nil {
        return nil, nil
    }
    return c.rdb.ZRevRangeByScore(ctx, key, &redis.ZRangeBy{
        Max:    max,     // score 上限，如 "+inf" 或 "1715932800000"
        Min:    min,     // score 下限，如 "-inf"
        Offset: offset,  // 跳过前 N 个
        Count:  count,   // 返回 N 个
    }).Result()
}
```

**名字解析**: Z + Rev (从大到小) + RangeByScore (按 score 范围而不是排名)。

**具体行为示例**：

```
ZSET: {("100", 50000), ("200", 40000), ("300", 30000), ("400", 20000)}
score 从大到小: 50000, 40000, 30000, 20000

ZRevRangeByScore(max="+inf", min="-inf", offset=0, count=2)
  → ["100", "200"]  (score 在 [-inf, +inf] 区间，前 2 个)

ZRevRangeByScore(max="40000", min="-inf", offset=0, count=2)
  → ["200", "300"]  (score 在 (-inf, 40000] 区间)

ZRevRangeByScore(max="40000", min="-inf", offset=1, count=2)
  → ["300", "400"]  (跳过第 1 个)
```

在 Feed 流翻页中使用：
```go
// 第一页: 取最新的 20 个
ZRevRangeByScore("v1:feed:global_timeline", "+inf", "-inf", 0, 20)

// 翻页 (latestTime=1715932800000): 取比这个时间更早的 20 个
maxScore := fmt.Sprintf("%d", latestTime-1)  // -1 防止重复取到最后一条
ZRevRangeByScore("v1:feed:global_timeline", maxScore, "-inf", 0, 20)
```

**和 ZRevRange 的区别**：

| | ZRevRange | ZRevRangeByScore |
|------|------|------|
| 参数 | 排名 [start, stop] | score 范围 (max, min) |
| 翻页方式 | offset 偏移 | score 游标 |
| 适合场景 | 热度榜（排名天然稳定） | Feed 流（时间戳天然有序） |
| 性能 | O(log N + M) | O(log N + M)，但用 score 边界定位更快 |

### ZRemRangeByRank — 按排名删除

```go
func (c *Client) ZRemRangeByRank(ctx context.Context, key string, start int64, stop int64) error {
    if c == nil || c.rdb == nil {
        return nil
    }
    return c.rdb.ZRemRangeByRank(ctx, key, start, stop).Err()
}
```

**具体行为**：

```
ZSET 有 1500 个元素（按 score 从低到高排）:
  排名 0-499: score 最小的 500 个（最老的视频）
  排名 500-1499: score 较大的 1000 个（较新的视频）

ZRemRangeByRank(key, 0, -1001):
  → 删除排名 0 到 (1500-1001)=499 的元素
  → 删除最老的 500 个
  → 保留最新的 1000 个
```

在 Timeline Consumer 中的使用：
```go
redisClient.ZAdd(ctx, timelineKey, ...)           // 插入新视频
redisClient.ZRemRangeByRank(ctx, timelineKey, 0, -1001)  // 保留最新 1000 条
```

### ZUnionStore — 合并多个 ZSET

```go
func (c *Client) ZUnionStore(ctx context.Context, dst string, keys []string, aggregate string) error {
    if c == nil || c.rdb == nil {
        return nil
    }
    return c.rdb.ZUnionStore(ctx, dst, &redis.ZStore{
        Keys:      keys,       // 源 ZSET 列表
        Aggregate: aggregate,  // "SUM"|"MIN"|"MAX"
    }).Err()
}
```

**具体行为示例**：

```
源 ZSET 1 (hot:video:1m:202605171500): {("123", 3), ("456", 1)}
源 ZSET 2 (hot:video:1m:202605171459): {("123", 2), ("456", 5)}
源 ZSET 3 (hot:video:1m:202605171458): {("123", 1), ("789", 4)}

ZUnionStore(dst, [key1,key2,key3], "SUM"):
  合并结果: {("123", 3+2+1=6), ("456", 1+5+0=6), ("789", 0+0+4=4)}
```

在热度榜查询中使用：
```go
// 合并最近 60 个分钟窗口
keys := []string{
    "v1:hot:video:1m:202605171500",
    "v1:hot:video:1m:202605171459",
    ...
    "v1:hot:video:1m:202605171441",  // 60 个
}
ZUnionStore("v1:hot:video:merge:1m:202605171500", keys, "SUM")
// → 得到过去 60 分钟的累积热度榜
```

### Expire / Exists — 键管理

```go
func (c *Client) Expire(ctx context.Context, key string, ttl time.Duration) error {
    return c.rdb.Expire(ctx, key, ttl).Err()
}

func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
    n, err := c.rdb.Exists(ctx, key).Result()
    return n > 0, err
}
```

这两个方法简单但重要：
- `Expire`: 热度窗口 ZSET 设 2 小时过期，时长到后自动清理
- `Exists`: 热度榜查快照是否存在（不存在则需要调 ZUnionStore 生成）

### ZSET 操作在本项目中的完整用途矩阵

| 操作 | 代码位置 | 触发时机 | Redis 命令 | 数据流 |
|------|---------|---------|-----------|--------|
| `ZAdd` | outboxworker.go:85 | 新视频发布 | `ZADD feed:global_timeline {createTime} {videoID}` | OutboxPoller → TimelineMQ → Consumer → ZSET |
| `ZRevRangeByScore` | feed/service.go:227 | 用户刷 Feed（热数据） | `ZREVRANGEBYSCORE feed:global_timeline +inf -inf LIMIT 0 20` | ZSET 返回 ID 列表 → GetVideoByIDs |
| `ZRevRange` | feed/service.go:431 | 热度榜分页 | `ZREVRANGE hot:video:merge:1m:... 0 19` | 合并快照 → ZSET 返回 ID → GetByIDs |
| `ZIncrBy` | popularity_cache.go:26 | 点赞/评论 | `ZINCRBY hot:video:1m:202605171500 1 "123"` | 热度变化 → 分钟窗口累加 |
| `ZUnionStore` | feed/service.go:425 | 热度榜查询 | `ZUNIONSTORE hot:video:merge:1m:... 60 KEYS SUM` | 60 个窗口 → 合并 → 分页 |
| `ZRemRangeByRank` | outboxworker.go:97 | 新视频入时间线 | `ZREMRANGEBYRANK feed:global_timeline 0 -1001` | 保留最新 1000 条 |
| `Expire` | popularity_cache.go:27 | 热度窗口更新 | `EXPIRE hot:video:1m:... 7200` | 2 小时自动清理 |

---

## 第六步：逐行解读限流中间件

**路径**: `internal/middleware/ratelimit/ratelimit.go`

### 类型定义

```go
// KeyFunc 是一个函数类型：接收 gin.Context，返回 (限流主体标识, 是否成功提取)
type KeyFunc func(*gin.Context) (string, bool)
```

这是 Go 的**函数类型**声明。定义一个函数签名，任何符合这个签名的函数都可以当作 `KeyFunc` 使用。类似于 TypeScript 的 `type KeyFunc = (c: Context) => [string, boolean]`。

### buildKey

```go
func buildKey(keyPrefix, subject string) string {
    keyPrefix = strings.TrimSpace(keyPrefix)
    if keyPrefix == "" {
        keyPrefix = "default"
    }
    return fmt.Sprintf("feedsystem:ratelimit:%s:%s", keyPrefix, strings.TrimSpace(subject))
}
```

生成的 key 实例：
```
feedsystem:ratelimit:account_login:192.168.1.100
feedsystem:ratelimit:account_register:10.0.0.5
feedsystem:ratelimit:like_write:42           ← 用户 ID=42
feedsystem:ratelimit:comment_write:99
feedsystem:ratelimit:social_write:7
```

### 两种 KeyFunc 实现

```go
// KeyByIP — 按请求来源 IP 限流
func KeyByIP(c *gin.Context) (string, bool) {
    ip := strings.TrimSpace(c.ClientIP())
    if ip == "" {
        return "", false  // 拿不到 IP → 不限制
    }
    return ip, true
}

// KeyByAccount — 按已登录用户 ID 限流
func KeyByAccount(c *gin.Context) (string, bool) {
    accountID, err := jwt.GetAccountID(c)
    if err != nil || accountID == 0 {
        return "", false  // 未登录 → 不限制（也限不了，因为没有 ID）
    }
    return strconv.FormatUint(uint64(accountID), 10), true
}
```

**为什么登录/注册用 IP 限流？** 登录前没有用户 ID，唯一能标识用户的就是 IP 地址。
**为什么点赞/评论用用户 ID 限流？** 已登录用户有明确 ID，按 ID 限流更精确，不会因为同一个 WiFi / 公司出口 IP 下多人共用而被误伤。

### ★ Limit — 限流中间件工厂函数

```go
func Limit(
    cache *rediscache.Client,   // Redis 客户端（nil → 不限制）
    keyPrefix string,            // 限流规则名，如 "account_login"
    maxRequests int64,           // 时间窗口内允许的最大请求数
    window time.Duration,        // 时间窗口大小
    keyFunc KeyFunc,             // 按什么标识限流（IP 还是用户 ID）
) gin.HandlerFunc {
    return func(c *gin.Context) {
        // ===== 第 1 步: 检查依赖是否可用 =====
        if cache == nil || keyFunc == nil || maxRequests <= 0 || window <= 0 {
            c.Next()  // ★ 任何条件不满足 → 不限流，直接放行
            return     //    这体现了"安全优先于限流"的设计哲学
        }

        // ===== 第 2 步: 提取限流主体 =====
        subject, ok := keyFunc(c)
        if !ok {
            c.Next()  // 提取不到标识（如未登录）→ 放行
            return
        }

        // ===== 第 3 步: 构造 Redis key =====
        key := buildKey(keyPrefix, subject)
        // → "feedsystem:ratelimit:like_write:42"

        // ===== 第 4 步: ★ 原子计数 + 判断 =====
        count, err := cache.IncrementWithExpire(c.Request.Context(), key, window)
        if err != nil {
            c.Next()  // Redis 故障 → 放行（不限流，保证可用性优先）
            return
        }

        // ===== 第 5 步: 超限拦截 =====
        if count > maxRequests {
            c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{
                "error": "too many requests",
            })
            // ★ Abort: 不会调用后面的中间件和 Handler
            return
        }

        // ===== 第 6 步: 未超限 → 放行 =====
        c.Next()
    }
}
```

### 逐行分析设计决策

**第 1 步为什么 `maxRequests <= 0` 就放行？**

如果你在配置中设错了（比如把限制值写成了 0），导致所有请求都被拒绝，这是一个严重后果。默认放行更安全。

**第 4 步为什么 Redis 故障也放行？**

限流是"附加的保护层"，不是核心功能。如果 Redis 挂了，你可以选择：
- 拒绝所有请求（限流器默认拒绝）→ 服务完全不可用
- 放行所有请求（限流器默认放行）→ 服务正常，只是失去限流保护

这个项目选择了"默认放行"——优先保证服务可用性。

**第 5 步为什么是 `count > maxRequests` 而不是 `>=`？**

`maxRequests = 10` 时：
- `count <= 10` → 放行（允许 10 次）
- `count > 10` → 拒绝（第 11 次开始）

这样窗口内恰好可以完成 10 次请求。如果用 `>=`，第 10 次就被拒绝了。

### 算法：固定窗口计数器

```
时间窗口: 1 分钟, maxRequests: 10

窗口 [00:00 - 00:59]:
  第 1 次 → INCR → count=1 → 放行
  第 2 次 → INCR → count=2 → 放行
  ...
  第 10 次 → INCR → count=10 → 放行
  第 11 次 → INCR → count=11 > 10 → 429 Too Many Requests

窗口切换（key 的 TTL 到期，Redis 自动删除）:
  第 1 次 → INCR(新 key) → count=1 → 放行
```

### 边界问题详解

```
时间轴:
  窗口1 [00:00:00 - 00:00:59]: 最后 1 秒有 10 次请求
  窗口2 [00:01:00 - 00:01:59]: 第 1 秒有 10 次请求

  实际上在 00:00:59 - 00:01:00 这 2 秒内：
  窗口1 看起来：没超（10 次，分布在整个窗口）
  窗口2 看起来：没超（10 次，分布在整个窗口）
  但实际上 2 秒内打进来了 20 次请求！
```

这就是固定窗口的"边界问题"——两个窗口交界处，实际速率可能是限制的两倍。

**滑动窗口解决方案**（用 ZSET 存储每次请求的时间戳）：
```lua
-- 每次请求时执行
local now = tonumber(ARGV[1])  -- 当前时间戳（毫秒）
local window = tonumber(ARGV[2])  -- 窗口大小（毫秒）
local limit = tonumber(ARGV[3])   -- 限制次数

-- 1. 删除窗口之外的旧记录
redis.call('ZREMRANGEBYSCORE', KEYS[1], 0, now - window)

-- 2. 统计窗口内的请求数
local count = redis.call('ZCARD', KEYS[1])

-- 3. 判断
if count < limit then
    redis.call('ZADD', KEYS[1], now, now .. '-' .. math.random())
    return 1  -- 放行
end
return 0  -- 拒绝
```

滑动窗口的 ZSET 结构：
```
ZSET "ratelimit:login:192.168.1.1":
  member: "1715932800001-0.123", score: 1715932800001
  member: "1715932800500-0.456", score: 1715932800500
  member: "1715932801234-0.789", score: 1715932801234
  ...

ZREMRANGEBYSCORE(0, 1715932800001 - 60000) → 删除 60 秒之前的
ZCARD → 只剩 60 秒内的 → 判断是否超限
```

### 在 router.go 中看限流怎么使用

```go
// router.go 第 28-33 行
loginLimiter    := ratelimit.Limit(cache, "account_login",    10, time.Minute, ratelimit.KeyByIP)
registerLimiter := ratelimit.Limit(cache, "account_register", 5,  time.Hour,   ratelimit.KeyByIP)
likeLimiter     := ratelimit.Limit(cache, "like_write",       30, time.Minute, ratelimit.KeyByAccount)
commentLimiter  := ratelimit.Limit(cache, "comment_write",    10, time.Minute, ratelimit.KeyByAccount)
socialLimiter   := ratelimit.Limit(cache, "social_write",     20, time.Minute, ratelimit.KeyByAccount)
```

| 操作 | 限制 | 窗口 | 按什么限 | 原因 |
|------|------|------|:---:|------|
| 登录 | 10次/分钟 | 1分钟 | IP | 防暴力破解密码，登录前无用户 ID |
| 注册 | 5次/小时 | 1小时 | IP | 防批量注册垃圾账号 |
| 点赞 | 30次/分钟 | 1分钟 | 用户ID | 正常用户不会超过此频率 |
| 评论 | 10次/分钟 | 1分钟 | 用户ID | 防刷屏 |
| 关注 | 20次/分钟 | 1分钟 | 用户ID | 防批量关注 |

限流器作为 Gin 中间件链入路由：
```go
// accountGroup.POST("/login", loginLimiter, accountHandler.Login)
//                            ↑ 第一个中间件      ↑ 第二个中间件(实质是Handler)
//
// 请求顺序: 请求到达 → loginLimiter(c.Next) → accountHandler.Login → 响应返回
//           ↑ 在 Handler 之前执行计数和判断          ↑ 超限时根本不会到这里
```

---

## Redis 在项目中的四重角色总结

| 角色 | 核心命令 | 典型 key | 使用代码 |
|------|---------|---------|---------|
| **KV 缓存** | SET GET DEL MGET | `v1:video:detail:id=123` | feed/service.go, video/service.go |
| **计数器** | INCR + EXPIRE (Lua) | `feedsystem:ratelimit:like_write:42` | ratelimit/ratelimit.go |
| **有序集合** | ZADD ZREVRANGE ZINCRBY ZUNIONSTORE ZREVRANGEBYSCORE ZREMRANGEBYRANK | `v1:feed:global_timeline`, `v1:hot:video:1m:*` | feed/service.go, popularity_cache.go, outboxworker.go |
| **分布式锁** | SETNX + GET+DEL (Lua) | `lock:v1:video:detail:id=123`, `lock:v1:feed:listByFollowing:*` | video/service.go, feed/service.go |

---

## Part 3 自测题

1. `SetNX` 命令是什么意思？为什么解锁必须用 Lua 脚本而不是 `DEL key`？
2. `IncrementWithExpire` 的 Lua 脚本里为什么在 `count == 1` 时才设置过期？每次 INCR 后都 EXPIRE 会怎样？
3. `ZincrBy` 和 `ZAdd` 的区别是什么？各适合什么场景？
4. `ZRevRange` 和 `ZRevRangeByScore` 的区别？为什么 Feed 流用后者的游标分页？
5. 固定窗口限流在窗口交界处会有什么问题？用滑动窗口怎么解决？
6. 限流中 `KeyByIP` 和 `KeyByAccount` 的使用场景分别是什么？为什么登录用 IP 限流？
7. 如果 Redis 不可用，限流中间件会怎么做？为什么选择这个策略？
8. `keyPrefix` 的 `v1:` 前缀有什么作用？
9. `ZUnionStore(dst, keys, "SUM")` 中 `"SUM"` 的含义？还能用什么值？
10. 项目中 Redis 扮演了哪四种角色？每种用一个具体的 key 举例。
