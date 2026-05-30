# Part 2: social 模块 — 多对多关系的完整实现

> 覆盖阶段 4。读完 social 模块后你应该能理解：多对多关系怎么建模、联合唯一索引的作用、关注/取关的完整链路、粉丝列表的高效查询、跨模块依赖的处理方式。

---

## 为什么 social 是第二个要读的业务模块？

account 模块只有一张表，是单实体 CRUD。social 模块引入了几个新概念：

1. **多对多关系** — FollowerID 和 VloggerID 两个维度，查询"我的粉丝"和"我关注的人"是两个方向
2. **联合唯一索引** — 数据库层面保证"不能重复关注同一个人"
3. **子查询/两步查询** — 查粉丝列表不是简单 SELECT，需要跨表获取用户信息
4. **异步写入** — 通过 SocialMQ 发消息，Worker 异步消费
5. **Service 层依赖多个 Repo** — 不仅依赖自己的 SocialRepository，还依赖 AccountRepository 校验用户存在

---

## 第一步：读 entity.go — 数据模型与 API 契约

**路径**: `internal/social/entity.go`

### Social 结构体 — 核心数据表

```go
type Social struct {
    ID         uint `gorm:"primaryKey"`
    FollowerID uint `gorm:"not null;index:idx_social_follower;uniqueIndex:idx_social_follower_vlogger"`
    VloggerID  uint `gorm:"not null;index:idx_social_vlogger;uniqueIndex:idx_social_follower_vlogger"`
}
```

逐字段拆解：

| 字段 | 类型 | gorm 标签的含义 |
|------|------|----------------|
| `ID` | uint | `primaryKey` — 主键，自增 |
| `FollowerID` | uint | `not null` — 必填；`index:idx_social_follower` — 单独建一个索引叫 `idx_social_follower`，加速"查我关注了谁"；`uniqueIndex:idx_social_follower_vlogger` — 同时参与一个联合唯一索引 |
| `VloggerID` | uint | `not null` — 必填；`index:idx_social_vlogger` — 单独建索引，加速"查谁关注了我"；同样参与联合唯一索引 |

**联合唯一索引是关键设计**：

```sql
-- GORM 自动生成的 DDL（简化）：
CREATE TABLE socials (
    id          BIGINT PRIMARY KEY AUTO_INCREMENT,
    follower_id BIGINT NOT NULL,
    vlogger_id  BIGINT NOT NULL,
    UNIQUE INDEX idx_social_follower_vlogger (follower_id, vlogger_id),  -- ← 核心
    INDEX idx_social_follower (follower_id),
    INDEX idx_social_vlogger (vlogger_id)
);
```

`UNIQUE INDEX (follower_id, vlogger_id)` 表示：**(1, 2) 这个组合只能出现一次**。如果你尝试再插入一条 `(follower_id=1, vlogger_id=2)`，MySQL 直接报 `Duplicate entry '1-2'` 错误（错误码 1062）。

**为什么要两个普通索引 + 一个唯一索引？**

不同的查询走不同的索引：
- `WHERE follower_id = 1` （查我关注了谁）→ 走 `idx_social_follower`
- `WHERE vlogger_id = 2` （查谁关注了我）→ 走 `idx_social_vlogger`
- `INSERT (1, 2)` （关注操作）→ 被 `idx_social_follower_vlogger` 拦住重复

### 术语约定

这个项目用"视频博主(Vlogger)"比喻被关注的人：
- **Follower** = 粉丝，主动点关注的人
- **Vlogger** = 被关注者，发布视频的人

### Request/Response 结构体

```go
// 关注请求 — 前端只需要传"我要关注谁"
type FollowRequest struct {
    VloggerID uint `json:"vlogger_id"`
}
// FollowerID 从 JWT Token 中提取，不由前端传入（安全设计）

// 取关请求 — 和关注对称
type UnfollowRequest struct {
    VloggerID uint `json:"vlogger_id"`
}

// 查粉丝 — 可以查自己的（不传 VloggerID），也可以查别人的
type GetAllFollowersRequest struct {
    VloggerID uint `json:"vlogger_id"`
}

// ★ 注意：返回的不是 Social[] 列表，而是 Account[] 列表
type GetAllFollowersResponse struct {
    Followers     []*account.Account `json:"followers"`      // 粉丝的用户信息
    FollowerCount int64             `json:"follower_count"`  // 粉丝总数
}

// 查关注的人
type GetAllVloggersRequest struct {
    FollowerID uint `json:"follower_id"`
}

type GetAllVloggersResponse struct {
    Vloggers     []*account.Account `json:"vloggers"`
    VloggerCount int64             `json:"vlogger_count"`
}

// 同时查粉丝数和关注数（个人主页用）
type SocialCounts struct {
    FollowerCount int64 `json:"follower_count"`
    VloggerCount  int64 `json:"vlogger_count"`
}
```

**关键观察**：`GetAllFollowersResponse.Followers` 的类型是 `[]*account.Account`，不是 `[]*Social`。这意味着查询不是简单的 `SELECT * FROM socials`，而是需要从 socials 表拿到 ID 列表，再去 accounts 表查用户信息。这个跨模块引用说明了模块之间不是完全隔离的。

---

## 第二步：读 repo.go — 数据库操作详解

**路径**: `internal/social/repo.go`

```go
type SocialRepository struct {
    db *gorm.DB
}

func NewSocialRepository(db *gorm.DB) *SocialRepository {
    return &SocialRepository{db: db}
}
```

标准的 Repository 初始化模式 — 接收 `*gorm.DB`，保存为结构体字段。

### Follow — 写入关注关系

```go
func (r *SocialRepository) Follow(ctx context.Context, social *Social) error {
    return r.db.WithContext(ctx).Create(social).Error
}
```

翻译成 SQL：
```sql
INSERT INTO socials (follower_id, vlogger_id) VALUES (1, 2);
```

如果用户已经关注过这个人，MySQL 会返回 `Error 1062: Duplicate entry`。这是**数据库层面的幂等性保证**。

### Unfollow — 删除关注关系

```go
func (r *SocialRepository) Unfollow(ctx context.Context, social *Social) error {
    return r.db.WithContext(ctx).
        Where("follower_id = ? AND vlogger_id = ?", social.FollowerID, social.VloggerID).
        Delete(&Social{}).Error
}
```

**注意写法**：不是 `r.db.Delete(social)`，而是 `Where(...).Delete(&Social{})`。

两种写法的区别：
```go
// ❌ r.db.Delete(social) — 按主键 ID 删除，但 social.ID 可能是 0（没有设置）
// ✅ Where(...).Delete(&Social{}) — 按条件删除，明确指定要删哪条记录
```

`Where` 里用的是**参数化查询**（`?` 占位符），GORM 会自动转义，防止 SQL 注入。

### ★ GetAllFollowers — 两步查询

```go
func (r *SocialRepository) GetAllFollowers(ctx context.Context, VloggerID uint) ([]*account.Account, error) {
    // 第一步：从 socials 表查出所有关注了此人的记录
    var relations []Social
    if err := r.db.WithContext(ctx).
        Model(&Social{}).
        Where("vlogger_id = ?", VloggerID).
        Limit(200).           // ← 最多返回 200 个粉丝
        Find(&relations).Error; err != nil {
        return nil, err
    }

    // 第二步：提取所有 FollowerID
    followerIDs := make([]uint, 0, len(relations))
    for _, rel := range relations {
        followerIDs = append(followerIDs, rel.FollowerID)
    }
    if len(followerIDs) == 0 {
        return []*account.Account{}, nil  // 没人关注，返回空数组（不是 nil）
    }

    // 第三步：用这些 ID 去 accounts 表批量查用户信息
    var followers []*account.Account
    if err := r.db.WithContext(ctx).
        Model(&account.Account{}).
        Where("id IN ?", followerIDs).
        Find(&followers).Error; err != nil {
        return nil, err
    }
    return followers, nil
}
```

**为什么要分两步而不是用 JOIN？**

用 JOIN 也能实现：
```sql
SELECT a.* FROM accounts a
JOIN socials s ON a.id = s.follower_id
WHERE s.vlogger_id = 2
LIMIT 200;
```

但在代码里分两步写有几个好处：
1. **可读性** — 先查关系、再查用户，逻辑清晰
2. **可扩展** — 未来如果粉丝列表还需要从其他表查数据（如关注时间），两步查询更方便加字段
3. **索引利用率** — 第一步只用 socials 表的索引，第二步只用 accounts 表的主键索引，都很高效

性能上，两步查询 + IN 子句通常和 JOIN 差不多，数据量小时可以忽略差异。

### GetAllVloggers — 对称实现

```go
func (r *SocialRepository) GetAllVloggers(ctx context.Context, FollowerID uint) ([]*account.Account, error) {
    var relations []Social
    r.db.Model(&Social{}).Where("follower_id = ?", FollowerID).Limit(200).Find(&relations)
    // ... 提取 vloggerIDs，然后批量查 accounts
}
```

和 GetAllFollowers 完全对称，只是把 `vlogger_id` 换成 `follower_id`。

### IsFollowed — 用 Count 判断是否存在

```go
func (r *SocialRepository) IsFollowed(ctx context.Context, social *Social) (bool, error) {
    var count int64
    if err := r.db.WithContext(ctx).
        Model(&Social{}).
        Where("follower_id = ? AND vlogger_id = ?", social.FollowerID, social.VloggerID).
        Count(&count).Error; err != nil {
        return false, err
    }
    return count > 0, nil
}
```

**为什么用 Count 而不是 Find？**

```go
// ❌ 用 Find — 把整条记录从数据库拉到内存，返回一个 Social 对象
db.Where(...).First(&social)  // 不需要数据，只需要知道存不存在

// ✅ 用 Count — 只返回一个数字，开销小
db.Where(...).Count(&count)   // SELECT COUNT(*) — 只返回一个整数
```

翻译成 SQL：
```sql
SELECT COUNT(*) FROM socials WHERE follower_id = 1 AND vlogger_id = 2;
```

### CountFollowers / CountVloggers

```go
func (r *SocialRepository) CountFollowers(ctx context.Context, vloggerID uint) (int64, error) {
    var count int64
    r.db.Model(&Social{}).Where("vlogger_id = ?", vloggerID).Count(&count)
    return count, nil
}

func (r *SocialRepository) CountVloggers(ctx context.Context, followerID uint) (int64, error) {
    var count int64
    r.db.Model(&Social{}).Where("follower_id = ?", followerID).Count(&count)
    return count, nil
}
```

简洁明了——只返回数字，不返回任何记录内容。在个人主页上显示"100 粉丝 / 50 关注"时用到。

---

## 第三步：读 service.go — 业务规则详解

**路径**: `internal/social/service.go`

### 结构体定义

```go
type SocialService struct {
    repo        *SocialRepository           // 自己的 Repo（操作 socials 表）
    accountrepo *account.AccountRepository  // 跨模块依赖 Account Repo（查用户是否存在）
    socialMQ    *rabbitmq.SocialMQ          // 消息队列（异步写入）
}
```

**Service 层可以依赖多个 Repo** — 这是一个重要的架构认知。SocialService 不仅要操作 socials 表，还要查 accounts 表验证用户存在。

### Follow — 完整的关注流程

```go
func (s *SocialService) Follow(ctx context.Context, social *Social) error {
    // === 校验层 ===

    // 1. 验证关注者（Follower）存在
    _, err := s.accountrepo.FindByID(ctx, social.FollowerID)
    if err != nil {
        return err  // 用户不存在
    }

    // 2. 验证被关注者（Vlogger）存在
    _, err = s.accountrepo.FindByID(ctx, social.VloggerID)
    if err != nil {
        return err  // 用户不存在
    }

    // 3. 不能关注自己
    if social.FollowerID == social.VloggerID {
        return errors.New("can not follow self")
    }

    // 4. 不能重复关注
    isFollowed, err := s.repo.IsFollowed(ctx, social)
    if err != nil {
        return err
    }
    if isFollowed {
        return errors.New("already followed")
    }

    // === 写入层 ===

    // 5. 优先通过 MQ 异步写入
    if s.socialMQ != nil {
        s.socialMQ.Follow(ctx, social.FollowerID, social.VloggerID)
        // 注意：这里没有检查返回值！MQ 发送失败也继续
    }

    // 6. 兜底：直接写数据库
    return s.repo.Follow(ctx, social)
}
```

**关键设计分析 — 为什么 MQ 发送和直接写库是并行的？**

```
              ┌─ MQ发送成功 → Worker也会写一次（但唯一索引拦住重复）
API请求到达 → ┤
              └─ 直接写库（兜底，保证数据一定写入）
```

| 场景 | MQ 状态 | 直接写库 | 最终结果 |
|------|---------|---------|---------|
| 正常 | 成功 | 成功 | 两条记录（唯一索引拦掉一条） |
| MQ 故障 | 失败 | 成功 | 一条记录（直接写入的） |
| 数据库故障 | 成功 | 失败 | MQ 中的消息 → Worker 不断重试 |

这种"宁可多写一条被唯一索引拦住，也不能少写"的策略，就是一种**最终一致性**的实践。

**注意一个细节**：MQ 发送的返回值没有被检查（没有 `if err != nil` 处理）。这是因为不管 MQ 成不成功，第 6 步都会执行直接写库。MQ 只是"尽力而为"的加速通道。

### Unfollow — 对称实现

```go
func (s *SocialService) Unfollow(ctx context.Context, social *Social) error {
    // 校验：双方存在
    s.accountrepo.FindByID(ctx, social.FollowerID)
    s.accountrepo.FindByID(ctx, social.VloggerID)

    // 校验：确实关注了才能取关
    isFollowed, _ := s.repo.IsFollowed(ctx, social)
    if !isFollowed {
        return errors.New("not followed")
    }

    // 写 MQ + 直接写库（和 Follow 同样的双写模式）
    if s.socialMQ != nil {
        s.socialMQ.UnFollow(ctx, social.FollowerID, social.VloggerID)
    }
    return s.repo.Unfollow(ctx, social)
}
```

### 查询方法 — 直接委托

```go
func (s *SocialService) GetAllFollowers(ctx context.Context, VloggerID uint) ([]*account.Account, error) {
    _, err := s.accountrepo.FindByID(ctx, VloggerID)  // 先验证这个用户存在
    if err != nil {
        return nil, err
    }
    return s.repo.GetAllFollowers(ctx, VloggerID)     // 委托给 Repo
}

func (s *SocialService) GetAllVloggers(ctx context.Context, FollowerID uint) ([]*account.Account, error) {
    _, err := s.accountrepo.FindByID(ctx, FollowerID)
    if err != nil {
        return nil, err
    }
    return s.repo.GetAllVloggers(ctx, FollowerID)
}
```

---

## 第四步：读 handler.go — HTTP 层的请求处理

**路径**: `internal/social/handler.go`

```go
type SocialHandler struct {
    service *SocialService
}

func NewSocialHandler(service *SocialService) *SocialHandler {
    return &SocialHandler{service: service}
}
```

### Follow Handler

```go
func (h *SocialHandler) Follow(c *gin.Context) {
    // 1. 解析请求体
    var req FollowRequest
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
        return
    }

    // 2. 参数校验
    if req.VloggerID <= 0 {
        c.JSON(http.StatusBadRequest, gin.H{"error": "vlogger_id is required"})
        return
    }

    // 3. ★ 从 JWT 中间件获取当前登录用户 ID（作为 FollowerID）
    FollowerID, err := jwt.GetAccountID(c)
    if err != nil {
        c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
        return
    }

    // 4. 构造 Social 对象
    social := &Social{
        FollowerID: FollowerID,       // ← 从 Token 来，不由前端传入
        VloggerID:  req.VloggerID,    // ← 从请求体来
    }

    // 5. 调用 Service
    if err := h.service.Follow(c.Request.Context(), social); err != nil {
        c.JSON(apierror.ClassifyHTTPStatus(err), gin.H{"error": err.Error()})
        return
    }

    // 6. 返回成功
    c.JSON(http.StatusOK, gin.H{"message": "followed"})
}
```

**安全要点**：`FollowerID` 从 JWT Token 提取，不由请求体传入。这防止了"用户 A 代替用户 B 关注别人"的越权操作。

### Unfollow Handler — 结构完全一样

```go
func (h *SocialHandler) Unfollow(c *gin.Context) {
    var req UnfollowRequest
    c.ShouldBindJSON(&req)
    // 验证 vlogger_id > 0
    // 从 JWT 获取 FollowerID
    // 构造 Social → 调 Service → 返回
}
```

### ★ GetAllFollowers — 智能默认值

```go
func (h *SocialHandler) GetAllFollowers(c *gin.Context) {
    var req GetAllFollowersRequest
    c.ShouldBindJSON(&req)

    // ★ 关键：如果没传 vlogger_id，默认查自己的粉丝
    vloggerID := req.VloggerID
    if vloggerID == 0 {
        accountID, err := jwt.GetAccountID(c)
        if err != nil {
            c.JSON(http.StatusUnauthorized, gin.H{"error": err.Error()})
            return
        }
        vloggerID = accountID
    }

    // 查粉丝列表
    followers, err := h.service.GetAllFollowers(c.Request.Context(), vloggerID)

    // 确保不返回 nil（前端期望 []）
    if followers == nil {
        followers = []*account.Account{}
    }

    // 同时返回总数
    followerCount, _ := h.service.CountFollowers(c.Request.Context(), vloggerID)

    c.JSON(http.StatusOK, GetAllFollowersResponse{
        Followers:     followers,
        FollowerCount: followerCount,
    })
}
```

**API 设计技巧**：参数可选，有默认值。你可以查自己的粉丝（不传 vlogger_id），也可以查别人的粉丝（传 vlogger_id）。

**为什么 `[]*account.Account{}` 而不是 `nil`？**
- Go 中 `nil` 切片序列化成 JSON 是 `null`
- 空切片 `[]*account.Account{}` 序列化成 `[]`
- 前端通常期望 `[]` 而不是 `null`

### GetAllVloggers — 同样模式

```go
func (h *SocialHandler) GetAllVloggers(c *gin.Context) {
    followerID := req.FollowerID
    if followerID == 0 {
        followerID = jwt.GetAccountID(c)  // 默认查自己
    }
    // ...
}
```

### GetCounts — 同时返回两个数

```go
func (h *SocialHandler) GetCounts(c *gin.Context) {
    accountID, _ := jwt.GetAccountID(c)
    followerCount, _ := h.service.CountFollowers(ctx, accountID)
    vloggerCount, _ := h.service.CountVloggers(ctx, accountID)
    c.JSON(200, SocialCounts{FollowerCount: followerCount, VloggerCount: vloggerCount})
}
```

个人主页顶部显示"100 粉丝 | 50 关注"时调用这个接口。

---

## 完整数据流追踪

以"**用户 A (ID=1) 关注用户 B (ID=2)**" 为例：

```
前端:
  POST /social/follow
  Header: Authorization: Bearer <JWT Token>
  Body: {"vlogger_id": 2}

↓ Gin 路由匹配

SocialHandler.Follow(c)
  ↓ ShouldBindJSON → req.VloggerID = 2
  ↓ jwt.GetAccountID(c) → 从 Token 解析出 FollowerID = 1
  ↓ 构造 Social{FollowerID: 1, VloggerID: 2}

↓ 调用 Service

SocialService.Follow(ctx, social)
  ↓ accountrepo.FindByID(1) → 存在 ✓
  ↓ accountrepo.FindByID(2) → 存在 ✓
  ↓ 1 == 2 ? → 否 ✓（不是关注自己）
  ↓ repo.IsFollowed(1, 2) → false ✓（没有重复关注）
  ↓ socialMQ.Follow(1, 2) → 发送到 RabbitMQ "social.follow"
  ↓ repo.Follow(social) → INSERT INTO socials (follower_id, vlogger_id) VALUES (1, 2)

↓ 返回

c.JSON(200, {"message": "followed"})

============================================================
Worker 侧（异步）:
  SocialWorker 从 "social.events" 队列收到消息
  → 解析 JSON → SocialEvent{Action: "follow", FollowerID: 1, VloggerID: 2}
  → repo.Follow(ctx, &Social{FollowerID:1, VloggerID:2})
  → MySQL 返回 Error 1062 (Duplicate entry)
  → 捕获 1062 → return nil（忽略，当作幂等成功）
============================================================
```

---

## Part 2 自测题

1. `uniqueIndex:idx_social_follower_vlogger` 的作用是什么？如果删掉这个索引会怎样？
2. `GetAllFollowers` 为什么分两步查询（先查 socials 再查 accounts），而不是 JOIN？
3. 为什么 `FollowerID` 从 JWT 获取而不是从请求体传入？
4. Service 层的 Follow 方法中，MQ 发送的返回值为什么没有被检查？
5. 如果 MQ 和直接写库都执行了，数据库不会有两条相同的关注记录吗？为什么不会？
6. `IsFollowed` 用 `Count` 而不是 `Find`，原因是什么？
7. `if followers == nil { followers = []*account.Account{} }` 这行代码是干什么的？
8. GetAllFollowers 的参数 VloggerID 如果为 0，代码会怎么处理？
9. Social 结构体为什么没有 json tag？它是直接返回给前端的吗？
10. 如果要实现"查看我和用户 X 的共同关注"，需要新增什么查询？
