# Part 1: 基础设施 + account 模块 + JWT 认证

> 覆盖阶段 1~3。完成这部分后你应该能理解：项目如何启动、三层架构怎么写、用户如何登录验证。

---

## 阅读前的准备

打开终端，进入项目目录：

```bash
cd /mnt/d/projects/go/feedsystem/feedsystem/backend
```

接下来每读一个文件，建议你用一个代码编辑器（VS Code / GoLand）打开，跟着下面的讲解逐段看。

---

## 第一步：读 config/loadconfig.go

**路径**: `internal/config/loadconfig.go`

这个文件负责**加载项目的所有配置**（数据库地址、Redis 地址、端口号等）。

### 打开文件，先看最底部的 `DefaultLocalConfig()` 函数

这是本地的默认配置，直接告诉你项目需要哪些外部服务：

```go
func DefaultLocalConfig() Config {
    cfg := Config{
        Server:   ServerConfig{Port: 8080},              // HTTP 服务跑在 8080 端口
        Database: DatabaseConfig{Host:"localhost", Port:3306, User:"root", Password:"123456", DBName:"feedsystem"},
        Redis:    RedisConfig{Host:"localhost", Port:6379, Password:"123456", DB:0},
        RabbitMQ: RabbitMQConfig{Host:"localhost", Port:5672, Username:"admin", Password:"password123"},
    }
    ...
}
```

**你需要理解**: 这个项目依赖 4 个东西：
- **MySQL** 存永久数据
- **Redis** 做缓存
- **RabbitMQ** 做消息队列
- 自身 HTTP 服务监听端口

### 往上看 `Config` 结构体（第 12 行）

```go
type Config struct {
    Server              ServerConfig        `yaml:"server"`
    Database            DatabaseConfig      `yaml:"database"`
    Redis               RedisConfig         `yaml:"redis"`
    RabbitMQ            RabbitMQConfig      `yaml:"rabbitmq"`
    ObservabilityConfig ObservabilityConfig `yaml:"observability"`
}
```

这里用到了 Go 的 **struct tag**（反引号里的内容）。`yaml:"server"` 表示从 YAML 配置文件中读取 `server` 这个字段的值。

**类比**: 就像 Excel 表头定义了每列叫什么，这里定义了每个配置项在 YAML 文件里叫什么名字。

### 看 `Load` 函数（第 55 行）

```go
func Load(filename string) (Config, error) {
    data, err := os.ReadFile(filename)        // 1. 读取文件内容
    if err != nil {
        return Config{}, fmt.Errorf("failed to read config file: %w", err)
    }
    var cfg Config
    if err := yaml.Unmarshal(data, &cfg); err != nil {  // 2. 把 YAML 文本解析成 Config 结构体
        return Config{}, fmt.Errorf("parse config %s: %w", filename, err)
    }
    ApplyEnvOverrides(&cfg)   // 3. 用环境变量覆盖（如 DOCKER 部署时）
    return cfg, nil
}
```

**执行流程**: 读文件 → 解析 YAML → 环境变量覆盖 → 返回 Config。

### 看 `ApplyEnvOverrides`（第 70 行）

这个函数做了一件事：**环境变量优先于配置文件**。比如你在 Docker 里设置了 `MYSQL_HOST=prod-db.com`，就会覆盖配置文件里的 `localhost`。

**这是一种常见的最佳实践**：配置文件写本地开发的值，生产环境通过环境变量注入真实值。

### 小结

读完这个文件，你应该知道：
- 项目需要连接 MySQL、Redis、RabbitMQ
- 配置可以从 YAML 文件读，也可以从环境变量覆盖
- 如果没有配置文件，`DefaultLocalConfig()` 提供了一套默认值

---

## 第二步：读 db/db.go

**路径**: `internal/db/db.go`

这个文件只有 42 行，但极其重要——它告诉你有**哪些数据库表**。

### 看 `NewDB` 函数（第 16 行）

```go
func NewDB(dbcfg config.DatabaseConfig) (*gorm.DB, error) {
    dsn := fmt.Sprintf("%s:%s@tcp(%s:%d)/%s?charset=utf8mb4&parseTime=True&loc=Local",
        dbcfg.User, dbcfg.Password, dbcfg.Host, dbcfg.Port, dbcfg.DBName)
    db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
    ...
}
```

`dsn` (Data Source Name) 就是数据库的连接地址，格式是：
```
用户名:密码@tcp(主机:端口)/数据库名?参数
```

`gorm.Open` 打开数据库连接。GORM 是一个 ORM 库，让你用 Go 的 struct 操作数据库，而不用手写 SQL。

### 看 `AutoMigrate` 函数（第 28 行）— 这个是重点！

```go
func AutoMigrate(db *gorm.DB) error {
    return db.AutoMigrate(
        &account.Account{},    // 用户表
        &video.Video{},        // 视频表
        &video.Like{},         // 点赞表
        &video.Comment{},      // 评论表
        &social.Social{},      // 关注关系表
        &video.OutboxMsg{},    // Outbox 消息表（保证数据一致性用）
        &video.Tag{},          // 标签表
        &video.VideoTag{},     // 视频-标签关联表
        &message.Message{},    // 私信表
        &worker.Notification{},// 通知表
    )
}
```

`AutoMigrate` 会自动根据 Go struct 的定义，在数据库里创建对应的表。如果加了新字段，它也会自动添加新列。

**这一行代码就是整个项目的"数据地图"**——一共有 10 张表，覆盖了 6 个业务域：

| 表 | 业务域 | 存什么 |
|----|--------|--------|
| accounts | 用户 | 用户名、密码、Token |
| videos | 视频 | 标题、播放地址、点赞数、热度 |
| likes | 互动 | 谁点赞了哪个视频 |
| comments | 互动 | 谁评论了哪个视频、内容是什么 |
| socials | 社交 | 谁关注了谁 |
| outbox_msgs | 系统 | 待发送的消息（保证一致性） |
| tags | 内容 | 标签名 |
| video_tags | 内容 | 视频和标签的关联 |
| messages | 私信 | 谁给谁发了什么 |
| notifications | 通知 | 谁收到了什么通知 |

**每张表对应一个 Go struct**，你会在各自的 `entity.go` 文件中看到它们的详细定义。

### 小结

读完这个文件，你应该能画出一个简单的思维导图：

```
FeedSystem 数据库
├── 用户系统: accounts
├── 内容系统: videos, tags, video_tags
├── 互动系统: likes, comments
├── 社交系统: socials, messages
├── 通知系统: notifications
└── 基础设施: outbox_msgs
```

---

## 第三步：扫读 http/router.go

**路径**: `internal/http/router.go`

先不要逐行读，这个文件有 242 行。这次只**扫读**，目标是搞清楚"有哪些 API 分组"。

### 看整体结构

在编辑器里**折叠所有函数体**（VS Code: Ctrl+K Ctrl+0），你会看到骨架：

```go
func SetRouter(db *gorm.DB, cache *rediscache.Client, rmq *rabbitmq.RabbitMQ) *gin.Engine {
    r := gin.Default()

    // 限流器初始化
    loginLimiter := ...
    registerLimiter := ...
    likeLimiter := ...
    commentLimiter := ...
    socialLimiter := ...

    // account 模块
    accountRepository := account.NewAccountRepository(db)
    accountService := account.NewAccountService(accountRepository, cache)
    accountHandler := account.NewAccountHandler(accountService)
    accountGroup := r.Group("/account")
    { ... }
    protectedAccountGroup := accountGroup.Group("")
    protectedAccountGroup.Use(jwt.JWTAuth(...))
    { ... }

    // video 模块
    videoRepository := ...
    videoService := ...
    videoHandler := ...
    videoGroup := r.Group("/video")
    { ... }
    protectedVideoGroup := videoGroup.Group("")
    protectedVideoGroup.Use(jwt.JWTAuth(...))
    { ... }

    // like 模块
    ...

    // comment 模块
    ...

    // social 模块
    ...

    // feed 模块
    ...

    // message 模块
    ...

    // worker 启动
    ...

    // SSE 通知
    ...

    return r
}
```

### 观察一个模式：每个模块的结构完全一样

以 account 为例：

```go
// 1. 创建三层：Repo → Service → Handler
accountRepository := account.NewAccountRepository(db)
accountService    := account.NewAccountService(accountRepository, cache)
accountHandler    := account.NewAccountHandler(accountService)

// 2. 创建公开路由组（不需要登录）
accountGroup := r.Group("/account")
{
    accountGroup.POST("/register", ..., accountHandler.CreateAccount)
    accountGroup.POST("/login", ..., accountHandler.Login)
    ...
}

// 3. 创建保护路由组（需要登录）
protectedAccountGroup := accountGroup.Group("")
protectedAccountGroup.Use(jwt.JWTAuth(...))   // ← 这行是关键！加上了 JWT 认证中间件
{
    protectedAccountGroup.POST("/logout", accountHandler.Logout)
    protectedAccountGroup.POST("/rename", accountHandler.Rename)
    ...
}
```

**核心区别**：
- **公开路由**：注册、登录、查视频列表 — 不需要登录
- **保护路由**：上传视频、点赞、关注 — 必须带着 Token

保护路由的秘诀是 `.Use(jwt.JWTAuth(...))`，它像一个"门禁"，没有合法 Token 就直接返回 401，请求根本到不了 Handler。

### 整个项目有 8 个路由组

| 路由组 | URL 前缀 | 是否需要登录 | 业务 |
|--------|----------|:----------:|------|
| accountGroup | `/account/*` | 部分需要 | 用户注册登录 |
| videoGroup | `/video/*` | 部分需要 | 视频上下传 |
| likeGroup | `/like/*` | 全部需要 | 点赞 |
| commentGroup | `/comment/*` | 部分需要 | 评论 |
| socialGroup | `/social/*` | 全部需要 | 关注取关 |
| feedGroup | `/feed/*` | 部分需要 | Feed 流 |
| messageGroup | `/message/*` | 全部需要 | 私信 |
| notifGroup | `/notification/*` | 全部需要 | SSE 实时通知 |

### 再注意两个特殊点

1. **feedGroup 有 SoftJWTAuth**：
```go
feedGroup.Use(jwt.SoftJWTAuth(accountRepository, cache))
```
`SoftJWTAuth` 的意思是"有 Token 就解析，没有也不报错"。为什么？因为未登录用户也能刷视频（只是看不到"是否已点赞"的状态）。

2. **多处判断 `!= nil`**：
```go
if rmq != nil { ... }  // RabbitMQ 没连上？跳过消息队列功能
if cache != nil { ... } // Redis 没连上？跳过缓存功能
```
这体现了**优雅降级**的设计：消息队列坏了不影响核心功能（只是点赞变成同步写库），Redis 挂了也能直接查 MySQL（只是慢一点）。

### 小结

扫完 router.go，你应该能列出：项目有哪些 API 模块、哪些 URL、哪些需要登录、哪些不需要。

---

## 第四步：读 account/entity.go — 理解数据结构

**路径**: `internal/account/entity.go`

这是最简单的实体文件。打开它。

### Account 结构体（第 3 行）

```go
type Account struct {
    ID           uint   `gorm:"primaryKey" json:"id"`
    Username     string `gorm:"unique" json:"username"`
    Password     string `json:"-"`
    Token        string `json:"-"`
    RefreshToken string `json:"-"`
    AvatarURL    string `gorm:"type:varchar(512)" json:"avatar_url,omitempty"`
    Bio          string `gorm:"type:varchar(255)" json:"bio,omitempty"`
}
```

逐字段解释：

| 字段 | Go 类型 | gorm 标签含义 | json 标签含义 |
|------|---------|-------------|-------------|
| ID | uint | primaryKey: 主键 | 返回给前端 |
| Username | string | unique: 不能重复 | 返回给前端 |
| Password | string | 无特殊 | **`json:"-"` 序列化时忽略，绝对不返回密码** |
| Token | string | 无 | **`json:"-"` 不返回** |
| RefreshToken | string | 无 | **`json:"-"` 不返回** |
| AvatarURL | string | varchar(512) | 返回，空值时忽略 |
| Bio | string | varchar(255) | 返回，空值时忽略 |

**关键知识点**：
- `json:"-"` 是一个安全措施 — 密码绝不能通过 API 返回给前端
- `json:"xxx,omitempty"` 中的 `omitempty` 表示如果这个字段是空值（""），JSON 里就不输出它

### Request / Response 结构体

继续往下看，你会看到一堆 `XXXRequest` 和 `XXXResponse`：

```go
type CreateAccountRequest struct {
    Username string `json:"username"`
    Password string `json:"password"`
}

type LoginResponse struct {
    Token        string `json:"token"`
    RefreshToken string `json:"refresh_token"`
    AccountID    uint   `json:"account_id"`
    Username     string `json:"username"`
}
```

**这些是前端和后端之间的"合同"**：
- Request = 前端发给后端的 JSON 格式
- Response = 后端返回给前端的 JSON 格式

以注册为例：前端发 `{"username":"zhangsan","password":"123456"}`，后端解析成 `CreateAccountRequest{Username:"zhangsan", Password:"123456"}`。

### 小结

读完 entity.go，你应该理解：
- `Account` struct 定义了数据库的 accounts 表结构
- json tag 控制序列化行为，`json:"-"` 保护敏感字段
- Request/Response 定义了 API 的输入输出格式

---

## 第五步：读 auth/jwt.go — Token 的生成与解析

**路径**: `internal/auth/jwt.go`

在接着读 repo 之前，先看 JWT，因为 account 的 service 层会用到它。

### JWT 是什么？

JWT（JSON Web Token）是一种"自包含的身份令牌"。用户登录后服务器生成一个加密字符串给他，之后用户每次请求都带着这个字符串，服务器解密它就能知道"这个人是谁"。

一个 JWT 长这样（三个部分用 `.` 分隔）：
```
eyJhbGciOiJIUzI1NiJ9.eyJhY2NvdW50SWQiOjF9.签名部分
   ↑ Header        ↑ Payload(载荷)    ↑ Signature
```

载荷里存着 AccountID 和 Username，签名保证"这个 Token 是我签发的，没有被篡改过"。

### 看代码

打开文件，关注这几个核心函数：

1. **GenerateToken** — 生成 Token
   - 把 AccountID 和 Username 放入 Payload
   - 用密钥签名
   - 设置过期时间
   - 返回签好名的字符串

2. **ParseToken** — 解析 Token
   - 验证签名
   - 检查是否过期
   - 提取出 AccountID 和 Username

3. **GenerateRefreshToken** — 生成刷新 Token（有效期更长，用来换新的短 Token）

**对比理解**：
- Token：短期有效（如 2 小时），用来访问 API。即使泄露，影响时间有限。
- RefreshToken：长期有效（如 7 天），只在 Token 过期时用一次，换取新 Token。RefreshToken 的泄露风险更大，所以只在特定接口使用。

### 小结

这一层很简单——就是两个功能：
1. 把用户信息编码成加密字符串（生成）
2. 把加密字符串解码回用户信息（解析）

---

## 第六步：读 account/repo.go — 数据库操作层

**路径**: `internal/account/repo.go`

### 先理解 Repository 模式

Repository 层的职责是：**封装所有数据库操作，上层不需要知道 SQL 怎么写**。

看结构和函数签名：

```go
type AccountRepository struct {
    db *gorm.DB   // 持有数据库连接
}

func NewAccountRepository(db *gorm.DB) *AccountRepository {
    return &AccountRepository{db: db}
}
```

然后是一系列方法：

```go
func (r *AccountRepository) Create(ctx context.Context, account *Account) error
func (r *AccountRepository) FindByID(ctx context.Context, id uint) (*Account, error)
func (r *AccountRepository) FindByUsername(ctx context.Context, username string) (*Account, error)
func (r *AccountRepository) Update(ctx context.Context, account *Account) error
```

### 关注每个方法怎么用 GORM

以 `FindByUsername` 为例：

```go
func (r *AccountRepository) FindByUsername(ctx context.Context, username string) (*Account, error) {
    var account Account
    result := r.db.WithContext(ctx).Where("username = ?", username).First(&account)
    if result.Error != nil {
        return nil, result.Error
    }
    return &account, nil
}
```

逐行解释：

| 代码 | 含义 |
|------|------|
| `r.db` | 数据库连接 |
| `.WithContext(ctx)` | 传递上下文（可以实现超时控制、取消） |
| `.Where("username = ?", username)` | SQL WHERE 条件，`?` 是占位符，防 SQL 注入 |
| `.First(&account)` | 查第一条记录，结果写入 account |
| `result.Error` | GORM 的操作结果，查不到返回 `gorm.ErrRecordNotFound` |

翻译成 SQL：
```sql
SELECT * FROM accounts WHERE username = 'zhangsan' LIMIT 1;
```

**`?` 占位符很重要**：GORM 会自动转义参数，防止 SQL 注入攻击。如果你写 `"username = '" + username + "'"` 且 username 是 `'; DROP TABLE accounts; --`，整个表就被删了。

### 再看 Update 方法

```go
func (r *AccountRepository) Update(ctx context.Context, account *Account) error {
    return r.db.WithContext(ctx).Save(account).Error
}
```

`Save` 会根据主键 ID 是否存在来判断是 INSERT 还是 UPDATE：
- ID 是 0 → INSERT 新记录
- ID 不是 0 → UPDATE 已有记录

### 小结

Repository 层应该保持**纯粹和简单**——只做数据库操作，不包含任何业务逻辑。判断"用户名是否合法"、"密码是否正确"这些事应该放在 Service 层。

---

## 第七步：读 account/service.go — 业务逻辑层

**路径**: `internal/account/service.go`

这是**大脑层**，所有业务判断都在这里。

### 先看结构体定义

```go
type AccountService struct {
    repo      *AccountRepository
    cache     *rediscache.Client
    cacheTTL  time.Duration
}
```

Service 持有 Repo（操作数据库）和 Cache（操作 Redis），TTL 是缓存过期时间。

### 看 CreateAccount（注册逻辑）

逐行分析核心流程：

```go
func (s *AccountService) CreateAccount(ctx context.Context, req *CreateAccountRequest) (*LoginResponse, error) {
    // 1. 校验 — 用户名和密码不能为空
    if req.Username == "" || req.Password == "" {
        return nil, errors.New("用户名和密码不能为空")
    }

    // 2. 查重 — 检查用户名是否已存在
    existing, err := s.repo.FindByUsername(ctx, req.Username)
    if err == nil && existing != nil {
        return nil, errors.New("用户名已存在")
    }

    // 3. 加密 — 密码用 bcrypt 加密后存储（绝不明文存）
    hashedPassword, err := bcrypt.GenerateFromPassword([]byte(req.Password), bcrypt.DefaultCost)

    // 4. 创建 Account 对象
    account := &Account{
        Username: req.Username,
        Password: string(hashedPassword),
    }

    // 5. 写入数据库 → 拿到自增 ID
    if err := s.repo.Create(ctx, account); err != nil {
        return nil, err
    }

    // 6. 生成 JWT Token
    token, _ := auth.GenerateToken(account.ID, account.Username)
    refreshToken, _ := auth.GenerateRefreshToken(account.ID, account.Username)

    // 7. 把 Token 存回数据库（后续可以比对验证、或让 Token 失效）
    account.Token = token
    account.RefreshToken = refreshToken
    s.repo.Update(ctx, account)

    // 8. 返回登录响应
    return &LoginResponse{Token: token, RefreshToken: refreshToken, ...}, nil
}
```

**注册 = 自动登录**：注册成功后直接返回 Token，用户不需要注册后再单独登录。

### 看 Login（登录逻辑）

核心流程：

```go
func (s *AccountService) Login(ctx context.Context, req *LoginRequest) (*LoginResponse, error) {
    // 1. 查用户
    account, err := s.repo.FindByUsername(ctx, req.Username)
    if err != nil { return nil, errors.New("用户名或密码错误") }

    // 2. 验密码 — bcrypt.CompareHashAndPassword 比对加密后的密码
    if err := bcrypt.CompareHashAndPassword([]byte(account.Password), []byte(req.Password)); err != nil {
        return nil, errors.New("用户名或密码错误")
    }

    // 3. 生成新 Token
    token, _ := auth.GenerateToken(account.ID, account.Username)
    refreshToken, _ := auth.GenerateRefreshToken(account.ID, account.Username)

    // 4. 更新数据库中的 Token + 写 Redis 缓存
    account.Token = token
    account.RefreshToken = refreshToken
    s.repo.Update(ctx, account)

    // 5. Token 写入 Redis，过期时间与 JWT 一致
    //    后续 JWT 中间件会先查 Redis 验证 Token 是否有效
    s.cache.SetBytes(ctx, key, []byte(token), ttl)

    return &LoginResponse{...}, nil
}
```

**注意**: 错误提示是"用户名或密码错误"，不具体说是哪个不对 —— 这是安全最佳实践，防止攻击者枚举用户名。

### 看 ChangePassword（改密码）

```go
func (s *AccountService) ChangePassword(...) {
    // 1. 验证旧密码
    bcrypt.CompareHashAndPassword(account.Password, req.OldPassword)
    // 2. 加密新密码
    bcrypt.GenerateFromPassword(req.NewPassword)
    // 3. 更新数据库
    s.repo.Update(ctx, account)
    // 4. Token 重新生成 = 强制其他设备重新登录
    //    （因为改了密码意味着旧 Token 应该失效）
}
```

### 核心知识点：bcrypt

```go
// 加密
hashedPassword, _ := bcrypt.GenerateFromPassword([]byte("123456"), bcrypt.DefaultCost)
// → "$2a$10$N9qo8uLOickgx2ZMRZoMye..."


// 验证
bcrypt.CompareHashAndPassword([]byte(hashedPassword), []byte("123456"))
// → nil (密码正确)
```

bcrypt 的特点：
1. **单向加密**：加密后无法反推原密码，只能比对
2. **相同的密码每次加密结果不同**（因为加了随机盐值），防止彩虹表攻击
3. **故意很慢**：`DefaultCost=10` 意味着计算很耗时，防止暴力破解

### 小结

Service 层的核心职责：
- 数据校验
- 业务规则（用户名唯一、密码正确性）
- 编排调用（调 Repo 存数据、调 Auth 生成 Token、调 Cache 写 Redis）
- 不直接接触 HTTP 请求和数据库 SQL

---

## 第八步：读 account/handler.go — HTTP 处理层

**路径**: `internal/account/handler.go`

Handler 是最薄的一层，只做三件事：**解析参数 → 调用 Service → 返回响应**。

### 看 CreateAccount Handler

```go
func (h *AccountHandler) CreateAccount(c *gin.Context) {
    var req account.CreateAccountRequest

    // 1. 解析请求 — ShouldBindJSON 把 JSON body 解析成 Go struct
    if err := c.ShouldBindJSON(&req); err != nil {
        c.JSON(http.StatusBadRequest, gin.H{"error": "invalid request"})
        return
    }

    // 2. 调用 Service
    resp, err := h.service.CreateAccount(c.Request.Context(), &req)
    if err != nil {
        c.JSON(http.StatusConflict, gin.H{"error": err.Error()})
        return
    }

    // 3. 返回响应
    c.JSON(http.StatusCreated, resp)
}
```

**模式**: Handler 不做任何判断，只做数据传递：
```
前端 JSON → ShouldBindJSON → Go struct → service.Method() → Response struct → c.JSON → 前端 JSON
```

### 重点看 Login Handler

多了一步——**设置 Cookie**（可选）：

```go
func (h *AccountHandler) Login(c *gin.Context) {
    ...
    resp, err := h.service.Login(c.Request.Context(), &req)
    ...
    c.JSON(http.StatusOK, resp)
}
```

### 看 Rename Handler

这个是受保护的路由（要登录），所以能从上下文里拿 AccountID：

```go
func (h *AccountHandler) Rename(c *gin.Context) {
    // 从 JWT 中间件设置的值拿到当前用户 ID
    accountID, exists := c.Get("accountID")
    ...
    err := h.service.Rename(c.Request.Context(), accountID.(uint), req.NewUsername)
    ...
}
```

**`c.Get("accountID")`** 的值是 JWT 中间件放进去的。这就是中间件和 Handler 的协作方式：
```
JWT 中间件: c.Set("accountID", 123)  →  Handler: c.Get("accountID")
```

### 小结

Handler 层就像"接线员"：它不处理业务，只是把请求转给 Service，再把响应转回客户端。

---

## 第九步：读 middleware/jwt/jwt.go — 认证中间件

**路径**: `internal/middleware/jwt/jwt.go`

### 中间件的本质

中间件就是一个**在 Handler 之前执行的函数**，它决定请求是否放行。

```go
func JWTAuth(accountRepo *AccountRepository, cache *Client) gin.HandlerFunc {
    return func(c *gin.Context) {
        // 1. 从请求头提取 Token
        authHeader := c.GetHeader("Authorization")
        // → "Bearer eyJhbGciOi..."

        // 2. 解析 Token
        tokenString := parts[1]
        claims, err := auth.ParseToken(tokenString)
        if err != nil {
            c.AbortWithStatusJSON(401, ...)  // Token 无效，直接返回 401，不往后走了
            return
        }

        // 3. 验证 Token 是否有效
        check(c, claims, tokenString, accountRepo, cache)
        // ← check 函数里先查 Redis，没有则查 DB

        // 4. 放行 — 把 accountID 和 username 放入上下文
        c.Set("accountID", claims.AccountID)
        c.Set("username", claims.Username)
        c.Next()  // ← 这一行调用下一个中间件或 Handler
    }
}
```

### check 函数的容错设计

```go
func check(...) {
    key := cache.Key("account:%d", claims.AccountID)

    // 先查 Redis（快）
    if cache != nil {
        b, err := cache.GetBytes(cacheCtx, key)
        if err == nil {
            if string(b) != tokenString {
                c.AbortWithStatusJSON(401, ...)  // Token 已被替换（可能是挤下线）
                return
            }
            // Token 匹配，放行
            c.Set("accountID", claims.AccountID)
            c.Set("username", claims.Username)
            c.Next()
            return
        }
    }

    // Redis 挂了/未命中 → 降级查 MySQL
    accountInfo, err := accountRepo.FindByID(ctx, claims.AccountID)
    if err != nil || accountInfo.Token != tokenString {
        c.AbortWithStatusJSON(401, ...)
        return
    }

    // 回写 Redis（下次就快了）
    cache.SetBytes(ctx, key, []byte(tokenString), 24*time.Hour)

    c.Set("accountID", claims.AccountID)
    c.Set("username", claims.Username)
    c.Next()
}
```

### JWTAuth vs SoftJWTAuth

```go
func JWTAuth(...) gin.HandlerFunc {
    // Token 缺失或无效 → 直接 401
}
func SoftJWTAuth(...) gin.HandlerFunc {
    // Token 缺失 → 游客身份继续访问（c.Next()）
    // Token 存在但无效 → 401
}
```

**使用场景**：
- `JWTAuth`: 点赞、评论、关注等需要明确身份的操作
- `SoftJWTAuth`: Feed 流（游客也能看视频，只是看不到"是否已点赞"）

---

## Part 1 检验清单

读完以上所有文件后，你应该能回答以下问题：

1. 项目启动时加载了什么配置？如果配置文件不存在会发生什么？
2. 数据库里有多少张表？每张表对应哪个 Go struct？
3. 项目的 API 分为几个路由组？哪些是公开的，哪些需要登录？
4. 注册一个新用户的完整流程是怎样的？（从前端发 JSON 到返回 Token）
5. 密码是怎么存储的？为什么不能存明文？
6. JWT Token 是什么？它里面存了什么信息？
7. JWT 中间件是怎么验证用户身份的？Redis 挂了还能验证吗？
8. `json:"-"` 标签的作用是什么？什么字段应该用它？
9. Handler、Service、Repository 三层各自负责什么？
10. `SoftJWTAuth` 和 `JWTAuth` 的区别是什么？
11. 为什么登录失败时的错误提示是"用户名或密码错误"而不是"该用户名不存在"？

如果大部分都能回答出来，恭喜你，Part 1 毕业。可以进入 Part 2 了。

---

## 下一步

Part 2 将涵盖阶段 4~5：social 模块（多对多关系）+ 限流与 Redis 基础。
