# 性能测试指南

本文档说明如何用 k6、Prometheus 和 Grafana 测 GCFeed 的接口性能、QPS、P95 延迟、错误率和缓存效果。

## 前置准备

安装 k6：

```bash
brew install k6
```

启动项目：

```bash
cd /Users/sealos/repositories/GCFeed/apps
docker compose up -d --build
```

确认 API 正常：

```bash
curl http://127.0.0.1:8080/health
```

确认监控正常：

```bash
curl http://127.0.0.1:8080/metrics
curl http://127.0.0.1:9090/-/ready
curl http://127.0.0.1:3000/api/health
```

Grafana 面板：

```text
http://127.0.0.1:3000/d/gcfeed-overview/gcfeed-overview
```

默认账号密码：

```text
admin / admin
```

## 测最新视频流

目标：测公开视频 Feed 的 QPS、成功率、平均延迟和 P95 延迟。

```bash
SCENE=timeline VUS=20 DURATION=60s THINK_TIME=1 k6 run - <<'EOF'
import http from "k6/http";
import { check, sleep } from "k6";
import { Rate } from "k6/metrics";

const BASE_URL = (__ENV.BASE_URL || "http://127.0.0.1:8080").replace(/\/$/, "");
const SCENE = __ENV.SCENE || "timeline";
const LIMIT = Number(__ENV.LIMIT || 10);
const THINK_TIME = Number(__ENV.THINK_TIME || 1);
const successRate = new Rate("feed_success_rate");

export const options = {
  vus: Number(__ENV.VUS || 20),
  duration: __ENV.DURATION || "60s",
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<500"],
    feed_success_rate: ["rate>0.99"],
  },
};

export default function () {
  const url = `${BASE_URL}/api/feed-items?scene=${encodeURIComponent(SCENE)}&limit=${LIMIT}`;
  const res = http.get(url);
  const ok = check(res, {
    "status is 200": (r) => r.status === 200,
    "has feed items array": (r) => Array.isArray(r.json().items),
  });
  successRate.add(ok);
  sleep(THINK_TIME);
}
EOF
```

重点看：

- `http_reqs` 后面的 `/s`：QPS
- `http_req_duration avg`：平均延迟
- `http_req_duration p(95)`：P95 延迟
- `http_req_failed`：失败率
- `feed_success_rate`：业务成功率

## 测热门榜单

目标：测热榜读取链路，包括 Redis 热榜窗口和 Feed 卡片组装。

```bash
SCENE=hot VUS=20 DURATION=60s THINK_TIME=1 k6 run - <<'EOF'
import http from "k6/http";
import { check, sleep } from "k6";
import { Rate } from "k6/metrics";

const BASE_URL = (__ENV.BASE_URL || "http://127.0.0.1:8080").replace(/\/$/, "");
const SCENE = __ENV.SCENE || "hot";
const LIMIT = Number(__ENV.LIMIT || 10);
const THINK_TIME = Number(__ENV.THINK_TIME || 1);
const successRate = new Rate("feed_success_rate");

export const options = {
  vus: Number(__ENV.VUS || 20),
  duration: __ENV.DURATION || "60s",
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<500"],
    feed_success_rate: ["rate>0.99"],
  },
};

export default function () {
  const url = `${BASE_URL}/api/feed-items?scene=${encodeURIComponent(SCENE)}&limit=${LIMIT}`;
  const res = http.get(url);
  const ok = check(res, {
    "status is 200": (r) => r.status === 200,
    "has feed items array": (r) => Array.isArray(r.json().items),
  });
  successRate.add(ok);
  sleep(THINK_TIME);
}
EOF
```

## 测推荐流

推荐流需要登录态。先准备一个账号密码，再运行：

```bash
ACCOUNT="你的账号" PASSWORD="你的密码" VUS=20 DURATION=60s THINK_TIME=1 k6 run - <<'EOF'
import http from "k6/http";
import { check, sleep } from "k6";
import { Rate } from "k6/metrics";

const BASE_URL = (__ENV.BASE_URL || "http://127.0.0.1:8080").replace(/\/$/, "");
const ACCOUNT = __ENV.ACCOUNT || "";
const PASSWORD = __ENV.PASSWORD || "";
const LIMIT = Number(__ENV.LIMIT || 10);
const THINK_TIME = Number(__ENV.THINK_TIME || 1);
const successRate = new Rate("feed_success_rate");

export const options = {
  vus: Number(__ENV.VUS || 20),
  duration: __ENV.DURATION || "60s",
  thresholds: {
    http_req_failed: ["rate<0.01"],
    http_req_duration: ["p(95)<500"],
    feed_success_rate: ["rate>0.99"],
  },
};

export function setup() {
  const res = http.post(
    `${BASE_URL}/api/sessions`,
    JSON.stringify({ account: ACCOUNT, password: PASSWORD }),
    { headers: { "Content-Type": "application/json" } }
  );
  if (res.status !== 200) {
    throw new Error(`login failed: status=${res.status} body=${res.body}`);
  }
  return { token: res.json().access_token };
}

export default function (data) {
  const res = http.post(
    `${BASE_URL}/api/feed-queries`,
    JSON.stringify({
      scene: "recommend",
      limit: LIMIT,
      context: { request_id: `k6-recommend-${Date.now()}-${__VU}-${__ITER}` },
    }),
    {
      headers: {
        "Content-Type": "application/json",
        Authorization: `Bearer ${data.token}`,
      },
    }
  );
  const ok = check(res, {
    "status is 200": (r) => r.status === 200,
    "has feed items array": (r) => Array.isArray(r.json().items),
  });
  successRate.add(ok);
  sleep(THINK_TIME);
}
EOF
```

## 测极限 QPS

普通压测会模拟用户停顿，`THINK_TIME=1` 时 20 VU 的理论 QPS 接近 20。测服务极限吞吐时，把等待时间设成 0：

```bash
SCENE=timeline VUS=50 DURATION=60s THINK_TIME=0 k6 run - <<'EOF'
import http from "k6/http";
import { check, sleep } from "k6";

const BASE_URL = (__ENV.BASE_URL || "http://127.0.0.1:8080").replace(/\/$/, "");
const SCENE = __ENV.SCENE || "timeline";
const THINK_TIME = Number(__ENV.THINK_TIME || 0);

export const options = {
  vus: Number(__ENV.VUS || 50),
  duration: __ENV.DURATION || "60s",
};

export default function () {
  const res = http.get(`${BASE_URL}/api/feed-items?scene=${SCENE}&limit=10`);
  check(res, { "status is 200": (r) => r.status === 200 });
  sleep(THINK_TIME);
}
EOF
```

逐步增加 `VUS`：

```bash
VUS=50
VUS=100
VUS=200
```

当 P95 明显升高、失败率上升或 CPU/数据库压力明显升高时，就接近当前本地环境上限。

## 如何解读结果

示例：

```text
http_reqs......................: 1200    19.85/s
http_req_duration..............: avg=5.35ms p(95)=17.96ms
http_req_failed................: 0.00%
feed_success_rate..............: 100.00%
```

含义：

- `http_reqs 19.85/s`：QPS 约 19.85
- `avg=5.35ms`：平均响应时间 5.35ms
- `p(95)=17.96ms`：95% 请求在 17.96ms 内完成
- `http_req_failed=0.00%`：HTTP 失败率为 0
- `feed_success_rate=100%`：业务检查全部通过

可写进简历：

```text
使用 k6 对 Feed 接口进行 20 VU / 60s 压测，完成 1200 次请求，吞吐量约 19.85 QPS，成功率 100%，错误率 0%，P95 延迟 17.96ms。
```

## 结合 Grafana 看指标

压测时打开：

```text
http://127.0.0.1:3000/d/gcfeed-overview/gcfeed-overview
```

重点观察：

- API QPS
- API 5xx Error Rate
- API P95 Latency
- Feed P95 Latency
- Feed Cache Hit Rate
- Upload and Video Processing P95
- Worker Success Rate

Prometheus 也可以直接查询：

```promql
sum(rate(gcfeed_http_requests_total[5m])) by (route)
histogram_quantile(0.95, sum(rate(gcfeed_http_request_duration_seconds_bucket[5m])) by (le, route))
histogram_quantile(0.95, sum(rate(gcfeed_feed_request_duration_seconds_bucket[5m])) by (le, scene))
sum(rate(gcfeed_feed_cache_requests_total{result="hit"}[5m])) by (area)
```

## 测试前的数据准备

为了让结果更接近真实场景，建议先准备：

- 20 到 50 个公开视频
- 多个用户
- 一些点赞、收藏、评论
- 至少一次推荐流访问，让推荐候选链路产生数据

当 Feed 返回空数组时，延迟指标仍然有效，业务场景说服力会弱一些。

## 对照测试关注流活跃粉预推

`GCFEED_ACTIVE_PREPUSH_LIMIT=0` 是当前默认值。混合作者发布时只写 `outbox`。将上限设为 `100` 后，Worker 写完 `outbox` 再向最多 100 位近期活跃粉丝写 `inbox`。普通作者的推送路径相同。两组读页均会查混合作者的 `outbox`。

活跃候选按作者保存在 Redis。已登录用户打开关注流第一页会记录活跃，每个用户对同一作者最多每分钟写一次。每个作者最多保留 1,000 个候选，发布时只选最近 24 小时内活跃的用户。读页按当前关注关系过滤候选。

粉丝数达到 10,000 时进入混合分发，低于 9,000 时切回推送。策略随粉丝计数写入 `user_relation_stat`。只要还关注有过降档记录的作者，读页就走 SQL 时间线。当前时间线没有固定历史期限，这个回查可以覆盖多次升降档和 Redis 裁剪后的旧视频。

### Redis 对照实验

准备一个测试 Redis 实例。测试会创建独立的键，结束后清理。下面的命令在 PowerShell 中运行。

```powershell
docker run --rm -d --name gcfeed-following-bench-redis -p 127.0.0.1:16379:6379 redis:7.4-alpine
Set-Location apps/api
$env:GCFEED_EXPERIMENT_REDIS = '127.0.0.1:16379'
go test ./internal/infra/cache -run '^TestFollowingRedisExperiment$' -count=3 -v
docker stop gcfeed-following-bench-redis
```

每组使用 30 位混合作者、100 位活跃粉丝和 360 条发布事件，连续读取 1,000 页，校验前两页的视频 ID、同一发布时间的排序和跨页去重。计时涵盖 Redis 分发写入与索引读页，HTTP 请求、MySQL 查询和 RabbitMQ 排队耗时需用整链路测试测量。

本机 Docker Redis 7.4 三轮结果如下。每轮每个方案单独采样，表中是三轮的最小值到最大值。

| 方案 | 每轮 inbox 投递 | 每页 outbox 读取 | 发布写入 P99 | 索引读页 P99 |
| --- | ---: | ---: | ---: | ---: |
| 大 V 只拉 | 0 | 30 | 1.52–1.86 ms | 3.29–3.70 ms |
| 预推 100 位活跃粉丝 | 36,000 | 30 | 5.39–7.45 ms | 3.40–3.92 ms |

### 通过 Compose 切换整链路方案

```powershell
$env:GCFEED_ACTIVE_PREPUSH_LIMIT = '0'  # 对照组。实验组改为 100
docker compose -f apps/docker-compose.yml up -d --build
```

两个方案分别从相同的 MySQL 和 Redis 初始数据启动。用同一组用户访问 `GET /api/feed-items?scene=following&limit=10`，请求带 JWT，发布频率、请求并发和测试时长固定。发布前由活跃用户打开关注流第一页，给两组相同的活跃记录。记录成功率、每页的 `outbox` 读数、`inbox` 投递数以及 API 和 Worker 的 P95、P99。

- API 请求延迟用 k6 的 `http_req_duration`，关注流请求和发布请求分别打标签。
- 用 `gcfeed_feed_cache_requests_total{area="following_outbox"}` 的增量合计 `outbox` 读取次数。
- 用 `gcfeed_feed_cache_writes_total{area="following_inbox",result="success"}` 的增量统计投递次数。这个指标包含普通作者的投递和消息重试。
- 用 `gcfeed_worker_job_duration_seconds_bucket{job="video_fanout"}` 估算异步分发延迟。


### 本机关注流 API 实测（2026-12-05）

两组使用同一份 API 和 Worker 构建，通过 `GCFEED_ACTIVE_PREPUSH_LIMIT` 切换大 V 分发策略。测试数据有 30 位混合作者、100 位读者和 360 条视频，每位读者关注全部 30 位作者。每轮先用真实 HTTP 请求记录用户活跃，再通过 RabbitMQ 重放相同的发布事件，等待 Worker 建好 Redis 索引。

每轮预热 2 秒，然后以 16 个并发请求持续读取关注流第一页 10 秒。客户端带 JWT，每次校验 HTTP 状态和返回的 10 个视频 ID。QPS 按成功请求数除以实际计时时长计算，P99 为客户端观测值。计时阶段只压读请求。

| 执行轮次 | 活跃粉预推上限 | 成功请求 | 失败请求 | QPS | P99 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 0 | 7,980 | 0 | 797.14 | 36.726 ms |
| 2 | 100 | 7,098 | 0 | 709.29 | 40.394 ms |
| 3 | 100 | 6,968 | 0 | 695.49 | 41.758 ms |
| 4 | 0 | 6,969 | 0 | 696.14 | 41.567 ms |
| 5 | 0 | 7,164 | 0 | 715.16 | 42.495 ms |
| 6 | 100 | 6,907 | 0 | 690.06 | 47.196 ms |

逐轮中位数从 715.16 QPS 和 41.567 ms 变为 695.49 QPS 和 41.758 ms。六轮共 43,086 个请求，全部通过校验。这个结果覆盖本机热缓存下的首页读取。

## 热点点赞读写对照

API 和 Worker 使用相同的构建。两个开关默认都是 `0`，可分别测读写开销。

| 开关 | 配置位置 | 设为 `1` 时 |
| --- | --- | --- |
| `GCFEED_LOCAL_STAT_CACHE` | API | Feed 先查进程内公开计数快照，只把未命中的视频发给 Redis |
| `GCFEED_VERSIONED_LIKES` | API 和 Worker | 点赞及取消点赞由 Lua 原子更新分片成员、增量和版本。Worker 按版本落库并恢复未完成事件 |

读侧按实例维护 3 × 4,096 的 Count-Min Sketch 与最多 100 项的最小堆。计数窗口为 10 秒，公开 `FeedStat` 快照的本地 TTL 为 500 毫秒。TTL 控制进程内快照复用时间，展示计数的新鲜度还取决于 Redis 原始快照。当前用户的 `liked` 仍按用户查询。

写侧沿用 16 个计数分片。Lua 把待处理事件和版本一起写进 Redis。API 将事件交给本地有界队列，RabbitMQ 发布和确认由后台协程执行。Worker 在 MySQL 更新成功后清除待处理记录。队列满、API 进程退出或发布失败时，未落库的事件仍可以从 Redis 恢复。超过 5 秒仍留在 Redis 的记录可由 Worker 重放，重复或乱序事件按关系版本判断。补偿依赖 Redis 保有待处理记录。启用前先消费完旧版点赞消息，再让 API 和 Worker 一起使用版本化路径。对照实验使用独立数据，已有版本化点赞的关系继续使用版本化写入。

版本化点赞先检查 Redis 中已验证的计数基数。基数缺失、字段不齐或旧缓存未验证时才回查 MySQL。单个 API 实例会合并同一视频的并发回源。视频软删除会标记基数不可用，删除请求重试也会补做该标记。用户点赞关系的冷启动仍由独立的状态查询处理。

### 压测方法

读写各用 16 并发，每种配置交替跑三轮，每轮计时 8 秒。读侧预热 2 秒，使用 JWT 访问时间线首页，每页 10 条，并检查 HTTP 状态和视频顺序。Redis 读取量按 `gcfeed_feed_cache_requests_total{area="stat"}` 的增量除以请求数计算，反映每页向 Redis 请求的统计快照 Key 数。

写侧每轮用一条初始为零赞的视频，16 个账号各自连续交替发送点赞和取消点赞，并检查返回的状态。计时结束后等待 Worker 消费，确认最终的行为记录和 `video_stat` 总数与请求结果一致。QPS 用成功请求除以实际用时，P99 来自客户端。另验证 Redis 冷状态下取消已有点赞、同幂等键重试、旧版本事件和未发出事件的恢复。


### 读取实测（2026-12-05）

| 轮次 | 本地缓存 | QPS | HTTP P99 | 每页 Redis 统计 Key | 成功请求 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 关 | 1,897.81 | 18.943 ms | 10.000 | 15,191 |
| 2 | 开 | 1,781.89 | 20.422 ms | 0.077 | 14,262 |
| 3 | 开 | 1,929.50 | 18.447 ms | 0.071 | 15,446 |
| 4 | 关 | 1,614.82 | 20.583 ms | 10.000 | 12,929 |
| 5 | 关 | 1,767.96 | 18.460 ms | 10.000 | 14,165 |
| 6 | 开 | 1,861.12 | 18.949 ms | 0.064 | 14,893 |

读侧共 86,886 个请求，全部通过校验。逐轮中位数为 1,767.96 → 1,861.12 QPS，P99 为 18.943 → 18.949 ms。每页统计 Key 从 10.000 降到 0.071。该流量反复读取相同的热门首页。


### 计数可见延迟

先读取首页建立快照，再变更首页第一条视频的点赞。点赞接口返回后，每 10 毫秒轮询页面，直到公开计数更新。每组交替做了 5 次，从写响应到读到新计数的中位数为 **4.76 ms → 423.48 ms**，范围为 **3.76–4.97 ms → 413.63–445.33 ms**。本地快照按 500 毫秒 TTL 自然过期。


### 写入历史对照（HTTP 等待发布确认）

首次按测试 MySQL 的默认持久化设置跑基线时，最后一个请求发出后 60 秒仍未完成消费，停机时 RabbitMQ 还有 1,157 条待消费消息。下面的两组正式对照统一使用独立测试库的 `innodb_flush_log_at_trx_commit=2` 和 `sync_binlog=0`，以便每轮都能验证最终计数。写入中位数仅对应这套本机设置。

| 轮次 | 写入方案 | QPS | HTTP P99 | 成功请求 | 计时后核对收敛用时 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | WATCH | 547.50 | 82.584 ms | 4,392 | 37.16 s |
| 2 | Lua + 版本 + 发布确认 | 96.37 | 488.500 ms | 790 | 1.53 s |
| 3 | Lua + 版本 + 发布确认 | 96.34 | 426.802 ms | 803 | 1.07 s |
| 4 | WATCH | 618.16 | 47.456 ms | 4,961 | 45.09 s |
| 5 | WATCH | 554.14 | 65.231 ms | 4,443 | 41.41 s |
| 6 | Lua + 版本 + 发布确认 | 29.00 | 727.564 ms | 242 | < 0.01 s |

写入共 15,631 个请求，全部通过响应校验。六轮均核对了最终点赞状态和 SQL 计数。逐轮中位数为 554.14 → 96.34 QPS，HTTP P99 为 65.231 → 488.500 ms。新版每轮发送的事件更少，两组收敛用时对应的工作量不同。该对照测量整套写入路径，包含 Redis 待落库记录和 RabbitMQ 发布确认的开销。


### 写入复测（RabbitMQ 后台发布）

将 RabbitMQ 发布及确认移出请求链路后，沿用 16 并发、每轮 8 秒和各跑三轮的设置。两组都使用同一独立测试库的 `innodb_flush_log_at_trx_commit=2`、`sync_binlog=0`。每轮使用零赞视频，核对最后的用户状态与 MySQL 总数，再等后台发布、RabbitMQ 队列及 Redis 待落库记录排空。

| 轮次 | 写入方案 | QPS | HTTP P99 | 成功请求 | 最终 SQL 状态核对用时 |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | WATCH 旧版 | 596.51 | 67.569 ms | 4,789 | 46.72 s |
| 2 | Lua + Redis 待落库记录 + 后台发布 | 452.63 | 364.814 ms | 3,629 | 21.07 s |
| 3 | Lua + Redis 待落库记录 + 后台发布 | 383.28 | 831.908 ms | 3,095 | 16.93 s |
| 4 | WATCH 旧版 | 523.99 | 80.396 ms | 4,208 | 40.01 s |
| 5 | WATCH 旧版 | 561.55 | 59.061 ms | 4,522 | 43.90 s |
| 6 | Lua + Redis 待落库记录 + 后台发布 | 412.03 | 274.802 ms | 3,312 | 23.50 s |

六轮共 23,555 个请求，全部通过响应校验和落库核对。逐轮中位数为旧版 561.55 QPS、67.569 ms，新版 412.03 QPS、364.814 ms。上一轮由 HTTP 等待 RabbitMQ 发布确认的新版为 96.34 QPS、488.500 ms。上一轮数据单独保留作参考。

暂停 RabbitMQ 后，新版点赞在 51.493 ms 内返回成功。Worker 在 RabbitMQ 恢复前从 Redis 补写 MySQL，计数为 1。复测中接口仍会同步查询统计和处理点赞通知，出现过约 829 ms 的通知查询；本次没有按步骤拆分 P99。


### 写入复测（基数缺失才回源）

对照组为后台发布版本的原构建，每次点赞都读取 MySQL 基数。实验组命中已验证的 Redis 基数时直接复用。两个版本同时启用后台发布，轮流使用同一套本机 MySQL、Redis 和 RabbitMQ，均为单热点视频、16 并发、每轮计时 8 秒。每轮从零赞开始，等 SQL 状态核对完成、后台队列排空后再开始下一轮。测试库持久化设置沿用上一次复测。

| 轮次 | 基数读取 | QPS | HTTP P99 | 成功请求 |
| ---: | --- | ---: | ---: | ---: |
| 1 | 每次查 MySQL | 718.79 | 64.757 ms | 5,766 |
| 2 | Redis 缺失才回源 | 570.87 | 243.323 ms | 4,570 |
| 3 | Redis 缺失才回源 | 545.82 | 404.334 ms | 4,378 |
| 4 | 每次查 MySQL | 496.37 | 216.785 ms | 3,982 |
| 5 | 每次查 MySQL | 559.90 | 197.177 ms | 4,485 |
| 6 | Redis 缺失才回源 | 312.36 | 785.588 ms | 2,576 |

逐轮中位数为 559.90 → 545.82 QPS，HTTP P99 为 197.177 → 404.334 ms。六轮共 25,757 个请求，全部通过响应与最终落库校验。

单独打开 MySQL 查询日志验证了基数查询。旧版两次请求共查两次。新版冷请求查一次，随后热请求查零次，原有 SQL 点赞数正确计入返回值。视频软删除后，后续点赞返回 404。正式计时前关闭查询日志。


### 单热点视频 1,000 客户端突发

开启版本化点赞时，写请求只更新命中的 Redis 分片及待落库事件，返回点赞状态。总数由 Feed 读取 15 秒快照，快照缺失时用同一个 Redis pipeline 读取基数与各分片重建。热榜和通知由 Worker 在版本化事件落库后处理。Web 已按可选 `like_count` 处理响应，缺失时继续显示已有的计数快照。

两组使用同一测试库，热点视频基数和用户关系预热。每轮换一条零赞视频，1,000 个账号各发一次首次点赞。1,000 条 HTTP 连接先分批建立，计时从同时放行点赞请求到最后一个响应，落库时间单独核对。

| 轮次 | 写入路径 | 成功 QPS | HTTP P99 | 成功/尝试 |
| ---: | --- | ---: | ---: | ---: |
| 7 | 旧版请求内汇总和副作用 | 446.77 | 2,227.713 ms | 1,000/1,000 |
| 8 | 新版分片写入 | 5,821.78 | 154.478 ms | 1,000/1,000 |
| 9 | 新版分片写入 | 8,383.54 | 98.948 ms | 1,000/1,000 |
| 10 | 旧版请求内汇总和副作用 | 442.25 | 2,241.275 ms | 1,000/1,000 |
| 11 | 旧版请求内汇总和副作用 | 354.14 | 2,810.254 ms | 1,000/1,000 |
| 12 | 新版分片写入 | 6,989.18 | 112.541 ms | 1,000/1,000 |

每轮 1,000 条点赞均在 MySQL 核对通过。三轮中位数为 442.25 → 6,989.18 QPS，P99 为 2,241.275 → 112.541 ms。同步建立 1,000 条新连接的另六轮有大量请求未到达 HTTP 处理器，分开观察连接突发。上表为热连接的一次性突发，稳态容量需用固定到达率长时间验证。


### 单视频点赞固定到达率压测

使用 k6 2.4.0 的 `constant-arrival-rate`。每档一条零赞视频，每个 JWT 对应的账号只提交一次首次点赞。共准备 185,000 个账号，预热 Redis 视频基数及未点赞的用户关系。测试在 i7-11700、16 GiB 内存的本机进行，API、Worker 和 k6 在 Windows 运行，MySQL、Redis 和 RabbitMQ 在同机 Docker 运行。MySQL 测试设置为 `innodb_flush_log_at_trx_commit=2`、`sync_binlog=0`。

成功 QPS 按发压窗口内返回 HTTP 200 且点赞状态有效的次数计算。P99 和错误率取同一窗口，k6 漏发和窗口结束后返回的请求单独记录。HTTP 达标线为 P99 < 50 ms、错误率 < 0.5%、零漏发。端到端稳态同时要求 Redis 待落库积压没有持续增长。

| 测试 | 发压 / 秒 | 时长 | 成功 QPS | HTTP P99 | 漏发 | 阶段末 Redis 待落库 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 低速阶梯 | 25 | 20 s | 25.00 | 8 ms | 0 | 2 |
| 低速阶梯 | 50 | 20 s | 50.00 | 8 ms | 0 | 277 |
| 稳态复核 | 25 | 120 s | 25.00 | 9 ms | 0 | 0 |

三轮低速测试均无 HTTP 业务错误。120 秒稳态窗口内成功 3,000 次，另有 1 次在窗口结束后返回，最终 Redis、SQL 计数和有效行为行均为 3,001。50 请求/秒档结束时，达到 Redis 的 1,001 次点赞中落库 724 次，剩余 277 次随后排空。

高压阶梯每档 30 秒，积压连续承接。Redis 待落库列为当档视频的事件，RabbitMQ 计数覆盖整队列。

| 发压 / 秒 | 成功 QPS | HTTP P99 | 错误率 | k6 漏发 | 阶段末 Redis 待落库 |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1,000 | 999.93 | 12 ms | 0.000% | 0 | 28,499 |
| 2,000 | 1,981.03 | 56 ms | 0.163% | 468 | 59,435 |
| 3,500 | 3,497.80 | 88 ms | 0.039% | 0 | 104,961 |
| 5,000 | 4,818.07 | 169 ms | 0.253% | 4,883 | 144,751 |
| 5,500 | 4,884.20 | 174 ms | 0.725% | 16,845 | 147,084 |
| 6,000 | 4,731.27 | 193 ms | 1.201% | 35,738 | 142,547 |

前两档高压分别预分配 256 个 VU，之后各档预分配 600 个。高压停发时有 622,147 个 Redis 待落库事件，RabbitMQ 有 23,690 个未 ACK 消息。约 32.11 秒后，MySQL 增加 1,685 条，实测追赶约 52.5 次/秒，仍有 620,462 个 Redis 待落库事件。RabbitMQ 未 ACK 达到 25,675，其中包含停发后后台继续发布的消息。

保存高压数据后清空隔离环境的测试积压，再以 1,200 个 VU 单独复核 5,500 请求/秒、30 秒。有效吞吐为 4,239.00 QPS，P99 为 428 ms，错误率 7.891%，漏发 25,737 次，结束时仍有 127,976 个 Redis 待落库事件。此档和连续阶梯的初始积压不同，作为发压并发复核记录。以上极限为本机与本次发压配置下观察到的结果。


### 关注流固定到达率压测

使用 k6 2.4.0 的 `constant-arrival-rate` 压带 JWT 的关注流接口。测试数据为 1,600 位读者、36 位普通作者、16 位混合作者、44,800 条关注关系和 1,664 条视频。每位读者关注 20 位普通作者和 8 位混合作者。测试提前核对所有读者的首页与后续页，正式请求按约 80% 首页、20% 带同一读者真实游标的后续页混合，每页 20 条。

两组使用同一份 API 构建和 SQL 数据。测试夹具复用发布 Worker 的处理入口重建 Redis 索引。对照组不预推，实验组每条大 V 视频最多预推 100 位活跃粉丝。两组分别有 1,024,000 和 1,075,200 个 `inbox` 条目，`outbox` 都有 512 个条目。读侧压测期间没有视频发布请求，计数缓存按正常 TTL 过期。

成功 QPS 按固定计时窗口内通过业务校验的响应数计算。HTTP P99 和错误率使用同一窗口，k6 漏发单列。通过条件为 P99 < 50 ms、错误率 < 0.5%、漏发为零且成功吞吐至少达到目标发压的 99%。每个探索档持续 20 秒，之后在两组上用 120 秒验证共同的候选档位。API 和 k6 运行在同一 Windows 主机，MySQL、Redis、RabbitMQ 在同机 Docker。

