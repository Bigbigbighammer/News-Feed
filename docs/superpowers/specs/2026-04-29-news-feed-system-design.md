# News Feed 系统设计规格说明书

**版本:** 1.0  
**日期:** 2026-04-29  
**状态:** 已确认

---

## 1. 概述

### 1.1 系统定位

生产级社交 News Feed 系统，支持用户发布帖子并查看关注者的帖子，按时间逆序排列。

### 1.2 规模指标

| 指标 | 数值 |
|------|------|
| 日活用户 (DAU) | 5 亿 |
| 单用户最大关注数 | 5000 |
| 日新增帖子量 | 数亿级 |
| 年数据增量 | ~365TB |

### 1.3 技术栈

| 层次 | 选型 |
|------|------|
| 语言 & JDK | Java 17 |
| 框架 | Spring Boot 3.x + Spring Cloud |
| API 网关 | Spring Cloud Gateway |
| 注册/配置中心 | Nacos |
| 熔断限流 | Sentinel |
| 消息队列 | Kafka (4个Topic) |
| 缓存 | Redis Cluster ×3 |
| 主存储 | MySQL (ShardingSphere-JDBC 64分片) |
| 图数据库 | Neo4j Causal Cluster + Fabric |
| 对象存储 | Object Storage (STS 直传) |
| CDN | HTTPS CDN |
| 认证 | Spring Security + JWT + Redis 黑名单 |
| 监控 | Micrometer + Prometheus + Grafana |
| 链路追踪 | SkyWalking |
| 容器编排 | Docker + Kubernetes |

---

## 2. 系统架构

### 2.1 架构全景图

参见 `docs/architecture-v1.0.drawio`

### 2.2 服务划分

| 服务 | 职责 | 通信方式 |
|------|------|---------|
| **Gateway** | API 网关、JWT 认证、令牌桶限流、路由 | - |
| **帖子服务** | 帖子 CRUD、幂等校验、发 Kafka 消息 | REST + Kafka |
| **广播服务** | Fanout Worker：查 Neo4j → Pipeline 写 Redis | Kafka 消费 |
| **News Feed 服务** | Feed 读取、批量组装、名人拉取合并 | REST |
| **媒体处理服务** | 异步审核、转码、缩略图生成 | Kafka |
| **互动服务** | 点赞/取消点赞、回复帖子，同步更新 Redis + 异步刷 MySQL | REST |
| **通知服务** | 接口占位，对接外部通知系统 | REST |

所有服务均为独立 Spring Boot 应用，独立部署，通过 Nacos 注册发现。

### 2.3 服务间通信

- **同步查询** → REST (Feign/RestTemplate)
- **异步操作** → Kafka (Fanout分发、通知、媒体处理)
- **事件驱动** → 发帖触发 Fanout，OSS 上传触发媒体处理

---

## 3. API 设计

### 3.1 获取上传凭证

```
GET /v1/upload/credentials
Authorization: Bearer <jwt>

Response 200:
{
    "sts_token": "...",
    "access_key": "...",
    "secret_key": "...",
    "expiration": "2026-04-30T00:00:00Z",
    "bucket": "news-feed-media",
    "region": "cn-east-1",
    "max_file_size": 104857600
}
```

### 3.2 发布帖子

```
POST /v1/posts
Authorization: Bearer <jwt>
Idempotency-Key: <UUID>
Content-Type: application/json

Request:
{
    "content": "纯文本内容",
    "media_urls": ["key-abc123.jpg", "key-def456.mp4"],
    "visibility": "public"
}

Response 202:
{
    "post_id": "1234567890",
    "status": "pending_media",
    "created_at": "2026-04-29T10:30:00Z"
}
```

### 3.3 获取 News Feed

```
GET /v1/me/feed?cursor=<timestamp>&limit=20
Authorization: Bearer <jwt>

Response 200:
{
    "posts": [
        {
            "post_id": "1234567890",
            "author": {
                "user_id": "456",
                "username": "alice",
                "avatar_url": "https://cdn.example.com/avatar/456.jpg",
                "is_verified": false
            },
            "content": "纯文本内容",
            "media_urls": ["https://cdn.example.com/processed/abc.jpg"],
            "like_count": 42,
            "reply_count": 5,
            "is_liked": false,
            "created_at": "2026-04-29T10:30:00Z"
        }
    ],
    "next_cursor": "1714380600",
    "has_more": true
}
```

### 3.4 点赞帖子

```
POST /v1/posts/{post_id}/like
Authorization: Bearer <jwt>
Idempotency-Key: <UUID>

Response 200:
{
    "post_id": "1234567890",
    "is_liked": true,
    "like_count": 43
}
```

取消点赞:

```
DELETE /v1/posts/{post_id}/like
Authorization: Bearer <jwt>

Response 200:
{
    "post_id": "1234567890",
    "is_liked": false,
    "like_count": 42
}
```

### 3.5 回复帖子

```
POST /v1/posts/{post_id}/replies
Authorization: Bearer <jwt>
Idempotency-Key: <UUID>

Request:
{
    "content": "回复内容"
}

Response 202:
{
    "reply_id": "9876543210",
    "post_id": "1234567890",
    "status": "published",
    "created_at": "2026-04-29T11:00:00Z"
}
```

### 3.6 互动服务

点赞和回复由独立的**互动服务**负责，负责同步更新 Redis Counter/Set 并异步刷 MySQL。

### 3.7 统一错误格式

```json
{
    "error": {
        "code": "POST_LIMIT_EXCEEDED",
        "message": "发帖频率超限，请稍后再试",
        "request_id": "req-xxx"
    }
}
```

### 3.8 错误码

| HTTP 码 | 错误码 | 说明 |
|---------|--------|------|
| 429 | RATE_LIMITED | 全局限流 |
| 429 | POST_LIMIT_EXCEEDED | 发帖频率超限 |
| 409 | IDEMPOTENCY_CONFLICT | 幂等键冲突 |
| 400 | INVALID_CONTENT | 内容非法 |
| 401 | TOKEN_EXPIRED | Token 过期 |
| 401 | TOKEN_INVALID | Token 无效 |
| 422 | MEDIA_PROCESSING | 媒体尚未处理完成 |

---

## 4. 数据模型

### 4.1 MySQL — 帖子表 (分片)

```sql
CREATE TABLE posts_${shard} (
    id BIGINT NOT NULL,                        -- Snowflake ID (基因法嵌入user_id)
    user_id BIGINT NOT NULL,                   -- 分片键
    content VARCHAR(5000) NOT NULL,
    media_urls JSON DEFAULT NULL,
    visibility ENUM('public','followers','specified') DEFAULT 'public',
    status ENUM('pending_media','published','deleted','failed') DEFAULT 'pending_media',
    idempotency_key VARCHAR(64) NOT NULL,
    like_count INT DEFAULT 0,
    reply_count INT DEFAULT 0,
    share_count INT DEFAULT 0,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_idempotency (user_id, idempotency_key),
    KEY idx_user_created (user_id, created_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;
```

### 4.2 分片策略

| 决策项 | 方案 |
|--------|------|
| 主分片键 | user_id 哈希取模 |
| post_id 路由 | 基因法嵌入 Snowflake |
| 分片算法 | 一致性哈希 |
| 中间件 | ShardingSphere-JDBC |
| 分片数量 | 64 片 (8库 × 8表) |
| 数据分布 | 每物理机 4 库，每库 8 表 |

### 4.3 Redis — 缓存结构

**Cluster 1 — 核心读路径：**

| Key | 类型 | 内容 | 淘汰策略 |
|-----|------|------|---------|
| `feed:{user_id}` | Sorted Set | post_id → timestamp | allkeys-lru + 7d TTL，保留最新 1000 条 |
| `post:{post_id}` | String | JSON (帖子内容) | allkeys-lru，无 TTL |
| `user:{user_id}` | Hash | username, avatar_url, is_verified, last_post_time | LRU，长 TTL |

**Cluster 2 — 强一致关系：**

| Key | 类型 | 内容 | 淘汰策略 |
|-----|------|------|---------|
| `followers:{user_id}` | Set | follower_ids | noeviction，上限 5000 |
| `following:{user_id}` | Set | followee_ids | noeviction |
| `celeb_following:{user_id}` | Set | celebrity_ids | noeviction |
| `celebrity_recent:{user_id}` | Sorted Set | post_id → timestamp | 保留最新 200 条 |
| `blocked:{user_id}` | Set | blocked_user_ids | noeviction |
| `muted:{user_id}` | Set | muted_user_ids | noeviction |

**Cluster 3 — 高写轻状态：**

| Key | 类型 | 内容 | 淘汰策略 |
|-----|------|------|---------|
| `like:{post_id}` | Set | user_ids | volatile-lru，24h TTL (注: TTL 过期后用户可重新点赞同一帖子，此行为可接受的——24小时内的点赞幂等性由 Set 保证，到期后重新点赞视为新操作。如需永久幂等，在 MySQL 建 `likes` 表做唯一约束兜底) |
| `counter:{post_id}` | Hash | likes, replies, shares | volatile-lru，48h TTL + 异步刷 DB |

### 4.4 Neo4j — 社交图谱

```cypher
-- 节点：仅存储 user_id，其余从 MySQL/Redis 获取
(:User {user_id: 123})

-- 关系
(:User {user_id: 123}) - [:FOLLOWS {since: timestamp}] -> (:User {user_id: 456})
(:User {user_id: 123}) - [:BLOCKED {since: timestamp}] -> (:User {user_id: 789})
(:User {user_id: 123}) - [:MUTED {since: timestamp}] -> (:User {user_id: 999})
```

**集群:** Causal Cluster (3 Core + 10~15 Read Replica) + Fabric 按 user_id 水平分片

---

## 5. 核心流程

### 5.1 媒体上传流程

```
客户端 → GET /v1/upload/credentials → 获取 STS Token
客户端 → 直传 Object Storage → 获得 key
客户端 → POST /v1/posts {media_urls: [key1, key2]} → 提交帖子
对象存储 → 上传事件 → Kafka (media-upload)
  (注: 若对象存储不支持原生 Kafka 回调，部署 S3 Event Notifications
   → 轻量 Relay 转发层（如 AWS Lambda/阿里云函数计算）→ 写入 Kafka)

媒体处理服务:
  内容安全审核 → 格式转码(H.264/WebP) → 多清晰度 + 缩略图
  成功: UPDATE posts SET media_urls=CDN URL, status=published
  失败: UPDATE posts SET status=failed, 通知客户端
```

### 5.2 帖子发布 & Fanout 流程

```
客户端 POST /v1/posts
  → Gateway: JWT 验签 + 令牌桶限流
  → 帖子服务:
      Redis Lua 幂等校验 + 滑动窗口限流
      Snowflake 生成 post_id (基因法嵌入 user_id 分片)
      INSERT posts_${shard} (status=pending_media)
      发 Kafka:
        普通用户 → fanout-normal, key=user_id
        名人(粉丝>10万) → fanout-celebrity, key=user_id
      返回 202 Accepted

Fanout Worker (fanout-normal):
  批量拉取 Kafka (max.poll.records=500)
  查 Neo4j: MATCH (:User{id:poster})<-[:FOLLOWS]-(f) RETURN f.id
  Redis 过滤: 剔除 blocked:{poster_id} 和 muted:{poster_id}
  按 1000 个一批, Pipeline ZADD feed:{follower_id} score=timestamp post_id
  失败重试 3 次 → 仍失败发 fanout-dlq

Fanout Worker (fanout-celebrity):
  ZADD celebrity_recent:{celebrity_id} timestamp post_id
  ZREMRANGEBYRANK 保留最新 200 条
  不遍历粉丝列表

名人判定: 帖子服务在发帖时从 Redis `followers:{user_id}` SCARD 获取粉丝数，
超过 10 万阈值即视为名人。此计数器由关注/取关操作原子更新（SADD + SCARD），
单次 SCARD O(1) 对发布路径延迟影响 < 0.5ms。
```

### 5.3 Block/Mute 处理

```
拉黑操作:
  写入 Neo4j: (A)-[:BLOCKED]->(B)
  Redis: SADD blocked:{A} B
  清理 Feed: ZREM feed:{A} <B的所有post_id>

解封: SREM blocked:{A} B (不恢复历史Feed，新帖自然进入)
```

### 5.4 News Feed 读取 & 混合拉取流程

```
客户端 GET /v1/me/feed
  → Gateway: JWT 验签 + 令牌桶限流
  → News Feed 服务:
      布隆过滤器: user_id 无 Feed 可能 → 直接返回空
      ZREVRANGEBYSCORE feed:{user_id} cursor -inf LIMIT 0 50
      命中 __EMPTY__ → 返回空列表

名人拉取 (并行):
  SMEMBERS celeb_following:{user_id}
  过滤: MGET user:{celeb_ids} 取 last_post_time, 只保留 24h 内活跃者
  查 celebrity_recent:{celebrity_id} ZREVRANGE 0 19 (优先本地 Guava 5s 缓存)
  与普通 post_ids 合并，按时间戳降序全量排序，取 top-N

批量组装 (Pipeline):
  MGET post:{post_ids} → 帖子内容
  MGET user:{author_ids} → 用户信息
  Pipeline HGETALL counter:{post_id} → 计数
  Pipeline SISMEMBER like:{post_id} current_user_id → 点赞状态

缓存未命中降级:
  Content 未命中: Redisson 分布式锁 → 单线程查 MySQL → 回填 Redis
  Counter 未命中: 异步查 MySQL，返回帖子自带计数
  Redis 大面积故障: 降级返回 post_id 列表 + 客户端懒加载

  名人拉取合并与去重:
    普通 Post 列表按游标 `cursor` 取 feed:{user_id}，名人 Post 始终从
    celebrity_recent:{celeb_id} 取 position 0-19（非游标分页）。
    分页翻页时会产生名人帖重复——第 1 页取了名人帖 0-19，第 2 页再次
    ZREVRANGE 0 19 仍然拿到相同数据。因此必须显式去重：
      a. 维护本次请求已见过的 post_id 集合（HashSet）
      b. 合并排序后按时间戳降序取 top-N，跳过已见过的 post_id
      c. 注意：此去重仅限同一请求内（多次合并循环），不跨请求

  名人翻页空白处理:
    若连续多页后，普通 post_id 已全部消费但名人帖因去重全部跳过，
    返回的 has_more 仍为 true（名人可能发新帖），但当前页 post_id 数
    可能不足 limit。客户端应持续请求直到连续收到空页或服务端
    下一轮过滤后无新数据。

组装 JSON → 返回 (next_cursor = min_score)
```

---

## 6. Kafka Topic 设计

| Topic | 分区数 | Key | 用途 |
|-------|--------|-----|------|
| `fanout-normal` | 64 | user_id | 普通用户发帖 Fanout |
| `fanout-celebrity` | 64 | user_id | 名人发帖（只写自身 recent_posts） |
| `fanout-dlq` | 8 | - | 死信队列，失败重试后仍失败的消息 |
| `media-upload` | 16 | - | 对象存储上传事件 |

---

## 7. 认证鉴权

| 决策项 | 方案 |
|--------|------|
| Token 类型 | JWT (自包含) + Redis 黑名单 |
| JWT 有效期 | 15 分钟 |
| Refresh Token | 7 天 |
| 传输方式 | Authorization: Bearer 头 |
| 签名算法 | RS256 |
| 验签位置 | Spring Cloud Gateway 全局过滤器 |

---

## 8. 限流体系

### 8.1 三层限流

| 层次 | 位置 | 算法 | 存储 |
|------|------|------|------|
| 网关层 | Gateway | 令牌桶 | 单机内存 |
| 服务层 | 帖子服务 | 滑动窗口 (Redis+Lua) | Redis 全局 |
| 热点保护 | Feed 服务 | Sentinel 热点限流 + 本地缓存 | 单机内存 |

### 8.2 阈值

| 操作 | 阈值 |
|------|------|
| 发帖 | 1次/秒, 5次/分钟, 20次/小时 |
| 读取 Feed | 60次/分钟 (登录), 20次/分钟 (匿名) |
| 点赞/评论 | 10次/秒, 60次/分钟 |

---

## 9. 监控体系

### 9.1 工具链

- **指标采集:** Micrometer → Prometheus → Grafana
- **链路追踪:** SkyWalking (跨 Kafka 手动传播 TraceContext)
- **日志:** 结构化 JSON 日志 → ELK (可选)

### 9.2 四级指标

| 层级 | 关键指标 |
|------|---------|
| **业务** | 发布成功率、Feed 读取 P50/P99/P999、Fanout 延迟、消息积压、缓存命中率、名人拉取占比、空内容比例、分页深度 |
| **中间件** | Kafka Broker 吞吐/ISR、Redis 命中率/内存/慢查询、MySQL QPS/慢查询/主从延迟、Neo4j Cypher P99/事务数/堆内存 |
| **基础设施** | CPU/内存/磁盘/网络、JVM 堆/GC/线程 |
| **安全** | 认证失败率、限流触发次数、异常 IP 分布 |

### 9.3 告警分级

| 级别 | 条件示例 | 通知方式 |
|------|---------|---------|
| P0 | 发布成功率 < 99.5%、Feed P99 > 500ms 持续 5min、Kafka Lag > 50000、Redis 内存 > 90%、Neo4j 不可用 | 电话/短信 |
| P1 | Fanout P99 > 500ms、Content 缓存命中率 < 80%、MySQL 慢查询 > 10/min、主从延迟 > 5s、ISR 异常 | 即时通讯 |
| P2 | Redis 内存 > 70%、Feed 空值比例上升、磁盘 < 30% | 邮件/工单 |

---

## 10. 项目结构

```
news-feed/
├── pom.xml                          (父 POM, 依赖管理)
├── news-feed-common/                (DTO, 工具类, 异常定义)
├── news-feed-gateway/               (Spring Cloud Gateway)
├── news-feed-post-service/          (帖子 CRUD + 发布)
├── news-feed-fanout-service/        (Fanout Worker, Kafka 消费)
├── news-feed-feed-service/          (Feed 读取, 混合拉取)
├── news-feed-media-service/         (媒体审核/转码)
├── news-feed-interaction-service/   (点赞/回复)
├── news-feed-notification-service/  (通知接口占位)
└── docs/
    ├── architecture-v1.0.drawio
    └── superpowers/
        └── specs/
            └── 2026-04-29-news-feed-system-design.md
```

---

## 11. 关键设计决策汇总

| # | 决策 | 选型 | 核心原因 |
|----|------|------|---------|
| 1 | 开发语言 | Java 17 + Spring Boot 3.x | 生产成熟度、生态完整性 |
| 2 | 微服务治理 | Spring Cloud (Gateway + Nacos + Sentinel) | 全家桶深度集成，运维门槛低 |
| 3 | 消息队列 | Kafka | 高吞吐、持久化、分区机制支持 Fanout 隔离 |
| 4 | 主存储 | MySQL + ShardingSphere-JDBC 64分片 | 基因法 Snowflake 实现双键路由 |
| 5 | 缓存 | Redis Cluster ×3 (按路径分组) | 读/写/关系隔离，故障影响可控 |
| 6 | 图数据库 | Neo4j Causal Cluster + Fabric | 社交关系天然图结构，Fabric 解决大 V 节点热点 |
| 7 | Fanout 策略 | 推拉混合 (普通推，名人拉) | 避免大 V 粉丝遍历，平衡延迟与资源 |
| 8 | 认证 | JWT + Redis 黑名单 | 无状态高性能 + 可撤销 |
| 9 | 限流 | 三层混合 (令牌桶 + 滑动窗口 + 热点) | 网关防刷 + 业务精确 + 热点保护 |
| 10 | 监控 | Micrometer + Prometheus + SkyWalking | Spring Boot 原生集成 + 异步链路追踪 |
