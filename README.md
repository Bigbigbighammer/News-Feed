# News Feed 系统

基于 Spring Boot 微服务架构的生产级社交 News Feed 系统，支持 5 亿 DAU 规模下的帖子发布、广播分发、混合拉取 Feed 和媒体异步处理。

## 架构概览

```
客户端 → Gateway (认证/限流)
           ├── POST /v1/posts       → 帖子服务 → MySQL + Kafka
           ├── GET  /v1/me/feed     → Feed 服务 → Redis
           ├── POST /v1/posts/*/like → 互动服务 → Redis
           ├── media-upload event   → 媒体服务 → 审核/转码/CDN
           └── 通知服务 (外部对接)

Kafka ──→ 广播服务 → Neo4j(粉丝) → Redis(Feed 缓存)
```

## 技术栈

| 类别 | 选型 |
|------|------|
| 语言 / JDK | Java 17 |
| 框架 | Spring Boot 3.2 + Spring Cloud 2023.0.1 + Spring Cloud Alibaba |
| API 网关 | Spring Cloud Gateway（JWT 认证 + 令牌桶限流） |
| 注册 / 配置 | Nacos |
| 熔断限流 | Sentinel |
| 消息队列 | Kafka（fanout-normal / fanout-celebrity / fanout-dlq / media-upload） |
| 缓存 | Redis Cluster ×3（核心读 / 社交关系 / 计数器） |
| 主存储 | MySQL + ShardingSphere-JDBC（64 分片，基因法路由） |
| 图数据库 | Neo4j Causal Cluster + Fabric 分片 |
| 对象存储 / CDN | STS 直传 + 异步处理 |
| 认证 | JWT（含 jti）+ Redis 黑名单 |
| ORM | MyBatis Plus 3.5.5 |
| 分布式锁 | Redisson |
| 监控 | Micrometer + Prometheus + Grafana（SkyWalking 链路追踪） |

## 核心设计

### 1. 推拉混合 Fanout

这是系统最关键的架构决策：

- **普通用户**（粉丝 ≤ 10 万）：**推模式**。发布时由 Fanout Worker 遍历粉丝列表，Pipeline ZADD 写入每个粉丝的 `feed:{follower_id}` Sorted Set
- **名人 / 大 V**（粉丝 > 10 万）：**拉模式**。Worker 只写 `celebrity_recent:{user_id}`（保留 200 条），粉丝读取 Feed 时实时拉取合并

避免了大 V 发帖时遍历百万级粉丝的热点问题，同时普通用户的读取延迟保持极低。

### 2. 64 分片 + 基因法路由

```
Snowflake ID 结构:
| 时间戳 41bit | 数据中心 5bit | 机器 5bit | 序列号 12bit | 基因 6bit |
                                                          └─ user_id % 64
```

- **主分片键**: `user_id` 哈希取模（一致性哈希）
- **post_id 路由**: Snowflake 低 6 位嵌入 `user_id % 64`，给定 post_id 直接定位分片
- **中间件**: ShardingSphere-JDBC，8 库 × 8 表 = 64 分片
- **扩容**: 一致性哈希，仅迁移相邻节点数据

### 3. Redis 三层集群

| 集群 | 存储内容 | 数据结构 | 淘汰策略 |
|------|---------|---------|---------|
| Cluster 1（核心读） | `feed:{uid}`, `post:{pid}`, `user:{uid}` | Sorted Set / String / Hash | allkeys-lru |
| Cluster 2（关系） | `followers:{uid}`, `celebrity_recent:{uid}`, blocked/muted | Set / Sorted Set | noeviction |
| Cluster 3（计数） | `like:{pid}`, `counter:{pid}` | Set / Hash | volatile-lru |

### 4. Feed 读取：游标分页 + 合并

```
1. ZREVRANGEBYSCORE feed:{uid} cursor → 普通帖子列表
2. SMEMBERS celeb_following:{uid} → 活跃名人(24h内发帖)
3. ZREVRANGE celebrity_recent:{cid} 0 19 → 名人帖子
4. 合并按时间戳降序，去重（同一请求内）
5. Pipeline MGET post:{ids} + counter:{ids} + user:{ids} → 批量组装
6. 空值缓存 feed_empty:{uid} 60s + 布隆过滤器防穿透
```

### 5. 发布链路：异步化 + 幂等

```
POST /v1/posts
  → Redis Lua 滑动窗口限流 (5次/60s)
  → SETNX 幂等校验 (1h TTL)
  → Snowflake 生成 post_id
  → INSERT MySQL (MyBatis Plus)
  → SET post:{pid} Redis 缓存
  → Kafka: fanout-normal 或 fanout-celebrity
  → 202 Accepted
```

### 6. Block/Mute 双向过滤

- **发布时**（Fanout Worker）：过滤 `blocked/muted:{poster_id}`，被拉黑者不会收到新帖
- **拉黑时**（BlockCleanupService）：从 `feed:{blocker_id}` 中 ZREM 被拉黑者的历史帖子
- **读取时**：Feed 缓存已干净，无需额外过滤（安全网）

## 模块结构

| 模块 | 端口 | 职责 |
|------|------|------|
| `news-feed-common` | - | 共享 DTO、实体、异常、Mapper、Snowflake、JWT |
| `news-feed-gateway` | 8080 | API 网关：JWT 认证、Redis 黑名单、令牌桶限流、路由 |
| `news-feed-post-service` | 8081 | 帖子发布、幂等校验、MySQL 分片持久化、Kafka 生产者 |
| `news-feed-fanout-service` | 8082 | Kafka 消费 → Neo4j 查粉丝 → Redis Pipeline 写 Feed |
| `news-feed-feed-service` | 8083 | Feed 读取、游标分页、批量组装、名人拉取合并 |
| `news-feed-interaction-service` | 8084 | 点赞/取消点赞、回复、Counter 更新 |
| `news-feed-media-service` | 8085 | 异步内容审核、格式转码、CDN 替换 |
| `news-feed-notification-service` | 8086 | 接口占位（对接外部通知系统） |

## API 一览

| 方法 | 路径 | 说明 |
|------|------|------|
| `GET` | `/v1/upload/credentials` | 获取对象存储 STS 临时上传凭证 |
| `POST` | `/v1/posts` | 发布帖子（Idempotency-Key 幂等） |
| `GET` | `/v1/me/feed?cursor=&limit=20` | 获取 News Feed（游标分页） |
| `POST` | `/v1/posts/{id}/like` | 点赞 |
| `DELETE` | `/v1/posts/{id}/like` | 取消点赞 |
| `POST` | `/v1/posts/{id}/replies` | 回复帖子 |
| `GET` | `/v1/notifications` | 通知（501，外部对接） |

## 快速启动

### 1. 启动基础设施

```bash
docker-compose up -d
```

启动 MySQL 8.0、Redis 7.2、Kafka、ZooKeeper、Neo4j 5.18。

### 2. 初始化数据库

```bash
docker exec -i $(docker ps -qf name=mysql) mysql -uroot -pdevpass newsfeed < sql/init.sql
```

创建 8 张分片表 `posts_0` ~ `posts_7`。

### 3. 编译 & 启动

```bash
mvn clean package -DskipTests
java -jar news-feed-gateway/target/news-feed-gateway-1.0.0-SNAPSHOT.jar &
java -jar news-feed-post-service/target/news-feed-post-service-1.0.0-SNAPSHOT.jar &
java -jar news-feed-fanout-service/target/news-feed-fanout-service-1.0.0-SNAPSHOT.jar &
java -jar news-feed-feed-service/target/news-feed-feed-service-1.0.0-SNAPSHOT.jar &
java -jar news-feed-interaction-service/target/news-feed-interaction-service-1.0.0-SNAPSHOT.jar &
java -jar news-feed-media-service/target/news-feed-media-service-1.0.0-SNAPSHOT.jar &
```

### 4. 环境变量

| 变量 | 默认值 | 说明 |
|------|--------|------|
| `DB_PASSWORD` | devpass | MySQL 密码 |
| `KAFKA_ADDR` | localhost:9092 | Kafka 地址 |
| `NACOS_ADDR` | localhost:8848 | Nacos 地址（开发时 disabled） |
| `REDIS_NODES` | localhost:6379 | Redis 节点 |
| `NEO4J_ADDR` | localhost:7687 | Neo4j 地址 |
| `NEO4J_PASSWORD` | devpass | Neo4j 密码 |
| `JWT_SECRET` | *test key* | JWT 签名密钥（生产必须更换） |

## 监控体系

4 层指标 + 3 级告警：

| 级别 | 触发条件示例 | 通知 |
|------|-------------|------|
| P0 | 发布成功率 < 99.5%、Feed P99 > 500ms、Kafka Lag > 50000 | 电话/短信 |
| P1 | Fanout P99 > 500ms、Content 缓存命中率 < 80%、MySQL 慢查询 | IM |
| P2 | Redis 内存 > 70%、磁盘 < 30% | 邮件/工单 |

## 设计文档

- [系统设计规格说明书](docs/superpowers/specs/2026-04-29-news-feed-system-design.md)
- [实现计划](docs/superpowers/plans/2026-04-29-news-feed-implementation-plan.md)
- [架构图](docs/architecture-v1.0.drawio)
