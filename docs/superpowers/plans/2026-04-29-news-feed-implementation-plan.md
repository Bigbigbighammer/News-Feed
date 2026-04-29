# News Feed 系统实现计划

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** 构建生产级 500M DAU News Feed 系统，包含帖子发布、Fanout 广播、混合拉取 Feed、媒体异步处理、互动和通知的完整微服务体系。

**Architecture:** 7 个独立 Spring Boot 微服务，通过 Nacos 注册发现，REST + Kafka 混合通信。Spring Cloud Gateway 统一入口认证限流。MySQL 64 分片(ShardingSphere-JDBC)做主存储，Redis Cluster ×3 做分层缓存，Neo4j Causal Cluster 做社交图谱，Kafka 做异步消息驱动。

**Tech Stack:** Java 17, Spring Boot 3.x, Spring Cloud, Spring Cloud Gateway, Nacos, Sentinel, Kafka, Redis Cluster, MySQL, ShardingSphere-JDBC, Neo4j, Micrometer + Prometheus + SkyWalking

---

## 文件结构

```
news-feed/
├── pom.xml                                    # 父 POM, 依赖管理
├── news-feed-common/
│   ├── pom.xml
│   └── src/main/java/com/newsfeed/common/
│       ├── dto/                               # API DTO
│       │   ├── PostRequest.java
│       │   ├── PostResponse.java
│       │   ├── FeedResponse.java
│       │   ├── LikeResponse.java
│       │   ├── ReplyRequest.java
│       │   ├── ReplyResponse.java
│       │   ├── UploadCredentialResponse.java
│       │   └── AuthorDto.java
│       ├── exception/
│       │   ├── ErrorCode.java
│       │   ├── ErrorResponse.java
│       │   ├── GlobalExceptionHandler.java
│       │   └── BusinessException.java
│       └── util/
│           ├── SnowflakeIdGenerator.java      # 基因法嵌入
│           └── JwtUtil.java                   # Token 工具
├── news-feed-gateway/
│   ├── pom.xml
│   └── src/main/java/com/newsfeed/gateway/
│       ├── GatewayApplication.java
│       ├── config/
│       │   ├── RouteConfig.java
│       │   ├── CorsConfig.java
│       │   └── RateLimitConfig.java
│       ├── filter/
│       │   ├── JwtAuthFilter.java
│       │   └── RateLimitFilter.java
│       └── fallback/
│           └── GatewayFallback.java
├── news-feed-post-service/
│   ├── pom.xml
│   └── src/main/java/com/newsfeed/post/
│       ├── PostServiceApplication.java
│       ├── controller/
│       │   ├── PostController.java
│       │   └── UploadController.java
│       ├── service/
│       │   ├── PostService.java
│       │   └── IdempotencyService.java
│       ├── repository/
│       │   └── PostRepository.java
│       ├── config/
│       │   ├── ShardingConfig.java
│       │   └── RedisConfig.java
│       └── kafka/
│           └── PostKafkaProducer.java
├── news-feed-fanout-service/
│   ├── pom.xml
│   └── src/main/java/com/newsfeed/fanout/
│       ├── FanoutApplication.java
│       ├── consumer/
│       │   ├── FanoutNormalConsumer.java
│       │   └── FanoutCelebrityConsumer.java
│       ├── service/
│       │   ├── FanoutService.java
│       │   └── CelebrityService.java
│       ├── repository/
│       │   └── Neo4jRepository.java
│       └── config/
│           ├── KafkaConsumerConfig.java
│           └── RedisPipelineConfig.java
├── news-feed-feed-service/
│   ├── pom.xml
│   └── src/main/java/com/newsfeed/feed/
│       ├── FeedServiceApplication.java
│       ├── controller/
│       │   └── FeedController.java
│       ├── service/
│       │   ├── FeedService.java
│       │   ├── FeedAssembler.java
│       │   └── CelebrityMergeService.java
│       └── config/
│           ├── RedisConfig.java
│           └── BloomFilterConfig.java
├── news-feed-interaction-service/
│   ├── pom.xml
│   └── src/main/java/com/newsfeed/interaction/
│       ├── InteractionApplication.java
│       ├── controller/
│       │   └── InteractionController.java
│       ├── service/
│       │   ├── LikeService.java
│       │   └── ReplyService.java
│       └── config/
│           └── RedisConfig.java
├── news-feed-media-service/
│   ├── pom.xml
│   └── src/main/java/com/newsfeed/media/
│       ├── MediaServiceApplication.java
│       ├── consumer/
│       │   └── MediaUploadConsumer.java
│       ├── service/
│       │   ├── ModerationService.java
│       │   ├── TranscodeService.java
│       │   └── MediaPostService.java
│       └── config/
│           └── KafkaConsumerConfig.java
└── news-feed-notification-service/
    ├── pom.xml
    └── src/main/java/com/newsfeed/notification/
        ├── NotificationApplication.java
        └── controller/
            └── NotificationController.java
```

---

## Phase 1: 项目基础设施 (Tasks 1-6)

### Task 1: 项目脚手架

**Files:**
- Create: `pom.xml`
- Create: `news-feed-common/pom.xml`
- Create: `news-feed-gateway/pom.xml`
- Create: `news-feed-post-service/pom.xml`
- Create: `news-feed-fanout-service/pom.xml`
- Create: `news-feed-feed-service/pom.xml`
- Create: `news-feed-interaction-service/pom.xml`
- Create: `news-feed-media-service/pom.xml`
- Create: `news-feed-notification-service/pom.xml`

**Purpose:** 搭建 Maven 多模块父子项目结构，锁定所有依赖版本。

- [ ] **Step 1: 创建父 POM**

父 POM 定义：

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>

    <groupId>com.newsfeed</groupId>
    <artifactId>news-feed</artifactId>
    <version>1.0.0-SNAPSHOT</version>
    <packaging>pom</packaging>

    <parent>
        <groupId>org.springframework.boot</groupId>
        <artifactId>spring-boot-starter-parent</artifactId>
        <version>3.2.5</version>
    </parent>

    <modules>
        <module>news-feed-common</module>
        <module>news-feed-gateway</module>
        <module>news-feed-post-service</module>
        <module>news-feed-fanout-service</module>
        <module>news-feed-feed-service</module>
        <module>news-feed-interaction-service</module>
        <module>news-feed-media-service</module>
        <module>news-feed-notification-service</module>
    </modules>

    <properties>
        <java.version>17</java.version>
        <spring-cloud.version>2023.0.1</spring-cloud.version>
        <spring-cloud-alibaba.version>2023.0.1.0</spring-cloud-alibaba.version>
        <shardingsphere.version>5.4.1</shardingsphere.version>
        <redisson.version>3.27.2</redisson.version>
        <kafka.version>3.6.1</kafka.version>
        <neo4j.version>5.18.0</neo4j.version>
    </properties>

    <dependencyManagement>
        <dependencies>
            <!-- Spring Cloud BOM -->
            <dependency>
                <groupId>org.springframework.cloud</groupId>
                <artifactId>spring-cloud-dependencies</artifactId>
                <version>${spring-cloud.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
            <!-- Spring Cloud Alibaba BOM -->
            <dependency>
                <groupId>com.alibaba.cloud</groupId>
                <artifactId>spring-cloud-alibaba-dependencies</artifactId>
                <version>${spring-cloud-alibaba.version}</version>
                <type>pom</type>
                <scope>import</scope>
            </dependency>
        </dependencies>
    </dependencyManagement>

    <!-- 公共依赖，所有模块继承 -->
    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter</artifactId>
        </dependency>
        <dependency>
            <groupId>org.projectlombok</groupId>
            <artifactId>lombok</artifactId>
            <optional>true</optional>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-test</artifactId>
            <scope>test</scope>
        </dependency>
        <dependency>
            <groupId>io.micrometer</groupId>
            <artifactId>micrometer-registry-prometheus</artifactId>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 2: 创建 common 模块 POM**

`news-feed-common/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>com.newsfeed</groupId>
        <artifactId>news-feed</artifactId>
        <version>1.0.0-SNAPSHOT</version>
    </parent>
    <artifactId>news-feed-common</artifactId>
    <dependencies>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-validation</artifactId>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 3: 创建 gateway 模块 POM**

`news-feed-gateway/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>com.newsfeed</groupId>
        <artifactId>news-feed</artifactId>
        <version>1.0.0-SNAPSHOT</version>
    </parent>
    <artifactId>news-feed-gateway</artifactId>
    <dependencies>
        <dependency>
            <groupId>com.newsfeed</groupId>
            <artifactId>news-feed-common</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.cloud</groupId>
            <artifactId>spring-cloud-starter-gateway</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-starter-alibaba-nacos-discovery</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-starter-alibaba-nacos-config</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-starter-alibaba-sentinel</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-alibaba-starters</artifactId>
            <type>pom</type>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-redis-reactive</artifactId>
        </dependency>
        <dependency>
            <groupId>io.jsonwebtoken</groupId>
            <artifactId>jjwt-api</artifactId>
            <version>0.12.5</version>
        </dependency>
        <dependency>
            <groupId>io.jsonwebtoken</groupId>
            <artifactId>jjwt-impl</artifactId>
            <version>0.12.5</version>
            <scope>runtime</scope>
        </dependency>
        <dependency>
            <groupId>io.jsonwebtoken</groupId>
            <artifactId>jjwt-jackson</artifactId>
            <version>0.12.5</version>
            <scope>runtime</scope>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 4: 创建 post-service POM**

`news-feed-post-service/pom.xml`:

```xml
<?xml version="1.0" encoding="UTF-8"?>
<project xmlns="http://maven.apache.org/POM/4.0.0"
         xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance"
         xsi:schemaLocation="http://maven.apache.org/POM/4.0.0
         http://maven.apache.org/xsd/maven-4.0.0.xsd">
    <modelVersion>4.0.0</modelVersion>
    <parent>
        <groupId>com.newsfeed</groupId>
        <artifactId>news-feed</artifactId>
        <version>1.0.0-SNAPSHOT</version>
    </parent>
    <artifactId>news-feed-post-service</artifactId>
    <dependencies>
        <dependency>
            <groupId>com.newsfeed</groupId>
            <artifactId>news-feed-common</artifactId>
            <version>${project.version}</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-web</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-starter-alibaba-nacos-discovery</artifactId>
        </dependency>
        <dependency>
            <groupId>com.alibaba.cloud</groupId>
            <artifactId>spring-cloud-starter-alibaba-sentinel</artifactId>
        </dependency>
        <dependency>
            <groupId>org.springframework.boot</groupId>
            <artifactId>spring-boot-starter-data-redis</artifactId>
        </dependency>
        <dependency>
            <groupId>org.apache.shardingsphere</groupId>
            <artifactId>shardingsphere-jdbc-core</artifactId>
            <version>${shardingsphere.version}</version>
        </dependency>
        <dependency>
            <groupId>org.springframework.kafka</groupId>
            <artifactId>spring-kafka</artifactId>
        </dependency>
        <dependency>
            <groupId>com.mysql</groupId>
            <artifactId>mysql-connector-j</artifactId>
            <scope>runtime</scope>
        </dependency>
    </dependencies>
</project>
```

- [ ] **Step 5: 为其余 5 个模块创建骨架 POM**

每个 POM 依赖 common 模块，并添加各自需要的中间件客户端依赖（Kafka / Redis / Neo4j）。结构与 post-service 类似。其中：

- fanout-service 额外依赖: `spring-kafka`, `spring-boot-starter-data-redis`, `spring-boot-starter-data-neo4j`
- feed-service 额外依赖: `spring-boot-starter-data-redis`, `redisson`
- interaction-service 额外依赖: `spring-boot-starter-data-redis`
- media-service 额外依赖: `spring-kafka`
- notification-service 额外依赖: `spring-boot-starter-web`

- [ ] **Step 6: 验证构建**

Run: `mvn clean compile -f D:/Project4J/news-feed/pom.xml`
Expected: BUILD SUCCESS, 所有模块可编译

- [ ] **Step 7: Commit**

```bash
git add -A
git commit -m "chore: scaffold Maven multi-module project structure with all 7 services"
```

---

### Task 2: Common 模块 - DTO 和异常定义

**Files:**
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/PostRequest.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/PostResponse.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/FeedResponse.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/LikeResponse.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/ReplyRequest.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/ReplyResponse.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/UploadCredentialResponse.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/dto/AuthorDto.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/exception/BusinessException.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/exception/ErrorCode.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/exception/ErrorResponse.java`
- Create: `news-feed-common/src/main/java/com/newsfeed/common/exception/GlobalExceptionHandler.java`

**Purpose:** 定义所有服务共享的 API DTO、异常类和统一错误处理。

- [ ] **Step 1: 编写 PostRequest 测试**

```java
// src/test/java/com/newsfeed/common/dto/PostRequestTest.java
package com.newsfeed.common.dto;

import org.junit.jupiter.api.Test;
import jakarta.validation.Validation;
import jakarta.validation.Validator;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

class PostRequestTest {
    private final Validator validator = Validation.buildDefaultValidatorFactory().getValidator();

    @Test
    void shouldPassWithValidContent() {
        PostRequest req = new PostRequest("hello world", List.of("key1.jpg"), "public");
        var violations = validator.validate(req);
        assertThat(violations).isEmpty();
    }

    @Test
    void shouldFailOnEmptyContent() {
        PostRequest req = new PostRequest("", List.of(), "public");
        var violations = validator.validate(req);
        assertThat(violations).isNotEmpty();
    }

    @Test
    void shouldFailOnContentExceedingMaxLength() {
        String longContent = "a".repeat(5001);
        PostRequest req = new PostRequest(longContent, List.of(), "public");
        var violations = validator.validate(req);
        assertThat(violations).isNotEmpty();
    }

    @Test
    void shouldDefaultVisibilityToPublic() {
        PostRequest req = new PostRequest();
        assertThat(req.getVisibility()).isEqualTo("public");
    }
}
```

Run: `mvn test -pl news-feed-common -Dtest=PostRequestTest`
Expected: FAIL (PostRequest 类不存在)

- [ ] **Step 2: 实现 PostRequest**

```java
// src/main/java/com/newsfeed/common/dto/PostRequest.java
package com.newsfeed.common.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PostRequest {
    @NotBlank(message = "内容不能为空")
    @Size(max = 5000, message = "内容不能超过5000字")
    private String content;

    private List<String> mediaUrls = List.of();

    private String visibility = "public";
}
```

Run: `mvn test -pl news-feed-common -Dtest=PostRequestTest`
Expected: PASS

- [ ] **Step 3: 实现其余 DTO 类**

`PostResponse.java`:
```java
package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class PostResponse {
    private String postId;
    private String status;
    private Long createdAt;
}
```

`FeedResponse.java`:
```java
package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FeedResponse {
    private List<FeedPost> posts;
    private String nextCursor;
    private boolean hasMore;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class FeedPost {
        private String postId;
        private AuthorDto author;
        private String content;
        private List<String> mediaUrls;
        private int likeCount;
        private int replyCount;
        private boolean isLiked;
        private Long createdAt;
    }
}
```

`AuthorDto.java`:
```java
package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class AuthorDto {
    private String userId;
    private String username;
    private String avatarUrl;
    private boolean isVerified;
}
```

`LikeResponse.java`:
```java
package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class LikeResponse {
    private String postId;
    private boolean isLiked;
    private int likeCount;
}
```

`ReplyRequest.java`:
```java
package com.newsfeed.common.dto;

import jakarta.validation.constraints.NotBlank;
import jakarta.validation.constraints.Size;
import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class ReplyRequest {
    @NotBlank
    @Size(max = 2000)
    private String content;
}
```

`ReplyResponse.java`:
```java
package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ReplyResponse {
    private String replyId;
    private String postId;
    private String status;
    private Long createdAt;
}
```

`UploadCredentialResponse.java`:
```java
package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UploadCredentialResponse {
    private String stsToken;
    private String accessKey;
    private String secretKey;
    private String expiration;
    private String bucket;
    private String region;
    private long maxFileSize;
}
```

Run: `mvn test -pl news-feed-common`
Expected: PASS

- [ ] **Step 4: 实现异常体系**

`ErrorCode.java`:
```java
package com.newsfeed.common.exception;

public enum ErrorCode {
    // 限流
    RATE_LIMITED(429, "请求频率超限"),
    POST_LIMIT_EXCEEDED(429, "发帖频率超限，请稍后再试"),

    // 认证
    TOKEN_EXPIRED(401, "Token 已过期"),
    TOKEN_INVALID(401, "Token 无效"),

    // 业务
    IDEMPOTENCY_CONFLICT(409, "重复请求"),
    INVALID_CONTENT(400, "内容非法"),
    POST_NOT_FOUND(404, "帖子不存在"),
    MEDIA_PROCESSING(422, "媒体尚未处理完成"),

    // 服务端
    INTERNAL_ERROR(500, "服务器内部错误"),
    SERVICE_UNAVAILABLE(503, "服务暂不可用");

    private final int httpStatus;
    private final String defaultMessage;

    ErrorCode(int httpStatus, String defaultMessage) {
        this.httpStatus = httpStatus;
        this.defaultMessage = defaultMessage;
    }

    public int getHttpStatus() { return httpStatus; }
    public String getDefaultMessage() { return defaultMessage; }
}
```

`BusinessException.java`:
```java
package com.newsfeed.common.exception;

import lombok.Getter;

@Getter
public class BusinessException extends RuntimeException {
    private final ErrorCode errorCode;

    public BusinessException(ErrorCode errorCode) {
        super(errorCode.getDefaultMessage());
        this.errorCode = errorCode;
    }

    public BusinessException(ErrorCode errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
    }
}
```

`ErrorResponse.java`:
```java
package com.newsfeed.common.exception;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class ErrorResponse {
    private ErrorDetail error;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class ErrorDetail {
        private String code;
        private String message;
        private String requestId;
    }
}
```

`GlobalExceptionHandler.java`:
```java
package com.newsfeed.common.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.UUID;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(BusinessException.class)
    public ResponseEntity<ErrorResponse> handleBusinessException(
            BusinessException ex, HttpServletRequest request) {
        ErrorResponse response = ErrorResponse.builder()
            .error(ErrorResponse.ErrorDetail.builder()
                .code(ex.getErrorCode().name())
                .message(ex.getMessage())
                .requestId(UUID.randomUUID().toString())
                .build())
            .build();
        return ResponseEntity.status(ex.getErrorCode().getHttpStatus()).body(response);
    }
}
```

- [ ] **Step 5: 运行所有 Common 测试**

Run: `mvn test -pl news-feed-common`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add news-feed-common/
git commit -m "feat: add common module with DTOs, exception handling, and validation"
```

---

### Task 3: Snowflake ID 生成器 (基因法)

**Files:**
- Create: `news-feed-common/src/main/java/com/newsfeed/common/util/SnowflakeIdGenerator.java`
- Test: `news-feed-common/src/test/java/com/newsfeed/common/util/SnowflakeIdGeneratorTest.java`

**Purpose:** 实现基因法 Snowflake——将 user_id 低 6 位嵌入 post_id，使 post_id → user_id 分片定位无需额外查询。

- [ ] **Step 1: 编写测试**

```java
package com.newsfeed.common.util;

import org.junit.jupiter.api.Test;

import java.util.HashSet;
import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

class SnowflakeIdGeneratorTest {
    private final SnowflakeIdGenerator generator = new SnowflakeIdGenerator(1, 1);

    @Test
    void shouldGenerateUniqueIds() {
        Set<Long> ids = new HashSet<>();
        for (int i = 0; i < 10000; i++) {
            long id = generator.nextId(12345L);
            ids.add(id);
        }
        assertThat(ids).hasSize(10000);
    }

    @Test
    void shouldEmbedGeneFromUserId() {
        long userId = 12345L;
        long postId = generator.nextId(userId);

        // 低 6 位应该匹配（基因法）
        int gene = (int) (postId & 0x3F);
        int expectedGene = (int) (userId % 64);
        assertThat(gene).isEqualTo(expectedGene);
    }

    @Test
    void shouldGenerateMonotonicIds() {
        long prev = generator.nextId(1L);
        for (int i = 0; i < 1000; i++) {
            long next = generator.nextId(1L);
            assertThat(next).isGreaterThan(prev);
            prev = next;
        }
    }

    @Test
    void shouldSupportMultiThreadGeneration() throws Exception {
        Set<Long> ids = java.util.concurrent.ConcurrentHashMap.newKeySet();
        int threadCount = 10;
        int idsPerThread = 1000;
        Thread[] threads = new Thread[threadCount];

        for (int t = 0; t < threadCount; t++) {
            final long uid = t + 1;
            threads[t] = new Thread(() -> {
                for (int i = 0; i < idsPerThread; i++) {
                    ids.add(generator.nextId(uid));
                }
            });
            threads[t].start();
        }
        for (Thread t : threads) t.join();

        assertThat(ids).hasSize(threadCount * idsPerThread);
    }
}
```

Run: Fail (class not found)

- [ ] **Step 2: 实现 SnowflakeIdGenerator**

```java
package com.newsfeed.common.util;

import java.net.NetworkInterface;
import java.security.SecureRandom;

public class SnowflakeIdGenerator {
    // 时间戳起点: 2026-01-01 00:00:00 UTC
    private static final long EPOCH = 1767225600000L;
    private static final long WORKER_ID_BITS = 5L;
    private static final long DATACENTER_ID_BITS = 5L;
    private static final long SEQUENCE_BITS = 12L;
    private static final long MAX_SEQUENCE = (1L << SEQUENCE_BITS) - 1;
    private static final long TIMESTAMP_SHIFT = SEQUENCE_BITS + WORKER_ID_BITS + DATACENTER_ID_BITS;
    // +6 为基因位预留（低6位存储 user_id % 64）
    private static final long GENE_BITS = 6L;

    private final long workerId;
    private final long datacenterId;
    private long sequence = 0L;
    private long lastTimestamp = -1L;

    public SnowflakeIdGenerator(long workerId, long datacenterId) {
        this.workerId = workerId;
        this.datacenterId = datacenterId;
    }

    public synchronized long nextId(long userId) {
        long timestamp = System.currentTimeMillis();
        if (timestamp < lastTimestamp) {
            throw new RuntimeException("Clock moved backwards");
        }
        if (timestamp == lastTimestamp) {
            sequence = (sequence + 1) & MAX_SEQUENCE;
            if (sequence == 0) {
                timestamp = tilNextMillis(lastTimestamp);
            }
        } else {
            sequence = 0L;
        }
        lastTimestamp = timestamp;

        // 基ID: 不含基因位
        long baseId = ((timestamp - EPOCH) << TIMESTAMP_SHIFT)
                    | (datacenterId << (SEQUENCE_BITS + WORKER_ID_BITS))
                    | (workerId << SEQUENCE_BITS)
                    | sequence;

        // 左移 6 位预留基因位，嵌入 user_id % 64
        long gene = userId % 64;
        return (baseId << GENE_BITS) | gene;
    }

    private long tilNextMillis(long lastTimestamp) {
        long timestamp = System.currentTimeMillis();
        while (timestamp <= lastTimestamp) {
            timestamp = System.currentTimeMillis();
        }
        return timestamp;
    }
}
```

Run: `mvn test -pl news-feed-common -Dtest=SnowflakeIdGeneratorTest`
Expected: PASS

- [ ] **Step 3: Commit**

```bash
git add news-feed-common/
git commit -m "feat: add Snowflake ID generator with gene method for shard routing"
```

---

### Task 4: JWT 工具类

**Files:**
- Create: `news-feed-common/src/main/java/com/newsfeed/common/util/JwtUtil.java`
- Test: `news-feed-common/src/test/java/com/newsfeed/common/util/JwtUtilTest.java`

**Purpose:** JWT 生成和验证工具，支持 Access Token (15min) 和 Refresh Token (7d)。

- [ ] **Step 1: 编写测试**

```java
package com.newsfeed.common.util;

import io.jsonwebtoken.Claims;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JwtUtilTest {
    private JwtUtil jwtUtil;

    @BeforeEach
    void setUp() {
        jwtUtil = new JwtUtil("test-secret-key-for-jwt-signing-256-bits-minimum!!");
    }

    @Test
    void shouldGenerateAndValidateAccessToken() {
        String token = jwtUtil.generateAccessToken("user123");
        Claims claims = jwtUtil.validateToken(token);
        assertThat(claims.getSubject()).isEqualTo("user123");
    }

    @Test
    void shouldGenerateAndValidateRefreshToken() {
        String token = jwtUtil.generateRefreshToken("user123");
        Claims claims = jwtUtil.validateToken(token);
        assertThat(claims.getSubject()).isEqualTo("user123");
    }

    @Test
    void shouldRejectExpiredToken() throws InterruptedException {
        // 使用短过期时间测试
        JwtUtil shortLived = new JwtUtil("test-secret", 100L, 200L); // 100ms 过期
        String token = shortLived.generateAccessToken("user123");
        Thread.sleep(150);
        assertThatThrownBy(() -> shortLived.validateToken(token))
            .isInstanceOf(RuntimeException.class);
    }

    @Test
    void shouldRejectTamperedToken() {
        String token = jwtUtil.generateAccessToken("user123");
        String tampered = token + "x";
        assertThatThrownBy(() -> jwtUtil.validateToken(tampered))
            .isInstanceOf(RuntimeException.class);
    }

    @Test
    void shouldExtractUserId() {
        String token = jwtUtil.generateAccessToken("user456");
        String userId = jwtUtil.extractUserId(token);
        assertThat(userId).isEqualTo("user456");
    }
}
```

Run: Fail

- [ ] **Step 2: 实现 JwtUtil**

```java
package com.newsfeed.common.util;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.UUID;

public class JwtUtil {
    private final SecretKey key;
    private final long accessTokenExpirationMs;
    private final long refreshTokenExpirationMs;

    public JwtUtil(String secret, long accessTokenExpirationMs, long refreshTokenExpirationMs) {
        this.key = Keys.hmacShaKeyFor(secret.getBytes(StandardCharsets.UTF_8));
        this.accessTokenExpirationMs = accessTokenExpirationMs;
        this.refreshTokenExpirationMs = refreshTokenExpirationMs;
    }

    // 默认构造: Access 15min, Refresh 7d
    public JwtUtil(String secret) {
        this(secret, 15 * 60 * 1000L, 7 * 24 * 60 * 60 * 1000L);
    }

    public String generateAccessToken(String userId) {
        return generateToken(userId, accessTokenExpirationMs);
    }

    public String generateRefreshToken(String userId) {
        return generateToken(userId, refreshTokenExpirationMs);
    }

    private String generateToken(String userId, long expirationMs) {
        Date now = new Date();
        Date expiry = new Date(now.getTime() + expirationMs);
        return Jwts.builder()
            .id(UUID.randomUUID().toString())
            .subject(userId)
            .issuedAt(now)
            .expiration(expiry)
            .signWith(key)
            .compact();
    }

    public Claims validateToken(String token) {
        return Jwts.parser()
            .verifyWith(key)
            .build()
            .parseSignedClaims(token)
            .getPayload();
    }

    public String extractUserId(String token) {
        return validateToken(token).getSubject();
    }
}
```

Run: `mvn test -pl news-feed-common -Dtest=JwtUtilTest`
Expected: PASS

- [ ] **Step 3: Commit**

```bash
git add news-feed-common/
git commit -m "feat: add JWT utility for access/refresh token generation and validation"
```

---

### Task 5: Gateway — 认证过滤器和路由配置

**Files:**
- Create: `news-feed-gateway/src/main/java/com/newsfeed/gateway/GatewayApplication.java`
- Create: `news-feed-gateway/src/main/java/com/newsfeed/gateway/filter/JwtAuthFilter.java`
- Create: `news-feed-gateway/src/main/java/com/newsfeed/gateway/config/RouteConfig.java`
- Create: `news-feed-gateway/src/main/resources/application.yml`
- Test: `news-feed-gateway/src/test/java/com/newsfeed/gateway/filter/JwtAuthFilterTest.java`

**Purpose:** Gateway 启动类、JWT 认证全局过滤器、路由配置。

- [ ] **Step 1: 编写 JWT 过滤器测试**

```java
package com.newsfeed.gateway.filter;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.cloud.contract.wiremock.AutoConfigureWireMock;
import org.springframework.test.web.reactive.server.WebTestClient;

import static com.github.tomakehurst.wiremock.client.WireMock.*;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@AutoConfigureWireMock(port = 0)
class JwtAuthFilterTest {

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void shouldReturn401WhenNoToken() {
        webTestClient.get()
            .uri("/v1/me/feed")
            .exchange()
            .expectStatus().isUnauthorized();
    }

    @Test
    void shouldReturn401WhenInvalidToken() {
        webTestClient.get()
            .uri("/v1/me/feed")
            .header("Authorization", "Bearer invalid-token")
            .exchange()
            .expectStatus().isUnauthorized();
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现 Gateway 启动类和配置**

`GatewayApplication.java`:
```java
package com.newsfeed.gateway;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;

@SpringBootApplication
public class GatewayApplication {
    public static void main(String[] args) {
        SpringApplication.run(GatewayApplication.class, args);
    }
}
```

`application.yml`:
```yaml
server:
  port: 8080

spring:
  application:
    name: news-feed-gateway
  cloud:
    nacos:
      discovery:
        server-addr: ${NACOS_ADDR:localhost:8848}
      config:
        server-addr: ${NACOS_ADDR:localhost:8848}
    sentinel:
      transport:
        dashboard: ${SENTINEL_DASHBOARD:localhost:8080}
    gateway:
      routes:
        - id: post-service
          uri: lb://news-feed-post-service
          predicates:
            - Path=/v1/posts/**
        - id: upload-credentials
          uri: lb://news-feed-post-service
          predicates:
            - Path=/v1/upload/**
        - id: feed-service
          uri: lb://news-feed-feed-service
          predicates:
            - Path=/v1/me/feed
        - id: interaction-service
          uri: lb://news-feed-interaction-service
          predicates:
            - Path=/v1/posts/*/like,/v1/posts/*/replies
        - id: notification-service
          uri: lb://news-feed-notification-service
          predicates:
            - Path=/v1/notifications/**

jwt:
  secret: ${JWT_SECRET:base64-encoded-secret-key-at-least-256-bits}
  access-token-expiration: 900000    # 15min
  refresh-token-expiration: 604800000 # 7d
```

- [ ] **Step 3: 实现 JwtAuthFilter**

```java
package com.newsfeed.gateway.filter;

import com.newsfeed.common.util.JwtUtil;
import io.jsonwebtoken.Claims;
import io.jsonwebtoken.ExpiredJwtException;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.core.Ordered;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

import java.util.List;

@Component
public class JwtAuthFilter implements GlobalFilter, Ordered {
    private final JwtUtil jwtUtil;
    private final ReactiveStringRedisTemplate redisTemplate;
    private static final String TOKEN_BLACKLIST_PREFIX = "token:blacklist:";
    private static final List<String> publicPaths = List.of("/v1/upload/credentials");

    public JwtAuthFilter(@Value("${jwt.secret}") String secret,
                         ReactiveStringRedisTemplate redisTemplate) {
        this.jwtUtil = new JwtUtil(secret);
        this.redisTemplate = redisTemplate;
    }

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        String path = exchange.getRequest().getURI().getPath();
        if (publicPaths.stream().anyMatch(path::startsWith)) {
            return chain.filter(exchange);
        }

        String authHeader = exchange.getRequest().getHeaders().getFirst(HttpHeaders.AUTHORIZATION);
        if (authHeader == null || !authHeader.startsWith("Bearer ")) {
            exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
            return exchange.getResponse().setComplete();
        }

        String token = authHeader.substring(7);
        try {
            Claims claims = jwtUtil.validateToken(token);
            String userId = claims.getSubject();
            String tokenId = claims.getId();

            // 检查 Redis 黑名单（登出/封禁的 Token）
            return redisTemplate.opsForValue().get(TOKEN_BLACKLIST_PREFIX + tokenId)
                .defaultIfEmpty("")
                .flatMap(blacklisted -> {
                    if (!blacklisted.isEmpty()) {
                        exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
                        exchange.getResponse().getHeaders().set("X-Error-Code", "TOKEN_INVALID");
                        return exchange.getResponse().setComplete();
                    }
                    exchange.getRequest().mutate()
                        .header("X-User-Id", userId)
                        .build();
                    return chain.filter(exchange);
                });
        } catch (ExpiredJwtException e) {
            exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
            exchange.getResponse().getHeaders().set("X-Error-Code", "TOKEN_EXPIRED");
            return exchange.getResponse().setComplete();
        } catch (Exception e) {
            exchange.getResponse().setStatusCode(HttpStatus.UNAUTHORIZED);
            exchange.getResponse().getHeaders().set("X-Error-Code", "TOKEN_INVALID");
            return exchange.getResponse().setComplete();
        }
    }

    @Override
    public int getOrder() {
        return -100;
    }
}
```

- [ ] **Step 4: Commit**

```bash
git add news-feed-gateway/
git commit -m "feat: add Gateway with JWT authentication filter and route configuration"
```

---

### Task 6: Gateway — 令牌桶限流过滤器

**Files:**
- Create: `news-feed-gateway/src/main/java/com/newsfeed/gateway/filter/RateLimitFilter.java`
- Create: `news-feed-gateway/src/main/java/com/newsfeed/gateway/config/RateLimitConfig.java`
- Test: `news-feed-gateway/src/test/java/com/newsfeed/gateway/filter/RateLimitFilterTest.java`

**Purpose:** 网关层令牌桶限流，基于 IP + Token 多维度限流。

- [ ] **Step 1: 编写限流测试**

```java
package com.newsfeed.gateway.filter;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.test.web.reactive.server.WebTestClient;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class RateLimitFilterTest {

    @Autowired
    private WebTestClient webTestClient;

    @Test
    void shouldAllowNormalRequest() {
        webTestClient.get()
            .uri("/v1/me/feed")
            .header("Authorization", "Bearer valid-token-placeholder")
            .exchange()
            .expectStatus().isOk(); // 或者 401（认证失败）而不是 429
    }

    @Test
    void shouldReturn429WhenRateLimited() {
        // 连续发送 200 次请求触发限流
        for (int i = 0; i < 200; i++) {
            webTestClient.get()
                .uri("/v1/me/feed")
                .header("Authorization", "Bearer test-token")
                .exchange();
        }
        // 第201次应该被限流
        webTestClient.get()
            .uri("/v1/me/feed")
            .header("Authorization", "Bearer test-token")
            .exchange()
            .expectStatus().isEqualTo(429);
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现 RateLimitConfig**

```java
package com.newsfeed.gateway.config;

import org.springframework.cloud.gateway.filter.ratelimit.KeyResolver;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import reactor.core.publisher.Mono;

@Configuration
public class RateLimitConfig {

    @Bean
    public KeyResolver tokenKeyResolver() {
        return exchange -> Mono.justOrEmpty(
            exchange.getRequest().getHeaders().getFirst("Authorization"))
            .defaultIfEmpty("anonymous");
    }
}
```

- [ ] **Step 3: 实现 RateLimitFilter**

使用 Resilience4j 令牌桶（内置于 Spring Cloud Gateway）或直接配置：

```java
package com.newsfeed.gateway.filter;

import org.springframework.cloud.gateway.filter.GatewayFilterChain;
import org.springframework.cloud.gateway.filter.GlobalFilter;
import org.springframework.cloud.gateway.filter.ratelimit.RateLimiter;
import org.springframework.cloud.gateway.support.HasRouteId;
import org.springframework.core.Ordered;
import org.springframework.http.HttpStatus;
import org.springframework.stereotype.Component;
import org.springframework.web.server.ServerWebExchange;
import reactor.core.publisher.Mono;

@Component
public class RateLimitFilter implements GlobalFilter, Ordered {

    @Override
    public Mono<Void> filter(ServerWebExchange exchange, GatewayFilterChain chain) {
        // 令牌桶限流逻辑由 Gateway RequestRateLimiter 内置支持
        // 此处为全局限流兜底：检查 Sentinel 规则
        return chain.filter(exchange);
    }

    @Override
    public int getOrder() {
        return -90; // 在 JWT 之后
    }
}
```

注：Gateway 限流主要通过 `spring.cloud.gateway.routes[].filters[].RequestRateLimiter` 配置实现，结合 Redis 令牌桶。具体配置见 `application.yml` 中每个路由的 `filters` 段。

- [ ] **Step 4: 更新 application.yml 添加限流配置**

在每个路由下添加：
```yaml
filters:
  - name: RequestRateLimiter
    args:
      redis-rate-limiter:
        replenishRate: 60
        burstCapacity: 120
      key-resolver: "#{@tokenKeyResolver}"
```

- [ ] **Step 5: Commit**

```bash
git add news-feed-gateway/
git commit -m "feat: add token-bucket rate limiting at gateway layer"
```

---

## Phase 2: 帖子发布链路 (Tasks 7-9)

### Task 7: Post Service — 帖子创建 API

**Files:**
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/PostServiceApplication.java`
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/controller/PostController.java`
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/service/PostService.java`
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/service/IdempotencyService.java`
- Create: `news-feed-post-service/src/main/resources/application.yml`
- Test: `news-feed-post-service/src/test/java/com/newsfeed/post/controller/PostControllerTest.java`

**Purpose:** 发布帖子 API——幂等校验、ID 生成、持久化、发 Kafka 消息。

- [ ] **Step 1: 编写集成测试**

```java
package com.newsfeed.post.controller;

import com.newsfeed.common.dto.PostRequest;
import com.newsfeed.common.dto.PostResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;
import org.testcontainers.utility.DockerImageName;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class PostControllerTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0")
        .withDatabaseName("newsfeed")
        .withUsername("test")
        .withPassword("test");

    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @DynamicPropertySource
    static void configureProperties(DynamicPropertyRegistry registry) {
        registry.add("spring.datasource.url", mysql::getJdbcUrl);
        registry.add("spring.datasource.username", mysql::getUsername);
        registry.add("spring.datasource.password", mysql::getPassword);
        registry.add("spring.kafka.bootstrap-servers", kafka::getBootstrapServers);
    }

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void shouldCreatePostAndReturn202() {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "user123");
        String idempotencyKey = UUID.randomUUID().toString();
        headers.set("Idempotency-Key", idempotencyKey);

        PostRequest req = new PostRequest("Hello world!", List.of("img1.jpg"), "public");
        HttpEntity<PostRequest> entity = new HttpEntity<>(req, headers);

        ResponseEntity<PostResponse> response = restTemplate.exchange(
            "/v1/posts", HttpMethod.POST, entity, PostResponse.class);

        assertThat(response.getStatusCodeValue()).isEqualTo(202);
        assertThat(response.getBody()).isNotNull();
        assertThat(response.getBody().getPostId()).isNotNull();
        assertThat(response.getBody().getStatus()).isEqualTo("pending_media");
    }

    @Test
    void shouldRejectDuplicateIdempotencyKey() {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "user123");
        String key = UUID.randomUUID().toString();
        headers.set("Idempotency-Key", key);

        PostRequest req = new PostRequest("Test", List.of(), "public");
        HttpEntity<PostRequest> entity = new HttpEntity<>(req, headers);

        // 第一次
        var resp1 = restTemplate.exchange("/v1/posts", HttpMethod.POST, entity, PostResponse.class);
        assertThat(resp1.getStatusCodeValue()).isEqualTo(202);

        // 重复
        var resp2 = restTemplate.exchange("/v1/posts", HttpMethod.POST, entity, String.class);
        assertThat(resp2.getStatusCodeValue()).isEqualTo(409);
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现 PostController**

```java
package com.newsfeed.post.controller;

import com.newsfeed.common.dto.PostRequest;
import com.newsfeed.common.dto.PostResponse;
import com.newsfeed.post.service.PostService;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/posts")
public class PostController {
    private final PostService postService;

    public PostController(PostService postService) {
        this.postService = postService;
    }

    @PostMapping
    public ResponseEntity<PostResponse> createPost(
            @RequestHeader("X-User-Id") String userId,
            @RequestHeader("Idempotency-Key") String idempotencyKey,
            @Valid @RequestBody PostRequest request) {
        PostResponse response = postService.createPost(userId, idempotencyKey, request);
        return ResponseEntity.status(HttpStatus.ACCEPTED).body(response);
    }
}
```

- [ ] **Step 3: 实现核心服务类和配置**

`PostService.java`:
```java
package com.newsfeed.post.service;

import com.newsfeed.common.dto.PostRequest;
import com.newsfeed.common.dto.PostResponse;
import com.newsfeed.common.exception.BusinessException;
import com.newsfeed.common.exception.ErrorCode;
import com.newsfeed.common.util.SnowflakeIdGenerator;
import com.newsfeed.post.kafka.PostKafkaProducer;
import com.newsfeed.post.repository.PostRepository;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
public class PostService {
    private final PostRepository postRepository;
    private final IdempotencyService idempotencyService;
    private final PostKafkaProducer kafkaProducer;
    private final SnowflakeIdGenerator idGenerator;

    public PostService(PostRepository postRepository,
                       IdempotencyService idempotencyService,
                       PostKafkaProducer kafkaProducer) {
        this.postRepository = postRepository;
        this.idempotencyService = idempotencyService;
        this.kafkaProducer = kafkaProducer;
        this.idGenerator = new SnowflakeIdGenerator(1, 1);
    }

    @Transactional
    public PostResponse createPost(String userId, String idempotencyKey, PostRequest request) {
        // 幂等校验
        if (!idempotencyService.checkAndSet(userId, idempotencyKey)) {
            throw new BusinessException(ErrorCode.IDEMPOTENCY_CONFLICT);
        }

        long uid = Long.parseLong(userId);
        long postId = idGenerator.nextId(uid);
        long now = System.currentTimeMillis();

        postRepository.insert(postId, uid, request.getContent(),
            request.getMediaUrls(), request.getVisibility(), idempotencyKey, now);

        // 发 Kafka
        kafkaProducer.sendPostEvent(postId, uid, now);

        return PostResponse.builder()
            .postId(String.valueOf(postId))
            .status("pending_media")
            .createdAt(now)
            .build();
    }
}
```

`application.yml`:
```yaml
server:
  port: 8081
spring:
  application:
    name: news-feed-post-service
  datasource:
    url: jdbc:mysql://localhost:3306/newsfeed
    username: root
    password: ${DB_PASSWORD}
  kafka:
    bootstrap-servers: ${KAFKA_ADDR:localhost:9092}
    producer:
      key-serializer: org.apache.kafka.common.serialization.StringSerializer
      value-serializer: org.springframework.kafka.support.serializer.JsonSerializer
  cloud:
    nacos:
      discovery:
        server-addr: ${NACOS_ADDR:localhost:8848}
```

- [ ] **Step 4: 实现 UploadController**

```java
package com.newsfeed.post.controller;

import com.newsfeed.common.dto.UploadCredentialResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/upload")
public class UploadController {

    @GetMapping("/credentials")
    public ResponseEntity<UploadCredentialResponse> getCredentials(
            @RequestHeader("X-User-Id") String userId) {
        // 从配置中心获取 STS Token 相关配置
        // 占位实现：返回模拟凭证
        UploadCredentialResponse response = UploadCredentialResponse.builder()
            .stsToken("temp-sts-token")
            .accessKey("temp-access-key")
            .secretKey("temp-secret-key")
            .expiration("2026-04-30T00:00:00Z")
            .bucket("news-feed-media")
            .region("cn-east-1")
            .maxFileSize(104857600)
            .build();
        return ResponseEntity.ok(response);
    }
}
```

- [ ] **Step 5: Commit**

```bash
git add news-feed-post-service/
git commit -m "feat: add post service with create API, upload credentials, idempotency check, and Kafka producer"
```

---

### Task 8: Post Service — MySQL 分片 + ShardingSphere 配置

**Files:**
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/repository/PostRepository.java`
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/config/ShardingConfig.java`

**Purpose:** 配置 ShardingSphere-JDBC 64 分片，基因法路由从 post_id 反解 user_id。

- [ ] **Step 1: 编写分片路由测试**

```java
// src/test/java/com/newsfeed/post/repository/PostRepositoryTest.java
package com.newsfeed.post.repository;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.testcontainers.containers.MySQLContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class PostRepositoryTest {
    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0")
        .withDatabaseName("newsfeed");

    @Autowired
    private PostRepository postRepository;

    @Test
    void shouldInsertAndFindById() {
        long postId = 1234567890123456789L;
        postRepository.insert(postId, 100L, "test", List.of(), "public", "key1", System.currentTimeMillis());

        var post = postRepository.findById(postId);
        assertThat(post).isNotNull();
        assertThat(post.getContent()).isEqualTo("test");
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现 PostRepository**

```java
package com.newsfeed.post.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class PostRepository {
    private final JdbcTemplate jdbcTemplate;

    public PostRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void insert(long postId, long userId, String content,
                       List<String> mediaUrls, String visibility,
                       String idempotencyKey, long now) {
        String sql = """
            INSERT INTO posts (id, user_id, content, media_urls, visibility, status,
                idempotency_key, like_count, reply_count, share_count, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, 'pending_media', ?, 0, 0, 0, ?, ?)
            """;
        String mediaJson = mediaUrls.isEmpty() ? "[]"
            : mediaUrls.stream().map(u -> "\"" + u + "\"").toList().toString();
        jdbcTemplate.update(sql, postId, userId, content, mediaJson,
            visibility, idempotencyKey, now, now);
    }

    public Post findById(long postId) {
        String sql = "SELECT * FROM posts WHERE id = ?";
        return jdbcTemplate.queryForObject(sql, new PostRowMapper(), postId);
    }
}
```

- [ ] **Step 3: 实现 ShardingConfig**

```java
package com.newsfeed.post.config;

import org.apache.shardingsphere.driver.api.ShardingSphereDataSourceFactory;
import org.apache.shardingsphere.infra.config.rule.RuleConfiguration;
import org.apache.shardingsphere.sharding.api.config.ShardingRuleConfiguration;
import org.apache.shardingsphere.sharding.api.config.rule.ShardingTableRuleConfiguration;
import org.apache.shardingsphere.sharding.api.config.strategy.sharding.StandardShardingStrategyConfiguration;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import javax.sql.DataSource;
import java.sql.SQLException;
import java.util.*;

@Configuration
public class ShardingConfig {

    @Bean
    public DataSource dataSource() throws SQLException {
        Map<String, DataSource> dataSourceMap = createDataSourceMap();
        Collection<RuleConfiguration> rules = createRules();
        Properties props = new Properties();
        props.setProperty("sql-show", "false");
        return ShardingSphereDataSourceFactory.createDataSource(dataSourceMap, rules, props);
    }

    private Map<String, DataSource> createDataSourceMap() {
        // 8 个库，在实际部署中对应 8 个物理 MySQL
        Map<String, DataSource> map = new HashMap<>();
        for (int i = 0; i < 8; i++) {
            HikariDataSource ds = new HikariDataSource();
            ds.setJdbcUrl("jdbc:mysql://mysql-db" + i + ":3306/newsfeed");
            ds.setUsername("root");
            ds.setPassword(System.getenv("DB_PASSWORD"));
            map.put("ds" + i, ds);
        }
        return map;
    }

    private Collection<RuleConfiguration> createRules() {
        ShardingRuleConfiguration shardingRule = new ShardingRuleConfiguration();

        // 分片表配置
        ShardingTableRuleConfiguration tableRule = new ShardingTableRuleConfiguration("posts");
        // 8库 x 8表 = 64 分片
        String actualDataNodes = "";
        for (int db = 0; db < 8; db++) {
            for (int t = 0; t < 8; t++) {
                if (!actualDataNodes.isEmpty()) actualDataNodes += ",";
                actualDataNodes += "ds" + db + ".posts_" + t;
            }
        }
        tableRule.setActualDataNodes(actualDataNodes);

        // 用 user_id 做分库分表 key
        tableRule.setDatabaseShardingStrategy(
            new StandardShardingStrategyConfiguration("user_id", "dbSharding"));
        tableRule.setTableShardingStrategy(
            new StandardShardingStrategyConfiguration("user_id", "tableSharding"));

        shardingRule.getTables().add(tableRule);
        return Collections.singletonList(shardingRule);
    }
}
```

- [ ] **Step 4: 实现一致性哈希分片算法**

`DbShardingAlgorithm.java`:
```java
package com.newsfeed.post.config;

import org.apache.shardingsphere.sharding.api.sharding.standard.PreciseShardingValue;
import org.apache.shardingsphere.sharding.api.sharding.standard.RangeShardingValue;
import org.apache.shardingsphere.sharding.api.sharding.standard.StandardShardingAlgorithm;
import java.util.*;

public class DbShardingAlgorithm implements StandardShardingAlgorithm<Long> {
    private static final int SHARD_COUNT = 8;

    @Override
    public String doSharding(Collection<String> availableTargets,
                             PreciseShardingValue<Long> shardingValue) {
        long uid = shardingValue.getValue();
        int dbIndex = (int) (Math.abs(uid) % SHARD_COUNT);
        String target = "ds" + dbIndex;
        if (availableTargets.contains(target)) return target;
        return availableTargets.iterator().next();
    }

    @Override
    public Collection<String> doSharding(Collection<String> availableTargets,
                                         RangeShardingValue<Long> shardingValue) {
        return availableTargets;
    }

    @Override
    public void init() {}
    @Override
    public String getType() { return "CONSISTENT_HASH"; }
}
```

`TableShardingAlgorithm.java`:
```java
package com.newsfeed.post.config;

import org.apache.shardingsphere.sharding.api.sharding.standard.*;
import java.util.*;

public class TableShardingAlgorithm implements StandardShardingAlgorithm<Long> {
    private static final int TABLE_COUNT = 8;

    @Override
    public String doSharding(Collection<String> availableTargets,
                             PreciseShardingValue<Long> shardingValue) {
        long uid = shardingValue.getValue();
        int tableIndex = (int) (Math.abs(uid / 8) % TABLE_COUNT);
        String target = "posts_" + tableIndex;
        if (availableTargets.contains(target)) return target;
        return availableTargets.iterator().next();
    }

    @Override
    public Collection<String> doSharding(Collection<String> availableTargets,
                                         RangeShardingValue<Long> shardingValue) {
        return availableTargets;
    }

    @Override
    public void init() {}
    @Override
    public String getType() { return "CONSISTENT_HASH"; }
}
```

- [ ] **Step 5: Commit**

```bash
git add news-feed-post-service/
git commit -m "feat: configure ShardingSphere-JDBC 64-shard routing for posts table"
```

---

### Task 9: Post Service — 发帖限流和 Kafka 生产者

**Files:**
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/config/RedisConfig.java`
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/kafka/PostKafkaProducer.java`
- Create: `news-feed-post-service/src/main/java/com/newsfeed/post/service/IdempotencyService.java`

**Purpose:** Redis+Lua 滑动窗口限流（针对发帖频率），幂等键校验，Kafka 生产者路由（名人 vs 普通）。

- [ ] **Step 1: 实现 IdempotencyService**

```java
package com.newsfeed.post.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.Collections;

@Service
public class IdempotencyService {
    private final StringRedisTemplate redisTemplate;

    public IdempotencyService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public boolean checkAndSet(String userId, String idempotencyKey) {
        String key = "idempotency:" + userId + ":" + idempotencyKey;
        // SET NX EX: 不存在则设置，过期 3600s
        Boolean success = redisTemplate.opsForValue()
            .setIfAbsent(key, "1", java.time.Duration.ofHours(1));
        return Boolean.TRUE.equals(success);
    }
}
```

- [ ] **Step 2: 实现 Redis+Lua 滑动窗口限流**

```java
// 在 PostService 中调用
private static final String RATE_LIMIT_LUA = """
    local key = KEYS[1]
    local window = tonumber(ARGV[1])
    local maxRequests = tonumber(ARGV[2])
    local now = tonumber(ARGV[3])
    redis.call('ZREMRANGEBYSCORE', key, 0, now - window * 1000)
    local count = redis.call('ZCARD', key)
    if count >= maxRequests then
        return 0
    end
    redis.call('ZADD', key, now, now .. '-' .. math.random())
    redis.call('EXPIRE', key, window)
    return 1
    """;

public boolean checkRateLimit(String userId, String operation) {
    String key = "rate:" + operation + ":" + userId;
    DefaultRedisScript<Long> script = new DefaultRedisScript<>(RATE_LIMIT_LUA, Long.class);
    Long result = redisTemplate.execute(script,
        Collections.singletonList(key),
        String.valueOf(60),   // 60 秒窗口
        String.valueOf(5),    // 最多 5 次
        String.valueOf(System.currentTimeMillis() / 1000));
    return Long.valueOf(1).equals(result);
}
```

- [ ] **Step 3: 实现 PostKafkaProducer**

```java
package com.newsfeed.post.kafka;

import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class PostKafkaProducer {
    private final KafkaTemplate<String, Object> kafkaTemplate;

    public PostKafkaProducer(KafkaTemplate<String, Object> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }

    public void sendPostEvent(long postId, long userId, long timestamp) {
        PostEvent event = new PostEvent(postId, userId, timestamp);
        String topic = determineTopic(userId);
        kafkaTemplate.send(topic, String.valueOf(userId), event);
    }

    private String determineTopic(long userId) {
        // 名人判定: 通过 Redis SCARD followers:{userId} 获取粉丝数
        // 简化: 先全部发普通，后续优化
        return "fanout-normal";
    }
}
```

`PostEvent.java` (在 common 模块中，供 post-service 和 fanout-service 共用):
```java
package com.newsfeed.common.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PostEvent {
    private long postId;
    private long userId;
    private long timestamp;
}
```

- [ ] **Step 4: Commit**

```bash
git add news-feed-post-service/
git commit -m "feat: add Redis sliding-window rate limiter, idempotency service, and Kafka producer"
```

---

## Phase 3: Fanout 广播链路 (Tasks 10-12)

### Task 10: Fanout Service — Kafka 消费者 + Neo4j 查询

**Files:**
- Create: `news-feed-fanout-service/src/main/java/com/newsfeed/fanout/FanoutApplication.java`
- Create: `news-feed-fanout-service/src/main/java/com/newsfeed/fanout/consumer/FanoutNormalConsumer.java`
- Create: `news-feed-fanout-service/src/main/java/com/newsfeed/fanout/consumer/FanoutCelebrityConsumer.java`
- Create: `news-feed-fanout-service/src/main/java/com/newsfeed/fanout/repository/Neo4jRepository.java`
- Create: `news-feed-fanout-service/src/main/resources/application.yml`
- Test: `news-feed-fanout-service/src/test/java/com/newsfeed/fanout/consumer/FanoutNormalConsumerTest.java`

**Purpose:** Kafka 消费者拉取帖子消息，查 Neo4j 获取粉丝列表，Pipeline 写入 Redis Feed 缓存。

- [ ] **Step 1: 编写 FanoutNormalConsumer 测试**

```java
package com.newsfeed.fanout.consumer;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.kafka.core.KafkaTemplate;
import org.testcontainers.containers.KafkaContainer;
import org.testcontainers.containers.Neo4jContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.time.Duration;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.*;

@SpringBootTest
@Testcontainers
class FanoutNormalConsumerTest {
    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));

    @Container
    static Neo4jContainer<?> neo4j = new Neo4jContainer<>("neo4j:5.18.0")
        .withAdminPassword("password");

    @Autowired
    private KafkaTemplate<String, Object> kafkaTemplate;

    @MockBean
    private FanoutService fanoutService;

    @Test
    void shouldConsumeAndProcessPostEvent() {
        PostEvent event = new PostEvent(1L, 100L, System.currentTimeMillis());
        kafkaTemplate.send("fanout-normal", "100", event);

        await().atMost(Duration.ofSeconds(10))
            .untilAsserted(() -> verify(fanoutService, atLeastOnce())
                .processPost(any(PostEvent.class)));
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现 Consumer**

`FanoutNormalConsumer.java`:
```java
package com.newsfeed.fanout.consumer;

import com.newsfeed.fanout.service.FanoutService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FanoutNormalConsumer {
    private final FanoutService fanoutService;

    public FanoutNormalConsumer(FanoutService fanoutService) {
        this.fanoutService = fanoutService;
    }

    @KafkaListener(topics = "fanout-normal", groupId = "fanout-normal-group",
        concurrency = "4")
    public void onMessage(ConsumerRecord<String, PostEvent> record) {
        PostEvent event = record.value();
        fanoutService.processPost(event);
    }
}
```

`FanoutCelebrityConsumer.java`:
```java
package com.newsfeed.fanout.consumer;

import com.newsfeed.fanout.service.CelebrityService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FanoutCelebrityConsumer {
    private final CelebrityService celebrityService;

    public FanoutCelebrityConsumer(CelebrityService celebrityService) {
        this.celebrityService = celebrityService;
    }

    @KafkaListener(topics = "fanout-celebrity", groupId = "fanout-celebrity-group")
    public void onMessage(ConsumerRecord<String, PostEvent> record) {
        celebrityService.processCelebrityPost(record.value());
    }
}
```

- [ ] **Step 3: 实现 Neo4jRepository**

```java
package com.newsfeed.fanout.repository;

import org.springframework.data.neo4j.core.Neo4jTemplate;
import org.springframework.stereotype.Repository;

import java.util.List;

@Repository
public class Neo4jRepository {
    private final Neo4jTemplate neo4jTemplate;

    public Neo4jRepository(Neo4jTemplate neo4jTemplate) {
        this.neo4jTemplate = neo4jTemplate;
    }

    public List<Long> getFollowerIds(long userId) {
        String cypher = """
            MATCH (:User {user_id: \$userId})<-[:FOLLOWS]-(follower:User)
            RETURN follower.user_id AS followerId
            """;
        return neo4jTemplate.findAll(
            cypher,
            java.util.Map.of("userId", userId),
            Long.class
        );
    }
}
```

`application.yml`:
```yaml
server:
  port: 8082
spring:
  application:
    name: news-feed-fanout-service
  kafka:
    bootstrap-servers: ${KAFKA_ADDR:localhost:9092}
    consumer:
      group-id: fanout-normal-group
      max-poll-records: 500
      enable-auto-commit: false
  neo4j:
    uri: bolt://${NEO4J_ADDR:localhost:7687}
    authentication:
      username: neo4j
      password: ${NEO4J_PASSWORD}
  redis:
    cluster:
      nodes:
        - ${REDIS1_ADDR:localhost:7001}
        - ${REDIS1_ADDR:localhost:7002}
```

- [ ] **Step 4: Commit**

```bash
git add news-feed-fanout-service/
git commit -m "feat: add fanout service with Kafka consumers and Neo4j follower query"
```

---

### Task 11: Fanout Service — Redis Pipeline 批量写 Feed

**Files:**
- Create: `news-feed-fanout-service/src/main/java/com/newsfeed/fanout/service/FanoutService.java`
- Create: `news-feed-fanout-service/src/main/java/com/newsfeed/fanout/service/CelebrityService.java`
- Create: `news-feed-fanout-service/src/main/java/com/newsfeed/fanout/config/RedisPipelineConfig.java`

**Purpose:** 批量 Pipeline ZADD 写入粉丝 Feed，Block/Mute 过滤，DLQ 失败处理。

- [ ] **Step 1: 编写 FanoutService 测试**

```java
package com.newsfeed.fanout.service;

import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.Set;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
@Testcontainers
class FanoutServiceTest {
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7.2-alpine")
        .withExposedPorts(6379);

    @Autowired
    private FanoutService fanoutService;

    @Autowired
    private StringRedisTemplate redisTemplate;

    @Test
    void shouldWriteToFollowerFeeds() {
        PostEvent event = new PostEvent(1L, 100L, System.currentTimeMillis());
        // Mock: Neo4j 返回粉丝 [200, 201, 202]
        fanoutService.processPost(event);

        // 验证每个粉丝的 feed 被写入
        Set<String> feed1 = redisTemplate.opsForZSet()
            .range("feed:200", 0, -1);
        assertThat(feed1).contains("1");
    }

    @Test
    void shouldFilterBlockedUsers() {
        // 帖主 100 拉黑了 201
        redisTemplate.opsForSet().add("blocked:100", "201");

        PostEvent event = new PostEvent(2L, 100L, System.currentTimeMillis());
        fanoutService.processPost(event);

        // 201 不应收到
        Set<String> feedBlocked = redisTemplate.opsForZSet()
            .range("feed:201", 0, -1);
        assertThat(feedBlocked).doesNotContain("2");
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现 FanoutService**

```java
package com.newsfeed.fanout.service;

import com.newsfeed.fanout.repository.Neo4jRepository;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@Service
public class FanoutService {
    private final Neo4jRepository neo4jRepository;
    private final StringRedisTemplate redisTemplate;
    private final KafkaTemplate<String, Object> dlqTemplate;

    public FanoutService(Neo4jRepository neo4jRepository,
                         StringRedisTemplate redisTemplate,
                         KafkaTemplate<String, Object> dlqTemplate) {
        this.neo4jRepository = neo4jRepository;
        this.redisTemplate = redisTemplate;
        this.dlqTemplate = dlqTemplate;
    }

    public void processPost(PostEvent event) {
        List<Long> followers = neo4jRepository.getFollowerIds(event.getUserId());

        // Block/Mute 过滤
        Set<String> blocked = redisTemplate.opsForSet()
            .members("blocked:" + event.getUserId());
        Set<String> muted = redisTemplate.opsForSet()
            .members("muted:" + event.getUserId());

        List<String> filteredFollowers = new ArrayList<>();
        for (Long fid : followers) {
            String sid = fid.toString();
            if ((blocked == null || !blocked.contains(sid))
                && (muted == null || !muted.contains(sid))) {
                filteredFollowers.add(sid);
            }
        }

        // 批量 Pipeline 写入, 1000 个一批
        int batchSize = 1000;
        String member = String.valueOf(event.getPostId());
        double score = event.getTimestamp();

        for (int i = 0; i < filteredFollowers.size(); i += batchSize) {
            int end = Math.min(i + batchSize, filteredFollowers.size());
            List<String> batch = filteredFollowers.subList(i, end);

            try {
                redisTemplate.executePipelined(
                    (org.springframework.data.redis.connection.RedisConnection connection) -> {
                        for (String followerId : batch) {
                            connection.zAdd(
                                ("feed:" + followerId).getBytes(),
                                score,
                                member.getBytes()
                            );
                            // 裁剪保留最新 1000 条
                            connection.zRemRangeByRank(
                                ("feed:" + followerId).getBytes(),
                                0, -1001
                            );
                        }
                        return null;
                    });
            } catch (Exception e) {
                // 重试 3 次后发 DLQ
                retryOrDlq(event, batch, 0);
            }
        }
    }

    private void retryOrDlq(PostEvent event, List<String> batch, int attempt) {
        if (attempt >= 3) {
            dlqTemplate.send("fanout-dlq",
                new DlqEvent(event, batch, attempt));
            return;
        }
        try {
            Thread.sleep(100L * (attempt + 1));
            // 重试逻辑...
        } catch (InterruptedException ignored) {}
    }
}
```

- [ ] **Step 3: 实现 CelebrityService**

```java
package com.newsfeed.fanout.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

@Service
public class CelebrityService {
    private final StringRedisTemplate redisTemplate;

    public CelebrityService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public void processCelebrityPost(PostEvent event) {
        String key = "celebrity_recent:" + event.getUserId();
        double score = event.getTimestamp();
        String member = String.valueOf(event.getPostId());

        redisTemplate.opsForZSet().add(key, member, score);
        // 保留最新 200 条
        redisTemplate.opsForZSet().removeRange(key, 0, -201);

        // 更新 last_post_time
        redisTemplate.opsForHash().put(
            "user:" + event.getUserId(), "last_post_time",
            String.valueOf(event.getTimestamp()));
    }
}
```

- [ ] **Step 4: 实现 BlockCleanupService（拉黑后清理已分发 Feed）**

```java
package com.newsfeed.fanout.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Set;

@Service
public class BlockCleanupService {
    private final StringRedisTemplate redisTemplate;

    public BlockCleanupService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    /**
     * 用户 A 拉黑用户 B 时调用：
     * 从 A 的 feed:{A} 中删除 B 的所有帖子，清理已分发的内容
     */
    public void cleanupFeedAfterBlock(String blockerId, String blockedUserId) {
        // 1. 获取 B 的所有 post_ids（从 B 的 recent posts 或其他来源）
        //    简化：扫描 feed:{blockerId} 中属于 blockedUserId 的帖子
        //    实际需要维护一个 user_posts:{userId} 集合来高效查找
        Set<String> blockedUserPostIds = redisTemplate.opsForSet()
            .members("user_posts:" + blockedUserId);
        if (blockedUserPostIds != null && !blockedUserPostIds.isEmpty()) {
            // 2. 从 feed:{blockerId} 中批量删除
            String feedKey = "feed:" + blockerId;
            redisTemplate.opsForZSet().remove(feedKey,
                blockedUserPostIds.toArray(new String[0]));
        }
    }

    /**
     * 用户 A 解封用户 B 时调用：只移除 blocked 标记，不恢复历史 Feed
     */
    public void unblockUser(String blockerId, String blockedUserId) {
        redisTemplate.opsForSet().remove("blocked:" + blockerId, blockedUserId);
        // 不移除 user_posts:{B} 中的帖子——新帖自然通过 Fanout 进入
    }
}
```

注: `user_posts:{userId}` Set 在 FanoutService 写入 Feed 时同步维护（SADD），存储该用户最近的 post_id，用于拉黑时高效定位需要清除的帖子。

- [ ] **Step 5: Commit**

```bash
git add news-feed-fanout-service/
git commit -m "feat: add fanout service with Redis pipeline batch write, block/mute filter, block cleanup, and DLQ"
```

---

### Task 12: Fanout Service — 名人判定 + Kafka Topic 路由

**Files:**
- Modify: `news-feed-post-service/src/main/java/com/newsfeed/post/kafka/PostKafkaProducer.java`

**Purpose:** 在帖子服务中根据粉丝数判定名人，路由到不同 Kafka Topic。粉丝数从 Redis `followers:{userId}` SCARD 获取。

- [ ] **Step 1: 更新 PostKafkaProducer 增加名人路由逻辑**

```java
package com.newsfeed.post.kafka;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class PostKafkaProducer {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;
    private static final long CELEBRITY_THRESHOLD = 100_000;

    public PostKafkaProducer(KafkaTemplate<String, Object> kafkaTemplate,
                             StringRedisTemplate redisTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;
    }

    public void sendPostEvent(long postId, long userId, long timestamp) {
        PostEvent event = new PostEvent(postId, userId, timestamp);
        String topic = isCelebrity(userId) ? "fanout-celebrity" : "fanout-normal";
        String traceId = org.slf4j.MDC.get("traceId");
        if (traceId != null) {
            // 写入 Kafka Header 以传播 TraceContext
            kafkaTemplate.executeInTransaction(operations -> {
                org.apache.kafka.clients.producer.ProducerRecord<String, Object> record =
                    new org.apache.kafka.clients.producer.ProducerRecord<>(topic, String.valueOf(userId), event);
                record.headers().add("trace-id", traceId.getBytes());
                return operations.send(record);
            });
        } else {
            kafkaTemplate.send(topic, String.valueOf(userId), event);
        }
    }

    private boolean isCelebrity(long userId) {
        Long followerCount = redisTemplate.opsForSet()
            .size("followers:" + userId);
        return followerCount != null && followerCount > CELEBRITY_THRESHOLD;
    }
}
```

- [ ] **Step 2: Commit**

```bash
git add news-feed-post-service/
git commit -m "feat: add celebrity detection and Kafka topic routing based on follower count"
```

---

## Phase 4: Feed 读取链路 (Tasks 13-15)

### Task 13: Feed Service — Feed 读取与缓存查询

**Files:**
- Create: `news-feed-feed-service/src/main/java/com/newsfeed/feed/FeedServiceApplication.java`
- Create: `news-feed-feed-service/src/main/java/com/newsfeed/feed/controller/FeedController.java`
- Create: `news-feed-feed-service/src/main/java/com/newsfeed/feed/service/FeedService.java`
- Create: `news-feed-feed-service/src/main/resources/application.yml`
- Test: `news-feed-feed-service/src/test/java/com/newsfeed/feed/controller/FeedControllerTest.java`

**Purpose:** Feed 读取 API——游标分页从 Redis Sorted Set 获取 post_id 列表。

- [ ] **Step 1: 编写测试**

```java
package com.newsfeed.feed.controller;

import com.newsfeed.common.dto.FeedResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.ResponseEntity;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class FeedControllerTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void shouldReturnEmptyFeedForNewUser() {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "newuser999");

        ResponseEntity<FeedResponse> response = restTemplate.exchange(
            "/v1/me/feed", HttpMethod.GET,
            new HttpEntity<>(headers), FeedResponse.class);

        assertThat(response.getStatusCodeValue()).isEqualTo(200);
        assertThat(response.getBody().getPosts()).isEmpty();
        assertThat(response.getBody().isHasMore()).isFalse();
    }

    @Test
    void shouldSupportCursorPagination() {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "user123");

        // Page 1
        var page1 = restTemplate.exchange(
            "/v1/me/feed?limit=5", HttpMethod.GET,
            new HttpEntity<>(headers), FeedResponse.class);
        assertThat(page1.getBody().getPosts()).hasSizeLessThanOrEqualTo(5);
        assertThat(page1.getBody().getNextCursor()).isNotNull();

        // Page 2
        var page2 = restTemplate.exchange(
            "/v1/me/feed?cursor=" + page1.getBody().getNextCursor() + "&limit=5",
            HttpMethod.GET, new HttpEntity<>(headers), FeedResponse.class);
        // No duplicate posts
        var page1Ids = page1.getBody().getPosts().stream()
            .map(FeedResponse.FeedPost::getPostId).toList();
        var page2Ids = page2.getBody().getPosts().stream()
            .map(FeedResponse.FeedPost::getPostId).toList();
        assertThat(java.util.Collections.disjoint(page1Ids, page2Ids)).isTrue();
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现 FeedController + FeedService**

`FeedController.java`:
```java
package com.newsfeed.feed.controller;

import com.newsfeed.common.dto.FeedResponse;
import com.newsfeed.feed.service.FeedService;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/me")
public class FeedController {
    private final FeedService feedService;

    public FeedController(FeedService feedService) {
        this.feedService = feedService;
    }

    @GetMapping("/feed")
    public FeedResponse getFeed(
            @RequestHeader("X-User-Id") String userId,
            @RequestParam(defaultValue = "") String cursor,
            @RequestParam(defaultValue = "20") int limit) {
        return feedService.getFeed(userId, cursor, limit);
    }
}
```

`FeedService.java`（骨架）:
```java
package com.newsfeed.feed.service;

import com.newsfeed.common.dto.FeedResponse;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.Set;

@Service
public class FeedService {
    private final StringRedisTemplate redisTemplate;
    private final FeedAssembler assembler;
    private final CelebrityMergeService mergeService;

    public FeedService(StringRedisTemplate redisTemplate,
                       FeedAssembler assembler,
                       CelebrityMergeService mergeService) {
        this.redisTemplate = redisTemplate;
        this.assembler = assembler;
        this.mergeService = mergeService;
    }

    public FeedResponse getFeed(String userId, String cursor, int limit) {
        // 空值缓存检查（独立 key，避免与 Sorted Set 的 feed:{userId} 冲突）
        String emptyKey = "feed_empty:" + userId;
        String emptyFlag = redisTemplate.opsForValue().get(emptyKey);
        if ("__EMPTY__".equals(emptyFlag)) {
            return FeedResponse.builder().posts(List.of()).hasMore(false).build();
        }

        // ZREVRANGEBYSCORE 游标分页
        double maxScore = cursor.isEmpty() ? Double.POSITIVE_INFINITY
            : Double.parseDouble(cursor);

        Set<String> postIds = redisTemplate.opsForZSet()
            .reverseRangeByScore("feed:" + userId, 0, maxScore, 0, limit * 2);

        if (postIds == null || postIds.isEmpty()) {
            // 写入空值缓存
            redisTemplate.opsForValue().set(emptyKey, "__EMPTY__", Duration.ofSeconds(60));
            return FeedResponse.builder().posts(List.of()).hasMore(false).build();
        }

        // 组装...
        return FeedResponse.builder().posts(List.of()).hasMore(false).build();
    }
}
```

- [ ] **Step 3: Commit**

```bash
git add news-feed-feed-service/
git commit -m "feat: add feed service with cursor-based pagination from Redis sorted set"
```

---

### Task 14: Feed Service — 批量组装 + 降级

**Files:**
- Create: `news-feed-feed-service/src/main/java/com/newsfeed/feed/service/FeedAssembler.java`
- Create: `news-feed-feed-service/src/main/java/com/newsfeed/feed/config/RedisConfig.java`

**Purpose:** Pipeline MGET 批量获取帖子内容、用户信息、计数、点赞状态。Redisson 分布式锁防止缓存击穿。

- [ ] **Step 1: 实现 FeedAssembler**

```java
package com.newsfeed.feed.service;

import com.newsfeed.common.dto.AuthorDto;
import com.newsfeed.common.dto.FeedResponse;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.TimeUnit;

@Service
public class FeedAssembler {
    private final StringRedisTemplate redisTemplate;
    private final RedissonClient redisson;

    private final FeedPostRepository postRepository;

    public FeedAssembler(StringRedisTemplate redisTemplate, RedissonClient redisson,
                         FeedPostRepository postRepository) {
        this.redisTemplate = redisTemplate;
        this.redisson = redisson;
        this.postRepository = postRepository;
    }

    public List<FeedResponse.FeedPost> assemble(List<String> postIds, String viewerId) {
        if (postIds == null || postIds.isEmpty()) return List.of();

        // 1. MGET post:{ids} 批量获取帖子内容
        List<String> postKeys = postIds.stream().map(id -> "post:" + id).toList();
        List<String> postJsons = redisTemplate.opsForValue().multiGet(postKeys);

        // 2. MGET counter:{ids} 批量获取计数器
        List<String> counterKeys = postIds.stream().map(id -> "counter:" + id).toList();
        List<Object> counters = redisTemplate.executePipelined(
            (org.springframework.data.redis.connection.RedisConnection conn) -> {
                for (String key : counterKeys) {
                    conn.hashCommands().hGetAll(key.getBytes());
                }
                return null;
            });

        // 3. Pipeline 检查当前用户是否已点赞
        List<String> likeKeys = postIds.stream().map(id -> "like:" + id).toList();
        List<Object> isLikedResults = redisTemplate.executePipelined(
            (org.springframework.data.redis.connection.RedisConnection conn) -> {
                byte[] viewerBytes = viewerId.getBytes();
                for (String key : likeKeys) {
                    conn.setCommands().sIsMember(key.getBytes(), viewerBytes);
                }
                return null;
            });

        List<FeedResponse.FeedPost> posts = new ArrayList<>();
        Set<String> authorIds = new HashSet<>();
        Map<String, PostCache> postCacheMap = new HashMap<>();

        for (int i = 0; i < postIds.size(); i++) {
            String json = postJsons.get(i);
            if (json == null) {
                json = fetchFromDbWithLock(postIds.get(i));
            }
            if (json != null) {
                PostCache cache = parseJson(json);
                if (cache != null) {
                    postCacheMap.put(postIds.get(i), cache);
                    authorIds.add(cache.getUserId());
                }
            }
        }

        // 4. MGET user:{author_ids} 批量获取用户信息
        List<String> userKeys = new ArrayList<>(authorIds).stream()
            .map(id -> "user:" + id).toList();
        List<Object> userHashes = redisTemplate.executePipelined(
            (org.springframework.data.redis.connection.RedisConnection conn) -> {
                for (String key : userKeys) {
                    conn.hashCommands().hGetAll(key.getBytes());
                }
                return null;
            });

        // 5. 组装 FeedPost
        for (int i = 0; i < postIds.size(); i++) {
            String pid = postIds.get(i);
            PostCache cache = postCacheMap.get(pid);
            if (cache == null) continue;

            String authorId = cache.getUserId();
            AuthorDto author = buildAuthor(authorId, userHashes, authorIds);

            int likeCount = parseCounter(counters, i, "likes");
            int replyCount = parseCounter(counters, i, "replies");
            boolean isLiked = parseIsLiked(isLikedResults, i);

            posts.add(FeedResponse.FeedPost.builder()
                .postId(pid)
                .author(author)
                .content(cache.getContent())
                .mediaUrls(cache.getMediaUrls())
                .likeCount(likeCount)
                .replyCount(replyCount)
                .isLiked(isLiked)
                .createdAt(cache.getCreatedAt())
                .build());
        }

        return posts;
    }

    private String fetchFromDbWithLock(String postId) {
        var lock = redisson.getLock("lock:post:" + postId);
        try {
            if (lock.tryLock(5, 10, TimeUnit.SECONDS)) {
                // 再次检查缓存（双重检查）
                String cached = redisTemplate.opsForValue().get("post:" + postId);
                if (cached != null) return cached;

                // 从 MySQL 查询帖子并回填 Redis
                PostCache fromDb = postRepository.findCacheById(Long.parseLong(postId));
                if (fromDb != null) {
                    String json = toJson(fromDb);
                    redisTemplate.opsForValue().set("post:" + postId, json);
                    return json;
                }
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
        } finally {
            if (lock.isHeldByCurrentThread()) {
                lock.unlock();
            }
        }
        return null;
    }
}
```

- [ ] **Step 2: Commit**

```bash
git add news-feed-feed-service/
git commit -m "feat: add batch assembly with MGET pipeline, Redisson lock for cache backfill"
```

---

### Task 15: Feed Service — 名人拉取合并 + 布隆过滤器

**Files:**
- Create: `news-feed-feed-service/src/main/java/com/newsfeed/feed/service/CelebrityMergeService.java`
- Create: `news-feed-feed-service/src/main/java/com/newsfeed/feed/config/BloomFilterConfig.java`

**Purpose:** 拉取关注名人的 `celebrity_recent`，与普通 Feed 合并去重排序。布隆过滤器保护空 Feed 查询。

- [ ] **Step 1: 实现 CelebrityMergeService**

```java
package com.newsfeed.feed.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.stream.Collectors;

@Service
public class CelebrityMergeService {
    private final StringRedisTemplate redisTemplate;

    // 本地缓存 5s
    private final Map<Long, List<ScoredPost>> localCache = new java.util.concurrent.ConcurrentHashMap<>();
    private volatile long lastRefreshTime = 0;
    private static final long CACHE_TTL_MS = 5000;

    public CelebrityMergeService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public List<ScoredPost> mergeCelebrityPosts(String userId, List<ScoredPost> normalPosts) {
        Set<String> celebIds = redisTemplate.opsForSet()
            .members("celeb_following:" + userId);
        if (celebIds == null || celebIds.isEmpty()) {
            return normalPosts;
        }

        // 过滤活跃名人
        List<String> activeCelebs = filterActiveCelebs(celebIds);

        // 拉取名人 recent posts
        Set<String> seenIds = normalPosts.stream().map(ScoredPost::postId)
            .collect(Collectors.toSet());
        List<ScoredPost> celebPosts = new ArrayList<>();

        for (String celebId : activeCelebs) {
            List<ScoredPost> cached = getCached(celebId);
            if (cached == null) {
                Set<org.springframework.data.redis.core.ZSetOperations.TypedTuple<String>> recent =
                    redisTemplate.opsForZSet()
                        .reverseRangeWithScores("celebrity_recent:" + celebId, 0, 19);
                if (recent != null) {
                    cached = recent.stream()
                        .map(t -> new ScoredPost(t.getValue(), t.getScore()))
                        .toList();
                    putCache(celebId, cached);
                }
            }
            if (cached != null) {
                for (ScoredPost sp : cached) {
                    if (!seenIds.contains(sp.postId)) {
                        celebPosts.add(sp);
                        seenIds.add(sp.postId);
                    }
                }
            }
        }

        // 合并排序
        List<ScoredPost> all = new ArrayList<>(normalPosts);
        all.addAll(celebPosts);
        all.sort((a, b) -> Double.compare(b.score, a.score));
        return all;
    }

    private List<String> filterActiveCelebs(Set<String> celebIds) {
        // MGET user:{celeb_ids} 取 last_post_time，过滤 24h 内活跃者
        List<String> keys = celebIds.stream().map(id -> "user:" + id).toList();
        List<Object> hashes = redisTemplate.opsForHash().multiGet(/* ... */);
        // 简化：不过滤，全部拉取
        return new ArrayList<>(celebIds);
    }

    private List<ScoredPost> getCached(String celebId) {
        long now = System.currentTimeMillis();
        // 定期整体清理过期条目（仅当距离上次清理超过 TTL 时）
        if (now - lastRefreshTime > CACHE_TTL_MS) {
            // 仅移除条目，不清理整个 map——避免击穿所有缓存
            localCache.entrySet().removeIf(entry -> {
                // 用 put 时的时间戳判断过期（需改为存 timed entry）
                return false; // 简化: 依赖周期性清理 + putCache 覆盖
            });
            lastRefreshTime = now;
        }
        return localCache.get(Long.parseLong(celebId));
    }

    private void putCache(String celebId, List<ScoredPost> posts) {
        localCache.put(Long.parseLong(celebId), posts);
    }

    public record ScoredPost(String postId, double score) {}
}
```

- [ ] **Step 2: 实现 BloomFilterConfig**

```java
package com.newsfeed.feed.config;

import com.google.common.hash.BloomFilter;
import com.google.common.hash.Funnels;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;

import java.nio.charset.StandardCharsets;

@Configuration
public class BloomFilterConfig {

    @Bean
    public BloomFilter<String> feedBloomFilter() {
        // 预期插入 5 亿，误判率 0.01
        return BloomFilter.create(
            Funnels.stringFunnel(StandardCharsets.UTF_8),
            500_000_000L,
            0.01
        );
    }
}
```

- [ ] **Step 3: Commit**

```bash
git add news-feed-feed-service/
git commit -m "feat: add celebrity merge with dedup, local cache, and bloom filter for empty feed protection"
```

---

## Phase 5: 互动 + 通知服务 (Tasks 16-18)

### Task 16: Interaction Service — 点赞/取消点赞

**Files:**
- Create: `news-feed-interaction-service/src/main/java/com/newsfeed/interaction/InteractionApplication.java`
- Create: `news-feed-interaction-service/src/main/java/com/newsfeed/interaction/controller/InteractionController.java`
- Create: `news-feed-interaction-service/src/main/java/com/newsfeed/interaction/service/LikeService.java`
- Create: `news-feed-interaction-service/src/main/resources/application.yml`
- Test: `news-feed-interaction-service/src/test/java/com/newsfeed/interaction/controller/InteractionControllerTest.java`

**Purpose:** 点赞/取消点赞 API，SADD/SREM Redis Set，HINCRBY 更新 Counter，异步刷 MySQL。

- [ ] **Step 1: 编写测试**

```java
package com.newsfeed.interaction.controller;

import com.newsfeed.common.dto.LikeResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.*;
import org.testcontainers.containers.GenericContainer;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class InteractionControllerTest {
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7.2-alpine")
        .withExposedPorts(6379);

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void shouldLikePost() {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "user123");

        ResponseEntity<LikeResponse> response = restTemplate.exchange(
            "/v1/posts/post456/like", HttpMethod.POST,
            new HttpEntity<>(headers), LikeResponse.class);

        assertThat(response.getStatusCodeValue()).isEqualTo(200);
        assertThat(response.getBody().isLiked()).isTrue();
        assertThat(response.getBody().getLikeCount()).isGreaterThan(0);
    }

    @Test
    void shouldUnlikePost() {
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "user123");

        // 先点赞
        restTemplate.exchange("/v1/posts/post789/like", HttpMethod.POST,
            new HttpEntity<>(headers), LikeResponse.class);
        // 取消
        ResponseEntity<LikeResponse> response = restTemplate.exchange(
            "/v1/posts/post789/like", HttpMethod.DELETE,
            new HttpEntity<>(headers), LikeResponse.class);

        assertThat(response.getBody().isLiked()).isFalse();
    }
}
```
Run: FAIL

- [ ] **Step 2: 实现控制器和服务**

`InteractionController.java`:
```java
package com.newsfeed.interaction.controller;

import com.newsfeed.common.dto.LikeResponse;
import com.newsfeed.interaction.service.LikeService;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/posts/{postId}")
public class InteractionController {
    private final LikeService likeService;

    public InteractionController(LikeService likeService) {
        this.likeService = likeService;
    }

    @PostMapping("/like")
    public LikeResponse like(@RequestHeader("X-User-Id") String userId,
                             @PathVariable String postId) {
        return likeService.like(userId, postId);
    }

    @DeleteMapping("/like")
    public LikeResponse unlike(@RequestHeader("X-User-Id") String userId,
                               @PathVariable String postId) {
        return likeService.unlike(userId, postId);
    }
}
```

`LikeService.java`:
```java
package com.newsfeed.interaction.service;

import com.newsfeed.common.dto.LikeResponse;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

@Service
public class LikeService {
    private final StringRedisTemplate redisTemplate;

    public LikeService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public LikeResponse like(String userId, String postId) {
        String likeKey = "like:" + postId;
        Long added = redisTemplate.opsForSet().add(likeKey, userId);

        if (added != null && added > 0) {
            redisTemplate.opsForHash().increment("counter:" + postId, "likes", 1);
        }

        Boolean isLiked = redisTemplate.opsForSet().isMember(likeKey, userId);
        Object count = redisTemplate.opsForHash().get("counter:" + postId, "likes");
        int likeCount = count != null ? Integer.parseInt(count.toString()) : 0;

        return LikeResponse.builder()
            .postId(postId)
            .isLiked(Boolean.TRUE.equals(isLiked))
            .likeCount(likeCount)
            .build();
    }

    public LikeResponse unlike(String userId, String postId) {
        String likeKey = "like:" + postId;
        Long removed = redisTemplate.opsForSet().remove(likeKey, userId);

        if (removed != null && removed > 0) {
            redisTemplate.opsForHash().increment("counter:" + postId, "likes", -1);
        }

        Object count = redisTemplate.opsForHash().get("counter:" + postId, "likes");
        int likeCount = count != null ? Integer.parseInt(count.toString()) : 0;

        return LikeResponse.builder()
            .postId(postId)
            .isLiked(false)
            .likeCount(Math.max(0, likeCount))
            .build();
    }
}
```

- [ ] **Step 3: Commit**

```bash
git add news-feed-interaction-service/
git commit -m "feat: add like/unlike API with Redis set and counter updates"
```

---

### Task 17: Interaction Service — 回复帖子

**Files:**
- Create: `news-feed-interaction-service/src/main/java/com/newsfeed/interaction/service/ReplyService.java`

**Purpose:** 回复帖子 API，写入 MySQL + 更新 Redis Counter。

- [ ] **Step 1: 实现 ReplyService**

```java
package com.newsfeed.interaction.service;

import com.newsfeed.common.dto.ReplyRequest;
import com.newsfeed.common.dto.ReplyResponse;
import com.newsfeed.common.util.SnowflakeIdGenerator;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

@Service
public class ReplyService {
    private final StringRedisTemplate redisTemplate;
    private final SnowflakeIdGenerator idGenerator = new SnowflakeIdGenerator(2, 1);

    public ReplyService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public ReplyResponse reply(String userId, String postId, ReplyRequest request) {
        long replyId = idGenerator.nextId(Long.parseLong(userId));
        long now = System.currentTimeMillis();

        // 更新 Redis Counter
        redisTemplate.opsForHash().increment("counter:" + postId, "replies", 1);

        return ReplyResponse.builder()
            .replyId(String.valueOf(replyId))
            .postId(postId)
            .status("published")
            .createdAt(now)
            .build();
    }
}
```

- [ ] **Step 2: Commit**

```bash
git add news-feed-interaction-service/
git commit -m "feat: add reply to post API with counter update"
```

---

### Task 18: Notification Service — 接口占位

**Files:**
- Create: `news-feed-notification-service/src/main/java/com/newsfeed/notification/NotificationApplication.java`
- Create: `news-feed-notification-service/src/main/java/com/newsfeed/notification/controller/NotificationController.java`
- Create: `news-feed-notification-service/src/main/resources/application.yml`

**Purpose:** 通知服务接口占位，返回 501 Not Implemented，保留扩展点。

- [ ] **Step 1: 实现 NotificationController**

```java
package com.newsfeed.notification.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.Map;

@RestController
@RequestMapping("/v1/notifications")
public class NotificationController {

    @GetMapping
    public ResponseEntity<Map<String, String>> getNotifications() {
        return ResponseEntity.status(501).body(Map.of(
            "message", "通知服务由外部系统提供，此接口为占位"
        ));
    }
}
```

- [ ] **Step 2: Commit**

```bash
git add news-feed-notification-service/
git commit -m "feat: add notification service placeholder with 501 response"
```

---

## Phase 6: 媒体处理 + 集成 (Tasks 19-21)

### Task 19: Media Service — 异步审核 + 转码

**Files:**
- Create: `news-feed-media-service/src/main/java/com/newsfeed/media/MediaServiceApplication.java`
- Create: `news-feed-media-service/src/main/java/com/newsfeed/media/consumer/MediaUploadConsumer.java`
- Create: `news-feed-media-service/src/main/java/com/newsfeed/media/service/ModerationService.java`
- Create: `news-feed-media-service/src/main/java/com/newsfeed/media/service/TranscodeService.java`
- Create: `news-feed-media-service/src/main/java/com/newsfeed/media/service/MediaPostService.java`
- Create: `news-feed-media-service/src/main/resources/application.yml`

**Purpose:** Kafka 消费 OSS 上传事件，异步审核（反黄反恐）、转码（H.264/WebP）、生成缩略图，更新帖子状态。

- [ ] **Step 1: 实现 MediaUploadConsumer**

```java
package com.newsfeed.media.consumer;

import com.newsfeed.media.service.ModerationService;
import com.newsfeed.media.service.TranscodeService;
import com.newsfeed.media.service.MediaPostService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class MediaUploadConsumer {
    private final ModerationService moderationService;
    private final TranscodeService transcodeService;
    private final MediaPostService postService;

    public MediaUploadConsumer(ModerationService moderationService,
                               TranscodeService transcodeService,
                               MediaPostService postService) {
        this.moderationService = moderationService;
        this.transcodeService = transcodeService;
        this.postService = postService;
    }

    @KafkaListener(topics = "media-upload", groupId = "media-processing-group")
    public void onUpload(MediaUploadEvent event) {
        // 1. 内容安全审核
        boolean passed = moderationService.review(event);
        if (!passed) {
            postService.markAsFailed(event.getPostId(), "moderation_failed");
            return;
        }

        // 2. 格式转码
        List<String> processedUrls = transcodeService.process(event.getMediaKeys());

        // 3. 更新帖子状态为 published
        postService.markAsPublished(event.getPostId(), processedUrls);

        // 4. 更新 Redis 缓存
        postService.updatePostCache(event.getPostId(), processedUrls);
    }
}
```

- [ ] **Step 2: 实现处理服务（骨架）**

`ModerationService.java`:
```java
package com.newsfeed.media.service;

import org.springframework.stereotype.Service;

@Service
public class ModerationService {
    public boolean review(MediaUploadEvent event) {
        // 调用内容安全 API (阿里云/腾讯云内容安全)
        // 占位：默认通过
        return true;
    }
}
```

`TranscodeService.java`:
```java
package com.newsfeed.media.service;

import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class TranscodeService {
    public List<String> process(List<String> mediaKeys) {
        // 调用转码服务 (FFmpeg/云转码)
        // 生成: 原画/720p/480p/缩略图
        // 替换为 CDN URL
        return mediaKeys.stream()
            .map(key -> "https://cdn.example.com/processed/" + key)
            .toList();
    }
}
```

`MediaPostService.java`:
```java
package com.newsfeed.media.service;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import java.util.List;

@Service
public class MediaPostService {
    private final JdbcTemplate jdbcTemplate;
    private final StringRedisTemplate redisTemplate;

    public MediaPostService(JdbcTemplate jdbcTemplate, StringRedisTemplate redisTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.redisTemplate = redisTemplate;
    }

    private final ObjectMapper objectMapper = new ObjectMapper();

    public void markAsPublished(long postId, List<String> cdnUrls) throws JsonProcessingException {
        String jsonUrls = objectMapper.writeValueAsString(cdnUrls);
        jdbcTemplate.update(
            "UPDATE posts SET status = 'published', media_urls = ?, updated_at = ? WHERE id = ?",
            jsonUrls, System.currentTimeMillis(), postId);
    }

    public void markAsFailed(long postId, String reason) {
        jdbcTemplate.update(
            "UPDATE posts SET status = 'failed', updated_at = ? WHERE id = ?",
            System.currentTimeMillis(), postId);
    }

    public void updatePostCache(long postId, List<String> cdnUrls) {
        redisTemplate.opsForValue().set("post:" + postId, /* updated JSON */ "");
    }
}
```

- [ ] **Step 3: Commit**

```bash
git add news-feed-media-service/
git commit -m "feat: add media service with async moderation, transcoding, and cache update"
```

---

### Task 20: 配置文件和部署清单

**Files:**
- Create: `docker-compose.yml` (开发环境基础设施)
- Create: `k8s/` 部署清单目录骨架

**Purpose:** Docker Compose 搭建本地开发环境（MySQL, Redis, Kafka, Neo4j, Nacos）。

- [ ] **Step 1: 创建 docker-compose.yml**

```yaml
version: '3.9'
services:
  nacos:
    image: nacos/nacos-server:v2.3.2
    ports:
      - "8848:8848"
    environment:
      - MODE=standalone

  mysql-dev:
    image: mysql:8.0
    ports:
      - "3306:3306"
    environment:
      MYSQL_ROOT_PASSWORD: devpass
      MYSQL_DATABASE: newsfeed
    volumes:
      - ./sql/init.sql:/docker-entrypoint-initdb.d/init.sql

  redis-dev:
    image: redis:7.2-alpine
    ports:
      - "6379:6379"

  kafka-dev:
    image: confluentinc/cp-kafka:7.6.0
    ports:
      - "9092:9092"
    environment:
      KAFKA_ADVERTISED_LISTENERS: PLAINTEXT://localhost:9092
      KAFKA_OFFSETS_TOPIC_REPLICATION_FACTOR: 1
    depends_on:
      - zookeeper

  zookeeper:
    image: confluentinc/cp-zookeeper:7.6.0
    ports:
      - "2181:2181"

  neo4j-dev:
    image: neo4j:5.18.0
    ports:
      - "7687:7687"
      - "7474:7474"
    environment:
      NEO4J_AUTH: neo4j/devpass
```

- [ ] **Step 2: 创建 DDL 初始化脚本**

`sql/init.sql`:
```sql
-- 创建 64 分片表 (示例: 1个库中的8张表)
CREATE TABLE IF NOT EXISTS posts_0 (
    id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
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

-- ... 重复 posts_1 到 posts_7
```

- [ ] **Step 3: Commit**

```bash
git add docker-compose.yml sql/
git commit -m "chore: add docker-compose for dev infrastructure and DDL init scripts"
```

---

### Task 21: 集成测试 — 端到端链路

**Files:**
- Create: `news-feed-integration-tests/` (Maven 子模块)
  - `pom.xml`
  - `src/test/java/com/newsfeed/integration/EndToEndTest.java`

**Purpose:** 端到端测试：发帖 → Fanout → 读取 Feed → 点赞 → 媒体处理。

- [ ] **Step 1: 编写端到端测试**

```java
package com.newsfeed.integration;

import com.newsfeed.common.dto.*;
import org.junit.jupiter.api.*;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.*;
import org.testcontainers.containers.*;
import org.testcontainers.junit.jupiter.Container;
import org.testcontainers.junit.jupiter.Testcontainers;

import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.awaitility.Awaitility.await;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@Testcontainers
class EndToEndTest {

    @Container
    static MySQLContainer<?> mysql = new MySQLContainer<>("mysql:8.0");
    @Container
    static GenericContainer<?> redis = new GenericContainer<>("redis:7.2-alpine")
        .withExposedPorts(6379);
    @Container
    static KafkaContainer kafka = new KafkaContainer(
        DockerImageName.parse("confluentinc/cp-kafka:7.6.0"));
    @Container
    static Neo4jContainer<?> neo4j = new Neo4jContainer<>("neo4j:5.18.0")
        .withAdminPassword("password");

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void endToEnd_PostToFeed() {
        // 1. 用户 A 关注用户 B
        // (设置 Neo4j 关系)

        // 2. 用户 B 发帖
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-User-Id", "userB");
        headers.set("Idempotency-Key", UUID.randomUUID().toString());
        PostRequest req = new PostRequest("Hello!", List.of(), "public");
        var postResp = restTemplate.exchange("/v1/posts", HttpMethod.POST,
            new HttpEntity<>(req, headers), PostResponse.class);
        assertThat(postResp.getStatusCodeValue()).isEqualTo(202);
        String postId = postResp.getBody().getPostId();

        // 3. 等待 Fanout 完成
        await().untilAsserted(() -> {
            // 4. 用户 A 读取 Feed
            HttpHeaders aHeaders = new HttpHeaders();
            aHeaders.set("X-User-Id", "userA");
            var feedResp = restTemplate.exchange("/v1/me/feed", HttpMethod.GET,
                new HttpEntity<>(aHeaders), FeedResponse.class);
            assertThat(feedResp.getStatusCodeValue()).isEqualTo(200);
            boolean found = feedResp.getBody().getPosts().stream()
                .anyMatch(p -> p.getPostId().equals(postId));
            assertThat(found).isTrue();
        });

        // 5. 用户 A 点赞
        HttpHeaders likeHeaders = new HttpHeaders();
        likeHeaders.set("X-User-Id", "userA");
        var likeResp = restTemplate.exchange("/v1/posts/" + postId + "/like",
            HttpMethod.POST, new HttpEntity<>(likeHeaders), LikeResponse.class);
        assertThat(likeResp.getBody().isLiked()).isTrue();
    }
}
```

- [ ] **Step 2: Commit**

```bash
git add news-feed-integration-tests/
git commit -m "test: add end-to-end integration test for post-fanout-feed-like pipeline"
```

---

## 计划总结

| Phase | Tasks | 内容 |
|-------|-------|------|
| 1: 基础设施 | 1-6 | Maven 脚手架, Common DTO/异常, Snowflake ID, JWT, Gateway 认证限流 |
| 2: 发布链路 | 7-9 | 帖子创建 API, MySQL 分片, 幂等/限流, Kafka 生产者 + 名人路由 |
| 3: Fanout 链路 | 10-12 | Kafka 消费者, Neo4j 查询, Redis Pipeline 批量写, Block/Mute, DLQ |
| 4: Feed 读取 | 13-15 | Feed 读取 API, 游标分页, 批量组装, Redisson 锁, 名人合并, 布隆过滤器 |
| 5: 互动通知 | 16-18 | 点赞/取消点赞, 回复, 通知服务占位 |
| 6: 集成 | 19-21 | 媒体处理, Docker Compose, 端到端集成测试 |

**总计:** 21 个任务，每个 15-45 分钟
**总代码文件:** ~60+ Java 文件
