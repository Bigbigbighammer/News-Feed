package com.newsfeed.post.service;

import com.newsfeed.common.dto.PostRequest;
import com.newsfeed.common.dto.PostResponse;
import com.newsfeed.common.entity.Post;
import com.newsfeed.common.exception.BusinessException;
import com.newsfeed.common.exception.ErrorCode;
import com.newsfeed.common.util.SnowflakeIdGenerator;
import com.newsfeed.post.kafka.PostKafkaProducer;
import com.newsfeed.post.repository.PostRepository;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import java.util.Collections;
import java.util.List;

@Service
public class PostService {
    private final PostRepository postRepository;
    private final IdempotencyService idempotencyService;
    private final PostKafkaProducer kafkaProducer;
    private final SnowflakeIdGenerator idGenerator;
    private final StringRedisTemplate redisTemplate;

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

    public PostService(PostRepository postRepository,
                       IdempotencyService idempotencyService,
                       PostKafkaProducer kafkaProducer,
                       StringRedisTemplate redisTemplate) {
        this.postRepository = postRepository;
        this.idempotencyService = idempotencyService;
        this.kafkaProducer = kafkaProducer;
        this.redisTemplate = redisTemplate;
        this.idGenerator = new SnowflakeIdGenerator(1, 1);
    }

    @Transactional
    public PostResponse createPost(String userId, String idempotencyKey, PostRequest request) {
        // Rate limit check (Redis sliding window)
        if (!checkRateLimit(userId, "post")) {
            throw new BusinessException(ErrorCode.POST_LIMIT_EXCEEDED);
        }

        // Idempotency check
        if (!idempotencyService.checkAndSet(userId, idempotencyKey)) {
            throw new BusinessException(ErrorCode.IDEMPOTENCY_CONFLICT);
        }

        long uid = Long.parseLong(userId);
        long postId = idGenerator.nextId(uid);
        long now = System.currentTimeMillis();

        // Build Post entity
        Post post = buildPost(postId, uid, request, idempotencyKey, now);

        // Persist to MySQL
        postRepository.insert(post);

        // Write to Redis post cache
        cachePost(post);

        // Send to Kafka for fanout
        kafkaProducer.sendPostEvent(postId, uid, now);

        return PostResponse.builder()
            .postId(String.valueOf(postId))
            .status("pending_media")
            .createdAt(now)
            .build();
    }

    public boolean checkRateLimit(String userId, String operation) {
        String key = "rate:" + operation + ":" + userId;
        DefaultRedisScript<Long> script = new DefaultRedisScript<>(RATE_LIMIT_LUA, Long.class);
        Long result = redisTemplate.execute(script,
            Collections.singletonList(key),
            String.valueOf(60),
            String.valueOf(5),
            String.valueOf(System.currentTimeMillis() / 1000));
        return Long.valueOf(1).equals(result);
    }

    private void cachePost(Post post) {
        try {
            String json = new ObjectMapper().writeValueAsString(post);
            redisTemplate.opsForValue().set("post:" + post.getId(), json);
        } catch (JsonProcessingException e) {
            // Log and continue — cache write failure is non-fatal
        }
    }

    private Post buildPost(long postId, long userId, PostRequest request,
                           String idempotencyKey, long now) {
        ObjectMapper mapper = new ObjectMapper();
        String mediaJson = "[]";
        List<String> mediaUrls = request.getMediaUrls();
        if (mediaUrls != null && !mediaUrls.isEmpty()) {
            try {
                mediaJson = mapper.writeValueAsString(mediaUrls);
            } catch (JsonProcessingException e) {
                mediaJson = "[]";
            }
        }
        return Post.builder()
            .id(postId)
            .userId(userId)
            .content(request.getContent())
            .mediaUrls(mediaJson)
            .visibility(request.getVisibility())
            .status("pending_media")
            .idempotencyKey(idempotencyKey)
            .likeCount(0)
            .replyCount(0)
            .shareCount(0)
            .createdAt(now)
            .updatedAt(now)
            .build();
    }
}
