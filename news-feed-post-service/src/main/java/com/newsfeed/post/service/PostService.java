package com.newsfeed.post.service;

import com.newsfeed.common.dto.PostRequest;
import com.newsfeed.common.dto.PostResponse;
import com.newsfeed.common.exception.BusinessException;
import com.newsfeed.common.exception.ErrorCode;
import com.newsfeed.common.util.SnowflakeIdGenerator;
import org.springframework.stereotype.Service;

@Service
public class PostService {
    private final IdempotencyService idempotencyService;
    private final SnowflakeIdGenerator idGenerator;
    // PostRepository and PostKafkaProducer will be injected in later tasks
    // For now, this is a skeleton that validates and generates IDs

    public PostService(IdempotencyService idempotencyService) {
        this.idempotencyService = idempotencyService;
        this.idGenerator = new SnowflakeIdGenerator(1, 1);
    }

    public PostResponse createPost(String userId, String idempotencyKey, PostRequest request) {
        // Idempotency check
        if (!idempotencyService.checkAndSet(userId, idempotencyKey)) {
            throw new BusinessException(ErrorCode.IDEMPOTENCY_CONFLICT);
        }

        long uid = Long.parseLong(userId);
        long postId = idGenerator.nextId(uid);
        long now = System.currentTimeMillis();

        // TODO: Task 8 will add MySQL persistence
        // TODO: Task 9 will add Kafka publishing

        return PostResponse.builder()
            .postId(String.valueOf(postId))
            .status("pending_media")
            .createdAt(now)
            .build();
    }
}
