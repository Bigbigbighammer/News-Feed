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
        redisTemplate.opsForHash().increment("counter:" + postId, "replies", 1);
        return ReplyResponse.builder().replyId(String.valueOf(replyId)).postId(postId).status("published").createdAt(now).build();
    }
}
