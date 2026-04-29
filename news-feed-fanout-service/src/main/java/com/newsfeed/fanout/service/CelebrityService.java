package com.newsfeed.fanout.service;

import com.newsfeed.common.event.PostEvent;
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
        redisTemplate.opsForZSet().removeRange(key, 0, -201);

        redisTemplate.opsForHash().put(
            "user:" + event.getUserId(), "last_post_time",
            String.valueOf(event.getTimestamp()));
    }
}
