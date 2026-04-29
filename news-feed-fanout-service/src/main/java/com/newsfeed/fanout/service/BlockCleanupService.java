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

    public void cleanupFeedAfterBlock(String blockerId, String blockedUserId) {
        Set<String> blockedUserPosts = redisTemplate.opsForSet()
            .members("user_posts:" + blockedUserId);
        if (blockedUserPosts != null && !blockedUserPosts.isEmpty()) {
            String feedKey = "feed:" + blockerId;
            redisTemplate.opsForZSet().remove(feedKey,
                blockedUserPosts.toArray(new Object[0]));
        }
    }

    public void unblockUser(String blockerId, String blockedUserId) {
        redisTemplate.opsForSet().remove("blocked:" + blockerId, blockedUserId);
    }
}
