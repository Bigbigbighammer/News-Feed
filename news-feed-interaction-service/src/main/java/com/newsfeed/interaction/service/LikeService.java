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
        return LikeResponse.builder().postId(postId).isLiked(Boolean.TRUE.equals(isLiked)).likeCount(likeCount).build();
    }

    public LikeResponse unlike(String userId, String postId) {
        String likeKey = "like:" + postId;
        Long removed = redisTemplate.opsForSet().remove(likeKey, userId);
        if (removed != null && removed > 0) {
            redisTemplate.opsForHash().increment("counter:" + postId, "likes", -1);
        }
        Object count = redisTemplate.opsForHash().get("counter:" + postId, "likes");
        int likeCount = count != null ? Math.max(0, Integer.parseInt(count.toString())) : 0;
        return LikeResponse.builder().postId(postId).isLiked(false).likeCount(likeCount).build();
    }
}
