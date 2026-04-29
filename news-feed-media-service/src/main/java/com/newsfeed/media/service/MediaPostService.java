package com.newsfeed.media.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.newsfeed.common.entity.Post;
import com.newsfeed.common.mapper.PostMapper;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class MediaPostService {
    private final PostMapper postMapper;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public MediaPostService(PostMapper postMapper, StringRedisTemplate redisTemplate) {
        this.postMapper = postMapper;
        this.redisTemplate = redisTemplate;
    }

    public void markAsPublished(long postId, List<String> cdnUrls) throws JsonProcessingException {
        String jsonUrls = objectMapper.writeValueAsString(cdnUrls);
        Post post = new Post();
        post.setId(postId);
        post.setStatus("published");
        post.setMediaUrls(jsonUrls);
        post.setUpdatedAt(System.currentTimeMillis());
        postMapper.updateById(post);
    }

    public void markAsFailed(long postId, String reason) {
        Post post = new Post();
        post.setId(postId);
        post.setStatus("failed");
        post.setUpdatedAt(System.currentTimeMillis());
        postMapper.updateById(post);
    }
}
