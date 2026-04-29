package com.newsfeed.media.service;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Service;

import java.util.List;

@Service
public class MediaPostService {
    private final JdbcTemplate jdbcTemplate;
    private final StringRedisTemplate redisTemplate;
    private final ObjectMapper objectMapper = new ObjectMapper();

    public MediaPostService(JdbcTemplate jdbcTemplate, StringRedisTemplate redisTemplate) {
        this.jdbcTemplate = jdbcTemplate;
        this.redisTemplate = redisTemplate;
    }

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
}
