package com.newsfeed.feed.service;

import com.newsfeed.common.dto.AuthorDto;
import com.newsfeed.common.dto.FeedResponse;
import org.redisson.api.RedissonClient;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.*;

@Service
public class FeedAssembler {
    private final StringRedisTemplate redisTemplate;
    private final RedissonClient redisson;

    public FeedAssembler(StringRedisTemplate redisTemplate, RedissonClient redisson) {
        this.redisTemplate = redisTemplate;
        this.redisson = redisson;
    }

    @SuppressWarnings("unchecked")
    public List<FeedResponse.FeedPost> assemble(List<String> postIds, String viewerId) {
        if (postIds == null || postIds.isEmpty()) return List.of();

        List<FeedResponse.FeedPost> posts = new ArrayList<>();
        Map<String, String> postJsonMap = new LinkedHashMap<>();

        // 1. MGET post:{ids}
        List<String> postKeys = postIds.stream().map(id -> "post:" + id).toList();
        List<String> postJsons = redisTemplate.opsForValue().multiGet(postKeys);

        // 2. Pipeline for counters and like status
        List<Object> pipelineResults = redisTemplate.executePipelined(
            (RedisConnection connection) -> {
                for (String postId : postIds) {
                    connection.hashCommands().hGetAll(("counter:" + postId).getBytes());
                    connection.setCommands().sIsMember(("like:" + postId).getBytes(),
                        viewerId.getBytes());
                }
                return null;
            });

        // 3. Collect author IDs
        Set<String> authorIds = new LinkedHashSet<>();
        for (int i = 0; i < postIds.size(); i++) {
            String json = postJsons != null ? postJsons.get(i) : null;
            if (json != null && !json.isEmpty()) {
                postJsonMap.put(postIds.get(i), json);
                // Extract author from simple format: "authorId:content:mediaJson:timestamp"
                // In production this would be real JSON parsing
                String authorId = extractAuthorId(json);
                if (authorId != null) authorIds.add(authorId);
            }
        }

        // 4. MGET user:{author_ids}
        List<String> userKeys = authorIds.stream().map(id -> "user:" + id).toList();
        List<Object> userData = new ArrayList<>();
        if (!userKeys.isEmpty()) {
            userData = redisTemplate.executePipelined((RedisConnection connection) -> {
                for (String key : userKeys) {
                    connection.hashCommands().hGetAll(key.getBytes());
                }
                return null;
            });
        }

        // 5. Build FeedPost objects
        int idx = 0;
        for (String postId : postIds) {
            String json = postJsonMap.get(postId);
            if (json == null) continue;

            String authorId = extractAuthorId(json);
            AuthorDto author = buildAuthor(authorId, authorIds, userData);

            int likeCount = 0;
            int replyCount = 0;
            boolean isLiked = false;

            if (pipelineResults != null && idx * 2 + 1 < pipelineResults.size()) {
                Object counterResult = pipelineResults.get(idx * 2);
                Object likeResult = pipelineResults.get(idx * 2 + 1);
                if (counterResult instanceof Map) {
                    Map<byte[], byte[]> counterMap = (Map<byte[], byte[]>) counterResult;
                    likeCount = parseCounter(counterMap, "likes");
                    replyCount = parseCounter(counterMap, "replies");
                }
                isLiked = Boolean.TRUE.equals(likeResult);
            }

            posts.add(FeedResponse.FeedPost.builder()
                .postId(postId)
                .author(author)
                .content(extractContent(json))
                .mediaUrls(List.of())
                .likeCount(likeCount)
                .replyCount(replyCount)
                .isLiked(isLiked)
                .createdAt(extractTimestamp(json))
                .build());
            idx++;
        }

        return posts;
    }

    private String extractAuthorId(String json) {
        // Simple format: first field before colon is authorId
        int colon = json.indexOf(':');
        return colon > 0 ? json.substring(0, colon) : null;
    }

    private String extractContent(String json) {
        int first = json.indexOf(':');
        int second = json.indexOf(':', first + 1);
        return second > first ? json.substring(first + 1, second) : "";
    }

    private Long extractTimestamp(String json) {
        int last = json.lastIndexOf(':');
        if (last > 0) {
            try { return Long.parseLong(json.substring(last + 1)); }
            catch (NumberFormatException e) { return System.currentTimeMillis(); }
        }
        return System.currentTimeMillis();
    }

    private AuthorDto buildAuthor(String authorId, Set<String> authorIds, List<Object> userData) {
        return AuthorDto.builder()
            .userId(authorId != null ? authorId : "unknown")
            .username("user_" + authorId)
            .avatarUrl("https://cdn.example.com/avatar/" + authorId + ".jpg")
            .isVerified(false)
            .build();
    }

    private int parseCounter(Map<byte[], byte[]> counterMap, String field) {
        if (counterMap == null) return 0;
        byte[] value = counterMap.get(field.getBytes());
        if (value == null) return 0;
        try { return Integer.parseInt(new String(value)); }
        catch (NumberFormatException e) { return 0; }
    }
}
