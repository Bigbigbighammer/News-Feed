package com.newsfeed.feed.service;

import com.newsfeed.common.dto.FeedResponse;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.*;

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
        // Empty feed cache check (separate key to avoid WRONGTYPE collision)
        String emptyFlag = redisTemplate.opsForValue().get("feed_empty:" + userId);
        if ("__EMPTY__".equals(emptyFlag)) {
            return FeedResponse.builder().posts(List.of()).hasMore(false).nextCursor(null).build();
        }

        // Cursor-based pagination from feed Sorted Set
        double maxScore = cursor.isEmpty() ? Double.POSITIVE_INFINITY
            : Double.parseDouble(cursor);

        Set<org.springframework.data.redis.core.ZSetOperations.TypedTuple<String>> tuples =
            redisTemplate.opsForZSet()
                .reverseRangeByScoreWithScores("feed:" + userId, 0, maxScore, 0, limit * 2);

        if (tuples == null || tuples.isEmpty()) {
            // Cache empty result to prevent cache penetration
            redisTemplate.opsForValue().set("feed_empty:" + userId, "__EMPTY__",
                java.time.Duration.ofSeconds(60));
            return FeedResponse.builder().posts(List.of()).hasMore(false).nextCursor(null).build();
        }

        // Convert to scored posts
        List<CelebrityMergeService.ScoredPost> normalPosts = new ArrayList<>();
        for (var t : tuples) {
            if (t.getValue() != null) {
                normalPosts.add(new CelebrityMergeService.ScoredPost(t.getValue(), t.getScore()));
            }
        }

        // Merge with celebrity posts
        List<CelebrityMergeService.ScoredPost> merged = mergeService.mergeCelebrityPosts(userId, normalPosts);

        // Take top-N
        List<CelebrityMergeService.ScoredPost> topN = merged.stream()
            .limit(limit)
            .toList();

        List<String> postIds = topN.stream().map(CelebrityMergeService.ScoredPost::postId).toList();

        // Batch assemble
        List<FeedResponse.FeedPost> posts = assembler.assemble(postIds, userId);

        // Next cursor
        String nextCursor = null;
        boolean hasMore = merged.size() > limit;
        if (!topN.isEmpty() && hasMore) {
            double minScore = topN.get(topN.size() - 1).score();
            nextCursor = String.valueOf((long) minScore);
        }

        return FeedResponse.builder()
            .posts(posts)
            .nextCursor(nextCursor)
            .hasMore(hasMore)
            .build();
    }
}
