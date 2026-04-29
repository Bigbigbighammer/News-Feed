package com.newsfeed.feed.service;

import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

@Service
public class CelebrityMergeService {
    private final StringRedisTemplate redisTemplate;
    private final Map<Long, List<ScoredPost>> localCache = new ConcurrentHashMap<>();
    private volatile long lastCleanupTime = 0;
    private static final long CACHE_TTL_MS = 5000;

    public CelebrityMergeService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    public List<ScoredPost> mergeCelebrityPosts(String userId, List<ScoredPost> normalPosts) {
        Set<String> celebIds = redisTemplate.opsForSet()
            .members("celeb_following:" + userId);
        if (celebIds == null || celebIds.isEmpty()) {
            return normalPosts;
        }

        Set<String> seenIds = new HashSet<>();
        for (ScoredPost sp : normalPosts) {
            seenIds.add(sp.postId());
        }

        List<ScoredPost> celebPosts = new ArrayList<>();
        for (String celebId : celebIds) {
            List<ScoredPost> cached = getCached(celebId);
            if (cached == null) {
                Set<org.springframework.data.redis.core.ZSetOperations.TypedTuple<String>> recent =
                    redisTemplate.opsForZSet()
                        .reverseRangeWithScores("celebrity_recent:" + celebId, 0, 19);
                if (recent != null) {
                    cached = new ArrayList<>();
                    for (var t : recent) {
                        if (t.getValue() != null) {
                            cached.add(new ScoredPost(t.getValue(), t.getScore()));
                        }
                    }
                    putCache(celebId, cached);
                }
            }
            if (cached != null) {
                for (ScoredPost sp : cached) {
                    if (!seenIds.contains(sp.postId())) {
                        celebPosts.add(sp);
                        seenIds.add(sp.postId());
                    }
                }
            }
        }

        List<ScoredPost> all = new ArrayList<>(normalPosts);
        all.addAll(celebPosts);
        all.sort((a, b) -> Double.compare(b.score(), a.score()));
        return all;
    }

    private List<ScoredPost> getCached(String celebId) {
        long now = System.currentTimeMillis();
        if (now - lastCleanupTime > CACHE_TTL_MS) {
            localCache.clear();
            lastCleanupTime = now;
        }
        return localCache.get(Long.parseLong(celebId));
    }

    private void putCache(String celebId, List<ScoredPost> posts) {
        localCache.put(Long.parseLong(celebId), posts);
    }

    public record ScoredPost(String postId, double score) {}
}
