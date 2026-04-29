package com.newsfeed.fanout.service;

import com.newsfeed.common.event.PostEvent;
import com.newsfeed.fanout.repository.Neo4jRepository;
import org.springframework.data.redis.connection.RedisConnection;
import org.springframework.data.redis.core.RedisCallback;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Service;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;
import java.util.Set;

@Service
public class FanoutService {
    private final Neo4jRepository neo4jRepository;
    private final StringRedisTemplate redisTemplate;
    private final KafkaTemplate<String, Object> dlqTemplate;

    public FanoutService(Neo4jRepository neo4jRepository,
                         StringRedisTemplate redisTemplate,
                         KafkaTemplate<String, Object> dlqTemplate) {
        this.neo4jRepository = neo4jRepository;
        this.redisTemplate = redisTemplate;
        this.dlqTemplate = dlqTemplate;
    }

    public void processPost(PostEvent event) {
        List<Long> followers = neo4jRepository.getFollowerIds(event.getUserId());

        // Filter blocked and muted users
        Set<String> blocked = redisTemplate.opsForSet()
            .members("blocked:" + event.getUserId());
        Set<String> muted = redisTemplate.opsForSet()
            .members("muted:" + event.getUserId());

        List<String> filteredFollowers = new ArrayList<>();
        for (Long fid : followers) {
            String sid = fid.toString();
            if ((blocked == null || !blocked.contains(sid))
                && (muted == null || !muted.contains(sid))) {
                filteredFollowers.add(sid);
            }
        }

        // Batch pipeline write, 1000 per batch
        int batchSize = 1000;
        byte[] member = String.valueOf(event.getPostId()).getBytes(StandardCharsets.UTF_8);
        double score = event.getTimestamp();

        for (int i = 0; i < filteredFollowers.size(); i += batchSize) {
            int end = Math.min(i + batchSize, filteredFollowers.size());
            List<String> batch = filteredFollowers.subList(i, end);

            try {
                redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
                    for (String followerId : batch) {
                        byte[] feedKey = ("feed:" + followerId).getBytes(StandardCharsets.UTF_8);
                        connection.zAdd(feedKey, score, member);
                        connection.zRemRange(feedKey, 0, -1001);
                    }
                    return null;
                });
            } catch (Exception e) {
                retryOrDlq(event, batch, 0);
            }
        }

        // Maintain user_posts set for block cleanup
        redisTemplate.opsForSet().add("user_posts:" + event.getUserId(),
            String.valueOf(event.getPostId()));
        redisTemplate.opsForSet().remove("user_posts:" + event.getUserId(), "0");
    }

    private void retryOrDlq(PostEvent event, List<String> batch, int attempt) {
        if (attempt >= 3) {
            dlqTemplate.send("fanout-dlq",
                String.valueOf(event.getUserId()),
                "DLQ:" + event.getPostId() + " batch:" + batch.size());
            return;
        }
        try {
            Thread.sleep(100L * (attempt + 1));
            byte[] member = String.valueOf(event.getPostId()).getBytes(StandardCharsets.UTF_8);
            redisTemplate.executePipelined((RedisCallback<Object>) connection -> {
                for (String followerId : batch) {
                    byte[] feedKey = ("feed:" + followerId).getBytes(StandardCharsets.UTF_8);
                    connection.zAdd(feedKey, event.getTimestamp(), member);
                }
                return null;
            });
        } catch (InterruptedException ie) {
            Thread.currentThread().interrupt();
        } catch (Exception e) {
            retryOrDlq(event, batch, attempt + 1);
        }
    }
}
