package com.newsfeed.post.kafka;

import com.newsfeed.common.event.PostEvent;
import org.slf4j.MDC;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.stereotype.Component;

@Component
public class PostKafkaProducer {
    private final KafkaTemplate<String, Object> kafkaTemplate;
    private final StringRedisTemplate redisTemplate;
    private static final long CELEBRITY_THRESHOLD = 100_000;

    public PostKafkaProducer(KafkaTemplate<String, Object> kafkaTemplate,
                             StringRedisTemplate redisTemplate) {
        this.kafkaTemplate = kafkaTemplate;
        this.redisTemplate = redisTemplate;
    }

    public void sendPostEvent(long postId, long userId, long timestamp) {
        PostEvent event = new PostEvent(postId, userId, timestamp);
        String topic = isCelebrity(userId) ? "fanout-celebrity" : "fanout-normal";
        kafkaTemplate.send(topic, String.valueOf(userId), event);
    }

    private boolean isCelebrity(long userId) {
        Long followerCount = redisTemplate.opsForSet()
            .size("followers:" + userId);
        return followerCount != null && followerCount > CELEBRITY_THRESHOLD;
    }
}
