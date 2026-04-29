package com.newsfeed.fanout.consumer;

import com.newsfeed.common.event.PostEvent;
import com.newsfeed.fanout.service.CelebrityService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FanoutCelebrityConsumer {
    private final CelebrityService celebrityService;

    public FanoutCelebrityConsumer(CelebrityService celebrityService) {
        this.celebrityService = celebrityService;
    }

    @KafkaListener(topics = "fanout-celebrity", groupId = "fanout-celebrity-group")
    public void onMessage(ConsumerRecord<String, PostEvent> record) {
        celebrityService.processCelebrityPost(record.value());
    }
}
