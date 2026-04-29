package com.newsfeed.fanout.consumer;

import com.newsfeed.common.event.PostEvent;
import com.newsfeed.fanout.service.FanoutService;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;

@Component
public class FanoutNormalConsumer {
    private final FanoutService fanoutService;

    public FanoutNormalConsumer(FanoutService fanoutService) {
        this.fanoutService = fanoutService;
    }

    @KafkaListener(topics = "fanout-normal", groupId = "fanout-normal-group",
        concurrency = "4")
    public void onMessage(ConsumerRecord<String, PostEvent> record) {
        fanoutService.processPost(record.value());
    }
}
