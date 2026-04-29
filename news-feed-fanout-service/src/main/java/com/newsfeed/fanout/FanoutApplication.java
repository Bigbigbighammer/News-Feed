package com.newsfeed.fanout;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

@SpringBootApplication
@EnableKafka
public class FanoutApplication {
    public static void main(String[] args) {
        SpringApplication.run(FanoutApplication.class, args);
    }
}
