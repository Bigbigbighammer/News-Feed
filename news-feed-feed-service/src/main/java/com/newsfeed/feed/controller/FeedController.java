package com.newsfeed.feed.controller;

import com.newsfeed.common.dto.FeedResponse;
import com.newsfeed.feed.service.FeedService;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/me")
public class FeedController {
    private final FeedService feedService;

    public FeedController(FeedService feedService) {
        this.feedService = feedService;
    }

    @GetMapping("/feed")
    public FeedResponse getFeed(
            @RequestHeader("X-User-Id") String userId,
            @RequestParam(defaultValue = "") String cursor,
            @RequestParam(defaultValue = "20") int limit) {
        return feedService.getFeed(userId, cursor, limit);
    }
}
