package com.newsfeed.interaction.controller;

import com.newsfeed.common.dto.LikeResponse;
import com.newsfeed.common.dto.ReplyRequest;
import com.newsfeed.common.dto.ReplyResponse;
import com.newsfeed.interaction.service.LikeService;
import com.newsfeed.interaction.service.ReplyService;
import jakarta.validation.Valid;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/posts/{postId}")
public class InteractionController {
    private final LikeService likeService;
    private final ReplyService replyService;

    public InteractionController(LikeService likeService, ReplyService replyService) {
        this.likeService = likeService;
        this.replyService = replyService;
    }

    @PostMapping("/like")
    public LikeResponse like(@RequestHeader("X-User-Id") String userId,
                             @PathVariable String postId) {
        return likeService.like(userId, postId);
    }

    @DeleteMapping("/like")
    public LikeResponse unlike(@RequestHeader("X-User-Id") String userId,
                               @PathVariable String postId) {
        return likeService.unlike(userId, postId);
    }

    @PostMapping("/replies")
    public ReplyResponse reply(@RequestHeader("X-User-Id") String userId,
                               @PathVariable String postId,
                               @Valid @RequestBody ReplyRequest request) {
        return replyService.reply(userId, postId, request);
    }
}
