package com.newsfeed.notification.controller;

import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;
import java.util.Map;

@RestController
@RequestMapping("/v1/notifications")
public class NotificationController {
    @GetMapping
    public ResponseEntity<Map<String, String>> getNotifications() {
        return ResponseEntity.status(501).body(Map.of("message", "通知服务由外部系统提供，此接口为占位"));
    }
}
