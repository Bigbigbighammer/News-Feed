package com.newsfeed.post.controller;

import com.newsfeed.common.dto.UploadCredentialResponse;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

@RestController
@RequestMapping("/v1/upload")
public class UploadController {

    @GetMapping("/credentials")
    public ResponseEntity<UploadCredentialResponse> getCredentials(
            @RequestHeader(value = "X-User-Id", required = false) String userId) {
        UploadCredentialResponse response = UploadCredentialResponse.builder()
            .stsToken("temp-sts-token")
            .accessKey("temp-access-key")
            .secretKey("temp-secret-key")
            .expiration("2026-04-30T00:00:00Z")
            .bucket("news-feed-media")
            .region("cn-east-1")
            .maxFileSize(104857600)
            .build();
        return ResponseEntity.ok(response);
    }
}
