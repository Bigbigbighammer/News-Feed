package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class UploadCredentialResponse {
    private String stsToken;
    private String accessKey;
    private String secretKey;
    private String expiration;
    private String bucket;
    private String region;
    private long maxFileSize;
}
