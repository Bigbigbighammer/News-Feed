package com.newsfeed.media.service;

import org.springframework.stereotype.Service;

@Service
public class ModerationService {
    public boolean review(String mediaKey) {
        return true; // Stub: always approved
    }
}
