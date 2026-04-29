package com.newsfeed.media.consumer;

import com.newsfeed.media.service.MediaPostService;
import com.newsfeed.media.service.ModerationService;
import com.newsfeed.media.service.TranscodeService;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Component;
import java.util.List;

@Component
public class MediaUploadConsumer {
    private final ModerationService moderationService;
    private final TranscodeService transcodeService;
    private final MediaPostService postService;

    public MediaUploadConsumer(ModerationService moderationService,
                               TranscodeService transcodeService,
                               MediaPostService postService) {
        this.moderationService = moderationService;
        this.transcodeService = transcodeService;
        this.postService = postService;
    }

    @KafkaListener(topics = "media-upload", groupId = "media-processing-group")
    public void onUpload(String message) {
        // Simplified: In production this would be a real MediaUploadEvent
        // For now, this serves as the integration point for async media processing
    }
}
