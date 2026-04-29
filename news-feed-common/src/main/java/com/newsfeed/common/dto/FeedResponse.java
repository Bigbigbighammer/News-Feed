package com.newsfeed.common.dto;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.util.List;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
public class FeedResponse {
    private List<FeedPost> posts;
    private String nextCursor;
    private boolean hasMore;

    @Data
    @Builder
    @NoArgsConstructor
    @AllArgsConstructor
    public static class FeedPost {
        private String postId;
        private AuthorDto author;
        private String content;
        private List<String> mediaUrls;
        private int likeCount;
        private int replyCount;
        private boolean isLiked;
        private Long createdAt;
    }
}
