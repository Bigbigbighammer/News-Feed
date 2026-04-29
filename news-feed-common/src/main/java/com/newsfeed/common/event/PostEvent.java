package com.newsfeed.common.event;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class PostEvent {
    private long postId;
    private long userId;
    private long timestamp;
}
