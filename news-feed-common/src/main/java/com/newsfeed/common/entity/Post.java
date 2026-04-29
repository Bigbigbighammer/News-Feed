package com.newsfeed.common.entity;

import com.baomidou.mybatisplus.annotation.IdType;
import com.baomidou.mybatisplus.annotation.TableId;
import com.baomidou.mybatisplus.annotation.TableName;
import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

@Data
@Builder
@NoArgsConstructor
@AllArgsConstructor
@TableName("posts")
public class Post {

    @TableId(type = IdType.INPUT)
    private Long id;

    private Long userId;

    private String content;

    private String mediaUrls;

    private String visibility;

    private String status;

    private String idempotencyKey;

    private Integer likeCount;

    private Integer replyCount;

    private Integer shareCount;

    private Long createdAt;

    private Long updatedAt;
}
