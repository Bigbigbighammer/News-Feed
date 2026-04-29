package com.newsfeed.post.repository;

import com.newsfeed.common.entity.Post;
import com.newsfeed.common.mapper.PostMapper;
import org.springframework.stereotype.Repository;

@Repository
public class PostRepository {
    private final PostMapper postMapper;

    public PostRepository(PostMapper postMapper) {
        this.postMapper = postMapper;
    }

    public void insert(Post post) {
        postMapper.insert(post);
    }
}
