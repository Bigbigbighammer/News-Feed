package com.newsfeed.post.repository;

import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.stereotype.Repository;
import java.util.List;

@Repository
public class PostRepository {
    private final JdbcTemplate jdbcTemplate;

    public PostRepository(JdbcTemplate jdbcTemplate) {
        this.jdbcTemplate = jdbcTemplate;
    }

    public void insert(long postId, long userId, String content,
                       List<String> mediaUrls, String visibility,
                       String idempotencyKey, long now) {
        String sql = """
            INSERT INTO posts (id, user_id, content, media_urls, visibility, status,
                idempotency_key, like_count, reply_count, share_count, created_at, updated_at)
            VALUES (?, ?, ?, ?, ?, 'pending_media', ?, 0, 0, 0, ?, ?)
            """;
        String mediaJson = "[]";
        if (mediaUrls != null && !mediaUrls.isEmpty()) {
            StringBuilder sb = new StringBuilder("[");
            for (int i = 0; i < mediaUrls.size(); i++) {
                if (i > 0) sb.append(",");
                sb.append("\"").append(mediaUrls.get(i)).append("\"");
            }
            sb.append("]");
            mediaJson = sb.toString();
        }
        jdbcTemplate.update(sql, postId, userId, content, mediaJson,
            visibility, idempotencyKey, now, now);
    }
}
