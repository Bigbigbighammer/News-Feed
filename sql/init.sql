-- News Feed System DDL
CREATE TABLE IF NOT EXISTS posts_0 (
    id BIGINT NOT NULL,
    user_id BIGINT NOT NULL,
    content VARCHAR(5000) NOT NULL,
    media_urls JSON DEFAULT NULL,
    visibility ENUM('public','followers','specified') DEFAULT 'public',
    status ENUM('pending_media','published','deleted','failed') DEFAULT 'pending_media',
    idempotency_key VARCHAR(64) NOT NULL,
    like_count INT DEFAULT 0,
    reply_count INT DEFAULT 0,
    share_count INT DEFAULT 0,
    created_at BIGINT NOT NULL,
    updated_at BIGINT NOT NULL,
    PRIMARY KEY (id),
    UNIQUE KEY uk_idempotency (user_id, idempotency_key),
    KEY idx_user_created (user_id, created_at DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4;

-- Generate posts_1 through posts_7
CREATE TABLE IF NOT EXISTS posts_1 LIKE posts_0;
CREATE TABLE IF NOT EXISTS posts_2 LIKE posts_0;
CREATE TABLE IF NOT EXISTS posts_3 LIKE posts_0;
CREATE TABLE IF NOT EXISTS posts_4 LIKE posts_0;
CREATE TABLE IF NOT EXISTS posts_5 LIKE posts_0;
CREATE TABLE IF NOT EXISTS posts_6 LIKE posts_0;
CREATE TABLE IF NOT EXISTS posts_7 LIKE posts_0;
