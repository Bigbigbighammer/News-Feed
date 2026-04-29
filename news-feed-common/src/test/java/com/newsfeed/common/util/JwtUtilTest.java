package com.newsfeed.common.util;

import io.jsonwebtoken.Claims;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class JwtUtilTest {
    private JwtUtil jwtUtil;

    @BeforeEach
    void setUp() {
        jwtUtil = new JwtUtil("test-secret-key-for-jwt-signing-256-bits-minimum!!");
    }

    @Test
    void shouldGenerateAndValidateAccessToken() {
        String token = jwtUtil.generateAccessToken("user123");
        Claims claims = jwtUtil.validateToken(token);
        assertThat(claims.getSubject()).isEqualTo("user123");
    }

    @Test
    void shouldGenerateAndValidateRefreshToken() {
        String token = jwtUtil.generateRefreshToken("user123");
        Claims claims = jwtUtil.validateToken(token);
        assertThat(claims.getSubject()).isEqualTo("user123");
    }

    @Test
    void shouldRejectExpiredToken() throws InterruptedException {
        JwtUtil shortLived = new JwtUtil("test-secret-key-for-jwt-signing-another-key!", 100L, 200L);
        String token = shortLived.generateAccessToken("user123");
        Thread.sleep(150);
        assertThatThrownBy(() -> shortLived.validateToken(token))
            .isInstanceOf(RuntimeException.class);
    }

    @Test
    void shouldRejectTamperedToken() {
        String token = jwtUtil.generateAccessToken("user123");
        // Change character in the signature part to invalidate it
        char[] chars = token.toCharArray();
        chars[chars.length - 3] = chars[chars.length - 3] == 'A' ? 'B' : 'A';
        String tampered = new String(chars);
        assertThatThrownBy(() -> jwtUtil.validateToken(tampered))
            .isInstanceOf(RuntimeException.class);
    }

    @Test
    void shouldExtractUserId() {
        String token = jwtUtil.generateAccessToken("user456");
        String userId = jwtUtil.extractUserId(token);
        assertThat(userId).isEqualTo("user456");
    }

    @Test
    void shouldHaveJtiClaim() {
        String token = jwtUtil.generateAccessToken("user123");
        Claims claims = jwtUtil.validateToken(token);
        assertThat(claims.getId()).isNotNull();
    }
}
