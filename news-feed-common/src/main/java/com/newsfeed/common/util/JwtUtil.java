package com.newsfeed.common.util;

import io.jsonwebtoken.Claims;
import io.jsonwebtoken.Jwts;
import io.jsonwebtoken.security.Keys;

import javax.crypto.SecretKey;
import java.nio.charset.StandardCharsets;
import java.util.Date;
import java.util.UUID;

public class JwtUtil {
    private final SecretKey key;
    private final long accessTokenExpirationMs;
    private final long refreshTokenExpirationMs;

    public JwtUtil(String secret, long accessTokenExpirationMs, long refreshTokenExpirationMs) {
        this.key = Keys.hmacShaKeyFor(secret.getBytes(StandardCharsets.UTF_8));
        this.accessTokenExpirationMs = accessTokenExpirationMs;
        this.refreshTokenExpirationMs = refreshTokenExpirationMs;
    }

    // Default: Access 15min, Refresh 7d
    public JwtUtil(String secret) {
        this(secret, 15 * 60 * 1000L, 7 * 24 * 60 * 60 * 1000L);
    }

    public String generateAccessToken(String userId) {
        return generateToken(userId, accessTokenExpirationMs);
    }

    public String generateRefreshToken(String userId) {
        return generateToken(userId, refreshTokenExpirationMs);
    }

    private String generateToken(String userId, long expirationMs) {
        Date now = new Date();
        Date expiry = new Date(now.getTime() + expirationMs);
        return Jwts.builder()
            .id(UUID.randomUUID().toString())
            .subject(userId)
            .issuedAt(now)
            .expiration(expiry)
            .signWith(key)
            .compact();
    }

    public Claims validateToken(String token) {
        return Jwts.parser()
            .verifyWith(key)
            .build()
            .parseSignedClaims(token)
            .getPayload();
    }

    public String extractUserId(String token) {
        return validateToken(token).getSubject();
    }
}
