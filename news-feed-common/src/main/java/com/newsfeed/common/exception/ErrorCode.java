package com.newsfeed.common.exception;

public enum ErrorCode {
    RATE_LIMITED(429, "请求频率超限"),
    POST_LIMIT_EXCEEDED(429, "发帖频率超限，请稍后再试"),
    TOKEN_EXPIRED(401, "Token 已过期"),
    TOKEN_INVALID(401, "Token 无效"),
    IDEMPOTENCY_CONFLICT(409, "重复请求"),
    INVALID_CONTENT(400, "内容非法"),
    POST_NOT_FOUND(404, "帖子不存在"),
    MEDIA_PROCESSING(422, "媒体尚未处理完成"),
    INTERNAL_ERROR(500, "服务器内部错误"),
    SERVICE_UNAVAILABLE(503, "服务暂不可用");

    private final int httpStatus;
    private final String defaultMessage;

    ErrorCode(int httpStatus, String defaultMessage) {
        this.httpStatus = httpStatus;
        this.defaultMessage = defaultMessage;
    }

    public int getHttpStatus() { return httpStatus; }
    public String getDefaultMessage() { return defaultMessage; }
}
