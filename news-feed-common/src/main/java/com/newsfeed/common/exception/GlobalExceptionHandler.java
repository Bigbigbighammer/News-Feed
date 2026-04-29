package com.newsfeed.common.exception;

import jakarta.servlet.http.HttpServletRequest;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;

import java.util.UUID;

@RestControllerAdvice
public class GlobalExceptionHandler {

    @ExceptionHandler(BusinessException.class)
    public ResponseEntity<ErrorResponse> handleBusinessException(
            BusinessException ex, HttpServletRequest request) {
        ErrorResponse response = ErrorResponse.builder()
            .error(ErrorResponse.ErrorDetail.builder()
                .code(ex.getErrorCode().name())
                .message(ex.getMessage())
                .requestId(UUID.randomUUID().toString())
                .build())
            .build();
        return ResponseEntity.status(ex.getErrorCode().getHttpStatus()).body(response);
    }
}
