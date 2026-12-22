package com.synctree.dto;

import java.time.Instant;
import java.util.Map;

/**
 * Structured error payload returned by {@code GlobalExceptionHandler}.
 */
public record ApiErrorResponse(
        Instant timestamp,
        int status,
        String error,
        String errorCode,
        String message,
        String path,
        Map<String, Object> details
) {
}
