package com.synctree.controller;

import com.synctree.dto.ApiErrorResponse;
import com.synctree.exception.InvalidRequestException;
import com.synctree.exception.InvalidTreeException;
import com.synctree.exception.LockOperationException;
import com.synctree.exception.NodeNotFoundException;
import com.synctree.exception.StructuralConflictException;
import com.synctree.exception.TreeAlreadyExistsException;
import com.synctree.exception.TreeNotFoundException;
import com.synctree.model.LockResult;
import com.synctree.model.LockStatus;
import jakarta.servlet.http.HttpServletRequest;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.HttpMediaTypeNotSupportedException;
import org.springframework.web.HttpRequestMethodNotSupportedException;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.resource.NoResourceFoundException;

import java.time.Instant;
import java.util.LinkedHashMap;
import java.util.Map;

@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final Logger log = LoggerFactory.getLogger(GlobalExceptionHandler.class);

    @ExceptionHandler(LockOperationException.class)
    public ResponseEntity<ApiErrorResponse> handleLockOperation(
            LockOperationException ex,
            HttpServletRequest request
    ) {
        LockResult result = ex.getResult();
        HttpStatus status = mapLockStatus(result.status());

        Map<String, Object> details = new LinkedHashMap<>();
        details.put("treeId", result.treeId());
        details.put("nodeId", result.nodeId());
        if (result.ownerId() != null) {
            details.put("ownerId", result.ownerId());
        }
        if (result.conflictNodeId() != null) {
            details.put("conflictNodeId", result.conflictNodeId());
        }
        if (result.conflictOwnerId() != null) {
            details.put("conflictOwnerId", result.conflictOwnerId());
        }
        details.put("lockStatus", result.status().name());
        details.put("durationNanos", result.durationNanos());

        return buildResponse(status, result.status().name(), result.message(), request, details);
    }

    @ExceptionHandler({TreeNotFoundException.class, NodeNotFoundException.class})
    public ResponseEntity<ApiErrorResponse> handleNotFound(
            RuntimeException ex,
            HttpServletRequest request
    ) {
        String code = (ex instanceof TreeNotFoundException t) ? t.getErrorCode() : ((NodeNotFoundException) ex).getErrorCode();
        return buildResponse(HttpStatus.NOT_FOUND, code, ex.getMessage(), request, null);
    }

    @ExceptionHandler({TreeAlreadyExistsException.class, StructuralConflictException.class})
    public ResponseEntity<ApiErrorResponse> handleConflict(
            RuntimeException ex,
            HttpServletRequest request
    ) {
        String code = (ex instanceof TreeAlreadyExistsException t)
                ? t.getErrorCode()
                : ((StructuralConflictException) ex).getErrorCode();
        return buildResponse(HttpStatus.CONFLICT, code, ex.getMessage(), request, null);
    }

    @ExceptionHandler({InvalidTreeException.class, InvalidRequestException.class})
    public ResponseEntity<ApiErrorResponse> handleBadRequest(
            RuntimeException ex,
            HttpServletRequest request
    ) {
        String code = (ex instanceof InvalidTreeException t)
                ? t.getErrorCode()
                : ((InvalidRequestException) ex).getErrorCode();
        return buildResponse(HttpStatus.BAD_REQUEST, code, ex.getMessage(), request, null);
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public ResponseEntity<ApiErrorResponse> handleValidation(
            MethodArgumentNotValidException ex,
            HttpServletRequest request
    ) {
        Map<String, Object> fieldErrors = new LinkedHashMap<>();
        for (FieldError error : ex.getBindingResult().getFieldErrors()) {
            fieldErrors.put(error.getField(), error.getDefaultMessage());
        }
        return buildResponse(
                HttpStatus.BAD_REQUEST,
                "VALIDATION_ERROR",
                "Request validation failed.",
                request,
                fieldErrors
        );
    }

    @ExceptionHandler(HttpMessageNotReadableException.class)
    public ResponseEntity<ApiErrorResponse> handleUnreadableJson(
            HttpMessageNotReadableException ex,
            HttpServletRequest request
    ) {
        return buildResponse(
                HttpStatus.BAD_REQUEST,
                "MALFORMED_JSON",
                "Request body is missing or contains invalid JSON.",
                request,
                null
        );
    }

    @ExceptionHandler(MethodArgumentTypeMismatchException.class)
    public ResponseEntity<ApiErrorResponse> handleTypeMismatch(
            MethodArgumentTypeMismatchException ex,
            HttpServletRequest request
    ) {
        return buildResponse(
                HttpStatus.BAD_REQUEST,
                "INVALID_PARAMETER",
                "Invalid value for parameter '" + ex.getName() + "'.",
                request,
                null
        );
    }

    @ExceptionHandler(HttpRequestMethodNotSupportedException.class)
    public ResponseEntity<ApiErrorResponse> handleMethodNotSupported(
            HttpRequestMethodNotSupportedException ex,
            HttpServletRequest request
    ) {
        return buildResponse(
                HttpStatus.METHOD_NOT_ALLOWED,
                "METHOD_NOT_ALLOWED",
                "HTTP method '" + ex.getMethod() + "' is not supported for this endpoint.",
                request,
                null
        );
    }

    @ExceptionHandler(HttpMediaTypeNotSupportedException.class)
    public ResponseEntity<ApiErrorResponse> handleMediaTypeNotSupported(
            HttpMediaTypeNotSupportedException ex,
            HttpServletRequest request
    ) {
        return buildResponse(
                HttpStatus.UNSUPPORTED_MEDIA_TYPE,
                "UNSUPPORTED_MEDIA_TYPE",
                "Unsupported Content-Type. Expected application/json.",
                request,
                null
        );
    }

    @ExceptionHandler(NoResourceFoundException.class)
    public ResponseEntity<ApiErrorResponse> handleNoResource(
            NoResourceFoundException ex,
            HttpServletRequest request
    ) {
        return buildResponse(
                HttpStatus.NOT_FOUND,
                "ENDPOINT_NOT_FOUND",
                "Requested endpoint does not exist.",
                request,
                null
        );
    }

    @ExceptionHandler(Exception.class)
    public ResponseEntity<ApiErrorResponse> handleUnexpected(
            Exception ex,
            HttpServletRequest request
    ) {
        log.error("Unhandled error processing {} {}", request.getMethod(), request.getRequestURI(), ex);
        return buildResponse(
                HttpStatus.INTERNAL_SERVER_ERROR,
                "INTERNAL_ERROR",
                "An unexpected internal error occurred.",
                request,
                null
        );
    }

    private static HttpStatus mapLockStatus(LockStatus lockStatus) {
        return switch (lockStatus) {
            case OWNERSHIP_MISMATCH -> HttpStatus.FORBIDDEN;
            case TIMEOUT -> HttpStatus.REQUEST_TIMEOUT;
            case INTERRUPTED -> HttpStatus.SERVICE_UNAVAILABLE;
            case ALREADY_LOCKED, ANCESTOR_LOCKED, DESCENDANT_LOCKED, NOT_LOCKED, NO_LOCKED_DESCENDANTS ->
                    HttpStatus.CONFLICT;
            default -> HttpStatus.INTERNAL_SERVER_ERROR;
        };
    }

    private static ResponseEntity<ApiErrorResponse> buildResponse(
            HttpStatus status,
            String errorCode,
            String message,
            HttpServletRequest request,
            Map<String, Object> details
    ) {
        ApiErrorResponse body = new ApiErrorResponse(
                Instant.now(),
                status.value(),
                status.getReasonPhrase(),
                errorCode,
                message,
                request.getRequestURI(),
                (details == null || details.isEmpty()) ? null : Map.copyOf(details)
        );
        return ResponseEntity.status(status).body(body);
    }
}
