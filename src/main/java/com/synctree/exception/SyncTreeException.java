package com.synctree.exception;

/**
 * Base runtime exception for all SYNCTREE domain and concurrency errors.
 */
public abstract class SyncTreeException extends RuntimeException {

    private final String errorCode;

    protected SyncTreeException(String errorCode, String message) {
        super(message);
        this.errorCode = errorCode;
    }

    protected SyncTreeException(String errorCode, String message, Throwable cause) {
        super(message, cause);
        this.errorCode = errorCode;
    }

    public String getErrorCode() {
        return errorCode;
    }
}
