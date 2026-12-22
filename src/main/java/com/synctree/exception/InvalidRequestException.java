package com.synctree.exception;

/**
 * Thrown when client input fails validation (blank identifiers, malformed payload, etc.).
 */
public class InvalidRequestException extends SyncTreeException {

    public InvalidRequestException(String message) {
        super("INVALID_REQUEST", message);
    }

    public InvalidRequestException(String errorCode, String message) {
        super(errorCode, message);
    }
}
