package com.synctree.exception;

/**
 * Thrown when a tree definition violates structural invariants (cycles, orphans, duplicate IDs, etc.).
 */
public class InvalidTreeException extends SyncTreeException {

    public InvalidTreeException(String message) {
        super("INVALID_TREE", message);
    }

    public InvalidTreeException(String errorCode, String message) {
        super(errorCode, message);
    }
}
