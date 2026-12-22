package com.synctree.exception;

/**
 * Thrown when a structural mutation (add/delete node or delete tree) conflicts with existing
 * nodes or active hierarchical locks.
 */
public class StructuralConflictException extends SyncTreeException {

    public StructuralConflictException(String errorCode, String message) {
        super(errorCode, message);
    }
}
