package com.synctree.exception;

import com.synctree.model.LockResult;

/**
 * Thrown by the service layer when a core lock/unlock/upgrade operation does not succeed.
 */
public class LockOperationException extends SyncTreeException {

    private final LockResult result;

    public LockOperationException(LockResult result) {
        super(result.status().name(), result.message());
        this.result = result;
    }

    public LockResult getResult() {
        return result;
    }
}
