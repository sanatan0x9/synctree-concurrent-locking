package com.synctree.model;

/**
 * Outcome status codes for lock, unlock, and upgrade operations.
 */
public enum LockStatus {
    LOCKED,
    UNLOCKED,
    UPGRADED,
    ALREADY_LOCKED,
    ANCESTOR_LOCKED,
    DESCENDANT_LOCKED,
    NOT_LOCKED,
    NO_LOCKED_DESCENDANTS,
    OWNERSHIP_MISMATCH,
    TIMEOUT,
    INTERRUPTED;

    public boolean isSuccess() {
        return this == LOCKED || this == UNLOCKED || this == UPGRADED;
    }

    public boolean isConflict() {
        return this == ALREADY_LOCKED
                || this == ANCESTOR_LOCKED
                || this == DESCENDANT_LOCKED
                || this == NOT_LOCKED
                || this == NO_LOCKED_DESCENDANTS
                || this == OWNERSHIP_MISMATCH;
    }
}
