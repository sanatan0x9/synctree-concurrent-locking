package com.synctree.dto;

import com.synctree.model.ActiveLockEntry;

import java.util.List;

/**
 * Response containing a consistent snapshot of all active locks on a tree.
 */
public record ActiveLocksResponse(
        String treeId,
        int activeLockCount,
        List<ActiveLockEntry> locks
) {
}
