package com.synctree.model;

import java.util.List;

/**
 * Result produced by the built-in hierarchical lock invariant auditor.
 */
public record InvariantReport(
        boolean valid,
        int checkedNodes,
        int actualLockedCount,
        int trackedActiveLockCount,
        List<String> violations
) {
}
