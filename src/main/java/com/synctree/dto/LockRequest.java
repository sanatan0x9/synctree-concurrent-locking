package com.synctree.dto;

import jakarta.validation.constraints.NotBlank;

/**
 * Request body for lock, unlock, and upgrade operations.
 * {@code ownerId} may be omitted in the JSON body if passed via the {@code X-Owner-Id} header.
 */
public record LockRequest(
        @NotBlank(message = "nodeId must not be blank")
        String nodeId,
        String ownerId
) {
}
