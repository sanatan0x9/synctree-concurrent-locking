package com.synctree.dto;

import jakarta.validation.constraints.NotBlank;

/**
 * Request body for adding a child node under an existing parent node.
 */
public record AddNodeRequest(
        @NotBlank(message = "parentId must not be blank")
        String parentId,
        @NotBlank(message = "nodeId must not be blank")
        String nodeId,
        String label
) {
}
