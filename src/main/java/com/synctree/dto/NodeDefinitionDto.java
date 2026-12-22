package com.synctree.dto;

import jakarta.validation.constraints.NotBlank;

/**
 * Flat node/edge entry for creating a tree. Exactly one node must have {@code parentId = null}.
 */
public record NodeDefinitionDto(
        @NotBlank(message = "nodeId must not be blank")
        String nodeId,
        String parentId,
        String label
) {
}
