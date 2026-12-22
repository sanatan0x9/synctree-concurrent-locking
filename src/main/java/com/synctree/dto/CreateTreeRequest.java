package com.synctree.dto;

import jakarta.validation.Valid;

import java.util.List;

/**
 * Request body for creating a new hierarchical lock tree.
 * Provide either flat {@code nodes} OR nested {@code root}, never both.
 */
public record CreateTreeRequest(
        String treeId,
        String name,
        @Valid
        List<NodeDefinitionDto> nodes,
        @Valid
        NestedNodeDto root
) {
}
