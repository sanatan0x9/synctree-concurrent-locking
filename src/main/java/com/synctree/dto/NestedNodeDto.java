package com.synctree.dto;

import jakarta.validation.Valid;
import jakarta.validation.constraints.NotBlank;

import java.util.List;

/**
 * Nested recursive node entry for creating a tree via hierarchical JSON.
 */
public record NestedNodeDto(
        @NotBlank(message = "nodeId must not be blank")
        String nodeId,
        String label,
        @Valid
        List<NestedNodeDto> children
) {
}
