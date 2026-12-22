package com.synctree.controller;

import com.synctree.dto.ActiveLocksResponse;
import com.synctree.dto.AddNodeRequest;
import com.synctree.dto.CreateTreeRequest;
import com.synctree.dto.LockRequest;
import com.synctree.dto.TreeDeletedResponse;
import com.synctree.model.InvariantReport;
import com.synctree.model.LockResult;
import com.synctree.model.NodeDeletionResult;
import com.synctree.model.NodeStatus;
import com.synctree.model.TreeMetricsSnapshot;
import com.synctree.model.TreeSnapshot;
import com.synctree.model.TreeSummary;
import com.synctree.service.TreeRegistryService;
import io.swagger.v3.oas.annotations.Operation;
import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.tags.Tag;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.support.ServletUriComponentsBuilder;

import java.net.URI;
import java.util.List;

@RestController
@RequestMapping("/api/v1/trees")
@Tag(name = "SYNCTREE Trees & Locks", description = "Manage hierarchical trees and perform deadlock-free lock, unlock, and upgrade operations")
public class TreeController {

    private final TreeRegistryService treeService;

    public TreeController(TreeRegistryService treeService) {
        this.treeService = treeService;
    }

    @PostMapping
    @Operation(summary = "Create a tree", description = "Creates and validates a new tree from either a flat 'nodes' list or nested 'root' JSON.")
    public ResponseEntity<TreeSnapshot> createTree(@Valid @RequestBody CreateTreeRequest request) {
        TreeSnapshot snapshot = treeService.createTree(request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{treeId}")
                .buildAndExpand(snapshot.treeId())
                .toUri();
        return ResponseEntity.created(location).body(snapshot);
    }

    @GetMapping
    @Operation(summary = "List trees", description = "Returns summary counts for all managed trees.")
    public ResponseEntity<List<TreeSummary>> listTrees() {
        return ResponseEntity.ok(treeService.listTrees());
    }

    @GetMapping("/{treeId}")
    @Operation(summary = "Get tree snapshot", description = "Returns a consistent read-only snapshot of the tree and its lock states.")
    public ResponseEntity<TreeSnapshot> getTree(@PathVariable String treeId) {
        return ResponseEntity.ok(treeService.getTreeSnapshot(treeId));
    }

    @DeleteMapping("/{treeId}")
    @Operation(summary = "Delete a tree", description = "Deletes a tree. Rejected with 409 if active locks exist unless force=true is supplied.")
    public ResponseEntity<TreeDeletedResponse> deleteTree(
            @PathVariable String treeId,
            @RequestParam(defaultValue = "false") boolean force
    ) {
        return ResponseEntity.ok(treeService.deleteTree(treeId, force));
    }

    @PostMapping("/{treeId}/nodes")
    @Operation(summary = "Add a child node", description = "Safely adds a leaf child under an existing parent. Rejected with 409 if the parent or any ancestor is locked.")
    public ResponseEntity<NodeStatus> addNode(
            @PathVariable String treeId,
            @Valid @RequestBody AddNodeRequest request
    ) {
        NodeStatus created = treeService.addNode(treeId, request);
        URI location = ServletUriComponentsBuilder.fromCurrentRequest()
                .path("/{nodeId}")
                .buildAndExpand(created.nodeId())
                .toUri();
        return ResponseEntity.created(location).body(created);
    }

    @DeleteMapping("/{treeId}/nodes/{nodeId}")
    @Operation(summary = "Delete a node/subtree", description = "Atomically deletes a non-root node and its subtree. Rejected with 409 if it, any descendant, or any ancestor is locked.")
    public ResponseEntity<NodeDeletionResult> deleteNode(
            @PathVariable String treeId,
            @PathVariable String nodeId
    ) {
        return ResponseEntity.ok(treeService.deleteNode(treeId, nodeId));
    }

    @PostMapping("/{treeId}/lock")
    @Operation(summary = "Acquire exclusive node lock", description = "Acquires an exclusive hierarchical lock for ownerId (body or X-Owner-Id header).")
    public ResponseEntity<LockResult> lockNode(
            @PathVariable String treeId,
            @Valid @RequestBody LockRequest request,
            @Parameter(description = "Logical owner ID (alternative to body ownerId)")
            @RequestHeader(value = "X-Owner-Id", required = false) String headerOwnerId
    ) {
        LockResult result = treeService.lock(treeId, request.nodeId(), request.ownerId(), headerOwnerId);
        return ResponseEntity.status(HttpStatus.OK).body(result);
    }

    @PostMapping("/{treeId}/unlock")
    @Operation(summary = "Release exclusive node lock", description = "Releases an existing lock owned by ownerId (body or X-Owner-Id header).")
    public ResponseEntity<LockResult> unlockNode(
            @PathVariable String treeId,
            @Valid @RequestBody LockRequest request,
            @Parameter(description = "Logical owner ID (alternative to body ownerId)")
            @RequestHeader(value = "X-Owner-Id", required = false) String headerOwnerId
    ) {
        LockResult result = treeService.unlock(treeId, request.nodeId(), request.ownerId(), headerOwnerId);
        return ResponseEntity.ok(result);
    }

    @PostMapping("/{treeId}/upgrade")
    @Operation(summary = "Atomically upgrade descendant locks", description = "Atomically locks nodeId and releases all locked descendants if and only if every locked descendant belongs to ownerId.")
    public ResponseEntity<LockResult> upgradeNode(
            @PathVariable String treeId,
            @Valid @RequestBody LockRequest request,
            @Parameter(description = "Logical owner ID (alternative to body ownerId)")
            @RequestHeader(value = "X-Owner-Id", required = false) String headerOwnerId
    ) {
        LockResult result = treeService.upgrade(treeId, request.nodeId(), request.ownerId(), headerOwnerId);
        return ResponseEntity.ok(result);
    }

    @GetMapping("/{treeId}/nodes/{nodeId}")
    @Operation(summary = "Get node lock status", description = "Returns lock state, owner, locked-descendant count/IDs, and ancestor lock status for a node.")
    public ResponseEntity<NodeStatus> getNodeStatus(
            @PathVariable String treeId,
            @PathVariable String nodeId
    ) {
        return ResponseEntity.ok(treeService.getNodeStatus(treeId, nodeId));
    }

    @GetMapping("/{treeId}/locks")
    @Operation(summary = "List active locks", description = "Returns a consistent snapshot of all active locks on the tree.")
    public ResponseEntity<ActiveLocksResponse> getActiveLocks(@PathVariable String treeId) {
        return ResponseEntity.ok(treeService.getActiveLocks(treeId));
    }

    @GetMapping("/{treeId}/metrics")
    @Operation(summary = "Get concurrency metrics", description = "Returns operation counts, conflict breakdowns, timeouts, and latency stats.")
    public ResponseEntity<TreeMetricsSnapshot> getMetrics(@PathVariable String treeId) {
        return ResponseEntity.ok(treeService.getMetrics(treeId));
    }

    @GetMapping("/{treeId}/invariants")
    @Operation(summary = "Audit hierarchical lock invariants", description = "Runs the built-in invariant auditor under an exclusive structure lock to verify zero leaks or exclusivity violations.")
    public ResponseEntity<InvariantReport> verifyInvariants(@PathVariable String treeId) {
        return ResponseEntity.ok(treeService.verifyInvariants(treeId));
    }
}
