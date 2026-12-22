package com.synctree.controller;

import com.synctree.dto.ActiveLocksResponse;
import com.synctree.dto.AddNodeRequest;
import com.synctree.dto.ApiErrorResponse;
import com.synctree.dto.CreateTreeRequest;
import com.synctree.dto.LockRequest;
import com.synctree.dto.NestedNodeDto;
import com.synctree.dto.NodeDefinitionDto;
import com.synctree.dto.TreeDeletedResponse;
import com.synctree.model.InvariantReport;
import com.synctree.model.LockResult;
import com.synctree.model.NodeDeletionResult;
import com.synctree.model.NodeStatus;
import com.synctree.model.TreeMetricsSnapshot;
import com.synctree.model.TreeSnapshot;
import com.synctree.model.TreeSummary;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;

import java.util.ArrayList;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
class TreeControllerIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    private static String uniqueTreeId(String prefix) {
        return prefix + "-" + UUID.randomUUID().toString().substring(0, 8);
    }

    @Test
    void fullRestLifecycleAndStatusCodes() {
        String treeId = uniqueTreeId("lifecycle");
        CreateTreeRequest createReq = new CreateTreeRequest(
                treeId,
                "Lifecycle Tree",
                List.of(
                        new NodeDefinitionDto("root", null, "Root"),
                        new NodeDefinitionDto("A", "root", "Branch A"),
                        new NodeDefinitionDto("B", "A", "Sub B"),
                        new NodeDefinitionDto("C", "B", "Leaf C"),
                        new NodeDefinitionDto("D", "A", "Leaf D"),
                        new NodeDefinitionDto("X", "root", "Branch X")
                ),
                null
        );

        ResponseEntity<TreeSnapshot> created = restTemplate.postForEntity("/api/v1/trees", createReq, TreeSnapshot.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getBody()).isNotNull();
        assertThat(created.getBody().nodeCount()).isEqualTo(6);
        assertThat(created.getHeaders().getLocation()).isNotNull();

        // Duplicate tree ID -> 409
        ResponseEntity<ApiErrorResponse> dupTree = restTemplate.postForEntity("/api/v1/trees", createReq, ApiErrorResponse.class);
        assertThat(dupTree.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // List trees contains our tree
        ResponseEntity<TreeSummary[]> list = restTemplate.getForEntity("/api/v1/trees", TreeSummary[].class);
        assertThat(list.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(list.getBody()).extracting(TreeSummary::treeId).contains(treeId);

        // Add node Y under X
        ResponseEntity<NodeStatus> added = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/nodes",
                new AddNodeRequest("X", "Y", "Leaf Y"),
                NodeStatus.class
        );
        assertThat(added.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(added.getBody()).isNotNull();
        assertThat(added.getBody().nodeId()).isEqualTo("Y");

        // Lock C for alice
        ResponseEntity<LockResult> lockC = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                new LockRequest("C", "alice"),
                LockResult.class
        );
        assertThat(lockC.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(lockC.getBody()).isNotNull();
        assertThat(lockC.getBody().success()).isTrue();

        // Duplicate lock -> 409
        ResponseEntity<ApiErrorResponse> dupLock = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                new LockRequest("C", "alice"),
                ApiErrorResponse.class
        );
        assertThat(dupLock.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(dupLock.getBody()).isNotNull();
        assertThat(dupLock.getBody().errorCode()).isEqualTo("ALREADY_LOCKED");

        // Ancestor conflict -> 409
        ResponseEntity<ApiErrorResponse> descConflict = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                new LockRequest("A", "bob"),
                ApiErrorResponse.class
        );
        assertThat(descConflict.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);
        assertThat(descConflict.getBody().errorCode()).isEqualTo("DESCENDANT_LOCKED");

        // Wrong owner unlock -> 403
        ResponseEntity<ApiErrorResponse> wrongOwner = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/unlock",
                new LockRequest("C", "bob"),
                ApiErrorResponse.class
        );
        assertThat(wrongOwner.getStatusCode()).isEqualTo(HttpStatus.FORBIDDEN);
        assertThat(wrongOwner.getBody().errorCode()).isEqualTo("OWNERSHIP_MISMATCH");

        // Lock D using X-Owner-Id header
        HttpHeaders headerOwner = new HttpHeaders();
        headerOwner.set("X-Owner-Id", "alice");
        ResponseEntity<LockResult> lockD = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                new HttpEntity<>(new LockRequest("D", null), headerOwner),
                LockResult.class
        );
        assertThat(lockD.getStatusCode()).isEqualTo(HttpStatus.OK);

        // Upgrade A atomically releases C and D (multi-level)
        ResponseEntity<LockResult> upgraded = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/upgrade",
                new LockRequest("A", "alice"),
                LockResult.class
        );
        assertThat(upgraded.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(upgraded.getBody().affectedDescendants()).isEqualTo(2);

        // Verify intermediate node B has zero locked descendants
        ResponseEntity<NodeStatus> statusB = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/nodes/B", NodeStatus.class);
        assertThat(statusB.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(statusB.getBody().lockedDescendantCount()).isZero();
        assertThat(statusB.getBody().ancestorLocked()).isTrue();
        assertThat(statusB.getBody().lockingAncestorId()).isEqualTo("A");

        // Active locks snapshot contains only A
        ResponseEntity<ActiveLocksResponse> locks = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/locks", ActiveLocksResponse.class);
        assertThat(locks.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(locks.getBody().activeLockCount()).isEqualTo(1);
        assertThat(locks.getBody().locks().get(0).nodeId()).isEqualTo("A");

        // Metrics reflect operations
        ResponseEntity<TreeMetricsSnapshot> metrics = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/metrics", TreeMetricsSnapshot.class);
        assertThat(metrics.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(metrics.getBody().lockSuccesses()).isEqualTo(2);
        assertThat(metrics.getBody().upgradeSuccesses()).isEqualTo(1);
        assertThat(metrics.getBody().totalConflicts()).isEqualTo(3);

        // Delete locked tree without force -> 409
        ResponseEntity<ApiErrorResponse> deleteBlocked = restTemplate.exchange(
                "/api/v1/trees/" + treeId, HttpMethod.DELETE, null, ApiErrorResponse.class);
        assertThat(deleteBlocked.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Delete locked node -> 409
        ResponseEntity<ApiErrorResponse> delNodeBlocked = restTemplate.exchange(
                "/api/v1/trees/" + treeId + "/nodes/A", HttpMethod.DELETE, null, ApiErrorResponse.class);
        assertThat(delNodeBlocked.getStatusCode()).isEqualTo(HttpStatus.CONFLICT);

        // Delete unlocked subtree X (contains Y) -> 200
        ResponseEntity<NodeDeletionResult> delX = restTemplate.exchange(
                "/api/v1/trees/" + treeId + "/nodes/X", HttpMethod.DELETE, null, NodeDeletionResult.class);
        assertThat(delX.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(delX.getBody().deletedCount()).isEqualTo(2);

        // Unknown node -> 404
        ResponseEntity<ApiErrorResponse> missingNode = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/nodes/ghost", ApiErrorResponse.class);
        assertThat(missingNode.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);

        // Invariants pass
        ResponseEntity<InvariantReport> inv = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/invariants", InvariantReport.class);
        assertThat(inv.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(inv.getBody().valid()).isTrue();

        // Force delete tree -> 200
        ResponseEntity<TreeDeletedResponse> forcedDelete = restTemplate.exchange(
                "/api/v1/trees/" + treeId + "?force=true", HttpMethod.DELETE, null, TreeDeletedResponse.class);
        assertThat(forcedDelete.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(forcedDelete.getBody().droppedActiveLocks()).isEqualTo(1);

        // Subsequent GET -> 404
        ResponseEntity<ApiErrorResponse> gone = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId, ApiErrorResponse.class);
        assertThat(gone.getStatusCode()).isEqualTo(HttpStatus.NOT_FOUND);
    }

    @Test
    void nestedJsonAndValidationErrorsWorkCleanly() {
        String treeId = uniqueTreeId("nested");
        CreateTreeRequest nested = new CreateTreeRequest(
                treeId,
                "Nested Org",
                null,
                new NestedNodeDto("org", "Org", List.of(
                        new NestedNodeDto("eng", "Engineering", List.of(
                                new NestedNodeDto("backend", "Backend", List.of()),
                                new NestedNodeDto("frontend", "Frontend", List.of())
                        )),
                        new NestedNodeDto("sales", "Sales", List.of())
                ))
        );

        ResponseEntity<TreeSnapshot> created = restTemplate.postForEntity("/api/v1/trees", nested, TreeSnapshot.class);
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);
        assertThat(created.getBody().nodeCount()).isEqualTo(5);

        // Missing ownerId -> 400
        ResponseEntity<ApiErrorResponse> missingOwner = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                new LockRequest("backend", null),
                ApiErrorResponse.class
        );
        assertThat(missingOwner.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(missingOwner.getBody().errorCode()).isEqualTo("MISSING_OWNER_ID");

        // Conflicting body vs X-Owner-Id -> 400
        HttpHeaders conflictHeader = new HttpHeaders();
        conflictHeader.set("X-Owner-Id", "bob");
        ResponseEntity<ApiErrorResponse> conflictingOwner = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                new HttpEntity<>(new LockRequest("backend", "alice"), conflictHeader),
                ApiErrorResponse.class
        );
        assertThat(conflictingOwner.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(conflictingOwner.getBody().errorCode()).isEqualTo("OWNER_ID_CONFLICT");

        // Control character in ownerId -> 400
        ResponseEntity<ApiErrorResponse> badOwner = restTemplate.postForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                new LockRequest("backend", "alice\nspoof"),
                ApiErrorResponse.class
        );
        assertThat(badOwner.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(badOwner.getBody().errorCode()).isEqualTo("INVALID_OWNER_ID");

        // Unsupported HTTP method -> 405
        ResponseEntity<ApiErrorResponse> wrongMethod = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/lock",
                ApiErrorResponse.class
        );
        assertThat(wrongMethod.getStatusCode()).isEqualTo(HttpStatus.METHOD_NOT_ALLOWED);
        assertThat(wrongMethod.getBody().errorCode()).isEqualTo("METHOD_NOT_ALLOWED");

        // Cyclic flat tree -> 400 without leaking stack trace
        CreateTreeRequest cyclic = new CreateTreeRequest(
                uniqueTreeId("cyclic"),
                "Cyclic",
                List.of(
                        new NodeDefinitionDto("a", "b", "A"),
                        new NodeDefinitionDto("b", "a", "B")
                ),
                null
        );
        ResponseEntity<String> cyclicResp = restTemplate.postForEntity("/api/v1/trees", cyclic, String.class);
        assertThat(cyclicResp.getStatusCode()).isEqualTo(HttpStatus.BAD_REQUEST);
        assertThat(cyclicResp.getBody()).doesNotContain("at com.synctree");

        // Cleanup
        restTemplate.delete("/api/v1/trees/" + treeId);
    }

    @Test
    void concurrentHttpRequestsWithDistinctOwnersSucceed() throws Exception {
        String treeId = uniqueTreeId("concurrent");
        List<NodeDefinitionDto> nodes = new ArrayList<>();
        nodes.add(new NodeDefinitionDto("root", null, "Root"));
        for (int i = 0; i < 8; i++) {
            nodes.add(new NodeDefinitionDto("leaf-" + i, "root", "Leaf " + i));
        }
        ResponseEntity<TreeSnapshot> created = restTemplate.postForEntity(
                "/api/v1/trees",
                new CreateTreeRequest(treeId, "Concurrent", nodes, null),
                TreeSnapshot.class
        );
        assertThat(created.getStatusCode()).isEqualTo(HttpStatus.CREATED);

        ExecutorService pool = Executors.newFixedThreadPool(8);
        CountDownLatch ready = new CountDownLatch(8);
        CountDownLatch start = new CountDownLatch(1);
        try {
            List<Future<ResponseEntity<LockResult>>> futures = new ArrayList<>();
            for (int i = 0; i < 8; i++) {
                final String leaf = "leaf-" + i;
                final String owner = "http-owner-" + i;
                futures.add(pool.submit(() -> {
                    ready.countDown();
                    start.await(5, TimeUnit.SECONDS);
                    return restTemplate.postForEntity(
                            "/api/v1/trees/" + treeId + "/lock",
                            new LockRequest(leaf, owner),
                            LockResult.class
                    );
                }));
            }
            assertThat(ready.await(5, TimeUnit.SECONDS)).isTrue();
            start.countDown();
            for (Future<ResponseEntity<LockResult>> f : futures) {
                ResponseEntity<LockResult> resp = f.get(10, TimeUnit.SECONDS);
                assertThat(resp.getStatusCode()).isEqualTo(HttpStatus.OK);
                assertThat(resp.getBody().success()).isTrue();
            }
        } finally {
            pool.shutdownNow();
            pool.awaitTermination(5, TimeUnit.SECONDS);
        }

        ResponseEntity<ActiveLocksResponse> locks = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/locks", ActiveLocksResponse.class);
        assertThat(locks.getBody().activeLockCount()).isEqualTo(8);

        ResponseEntity<InvariantReport> inv = restTemplate.getForEntity(
                "/api/v1/trees/" + treeId + "/invariants", InvariantReport.class);
        assertThat(inv.getBody().valid()).isTrue();

        restTemplate.delete("/api/v1/trees/" + treeId + "?force=true");
    }

    @Test
    void actuatorHealthAndOpenApiDocsAreExposed() {
        ResponseEntity<String> health = restTemplate.getForEntity("/actuator/health", String.class);
        assertThat(health.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(health.getBody()).contains("UP");

        ResponseEntity<String> docs = restTemplate.getForEntity("/v3/api-docs", String.class);
        assertThat(docs.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(docs.getBody()).contains("/api/v1/trees");
        assertThat(docs.getBody()).contains("SYNCTREE");
    }
}
