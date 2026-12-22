# SYNCTREE — Concurrent Hierarchical Locking Engine

> **"Synchronize the hierarchy. Control the concurrency."**

Repository: `synctree-concurrent-locking`

SYNCTREE is a production-style, deadlock-free **Concurrent Hierarchical Locking Engine** written in Java 17 LTS. It separates a **pure Java, framework-agnostic concurrency core** (zero Spring or Jakarta imports) from a **Spring Boot 3.3.4 REST API layer** with OpenAPI/Swagger UI, Spring Boot Actuator health checks, structured error responses, and lock-free concurrency metrics.

---

## Key Engineering Highlights

- **Mathematically Deadlock-Free Protocol:** Strict top-down DAG lock ordering across `structureLock → root → … → parent → target → lockedDescendants (sorted by canonical nodeId)`.
- **High Parallelism on Disjoint Subtrees:** Independent branches acquire only shared `readLock()`s on common ancestors, reaching **2.77M ops/sec at 16 threads** (**2.43× self-scaling** vs. 1-thread SYNCTREE) and **31.40× higher throughput than a global `ReentrantLock` baseline at 32 threads** (both engines `fair = true`).
- **Atomic Multi-Level Lock Upgrade:** `upgrade(nodeId, ownerId)` atomically promotes descendant locks belonging to the same owner—even across multiple intermediate levels—and rolls back with zero state change if ownership mismatches or conflicts arise.
- **Built-In Invariant Auditor:** `verifyInvariants()` proves tree connectivity, ancestor-descendant mutual exclusion, exact `lockedDescendants` accuracy (zero missing/stale entries), and tracked lock count parity.
- **Self-Contained Runtime:** Zero mandatory external daemons (no Redis, Kafka, Postgres, or Docker required). Clean `TreeRepository` abstraction enables swapping the in-memory store for persistent or distributed backends later.
- **Stack-Safe Iterative Algorithms:** Tree validation, snapshots, active-lock scans, subtree deletions, and invariant auditing use explicit stacks instead of unbounded recursion (verified on a 1,500-node deep chain tree).

---

## Architecture

```mermaid
flowchart TB
    Client["HTTP / REST Clients & Swagger UI"] --> Controller["TreeController (/api/v1/trees)"]
    Controller --> Advice["GlobalExceptionHandler (@RestControllerAdvice)"]
    Controller --> Service["TreeRegistryService"]
    Service --> Repo["TreeRepository Interface"]
    Repo --> InMem["InMemoryTreeRepository (ConcurrentHashMap)"]

    subgraph Core["Pure Java Core (zero Spring / Jakarta imports)"]
        Engine["SyncTreeEngine"]
        Validator["TreeValidator"]
        Metrics["LockMetrics (LongAdder + AtomicLong)"]
        Node["TreeNode (fair ReentrantReadWriteLock + lockedDescendants)"]
        Engine --> Validator
        Engine --> Metrics
        Engine --> Node
    end

    InMem --> Engine
```

### Package Layout

```text
com.synctree
├── config       # SyncTreeProperties, OpenApiConfig
├── core         # SyncTreeEngine, TreeValidator (pure Java)
├── model        # TreeNode, LockResult, LockStatus, LockMetrics, snapshots & reports (pure Java)
├── exception    # SyncTreeException hierarchy (pure Java)
├── dto          # Request/response records & ApiErrorResponse
├── service      # TreeRepository, InMemoryTreeRepository, TreeRegistryService
├── controller   # TreeController, GlobalExceptionHandler
└── benchmark    # CoarseGrainedTreeLockBaseline, SyncTreeBenchmark
```

---

## Locking Protocol & Deadlock-Freedom Proof

Every `SyncTreeEngine` instance uses:
1. A tree-level fair `ReentrantReadWriteLock structureLock = new ReentrantReadWriteLock(true)`:
   - Lock, unlock, upgrade, status reads, snapshots, and metric reads hold `structureLock.readLock()`, guaranteeing parent pointers cannot mutate mid-traversal.
   - Structural mutations (`addNode`, `deleteNode`, `markDeletedIfAllowed`, `verifyInvariants`) hold `structureLock.writeLock()`.
2. A per-node fair `ReentrantReadWriteLock rwLock = new ReentrantReadWriteLock(true)` paired with:
   - `volatile String ownerId` (`null` when unlocked; mutated only under `this.rwLock.writeLock()`),
   - `volatile Instant lockedAt`, and
   - `Set<TreeNode> lockedDescendants = ConcurrentHashMap.newKeySet()` tracking every currently locked strict descendant.

### Strict Partial Order (Deadlock Impossible)

Every operation acquires locks strictly along the DAG:

```text
structureLock  ──►  root  ──►  …  ──►  parent  ──►  target  ──►  lockedDescendants (sorted by nodeId)
```

Because **no thread ever acquires a lock on an ancestor after acquiring a descendant lock**, and multiple descendant write locks in `upgrade()` are acquired strictly in ascending canonical `nodeId` order (matching sibling order in snapshots), a cycle in the wait-for graph is impossible. By Coffman's circular-wait condition, **deadlock cannot occur**.

All acquisitions use bounded `tryLock(remaining, NANOSECONDS)` deadlines (default `2000 ms`, configurable via `synctree.default-lock-timeout-ms`), restore the thread interrupt flag on `InterruptedException`, and release every lock in LIFO order inside `finally`.

### Operation Trace

| Operation | Steps |
|-----------|-------|
| **`lock(target, ownerId)`** | `structureLock.readLock()` → top-down `readLock()` on ancestors `[root..parent]` (fail fast with `ANCESTOR_LOCKED` if any is locked) → `target.writeLock()` → reject `ALREADY_LOCKED` (non-reentrant) or `DESCENDANT_LOCKED` → set `target.ownerId`/`lockedAt` and add `target` to every ancestor's `lockedDescendants`. |
| **`unlock(target, ownerId)`** | `structureLock.readLock()` → top-down `readLock()` on ancestors → `target.writeLock()` → verify `target.isLocked()` (`NOT_LOCKED`) and `ownerId.equals(target.ownerId)` (`OWNERSHIP_MISMATCH`) → clear `target` lock state and remove `target` from every ancestor's `lockedDescendants`. |
| **`upgrade(target, ownerId)`** | `structureLock.readLock()` → top-down `readLock()` on ancestors (fail fast `ANCESTOR_LOCKED`) → `target.writeLock()` (blocks all descendant lock/unlock/upgrade ops) → verify `!target.isLocked()` (`ALREADY_LOCKED`) and `!lockedDescendants.isEmpty()` (`NO_LOCKED_DESCENDANTS`) → snapshot `toRelease` sorted by `nodeId` → verify **every** descendant is owned by `ownerId` (else `OWNERSHIP_MISMATCH`, zero mutations) → acquire `d.writeLock()` in sorted order → clear every `d`, walk `d.parent` all the way to `root` removing `d` from every node's `lockedDescendants` (including intermediate nodes!), lock `target`, and add `target` to ancestors above `target`. |
| **`addNode(parent, id)`** | `structureLock.writeLock()` → verify parent exists, `id` unique, tree under `maxTreeNodes`, and **no parent/ancestor is locked** (strict subtree exclusivity) → attach unlocked leaf. |
| **`deleteNode(id)`** | `structureLock.writeLock()` → reject root, locked target, locked descendants, or locked ancestors → iteratively unlink and remove subtree from `nodesById`. |

#### Multi-Level `upgrade()` Example

Given `root → A → B → C` and `root → A → D`, where `alice` holds locks on `C` and `D`:
- Before `upgrade(A, alice)`: `B.lockedDescendants = {C}`, `A.lockedDescendants = {C, D}`, `root.lockedDescendants = {C, D}`.
- After `upgrade(A, alice)`: `C` and `D` are unlocked, `B.lockedDescendants = {}`, `A.lockedDescendants = {}`, `A` is locked by `alice`, and `root.lockedDescendants = {A}`.

### Time & Space Complexity

Let $d$ = node depth, $k$ = number of locked descendants beneath `target`, $N$ = total nodes in tree, and $s$ = subtree size.

| Operation | Time Complexity | Extra Space |
|-----------|-----------------|-------------|
| `lock(nodeId, ownerId)` | $O(d)$ avg ($O(d + k)$ worst when picking deterministic conflict ID) | $O(d)$ |
| `unlock(nodeId, ownerId)` | $O(d)$ | $O(d)$ |
| `upgrade(nodeId, ownerId)` | $O(d + k \log k + k \cdot d_{\max})$ | $O(d + k)$ |
| `addNode(parentId, nodeId)` | $O(d)$ | $O(1)$ |
| `deleteNode(nodeId)` | $O(d + s)$ | $O(s)$ |
| `getNodeStatus(nodeId)` | $O(d + s_{\text{active}})$ | $O(d + k)$ |
| `getActiveLocks()` / `getSnapshot()` | $O(N \log b_{\max})$ (sorted sibling order) | $O(N)$ |
| `verifyInvariants()` | $O(N \cdot d_{\text{avg}})$ | $O(N + \sum \lvert \text{lockedDescendants} \rvert)$ |

### Ownership Semantics

- **REST API:** Always requires an explicit non-blank logical `ownerId` (in the JSON body or `X-Owner-Id` header; supplying conflicting values returns `400 Bad Request`). Worker thread IDs are **never** used in controllers or services.
- **Java Core Library:** Optional single-argument overloads (`lock(nodeId)`, `unlock(nodeId)`, `upgrade(nodeId)`) derive `"thread-" + Thread.currentThread().getId()` strictly for in-process callers.

---

## REST API Reference (`/api/v1`)

| Method | Endpoint | Description | Success | Common Errors |
|--------|----------|-------------|---------|---------------|
| `POST` | `/api/v1/trees` | Create tree via flat `nodes` array or nested `root` JSON | `201 Created` | `400` invalid/cyclic, `409` duplicate ID / max trees |
| `GET` | `/api/v1/trees` | List trees with summary counts | `200 OK` | — |
| `GET` | `/api/v1/trees/{treeId}` | Consistent read-only tree snapshot DTO | `200 OK` | `404` tree missing |
| `DELETE` | `/api/v1/trees/{treeId}?force=false` | Delete tree (rejects if locks exist unless `force=true`) | `200 OK` | `404`, `409` active locks |
| `POST` | `/api/v1/trees/{treeId}/nodes` | Add child node (strict: rejects locked parent/ancestor) | `201 Created` | `400`, `404`, `409` duplicate/locked |
| `DELETE` | `/api/v1/trees/{treeId}/nodes/{nodeId}` | Delete non-root node/subtree if unlocked | `200 OK` | `404`, `409` root/locked |
| `POST` | `/api/v1/trees/{treeId}/lock` | Acquire exclusive lock (`ownerId` body or `X-Owner-Id`) | `200 OK` | `400`, `404`, `408`, `409`, `503` |
| `POST` | `/api/v1/trees/{treeId}/unlock` | Release lock (`ownerId` body or `X-Owner-Id`) | `200 OK` | `400`, `403`, `404`, `408`, `409`, `503` |
| `POST` | `/api/v1/trees/{treeId}/upgrade` | Atomically upgrade owned descendant locks | `200 OK` | `400`, `403`, `404`, `408`, `409`, `503` |
| `GET` | `/api/v1/trees/{treeId}/nodes/{nodeId}` | Node lock status, owner, locked-descendant & ancestor info | `200 OK` | `404` |
| `GET` | `/api/v1/trees/{treeId}/locks` | Active locks snapshot | `200 OK` | `404` |
| `GET` | `/api/v1/trees/{treeId}/metrics` | Operation counters, conflict breakdown, avg/max latency | `200 OK` | `404` |
| `GET` | `/api/v1/trees/{treeId}/invariants` | Run built-in invariant auditor on the tree | `200 OK` | `404` |
| `GET` | `/actuator/health` | Spring Boot Actuator health check | `200 OK` | — |
| `GET` | `/swagger-ui.html` | Interactive Swagger UI | `200 OK` / `302` | — |
| `GET` | `/v3/api-docs` | OpenAPI 3 specification JSON | `200 OK` | — |

### Error Status Mapping

- `400 Bad Request` — malformed JSON, blank/missing/conflicting `ownerId`, control characters in `nodeId`/`ownerId`, cyclic/orphan/duplicate/empty tree definitions.
- `403 Forbidden` — `OWNERSHIP_MISMATCH` on `unlock` or `upgrade`.
- `404 Not Found` — unknown `treeId` or `nodeId`.
- `405 Method Not Allowed` — unsupported HTTP method on an endpoint.
- `408 Request Timeout` — `TIMEOUT` when lock acquisition exceeds deadline.
- `409 Conflict` — `ALREADY_LOCKED`, `ANCESTOR_LOCKED`, `DESCENDANT_LOCKED`, `NOT_LOCKED`, `NO_LOCKED_DESCENDANTS`, duplicate tree/node IDs, deleting locked node/tree.
- `415 Unsupported Media Type` — non-JSON `Content-Type` on JSON endpoints.
- `503 Service Unavailable` — `INTERRUPTED` when thread is interrupted while waiting.

No stack traces are ever leaked in API error payloads.

---

## Copy-Paste `curl` Examples

```bash
BASE="http://localhost:8080"   # Or pass --server.port=8085 if 8080 is occupied

# 1. Create a tree (flat edge list)
curl -X POST "$BASE/api/v1/trees" \
  -H "Content-Type: application/json" \
  -d '{
    "treeId": "demo",
    "name": "Demo Hierarchy",
    "nodes": [
      {"nodeId": "root", "parentId": null, "label": "Cluster Root"},
      {"nodeId": "A", "parentId": "root", "label": "Service A"},
      {"nodeId": "B", "parentId": "A", "label": "Module B"},
      {"nodeId": "C", "parentId": "B", "label": "Worker C"},
      {"nodeId": "D", "parentId": "A", "label": "Worker D"},
      {"nodeId": "X", "parentId": "root", "label": "Service X"}
    ]
  }'

# 2. Lock leaf C for alice (200 OK)
curl -X POST "$BASE/api/v1/trees/demo/lock" \
  -H "Content-Type: application/json" \
  -d '{"nodeId": "C", "ownerId": "alice"}'

# 3. Attempt ancestor lock A for bob (409 Conflict - DESCENDANT_LOCKED)
curl -i -X POST "$BASE/api/v1/trees/demo/lock" \
  -H "Content-Type: application/json" \
  -d '{"nodeId": "A", "ownerId": "bob"}'

# 4. Attempt unlock C by bob (403 Forbidden - OWNERSHIP_MISMATCH)
curl -i -X POST "$BASE/api/v1/trees/demo/unlock" \
  -H "Content-Type: application/json" \
  -d '{"nodeId": "C", "ownerId": "bob"}'

# 5. Lock sibling D using X-Owner-Id header (200 OK)
curl -X POST "$BASE/api/v1/trees/demo/lock" \
  -H "Content-Type: application/json" \
  -H "X-Owner-Id: alice" \
  -d '{"nodeId": "D"}'

# 6. Atomically upgrade A for alice across levels B/C and D (200 OK)
curl -X POST "$BASE/api/v1/trees/demo/upgrade" \
  -H "Content-Type: application/json" \
  -d '{"nodeId": "A", "ownerId": "alice"}'

# 7. Inspect snapshot, active locks, metrics, and invariants
curl "$BASE/api/v1/trees/demo"
curl "$BASE/api/v1/trees/demo/locks"
curl "$BASE/api/v1/trees/demo/metrics"
curl "$BASE/api/v1/trees/demo/invariants"

# 8. Unlock A and delete tree
curl -X POST "$BASE/api/v1/trees/demo/unlock" \
  -H "Content-Type: application/json" \
  -d '{"nodeId": "A", "ownerId": "alice"}'
curl -X DELETE "$BASE/api/v1/trees/demo"
```

---

## Benchmark Results

Measured with `com.synctree.benchmark.SyncTreeBenchmark` comparing **SYNCTREE (fine-grained top-down locking)** against a **Global `ReentrantLock` baseline** implementing the exact same hierarchical semantics.

- **Environment:** Eclipse Temurin OpenJDK `17.0.21.1` | 12 CPUs | Windows 11
- **Fairness mode:** `fair = true` on **both** SYNCTREE (`structureLock` + per-node `rwLock`) and the global `ReentrantLock` baseline
- **Tree:** `1 root → 32 branches → 8 leaves/branch` (**289 nodes**)
- **Warmup:** 3 global rounds (4 threads × 3,000 iterations) + 2 warmup rounds per config/engine (3,000 iterations/thread)
- **Workload:** Median of 3 measured runs × 10,000 iterations/thread on disjoint branches (normal iteration = `lock + unlock` = 2 ops; every 20th = `lock + lock + upgrade + unlock` = 4 ops). Both engines verify zero residual locks and intact invariants after every run.

| Threads | Engine | Engine Ops | Time (ms) | Ops/sec | vs. Baseline | Self-Scale (vs. 1T) | Avg/iter (µs) | P95/iter (µs) | P99/iter (µs) | Invariants |
|--------:|--------|-----------:|----------:|--------:|-------------:|--------------------:|--------------:|--------------:|--------------:|------------|
| 1 | SYNCTREE (fine) | 21,000 | 18.4 | 1,139,997 | 0.33× | 1.00× | 1.73 | 3.30 | 6.30 | PASS |
| 1 | Global ReentrantLock | 21,000 | 6.1 | 3,440,029 | — | — | 0.56 | 1.00 | 2.50 | PASS |
| 4 | SYNCTREE (fine) | 84,000 | 45.9 | 1,831,594 | **13.08×** | **1.61×** | 3.94 | 6.30 | 11.30 | PASS |
| 4 | Global ReentrantLock | 84,000 | 599.7 | 140,075 | — | — | 59.88 | 123.50 | 227.50 | PASS |
| 8 | SYNCTREE (fine) | 168,000 | 73.7 | 2,280,793 | **19.78×** | **2.00×** | 6.48 | 11.30 | 27.40 | PASS |
| 8 | Global ReentrantLock | 168,000 | 1,456.9 | 115,315 | — | — | 145.58 | 290.80 | 545.90 | PASS |
| 16 | SYNCTREE (fine) | 336,000 | 121.2 | **2,772,442** | **29.45×** | **2.43×** | 10.05 | 13.60 | 22.20 | PASS |
| 16 | Global ReentrantLock | 336,000 | 3,569.5 | 94,130 | — | — | 356.50 | 689.50 | 1,454.80 | PASS |
| 32 | SYNCTREE (fine) | 672,000 | 280.9 | 2,392,178 | **31.40×** | **2.10×** | 22.86 | 17.90 | **30.30** | PASS |
| 32 | Global ReentrantLock | 672,000 | 8,821.9 | 76,174 | — | — | 881.98 | 1,756.80 | 3,636.00 | PASS |

### Interpreting the Numbers (Baseline Speedup vs. Self-Scaling)

- **Single-thread overhead (`0.33×` vs. global lock):** With zero contention, a single global lock acquires 1 lock per operation, whereas SYNCTREE traverses and acquires `structureLock.readLock()`, ancestor `readLock()`s, and `target.writeLock()` (`1.14M` vs. `3.44M` ops/sec).
- **Speedup vs. global-lock baseline (`13.08×`–`31.40×`):** Under multi-thread contention, the fair global lock collapses from `3.44M` ops/sec down to `76k` ops/sec at 32 threads due to strict FIFO serialization across unrelated branches. SYNCTREE avoids blocking disjoint branches, delivering **31.40× higher throughput** and **120× lower P99 latency** (`30.30 µs` vs. `3,636.00 µs`) at 32 threads.
- **Self-scaling vs. 1-thread SYNCTREE (`1.00×` → `2.43×` peak at 16T):** This zero-work microbenchmark still touches the shared `structureLock.readLock()` and `root.rwLock.readLock()` AQS `state` cache lines on every operation, which caps peak throughput around 2.8M ops/sec (a diagnostic probe comparing `fair=true` vs. `fair=false` showed both plateauing around `3.2–3.8M ops/sec` on bare shared read locks, confirming the cap is shared AQS cache-line bouncing rather than fairness queuing). Keeping `fair = true` preserves starvation freedom with minimal throughput trade-off. At 32 threads on 12 CPUs, OS thread oversubscription slightly reduces throughput to `2.39M` ops/sec and pulls `avg/iter` (`22.86 µs`) above `p95/iter` (`17.90 µs`).

---

## Test Verification Summary

Executed via `./mvnw clean verify` (Windows: `.\mvnw.cmd -B clean verify`) on Eclipse Temurin JDK `17.0.21.1`:

| Test Suite | Tests | Failures | Errors | Skipped | Time |
|------------|------:|---------:|-------:|--------:|-----:|
| `SyncTreeEngineTest` (unit, multi-level upgrade, malformed trees, mutations, deep chain, timeout/interrupt, invariant auditor) | 15 | 0 | 0 | 0 | 0.118 s |
| `SyncTreeConcurrencyStressTest` (200× parent-vs-child races, 16-thread disjoint parallel locks, 200× upgrade-vs-child races, 24-thread × 400-op storm + snapshot reader, structural mutation storm) | 5 | 0 | 0 | 0 | 0.416 s |
| `TreeControllerIntegrationTest` (full REST lifecycle, HTTP status codes, nested JSON, `X-Owner-Id` header, concurrent HTTP locks, Actuator health, OpenAPI JSON) | 4 | 0 | 0 | 0 | 7.887 s |
| **Total** | **24** | **0** | **0** | **0** | **8.421 s** |

---

## Quickstart

### Prerequisites
- **JDK 17 LTS+** (built and verified on Eclipse Temurin OpenJDK `17.0.21.1`; JDK 17 chosen because Adoptium JDK 21 metadata endpoint timed out during environment setup, and Java 17 bytecode runs cleanly on JDK 17, 20, and 21+).
- No Maven installation required — the **Maven Wrapper** (`./mvnw` / `mvnw.cmd`) is included.

### Run the REST API Server

Default port is `8080` (`server.port: ${PORT:8080}`). If port `8080` is occupied locally (for example, by Oracle `TNSLSNR`), override it via `PORT=8085` or `--server.port=8085`:

```bash
# Linux / macOS
./mvnw spring-boot:run
# or with alternate port:
PORT=8085 ./mvnw spring-boot:run

# Windows PowerShell (override port if 8080 is occupied)
$env:PORT = "8085"
.\mvnw.cmd spring-boot:run
# or:
.\mvnw.cmd spring-boot:run "-Dspring-boot.run.arguments=--server.port=8085"
```

Open Swagger UI at `http://localhost:8080/swagger-ui.html` (or `:8085` if overridden) and health at `/actuator/health`.

### Build & Run All Tests

```bash
# Linux / macOS
./mvnw clean verify

# Windows PowerShell
.\mvnw.cmd -B clean verify
```

### Run the Benchmark

```bash
java -cp target/classes com.synctree.benchmark.SyncTreeBenchmark
```

---

## Resume-Ready Bullet Points

- Engineered **SYNCTREE**, a deadlock-free concurrent hierarchical locking engine in pure Java 17 using strict top-down fair `ReentrantReadWriteLock` DAG ordering, bounded `tryLock` deadlines, and lock-free `LongAdder` metrics — peaking at **2.77M ops/sec at 16 threads** (**2.43×** self-scaling vs. 1T) and delivering **31.40× higher throughput** and **120× lower P99 latency** than a fair global-lock baseline at 32 threads.
- Implemented atomic multi-level lock `upgrade()` with sorted canonical descendant write-lock acquisition, full intermediate-node `lockedDescendants` cleanup, ownership validation with zero-mutation rollback, and a built-in `verifyInvariants()` auditor verified under 24-thread contention storms.
- Exposed a versioned Spring Boot 3.3 REST API (`/api/v1/trees`) with dual flat/nested tree validation, strict HTTP status semantics (`400`/`403`/`404`/`405`/`408`/`409`/`415`/`503`), `X-Owner-Id` logical ownership, OpenAPI/Swagger UI, Actuator health checks, GitHub Actions CI (JDK 17 & 21 matrix), and 24 passing unit, stress, and integration tests.

---

## Phase 2 Roadmap

- **Durable WAL / DB Persistence:** Swap `InMemoryTreeRepository` behind the `TreeRepository` abstraction for an append-only write-ahead log or database-backed store.
- **Lock TTL Leases:** Expiring leases with background reaper and renewal endpoints for fault-tolerant client recovery.
- **Distributed Coordination:** Multi-node consensus-backed replication (e.g., Raft / etcd) for horizontally scaled lock clusters.
- **Live Visualization UI:** Interactive tree dashboard streaming active locks and contention metrics over SSE/WebSockets.
- **JDK 21 Virtual-Thread Benchmark Profile:** Dedicated profile measuring structured concurrency and virtual-thread behavior on JDK 21+ LTS.

---

## License

Released under the [MIT License](LICENSE).
