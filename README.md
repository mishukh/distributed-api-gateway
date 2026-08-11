# Distributed API Gateway

A high-performance, fault-tolerant distributed API Gateway built in Go. Designed as an interview showcase, this project demonstrates advanced system design concepts including distributed rate limiting, quota management, circuit breaking, dynamic load balancing, and async observability.

## Architecture

```mermaid
graph TD
    Client((Client App)) -->|HTTP Requests| LB{NGINX Load Balancer}
    
    subgraph Gateway Cluster [Gateway Cluster (Stateless)]
        GW1(Gateway Node 1)
        GWN(Gateway Node N)
    end
    
    subgraph Data & Control Plane [Data & Control Plane (Stateful)]
        Redis[(Redis<br/>Auth, Quota, Breaker)]
        DB[(PostgreSQL<br/>Audit Logs)]
    end
    
    subgraph AI Backends [AI Backend Services]
        AI1[AI Service 1]
        AI2[AI Service 2]
    end

    LB ==>|Round Robin| GW1
    LB -.-> GWN
    
    GW1 <==>|Atomic Lua Scripts| Redis
    GW1 == Async Bulk Insert ==> DB
    
    GWN -.-> Redis
    GWN -.-> DB
    
    GW1 ==>|Circuit Breaker & Proxy| AI1
    GW1 ==> AI2
    
    GWN -.-> AI1
    GWN -.-> AI2

    classDef lb fill:#f2b632,stroke:#333,stroke-width:2px;
    classDef gw fill:#2563eb,stroke:#fff,stroke-width:2px,color:#fff;
    classDef db fill:#059669,stroke:#fff,stroke-width:2px,color:#fff;
    classDef backend fill:#10b981,stroke:#fff,stroke-width:2px,color:#fff;
    
    class LB lb;
    class GW1,GWN gw;
    class Redis,DB db;
    class AI1,AI2 backend;
```

The gateway acts as the central ingress for all client requests, routing them to a pool of backend AI services. 
- **Stateless Gateway Nodes**: The Go gateways themselves are entirely stateless, allowing infinite horizontal scaling.
- **Redis Control Plane**: Redis serves as the fast, atomic source of truth for Rate Limiting, Quotas, and Circuit Breaker states using custom Lua scripts.
- **Postgres Database**: Used for durable, asynchronous audit logging and tenant configuration storage.

## Core Features & Design Decisions

### 1. Distributed Rate Limiting (Token Bucket)
Uses a distributed Token Bucket algorithm backed by Redis Lua scripts. 
- **Why Lua?** Ensures atomicity across distributed gateway nodes. A single `EVAL` call checks capacity, deducts tokens, and updates timestamps without race conditions.
- **Support for Bursts**: Allows tenants to burst up to their bucket capacity, while strictly enforcing long-term refill rates.

### 2. Fair-Share Quota Management
Enforces global system capacity limits while ensuring fair resource distribution among tenants.
- **Budgeting**: Tenants are assigned a dollar budget. Each request costs a certain amount, deducted dynamically.
- **Fair-Share**: If the global system is near capacity, traffic is shaped based on tenant weights (e.g., Premium vs Free tiers). If the system is full, a tenant can only consume up to their proportional weight of the global capacity.

### 3. Circuit Breaker
Protects backend AI services from cascading failures.
- **States**: Closed -> Open -> Half-Open -> Closed.
- **Single-Trial Half-Open**: When the cooldown expires, the Circuit Breaker transitions to Half-Open. A Lua script ensures that *only one* concurrent request is allowed through as a trial. If it succeeds, the breaker closes; if it fails, it immediately re-opens, protecting the fragile backend from a thundering herd.

### 4. Asynchronous Audit Logging
Captures request metadata, latencies, and costs for billing and observability.
- **Fail-Open Policy**: The gateway prioritizes user traffic over audit logs. If Postgres goes down, logs are buffered in memory and eventually dropped (with a metric incremented), ensuring the Gateway never blocks traffic just because the DB is slow.
- **Bulk Inserts**: Uses `pq.CopyIn` for high-throughput batch inserts to Postgres.

## Concurrency Test Results

All concurrency-sensitive packages pass under Go's race detector (`go test -v -race`). This is the concrete proof that the Lua-script-backed atomicity claims hold:

```
=== RUN   TestTokenBucket_BurstAndRefill
--- PASS: TestTokenBucket_BurstAndRefill (0.04s)
=== RUN   TestTokenBucket_Concurrency          ← 50 goroutines, 1 key, assert exactly 5 allowed
--- PASS: TestTokenBucket_Concurrency (0.07s)
PASS
ok   github.com/api-gateway/internal/ratelimit        3.813s

=== RUN   TestCircuitBreaker_StateTransitions   ← Closed→Open→HalfOpen→Closed lifecycle
--- PASS: TestCircuitBreaker_StateTransitions (1.22s)
=== RUN   TestCircuitBreaker_HalfOpenFailure    ← HalfOpen trial fails → re-opens
--- PASS: TestCircuitBreaker_HalfOpenFailure (1.21s)
=== RUN   TestCircuitBreaker_Concurrency_SingleTrial ← 50 goroutines, assert exactly 1 trial allowed
--- PASS: TestCircuitBreaker_Concurrency_SingleTrial (1.26s)
PASS
ok   github.com/api-gateway/internal/circuitbreaker   7.281s

=== RUN   TestQuotaManager_Budget               ← budget consumed → 402
--- PASS: TestQuotaManager_Budget (0.02s)
=== RUN   TestQuotaManager_FairShare            ← global full → fair_share_exceeded
--- PASS: TestQuotaManager_FairShare (0.01s)
=== RUN   TestQuotaManager_Concurrency          ← 50 goroutines Allow/Release, assert counters reach 0
--- PASS: TestQuotaManager_Concurrency (0.05s)
PASS
ok   github.com/api-gateway/internal/quota             3.673s
```

**Reproduce:** `go test ./internal/ratelimit/... ./internal/circuitbreaker/... ./internal/quota/... -v -race -count=1`

## Benchmarks

Load testing performed using [`hey`](https://github.com/rakyll/hey) against a local Docker Compose cluster (1 NGINX, 1 Gateway, 3 AI backends, Redis, Postgres).

**Gateway config:** Rate limit 5 req/s (burst 10), Global quota 10 concurrent, Circuit Breaker threshold 3 failures / 10s cooldown.

### Scenario A — Baseline (Under Limits)
Sustained low-rate traffic well within all limits. Verifies the happy-path end-to-end.
```bash
hey -z 15s -c 1 -q 3 -m GET -H "Authorization: Bearer bench-key" http://localhost:80/infer
# 45 total requests
```
| Metric | Value |
| :--- | :--- |
| Throughput | 2.98 req/sec |
| p50 / p95 / p99 | 194ms / 302ms / 302ms |
| Success Rate | **100%** (45/45 → 200 OK) |

### Scenario B — Burst (Rate Limit Enforcement)
1,000 requests from 50 concurrent workers against a burst capacity of 10.
```bash
hey -n 1000 -c 50 -m GET -H "Authorization: Bearer bench-key" http://localhost:80/infer
# 1000 total requests
```
| Metric | Value |
| :--- | :--- |
| Throughput | 2,280 req/sec |
| p50 / p95 / p99 | 6ms / 24ms / 139ms |
| Success Rate | **1.1%** (11 → 200 OK, 989 → 429 Too Many Requests) |
| Rejection Latency | p50 ~6ms (Redis Lua rejects instantly, no backend round-trip) |

### Scenario C — Budget Exhaustion
100 requests at 3 req/s against a $0.50 budget at $0.01/request (50 requests before exhaustion).
```bash
hey -n 100 -c 1 -q 3 -m GET -H "Authorization: Bearer budget2-key" http://localhost:80/infer
# 100 total requests
```
| Metric | Value |
| :--- | :--- |
| p50 / p95 / p99 | 56ms / 282ms / 299ms |
| Success Rate | **50%** (50 → 200 OK, 50 → 402 Payment Required) |
| Budget Cutoff | Exact — requests 1–50 succeed, 51–100 rejected with 402 |

### Scenario D — Backend Failure Rerouting
`ai-service-1` killed with `docker-compose stop ai-service-1`, then 15s of sustained load.
```bash
docker-compose stop ai-service-1
hey -z 15s -c 3 -q 3 -m GET -H "Authorization: Bearer bench-key" http://localhost:80/infer
# 78 total requests
```
| Metric | Value |
| :--- | :--- |
| Throughput | 5.12 req/sec |
| p50 / p95 | 154ms / 6,168ms |
| Success Rate | **96.2%** (51 → 200, 24 → 429, **3 → 502**) |
| 502 Root Cause | 3 in-flight requests hit the dead backend *before* the circuit breaker tripped. After the breaker opened (~3 failures), all subsequent traffic rerouted cleanly to healthy nodes with zero further errors. The p95 spike (6s) reflects those 3 requests timing out against the dead node. |

### Scenario F — Peak Throughput
Maximum blast to find the system ceiling. 5,000 requests from 200 concurrent workers.
```bash
hey -n 5000 -c 200 -m GET -H "Authorization: Bearer bench-key" http://localhost:80/infer
# 5000 total requests
```
| Metric | Value |
| :--- | :--- |
| **Peak Throughput** | **3,213 req/sec** |
| p50 / p95 / p99 | 23ms / 84ms / 573ms |
| Success Rate | 0.34% (17 → 200 OK, 4,983 → 429) |
| Bottleneck | Rate limiter is the intended bottleneck — Redis Lua rejects surplus traffic in <1ms. Backend is never overwhelmed. |

## Failure-Mode Verification

Targeted failures injected into the infrastructure to validate the Gateway's resilience policies.

| Component Failed | Gateway Policy | Observed Behavior |
| :--- | :--- | :--- |
| **Redis** (`docker stop redis`) | **Fail-Closed** | Gateway returns **500 Internal Server Error** with `{"error":"rate_limit_error"}`. The rate-limit and quota middleware cannot reach Redis, so they block the request before it ever touches a backend. This is by design — the gateway refuses to serve unauthenticated/un-rate-limited traffic. (Note: a **502** only appears if NGINX itself cannot reach the Gateway process, which is a separate infrastructure failure.) |
| **Postgres** (`docker stop db`) | **Fail-Open** | Gateway continues serving **100% of traffic** (all 200 OK). Audit logs are buffered in the in-memory channel and silently dropped if the buffer fills. The `audit_writes_dropped_total` Prometheus metric increments. |
| **Backend Node** (`docker stop ai-service-1`) | **Reroute / Isolate** | 3 in-flight requests return 502 during the detection window (~1s). Circuit Breaker then trips to Open for that backend, health checker marks it unhealthy, and all subsequent traffic reroutes to healthy nodes with zero further errors. |

## How to Run

1. Spin up the infrastructure:
```bash
docker-compose up -d --build
```
2. Create a tenant using the Admin API (Port 9002):
```bash
curl -X POST "http://localhost:9002/admin/tenants?id=t-demo&api_key=demo-key&tier=premium&budget=1000&weight=50"
```
3. Send traffic (Port 80):
```bash
curl -H "Authorization: Bearer demo-key" http://localhost:80/infer
```

## Known Limitations & Future Scope
- **Redis Bottleneck**: While Lua scripts are fast, Redis is a single point of failure and bottleneck for high-throughput scenarios. Future scope includes a sharded Redis cluster or local memory caching (e.g., using `groupcache`) for token buckets with eventual consistency.
- **Dynamic Backend Registration**: Currently, backends are statically loaded on startup or hardcoded in `docker-compose`. Adding a Service Mesh (Consul/etcd) for dynamic discovery would improve elasticity.
