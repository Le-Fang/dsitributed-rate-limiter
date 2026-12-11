# Distributed rate limiter

A Go library for limiting traffic per user, API key, or tenant across service
instances. Local token buckets keep request decisions fast; background workers
batch usage into a shared Redis token bucket.

`Allow` performs no network calls and never waits for Redis synchronization.
Batching allows bounded over-limit traffic, so this is suited to protective
throttling rather than strict billing quotas.

## Quick start

Requires Go 1.21+ source compatibility and Redis 7+. Use a supported Go toolchain
for production.

```sh
go get github.com/Le-Fang/dsitributed-rate-limiter
```

```go
import ratelimit "github.com/Le-Fang/dsitributed-rate-limiter"

l, err := ratelimit.NewLimiter(ratelimit.Config{
    GlobalRate:     1000, // Tokens per second, per key, across all instances.
    GlobalBurst:    100,
    LocalBurst:     8,    // Per-instance burst.
    MaxOutstanding: 8,    // Maximum unacknowledged normal tokens per key/instance.
    Redis: ratelimit.RedisConfig{Address: "127.0.0.1:6379"},
})
if err != nil {
    return err
}

allowed, reason, info := l.Allow("user:123")
// Use allowed to admit/reject, reason to distinguish quota from unavailability,
// and info for the local remaining estimate and retry delay, when known.
```

In a healthy circuit, each new key initially returns `sync_pending` while a worker
initializes it. Construction does not contact Redis. During service shutdown, stop
incoming requests and call `l.Close(ctx)` with a bounded context; check its error
for unflushed usage. See [complete examples](example_test.go) for lifecycle handling,
authenticated keys, TLS, Cluster, and Sentinel.

## How it works

1. A request consumes local tokens and records its usage.
2. Workers periodically send that usage to Redis using atomic, retry-safe Lua.
3. Normal admission pauses when tokens run out, outstanding usage reaches its cap,
   authorization becomes stale, or Redis reports the key over limit.

`AllowN(key, n)` consumes all `n` tokens or none. Keys must be nonempty and at most
1,024 bytes; costs must fit both `LocalBurst` and `MaxOutstanding`. Build keys from
authenticated identities and normalized route templates. Use unambiguous framing
when combining components; see [key construction](OPERATIONS.md#keys-capacity-and-tuning).

One configuration applies independently to every key. Instances sharing a Redis
key must use compatible global policy and the same namespace.

## Redis outages

| Policy | Behavior |
| --- | --- |
| `FailClosed` (default) | Reject when Redis is unavailable or authorization is stale. |
| `LocalOnly` | Continue eligible requests under explicitly configured local fallback limits. |

To enable fallback, add these fields to the configuration above:

```go
FailurePolicy: ratelimit.LocalOnly,
LocalRate:     100,
FallbackRate:  10,
FallbackBurst: 4,
```

Fallback limits apply **per key, per instance** and must not exceed normal local
limits. Fallback traffic is never replayed into Redis; earlier normal usage is
preserved for recovery. Known global rejection, terminal errors, and capacity
limits still reject requests. Fallback does not preserve a strict global quota.

## Configuration and accuracy

| Setting | Default | Purpose |
| --- | --- | --- |
| `GlobalRate`, `GlobalBurst` | Required | Shared token bucket per key. |
| `LocalRate` | `GlobalRate` | Local refill rate per instance. |
| `MaxOutstanding` | `min(GlobalBurst, 32)` | Caps unacknowledged normal usage. |
| `LocalBurst` | `min(GlobalBurst, MaxOutstanding)` | Local burst size. |
| `SyncThreshold` | `min(16, MaxOutstanding)` | Usage that triggers synchronization. |
| `SyncInterval` | 100ms | Periodic synchronization target. |
| `MaxSyncAge` | 1s | Maximum authorization age. |
| `Redis.Timeout` | 200ms | Deadline for each backend operation. |
| `MaxKeys` | 10,000 | Maximum retained keys per instance. |

Smaller `MaxOutstanding` tightens the over-limit allowance but can cause more
temporary denials. Smaller sync intervals or thresholds increase Redis traffic.
Key capacity is a memory limit, not a throughput guarantee.

For a fixed fleet of `N` instances and cap `C = MaxOutstanding`, the normal
token-bucket envelope has an additional allowance of `2*N*C` tokens, plus clock
quantization. This assumes intact Redis history, no forward clock jumps, and no
unaccounted process loss. Fallback traffic adds separate exposure. See the
[exact bounds and assumptions](OPERATIONS.md#failure-policies-and-guarantees).

Use Redis with `maxmemory-policy noeviction`. Each shared key supports at most
256 unexpired sessions with 24-hour retention; restarts and key churn consume
slots too. Review [deployment and repair](OPERATIONS.md#redis-operations-and-repair)
before production use. Never delete shared keys to repair accounting errors.

## HTTP and observability

Wrap a handler with `l.Middleware(keyFunc)(handler)`, where `keyFunc` extracts a
trusted key from the request. The middleware returns **429** for quota exhaustion,
**503** for unavailable accounting or pending synchronization, and **400** for
invalid keys. Rate-limit headers describe local capacity; `Retry-After` is set
only when a positive delay is known.

Register `l.MetricsHandler()` to expose the default Prometheus text metrics.
Metrics cover decisions, Redis errors, synchronization, fallback, and backlog,
with no application-key labels. Structured logs use a bounded background queue.
Custom metrics adapters own their exposition; custom callbacks must be fast and
nonblocking. See [metrics and logs](OPERATIONS.md#metrics-and-logs) and
[gRPC integration](OPERATIONS.md#grpc-integration-without-a-dependency).

## Testing and further reading

```sh
go test ./...
go test -race -timeout 3m ./...
go vet ./...
```

- [Operational reference](OPERATIONS.md): full admission, recovery, shutdown, and configuration rules.
- [Benchmarks](BENCHMARKS.md): measured workloads, capacity limits, and reproduction commands.
- [Redis tests](testdata/redis/README.md): real Redis, Cluster, and Sentinel fixtures. Integration tests skip without fixture settings; CI requires them.
- [Accounting model](testdata/model/README.md): deterministic scenarios, bounded exhaustive search, and fuzzing.
