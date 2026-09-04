# Generic Kubernetes and stateful-workflow routing for vLLM Router

Status: architecture proposal / upstream RFC candidate
Validated against: `vllm-project/router` main at `1d10e71` and the read-only state of `192.168.30.100` on 2026-09-03

## Executive decision

Do not add a `GPUStackDiscoveryProvider` and do not parse GPUStack workload-name suffixes in vLLM Router. GPUStack already creates standard Kubernetes Services and EndpointSlices for every model instance. Extend the router with a generic EndpointSlice discovery mode, then learn served model IDs from the OpenAI-compatible `/v1/models` endpoint.

This makes the same feature useful for GPUStack, KServe, hand-written Services, `hostNetwork` workloads, dual-stack clusters, and Services whose target ports differ between replicas. Kubernetes recommends EndpointSlice rather than the deprecated Endpoints API, and EndpointSlice carries endpoint readiness, termination state, address, topology, and port.

Keep multimodal request forwarding and asynchronous job ownership separate from discovery. They are independently reviewable capabilities and should be proposed upstream as separate RFCs and PRs.

## Verified current state

| Workload | Ready endpoint | Runtime | Served model |
|---|---|---|---|
| Qwen replica A | `192.168.30.100:40039` | `vllm-openai:v0.26.0` | `Qwen--Qwen3.8-27B-FP8` |
| Qwen replica B | `192.168.30.100:40045` | `vllm-openai:v0.26.0` | `Qwen--Qwen3.8-27B-FP8` |
| FLUX.2-dev | `192.168.30.100:40063` | `vllm-omni:v0.28.0` | `FLUX.2-dev` |
| MiniMax-H3 | `192.168.30.100:40001` | `vllm-omni:minimax-h3` | `minimax-h3` |
| Qodo Embed | `192.168.30.100:40002` | GPUStack-managed | `Qodo-Embed-1-1.5B` |

All inference Pods use `hostNetwork: true`. Each has an anonymous, dynamically allocated `containerPort` and matching `hostPort`. More importantly, each has a ClusterIP Service and a controller-managed EndpointSlice. For Qwen replica B, the observed EndpointSlice contained:

```yaml
metadata:
  labels:
    kubernetes.io/service-name: gpustack-3eb47c90b9960ef4
    runtime.gpustack.ai/workload: Qwen--Qwen3.8-27B-FP8-shktz
ports:
  - name: tcp-40045
    port: 40045
endpoints:
  - addresses: [192.168.30.100]
    conditions:
      ready: true
      serving: true
      terminating: false
```

The existing `qwen38-router` Deployment has two router containers and static worker URLs: one `consistent_hash` listener on 8080 and one `power_of_two` listener on 8081. Host Nginx on 30810 selects between them based on `X-Session-ID`. FLUX and H3 are separately exposed on 30800 through a five-second GPUStack-API-to-Nginx synchronization script.

Two additional production gaps were observed:

- The router ServiceAccount currently cannot `list` or `watch` Pods in `gpustack-system`; no discovery mode can work until least-privilege RBAC is added.
- The current router fallback reads the complete body with `usize::MAX`, requires JSON, reconstructs the request, and does not preserve arbitrary multipart bytes. It is not a safe large-file transparent proxy.

## Target architecture

![Target architecture](./kubernetes-multimodal-routing.svg)

The edge gateway remains responsible for TLS, authentication, quotas, maximum upload size, and external exposure. The router owns model-aware worker selection, request lifecycle accounting, and workflow affinity. Redis is required only for stateful asynchronous workflows when more than one router replica is used.

## Upstreamable capability 1: EndpointSlice discovery

### Public configuration

Preserve the current Pod-IP behavior as the compatibility default and add an explicit resource mode:

```bash
vllm-router \
  --service-discovery \
  --service-discovery-resource endpoint-slice \
  --service-discovery-namespace gpustack-system \
  --selector 'runtime.gpustack.ai/workload' \
  --service-discovery-port-name auto \
  --service-discovery-discover-models
```

Names are illustrative and should be finalized with maintainers. Semantics should be:

- `resource=pod`: existing behavior; fixed `--service-discovery-port` remains supported.
- `resource=endpoint-slice`: watch `discovery.k8s.io/v1 EndpointSlice` and build candidates from each ready, serving, non-terminating address and selected TCP port.
- `port-name=<name>`: select an exact EndpointSlice port by name.
- `port-name=auto`: accept exactly one usable TCP port; reject zero or ambiguous ports with a metric and actionable log.
- `model-source=openai-models`: query `GET /v1/models` after health succeeds and register the endpoint for every returned model ID.
- Optional `model-source=label:<key>` and `annotation:<key>` allow operators to avoid introspection without encoding any tenant-specific label in core code.

The selector should use Kubernetes `LabelSelector` syntax verbatim, including existence and set-based expressions, instead of the current exact-equality-only `HashMap`. Server-side selector filtering reduces watch traffic.

### Internal contract

Introduce a generic discovery-to-routing boundary:

```rust
struct DiscoveredEndpoint {
    source_id: String,          // namespace / slice UID / address / port
    url: Url,
    readiness: Readiness,
    models: Vec<String>,
    metadata: BTreeMap<String, String>,
}

trait DiscoveryProvider {
    fn watch(&self) -> Stream<Item = DiscoverySnapshot>;
}
```

Apply complete snapshots through a reconciler: `desired - actual` adds endpoints and `actual - desired` drains/removes them. Do not rely only on `applied_objects()` plus `deletion_timestamp`; hard delete events can otherwise be lost and stale workers remain registered. Key reconciliation by Kubernetes UID plus address and port, not Pod name or IP alone.

Endpoint readiness rules follow Kubernetes:

```text
eligible_for_new_requests = ready && serving && !terminating
```

On transition to terminating, stop assigning new work immediately, retain the worker object while in-flight requests or workflow-affinity records still reference it, and remove it after drain completion/deadline.

### Model discovery

The current worker registry already indexes workers by model, but newly discovered workers are registered as `unknown`; the source has a TODO for worker metadata discovery. Complete that abstraction rather than teaching the Kubernetes watcher GPUStack naming rules:

1. Resolve URL from EndpointSlice.
2. Check `/health` with configured worker authentication.
3. Query `/v1/models` with bounded timeout and response size.
4. Register one endpoint against all returned model IDs.
5. Periodically refresh model metadata and remove stale model associations atomically.

Fail closed in multi-model mode if model identity cannot be established. A single-model compatibility mode may retain `unknown`, but must not silently mix unrelated workers.

## Upstreamable capability 2: streaming, model-aware generic proxy

Refactor the fallback into a byte-preserving reverse-proxy path:

- Preserve method, path **and query string**, request content type, content encoding, and end-to-end headers.
- Strip hop-by-hop headers.
- Stream request and response bodies with backpressure.
- Apply payload limits while streaming; never use an unbounded `to_bytes`.
- Count in-flight load from worker selection until upstream response body completion, disconnect, or error for every policy and content type.
- Record outcome and circuit-breaker state on the transparent path as typed routes already do.

Model resolution order should be generic and explicit:

1. Trusted `X-VLLM-Model` header (edge overwrites any untrusted client value).
2. JSON top-level `model`, under a bounded JSON-body limit.
3. Multipart form field `model`.
4. Route default when exactly one model is configured.
5. Otherwise return 400 before contacting a worker.

There is a fundamental multipart constraint: the model field may occur after a very large file, but a worker must be selected before bytes can be forwarded. A correct implementation must either require the routing header, require `model` before file parts, or spool to bounded encrypted temporary storage and replay. It cannot promise arbitrary-order multipart routing, zero buffering, and immediate upstream streaming simultaneously. The recommended production contract is `X-VLLM-Model` at the trusted edge, with bounded disk spooling as the compatibility fallback.

## Upstreamable capability 3: policy composition

Replace the two-router-plus-Nginx split with a general affinity policy that has a load-aware fallback:

```yaml
policies:
  Qwen--Qwen3.8-27B-FP8:
    type: affinity
    keys: [header:X-Session-ID]
    when_key_present: rendezvous_hash
    when_key_absent: power_of_two
  FLUX.2-dev:
    type: power_of_two
  minimax-h3:
    type: power_of_two
```

Rendezvous hashing is preferable to a basic modulo-style consistent hash for a changing worker set because it minimizes remapping on add/remove. The important upstream abstraction is policy composition and per-model policy configuration, not special treatment for a Qwen name or one header.

Power-of-two must use a trustworthy load signal. The current upstream issue tracker notes that one path queries a non-existent `/get_load` while vLLM exposes `/load`; local in-flight accounting should always be present, with backend load treated as an optional fresh signal rather than the only source.

## Upstream RFC: asynchronous resource affinity

H3 asynchronous video is an instance-owned workflow:

```text
POST /v1/videos -> response.id -> same worker for GET/content/DELETE
```

Implement this as configurable resource affinity, not a hard-coded H3 router:

```yaml
workflow_affinity:
  - name: openai-video
    create:
      method: POST
      path: /v1/videos
      response_id_json_pointer: /id
    followups:
      - { method: GET,    path: /v1/videos/{id} }
      - { method: GET,    path: /v1/videos/{id}/content }
      - { method: DELETE, path: /v1/videos/{id} }
    ttl: 24h
    store: redis
```

Store `(tenant_scope_hash, resource_id) -> immutable worker identity + endpoint URL + expiry`. Never store bearer tokens. A follow-up must not be sent to a different healthy worker when the owner is unavailable; return a clear 503/410-style ownership error. Keep removed workers as draining affinity targets until their mappings expire. Delete the mapping only after a successful terminal deletion, or let TTL clean it up.

Reliability rules:

- Creation retries require an idempotency key pinned to the originally selected worker. Never retry a non-idempotent create on another worker after an ambiguous timeout.
- Redis operations use short timeouts, readiness reporting, and explicit fail-closed behavior for follow-ups; random fallback can return the wrong task.
- Multi-router deployments use Redis. Memory is development-only.
- Router restart preserves ownership; worker-process loss does not. Durable task recovery still requires vLLM-Omni/model storage to make jobs portable or recoverable.
- Cardinality-safe metrics label route templates and model, never raw `video_id`, session ID, prompt, or tenant.

This abstraction also serves OpenAI-style Batch/Responses resources and other asynchronous inference systems, which is why it is suitable for an upstream RFC. It should be discussed separately from the smaller EndpointSlice PR.

## Deployment on the observed cluster

Use one router Deployment with two replicas, a ClusterIP Service, and a PodDisruptionBudget. The current cluster is a single physical GPU node, so two router replicas improve process availability but not node availability. Redis should be external or separately failure-protected if workflow ownership must survive node loss.

Heterogeneous workloads also need independent concurrency budgets. Keep a high
process-wide ceiling as a final overload guard, then configure per-model limits
for chat, embedding, image, and video backends. Per-model limits are local to a
router replica; deployments that require a strict cluster-wide GPU admission
limit should use a shared admission controller or backend scheduler.

Worker-management HTTP endpoints are control-plane operations. They should be
disabled by default on the inference listener and enabled only on a trusted
listener when dynamic management is explicitly required.

Minimum RBAC in `gpustack-system`:

```yaml
apiVersion: rbac.authorization.k8s.io/v1
kind: Role
metadata:
  name: vllm-router-discovery
  namespace: gpustack-system
rules:
  - apiGroups: ["discovery.k8s.io"]
    resources: ["endpointslices"]
    verbs: ["get", "list", "watch"]
---
apiVersion: rbac.authorization.k8s.io/v1
kind: RoleBinding
metadata:
  name: vllm-router-discovery
  namespace: gpustack-system
subjects:
  - kind: ServiceAccount
    name: vllm-router
    namespace: vllm-router-system
roleRef:
  apiGroup: rbac.authorization.k8s.io
  kind: Role
  name: vllm-router-discovery
```

Retain an edge gateway on 30810 (or move to Gateway API) for TLS/auth/rate limits. Remove the dynamic GPUStack Nginx synchronization and the second Qwen router only after equivalent discovery, multipart, load-accounting, and job-affinity behavior passes shadow traffic and failure tests.

## Contribution plan

Submit small, cohesive changes in this order:

1. **Fix and tests:** reconcile deletion/restart behavior in existing discovery; no new CLI.
2. **EndpointSlice discovery:** generic resource mode, port disambiguation, least-privilege example RBAC, IPv4/IPv6 tests.
3. **Worker model introspection:** `/v1/models` metadata discovery and atomic multi-model indexing.
4. **Raw streaming proxy:** byte preservation, query strings, bounded bodies, multipart passthrough, cancellation and load accounting.
5. **Policy composition:** affinity with explicit load-aware fallback and per-model config.
6. **RFC first:** generic asynchronous resource affinity and shared-store interface; implement only after maintainer agreement.

Do not combine these into one GPUStack/H3/FLUX mega-PR. Each commit and PR should be independently testable and useful to users who have never heard of GPUStack.

## Required validation

- Unit/property tests for EndpointSlice join, multiple slices per Service, duplicate addresses, nil conditions, named/unnamed/ambiguous ports, IPv6 URL formatting, and add/update/delete reconciliation.
- Integration tests using a real Kubernetes API fixture or `kube` mock stream, including watch restart and missed-event snapshot reconciliation.
- Two endpoints on the same IP with different ports (the observed GPUStack topology).
- Model introspection auth, timeout, malformed/oversized response, multiple models, and model-set changes.
- Multipart binary integrity with model before and after file; bounded memory/disk behavior; client disconnect cleanup.
- In-flight counters for success, 4xx, 5xx, stream end, upstream reset, retry, and cancellation.
- Affinity tests across two router replicas, Redis outage, duplicate IDs across tenants, create timeout, worker drain, router restart, TTL, GET/content/DELETE.
- Shadow comparison against current 30800/30810 paths before cutover; preserve a fast rollback to the existing static routes.

## References

- [vLLM Router README and current Kubernetes discovery flags](https://github.com/vllm-project/router#kubernetes-service-discovery)
- [vLLM Router issue #179: transparent proxy load accounting](https://github.com/vllm-project/router/issues/179)
- [vLLM Router multimodal EPD/EPDG RFC #34](https://github.com/vllm-project/router/issues/34)
- [Kubernetes EndpointSlice concepts and conditions](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/)
- [Kubernetes Service documentation recommending EndpointSlice clients](https://kubernetes.io/docs/concepts/services-networking/service/)
- [vLLM-Omni MiniMax-H3 recipe and video API mode](https://github.com/vllm-project/vllm-omni/blob/main/recipes/MiniMaxAI/MiniMax-H3.md)
