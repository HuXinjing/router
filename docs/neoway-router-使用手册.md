# Neoway vLLM Router 使用手册

适用版本：`vllm-router:0.1.15-neoway.6`

## 1. 文件和镜像

镜像归档：

```text
/data/ai-infra/images/vllm-router/neoway/vllm-router-0.1.15-neoway.6.tar.gz
```

校验与导入：

```bash
cd /data/ai-infra/images/vllm-router/neoway
sha256sum vllm-router-0.1.15-neoway.6.tar.gz
gzip -t vllm-router-0.1.15-neoway.6.tar.gz
gzip -dc vllm-router-0.1.15-neoway.6.tar.gz | docker load
docker run --rm vllm-router:0.1.15-neoway.6 vllm-router --version
```

归档 SHA-256 请以同目录交付的 `SHA256SUMS` 为准。

## 2. 解决的问题

该版本在官方 vLLM Router 基础上增加：

- 从 Kubernetes `EndpointSlice` 读取每个后端自己的 IP、端口和 Ready 状态；
- 支持 GPUStack `hostNetwork + 动态端口`，同一节点 IP 可注册多个 Worker；
- 通过 Worker 的 `/v1/models` 自动识别模型并建立模型到 Worker 集合的映射；
- JSON、`multipart/form-data` 和 `application/x-www-form-urlencoded` 请求的模型路由；
- 图片上传和后端响应流式转发；
- `affinity` 策略：有会话标识时使用 Rendezvous Hash，无会话标识时使用 Power of Two；
- H3 异步视频的 `video_id -> worker` 任务归属，支持内存或 Redis。

## 3. 推荐 Kubernetes 部署

仓库中的完整示例为：

```text
examples/k8s/gpustack-endpointslice-router.yaml
```

部署前需要完成以下准备：

1. 将镜像导入 Router 所在 Kubernetes 节点的容器运行时，或推送到集群可访问的镜像仓库。
2. 创建命名空间：

```bash
kubectl create namespace vllm-router-system
```

3. 多 Router 副本必须准备共享 Redis，并修改清单中的 Redis URL。
4. 确认 GPUStack 位于 `gpustack-system`，并且其 Service 已生成 EndpointSlice。

核心启动参数：

```bash
vllm-router \
  --host 0.0.0.0 \
  --port 8080 \
  --policy affinity \
  --service-discovery \
  --service-discovery-resource endpoint-slice \
  --service-discovery-namespace gpustack-system \
  --selector runtime.gpustack.ai/workload \
  --service-discovery-discover-models \
  --service-discovery-check-interval-secs 5 \
  --require-model-for-multi-model-routing \
  --enable-resource-affinity \
  --resource-affinity-redis-url redis://redis.vllm-router-system.svc.cluster.local:6379
```

应用和检查：

```bash
kubectl apply -f gpustack-endpointslice-router.yaml
kubectl -n vllm-router-system rollout status deployment/multimodal-vllm-router
kubectl -n vllm-router-system logs -f deployment/multimodal-vllm-router
kubectl -n vllm-router-system port-forward service/multimodal-vllm-router 8080:80
curl -f http://127.0.0.1:8080/liveness
curl -f http://127.0.0.1:8080/readiness
curl http://127.0.0.1:8080/v1/models
```

## 4. EndpointSlice 自动发现

推荐使用存在性选择器：

```text
--selector runtime.gpustack.ai/workload
```

它表示发现所有带该标签的 GPUStack EndpointSlice，不依赖实例名中的随机后缀。Router 使用 Kubernetes Watch 持续对账：

- 只加入 Ready 且非 terminating 的端点；
- 从 EndpointSlice 读取真实端口；
- Pod 重建、端口变化或副本缩放后自动增删 Worker；
- 对每个新 Worker 请求 `/v1/models`，要求返回一个明确模型 ID。

如果一个 EndpointSlice 暴露多个 TCP 端口，需要用端口名消歧：

```text
--service-discovery-port-name http
```

所需最小 RBAC：

```yaml
apiGroups: ["discovery.k8s.io"]
resources: ["endpointslices"]
verbs: ["get", "list", "watch"]
```

## 5. LLM 请求

```bash
curl http://127.0.0.1:8080/v1/chat/completions \
  -H 'Content-Type: application/json' \
  -H 'X-Session-ID: session-001' \
  -d '{
    "model": "Qwen--Qwen3.8-27B-FP8",
    "messages": [{"role": "user", "content": "你好"}]
  }'
```

路由规则：

- 带 `X-Session-ID`：同一会话稳定命中同一健康 Worker；
- 不带会话标识：从健康 Worker 中采用 Power of Two 负载选择；
- Worker 不健康或被 EndpointSlice 移除后，会话会重新映射。

## 6. 图片生成与编辑

图片生成使用 JSON：

```bash
curl http://127.0.0.1:8080/v1/images/generations \
  -H 'Content-Type: application/json' \
  -d '{"model":"FLUX.2-dev","prompt":"一辆行驶在海边公路上的汽车"}'
```

图片编辑使用 `multipart/form-data`。multipart 是一个 HTTP 请求中同时携带文本字段和二进制文件的标准格式，`curl -F` 会自动生成：

```bash
curl http://127.0.0.1:8080/v1/images/edits \
  -F 'model=FLUX.2-dev' \
  -F 'prompt=把天空改成晚霞' \
  -F 'image=@input.png'
```

为保持大文件流式转发，应将 `model` 放在文件字段之前。Router 只检查请求开头最多 1 MiB 来确定模型，不会把整张图片读入内存。无法控制表单字段顺序时，可以显式传递可信模型头：

```text
X-VLLM-Model: FLUX.2-dev
```

## 7. H3 视频任务

Router 同时支持带文件的 `multipart/form-data` 和无文件表单的
`application/x-www-form-urlencoded`。后者是 ComfyUI vLLM-Omni 在纯文本视频请求中可能使用的编码；Router 会先完整解析其 `model` 字段，再选择 Worker。

同步任务在请求开始时选择 Worker，并在同一连接上完成：

```bash
curl http://127.0.0.1:8080/v1/videos/sync \
  -F 'model=minimax-h3' \
  -F 'prompt=海浪拍打礁石'
```

异步任务：

```bash
curl http://127.0.0.1:8080/v1/videos \
  -F 'model=minimax-h3' \
  -F 'prompt=海浪拍打礁石'

curl http://127.0.0.1:8080/v1/videos/video_xxx
curl -o output.mp4 http://127.0.0.1:8080/v1/videos/video_xxx/content
curl -X DELETE http://127.0.0.1:8080/v1/videos/video_xxx
```

Router 会在创建成功后记录 `video_id -> worker`，查询、下载和删除都会回到创建任务的 Worker。

任务映射同时按租户隔离，优先使用 `X-Tenant-ID`，否则使用 `Authorization` 的哈希作用域。调用方在创建和查询时必须保持相同租户标识或凭据。

## 8. 分模型并发隔离

多模态任务的资源成本不同，应为每个模型单独设置并发额度：

```text
--model-concurrency-limit Qwen--Qwen3.8-27B-FP8=32
--model-concurrency-limit Qodo-Embed-1-1.5B=32
--model-concurrency-limit FLUX.2-dev=1
--model-concurrency-limit minimax-h3=1
--model-concurrency-queue-timeout-secs 60
```

额度按模型隔离，因此视频或图片任务不会占用对话模型的额度。限制值是每个 Router 副本的本地上限；部署多个 Router 副本时，应结合副本数和后端容量设置。全局并发限制仍用于保护 Router 进程本身。

Worker 管理接口默认不在数据面注册。只有在受信网络中确实需要通过 HTTP 动态管理 Worker 时，才使用 `--enable-admin-api`；面向公网的入口不应开启该选项。

`--require-model-for-multi-model-routing` 用于多模型部署。当已注册 Worker 包含两个或更多不同模型时，缺少 `model` 的新推理请求会返回 HTTP 400，避免某个模型不健康或熔断时请求被送到其他多模态 Worker。单模型或同模型多副本仍允许省略 `model`；视频任务查询、下载和删除依据资源归属路由，不要求重复传入 `model`。

## 9. 内存与 Redis 模式

单 Router 可只启用内存存储：

```text
--enable-resource-affinity
```

内存模式在 Router 重启后丢失映射，不适合生产异步视频任务。

多副本或需要重启恢复时使用 Redis：

```text
--enable-resource-affinity
--resource-affinity-redis-url redis://redis-host:6379
--resource-affinity-ttl-secs 86400
```

TTL 应大于视频任务最长运行时间和用户允许的下载保留时间。

## 10. 常见故障

### `/readiness` 不通过或没有 Worker

检查：

```bash
kubectl auth can-i list endpointslices.discovery.k8s.io \
  --as system:serviceaccount:vllm-router-system:vllm-router \
  -n gpustack-system
kubectl -n gpustack-system get endpointslices -o wide
kubectl -n vllm-router-system logs deployment/multimodal-vllm-router
```

确认 EndpointSlice 有地址、端口、Ready 状态，并且 Router 能访问 Worker 的 `/health` 和 `/v1/models`。

### 图片编辑提示无法确定模型

把 `model` 表单字段放在 `image=@...` 之前，或增加 `X-VLLM-Model` 请求头。

### 视频查询返回 404 ownership record

通常表示：

- 创建任务和查询任务使用了不同的租户或 Authorization；
- 内存模式下 Router 已重启；
- 多 Router 副本没有配置共享 Redis；
- 映射已经超过 TTL；
- 删除任务后再次查询。

### Worker 重建后，旧视频任务怎么办

Redis 只能保存任务原来的 Worker 地址，不能迁移后端正在执行的任务。如果原 H3 Worker 被销毁，任务能否恢复取决于 H3 后端是否使用共享任务存储；Router 不会把运行中的视频任务复制到新 Worker。

## 10. 运维边界

- 当前实现使用 EndpointSlice Watch，并在 Watch 重连时执行完整初始化对账；
- 自动模型发现要求每个 Worker 的 `/v1/models` 返回一个明确模型；
- 大型 multipart 请求应把 `model` 放在前 1 MiB，或使用 `X-VLLM-Model`；
- 生产环境的多个 Router 副本必须使用 Redis 保存视频任务归属；
- 建议先在独立端口灰度，验证 Qwen、FLUX 和 H3 后再替换现有 Nginx 策略入口。
