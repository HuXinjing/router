# Neoway vLLM Router 0.1.15-neoway.2 修复验证报告

验证日期：2026-09-04  
灰度入口：`http://192.168.30.100:30820`  
生产入口：`30810`，未修改

## 修复结果

| 项目 | 结果 | 证据 |
|---|---|---|
| Kubernetes 存在性 selector | 通过 | 直接使用 `runtime.gpustack.ai/workload`，发现 5 个健康 Worker，无 selector/EndpointSlice 跳过错误 |
| `/v1/models` 聚合 | 通过 | 返回 4 个唯一模型：Qwen、Qodo Embed、FLUX.2-dev、MiniMax H3；Qwen 两副本去重 |
| 滚动更新可用性 | 通过 | Router `2/2`，`maxUnavailable=0`；更新期间连续 120 次每秒探测均为 HTTP 200 |
| Qwen 冒烟请求 | 通过 | HTTP 200，约 0.32 秒 |
| Embedding 冒烟请求 | 通过 | HTTP 200，返回 1536 维向量 |
| 生产环境 | 未改动 | `vllm-router-system/qwen38-router` 仍为 `1/1`，原镜像 digest 不变 |

## 灰度部署状态

```text
Namespace:       vllm-router-neoway
Deployment:      multimodal-vllm-router
Image:           docker.io/library/vllm-router:0.1.15-neoway.2
Replicas:        2/2 Ready
Strategy:        RollingUpdate, maxUnavailable=0, maxSurge=1
minReadySeconds: 10
NodePort:        30820
Selector:        runtime.gpustack.ai/workload
Affinity store:  Redis
```

## 模型列表实测

```json
{
  "object": "list",
  "count": 4,
  "ids": [
    "FLUX.2-dev",
    "Qodo-Embed-1-1.5B",
    "Qwen--Qwen3.8-27B-FP8",
    "minimax-h3"
  ]
}
```

5 个 Worker 对应 4 个唯一模型，因为 Qwen 有两个副本。

## 边界

`maxUnavailable=0` 解决计划内 Deployment 滚动更新期间的单副本窗口，不代表可以抵御单节点整体故障。当前两个 Router Pod 均在 `neoway-02`；如需节点级容灾，需增加可调度节点并配置 Pod anti-affinity 或 topology spread constraints。
