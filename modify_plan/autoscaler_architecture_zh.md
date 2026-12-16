# free5GC 分布式监控与集中决策架构

2026-12-14　·　实施设计　·　基于 `Free5gc-TYcustom` 的 `2e5cfae5`　·　尚未部署

**首版只开发两个 Go 软件单元。** 一个是编进各 NF 的公共库，负责采集、执行和本地 GC 调节。另一个是独立部署的控制器，负责查询指标、按实例计算参数、管理整机预算和申请副本变化。Prometheus 和 Kubernetes 提供采集存储、实例发现及副本管理。每条 SBI 请求仍由 NF 直接处理。

![分布式监控和集中决策的软件架构，箭头从请求发起方指向接收方](autoscaler_architecture.svg)

[部署位置](#deploy) · [NF 内部](#nf) · [控制器内部](#controller) · [通信接口](#wire) · [一次完整调整](#example) · [故障与验收](#validation) · [代码落点](#code)

<a id="deploy"></a>
## 1. 在 Kubernetes 上部署什么

沿用专用机器、每个 NF Pod 内一个 Go 进程的设定。下表中以 `free5gc-control` 为建议的管理命名空间，名称和端口都是部署示例。现有脚本中的 NF 命名空间为 `free5gc`。

| 位置 | 部署单元 | 运行的工作 |
|---|---|---|
| `free5gc` 中现有 AMF、UDM、UDR 等 Pod | 每个进程内一份公共 Go 库，无需 sidecar | 采集本地指标，暴露只读指标接口，执行指向本进程的参数变更 |
| `free5gc-control` 中新增 `nf-autoscaler` | 独立 Deployment，初期 1 个活跃副本 | 维护全部受管实例及控制状态，运行策略，校验预算，下发与验证 |
| 监控命名空间 | 复用或部署 Prometheus，按 Pod 发现并抓取 | 保留指标历史，提供查询 API。已有 Prometheus Operator 时可通过 PodMonitor 配置，否则使用原生 Kubernetes 服务发现 |
| 每个专用节点 | 复用 node exporter 和 kubelet/cAdvisor 等已有采集 | 提供节点余量、容器 CPU、内存和节流。若缺关键数据，再补只读节点采集器 |
| 压测端或 AMF | PacketRusher 的在线统计导出，或 AMF 过程指标 | 独立判断注册和 PDU 会话建立是否达标。两种时间边界分别统计 |
| 现有 Kubernetes 控制面 | kube-apiserver 及工作负载控制器 | 提供 Pod、EndpointSlice、工作负载状态，受理期望副本数变更 |

**控制器运行在集群里的普通 Pod。** 单机实验中可和 NF 同机，给控制器和 Prometheus 设置 CPU、内存 requests，单独计量监控成本。多机时可调度到管理节点。它无需改动 kube-apiserver 或 kube-controller-manager，也无需注册为 5GC NF。控制器主动访问其他组件，首版不需要为它提供面向业务的 Service。

每个 NF 只需要一套采集与执行代码。新增的“实例级控制器”是中央程序中以实例为键的一份状态和策略函数。例如两个 UDR 进程可以分别采用 P=8、P=16。两个数值可以由同一个程序独立算出，无需建立 AMF、UDM、UDR 的联合性能模型。

### 四种资源由谁负责

| 控制量 | 中央决策的粒度 | 谁执行 | 怎样确认 |
|---|---|---|---|
| HTTP/2 连接池 | 源 Pod × 目标端点 × 协议和端口 | **调用方** NF 切换该目标的 Transport 槽 | 槽数读回、实际 socket 数、新槽请求份额、在途流与重连 |
| GOMAXPROCS | 单个 Go 进程 | 目标进程调用 `runtime.GOMAXPROCS(p)` | 读回 P，核对调度等待、CPU、积压和过程时延 |
| GC | 每个节点先给各进程分预算，再确定堆阈值 | 进程内 gctuner 按自身堆变化调 GOGC | 确认阈值、实际 GOGC、堆目标、GC 开销和节点余量 |
| 实例数 | 一个可独立分流的工作负载，例如隔离的 UDR 读池 | 中央写 `/scale`，Kubernetes 协调 Pod 增减 | 实际就绪数量、正确路由、各实例请求份额及旧上下文安全 |

<a id="nf"></a>
## 2. NF 内部只保留采集、执行和本地 GC 调节

### 2.1 Monitor 收集什么

**请求路径只记录数据。** 以计数器、固定桶直方图和少量抽样时间戳为主。进程后台复用 `runtime/metrics.Read`，读取最新运行状态。抓取请求只读取已聚合的数据。采集失败或管理端失联时，业务处理不等待外部响应。

| 采集位置 | 建议采集内容 | 供哪个模块使用 |
|---|---|---|
| SBI 客户端 | 每个目标的请求率、错误、重试、写请求头等待 M2−M、连接槽、真实连接及拨号 | HTTP 策略，定位到具体源和目标 |
| SBI 服务端 | 抽样读帧交接、handler 启动延迟、在途请求 | 区分接收端处理、连接串行和进程调度。拿不到可靠源身份时只按目标实例归组 |
| 每个 Go 进程 | P、runnable 等待直方图、堆存活量、堆目标、分配速率、GC 次数、assist 与暂停 | P 策略、内存预算和 GC 效果验证 |
| AMF 与压测器 | REG/PDU 分开的初次发送量、成功、拒绝、超时、在途、延迟分布。AMF 另测 NGAP worker 排队 | 防止局部指标改善而业务变差，防止超时漏计 |
| 节点和容器 | 可用内存、CPU 用量、quota、throttling、压力及非受管负载 | 检查是否真的还有资源，避免同一份余量被多次分配 |

压测端推荐保留 **REG 的 t4−t2 和 PDU 成功的 p3−p2**。两者都从 gNB 向 AMF 发送对应初始请求开始，分别到 UE 发送 Registration Complete 和 UE 收到会话建立 Accept。需在发送时建立分母，按截止时间结算失败和超时。当前完成日志不能直接作为实时成功率来源。线上只有 AMF 观测时标明起止事件，使用单独校准的目标。REG、PDU 的延迟与成功率独立判断。

**接入现有 metrics。** AMF、UDM、UDR 代码中已有 metrics server，缺省关闭，缺省端口 9091、协议 HTTPS。先在 Helm 实际生成的 NF 配置中启用，配置可达绑定地址和证书。仓库中 UDM 所引用的 [util 服务入口](https://github.com/free5gc/util/blob/b2a2938f37b4/metrics/Server.go#L30-L33) 为 `/metrics` 绑定了[独立的 Registry](https://github.com/free5gc/util/blob/b2a2938f37b4/metrics/metrics.go#L13-L29)。需在 `metrics.NewServer` 前通过 `customMetrics` 加入采集器。保留 AMF 原有业务采集器，UDM、UDR 可填入当前空表。仅在默认全局 Registry 注册可能看不到指标。

原来的 `/debug/schedstat` 只提供累计数量和近似总时间，不能恢复 p95/p99。将原生调度直方图转换成 Prometheus 累计桶时要正确处理区间与累计语义。原有 HTTP 详细时间戳受日志开关影响，新增独立的轻量采集开关。全量日志、pprof 和 execution trace 留给短时诊断。

### 2.2 Executor 接到命令后做什么

1. 启动时读入 Downward API 注入的 Pod UID，生成本次进程独有的 `bootId`，保存初始配置和可支持的参数范围。
2. 在独立的管理端口校验控制器身份、目标 UID、bootId、预期旧版本、动作编号和新值范围。对同一个进程串行执行，拒绝过期命令。
3. **HTTP** 将固定数组改成按目标持有的动态池。增加槽时复用已有 Transport。减少槽时先停止派发新请求，等响应体读完、关闭或失败后再关闭该目标的空闲连接。槽数不等于物理连接硬上限。
4. **P** 直接在进程中调用运行时接口。记录接管前是显式值还是运行时默认值。Go 1.25 手动设值会关闭默认自动更新，退出托管时分别恢复旧值或调用 [SetDefaultGOMAXPROCS](https://pkg.go.dev/runtime@go1.25.5#SetDefaultGOMAXPROCS)。
5. **GC** 接收本实例的预算和有效堆阈值，交给 gctuner。报告当前生效值和错误。普通 NF 不需要获得修改 Kubernetes 副本的权限。

### 2.3 为什么 GC 是局部决策的例外

**如果要求四种资源都由中央做最终决策**，由控制器按窗口算出目标 GOGC，NF 执行 `debug.SetGCPercent` 并读回，不启用 gctuner。这种模式适合做严格集中式对照，难以紧跟每轮 GC。下文推荐的版本将预算集中管理，保留 gctuner 这一个本地调节环节。两种模式互斥。

控制器定期做每台机器的预算分配，先扣除系统、MongoDB、UPF、监控和突发预留。每个实例的预算 B 均需在总池内，即使 Kubernetes 没有为它设置内存 limit。

以 B 的 70% 作为候选堆阈值，同时给非 Go 内存和 Go 非堆开销留足空间。举例，B=2,000 MiB 且其他预留足够时，向该进程下发 1,400 MiB 的堆阈值。执行器用字节数调用 [gctuner.Tuning](https://pkg.go.dev/github.com/bytedance/gopkg@v0.1.4/util/gctuner)。由库根据进程内存使用调整 GOGC，控制器不再同时下发固定 GOGC。70% 是起始假设，预算和阈值都不能保证 RSS 硬上限。

库内通过 [finalizer 触发调节](https://github.com/bytedance/gopkg/blob/v0.1.4/util/gctuner/tuner.go#L135-L150)，[Go 不保证回调的准确时机](https://pkg.go.dev/runtime@go1.25.5#SetFinalizer)。验收看实际 GC 开销和内存压力，不要求每轮结束都能精确更新。启用前在目标 Go 版本上验证兼容性。预算转移时先确认原进程实际释放，再把空间分给其他进程。

<a id="controller"></a>
## 3. 集中决策器内部怎样组织

首版用一个 Go 进程，一轮控制只生成一份只读观测快照。各策略读取相关数据，各自提交建议。只有协调器可以批准写入。

| 模块 | 接收什么 | 产出什么 |
|---|---|---|
| 实例目录 | K8s Pod、工作负载、EndpointSlice，以及 NF 的 `/v1/status` | `Pod UID + bootId → NF 类型、实例 ID、节点、管理地址、就绪状态、能力` |
| 指标读取与窗口计算 | Prometheus 批量查询结果 | 每实例、每条有向调用边、每类过程的窗口值、样本数、采集时间及缺失标记 |
| HTTP 与 P 策略 | 对应实例的连接池等待、调度、CPU、节流和近期动作 | 针对某个池或某个进程的候选新值、原因和期望收益 |
| 内存预算与副本策略 | 节点余量、同类实例压力、可分流请求份额及在途扩容 | 各实例的内存额度，或某个工作负载的期望副本数 |
| 执行协调 | 各策略建议、两类过程的结果、资源上界、冷却和当前动作 | 允许执行的一项变更，或暂缓原因。统一处理同一实例的写冲突 |
| 下发与验证 | 已批准的动作、执行回执、后续窗口 | 生效状态、保留或回退结论及决策日志 |

**首版不拟合 NF 之间的性能影响。** 每个进程维护自己的历史，每个调用方向维护自己的池状态。REG 和 PDU 的端到端数据用于验收和阻止有害变更。共享预算只负责判断资源是否够用。现阶段无需构建依赖图、训练模型或在线回放全部链路。

**控制器保存三类数据。** Prometheus 存时序数据，ConfigMap 保存阈值、受管目标和启用开关，控制器的持久化日志保存目标身份、动作前后配置、验证条件和最后确认值。单实例实验可用挂载 PVC 的 SQLite。控制器重启后先对照实际状态再继续，避免重新执行已经完成的动作。首版可用 `Recreate` 升级策略减少双写风险，若后续支持多副本，加入选主和执行端任期校验。

<a id="wire"></a>
## 4. Monitor 与决策器如何通信

### 4.1 三条通信通道

| 通道 | 主动发起方 → 接收方 | 协议及示例 | 用途 |
|---|---|---|---|
| 指标采集 | Prometheus → 每个 NF Pod | `GET https://<pod-ip>:9091/metrics` | 返回计数器、直方图和实际配置。源 NF 不向控制器逐条推送请求数据 |
| 指标查询 | Autoscaler → Prometheus Service | `GET /api/v1/query?query=…&time=T` | 按指标族批量取得各实例数据，复盘时用 `/api/v1/query_range` |
| 参数控制 | Autoscaler → 目标 Pod 管理端口 | mTLS，示例 `:9443`。`PUT /v1/policy` 写入，`GET /v1/status` 读回 | 指定一个进程和一个调整对象。Prometheus 不转发控制命令 |
| 实例生命周期 | Autoscaler → kube-apiserver | client-go List/Watch 和 `GET / PUT …/deployments/<name>/scale` | 发现实际 Pod，修改受管工作负载的期望副本数 |

前两行共同组成指标通道。**常态只抓一次，控制器不再并行轮询各 NF 的 `/v1/snapshot`。** 本方案将旧稿中的直连快照留作未来低延迟对照，首版无需实现。管理状态仅用于启动、变更确认和异常对账。

### 4.2 如何保证读到谁的数据，就改到谁

- **采集端** 使用 Kubernetes Pod 服务发现，限定 namespace、受管标签和名为 `metrics` 的容器端口。将 `__meta_kubernetes_pod_uid` 映射为 `pod_uid`，补充 `nf_type`、节点、Pod 名等稳定标签。每个 Pod 只抓一次，不能只抓普通 Service 的负载均衡地址。[Prometheus Kubernetes 服务发现](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#kubernetes_sd_config)
- **控制端** 通过 K8s watch 拿到全部 Pod IP 和命名管理端口。用 [Downward API](https://kubernetes.io/docs/concepts/workloads/pods/downward-api/) 提供的 Pod UID 和进程启动 ID 做身份校验。重建 Pod 会换 UID，同 Pod 内容器重启也会换 bootId。发现不同即废弃旧基线。IP 只用于建立连接。
- **目标连接池** 单实例实验可用 `scheme + host:port` 标识现有池。如果 URI 仍是 ClusterIP，观测粒度只到 Service。多副本要先解决目标实例的定向路由，再使用真实端点及其身份作键。不能把逻辑 Service 名误标成某个下游 Pod。
- **身份和时间序列** 进程启动标识放在一条低频 info 指标和 status 里，配置版本用数值 gauge。高频标签不放策略 ID、UE 标识、完整 URL 或单连接 ID。避免指标量随请求数增长。

### 4.3 给开发者的一组最小指标

以下是拟增加的指标名。后缀 `_bucket`、`_count`、`_sum` 按经典直方图规则导出。

| 指标基名 | 主要用途 |
|---|---|
| `nfscale_sample_time_seconds`、`nfscale_config_version`、`nfscale_process_info` | 判断后台采集是否停滞、当前配置及进程身份 |
| `nfscale_sbi_requests_total`、`nfscale_h2_header_wait_seconds` | 按 peer 和结果区分调用率、写头排队与取消 |
| `nfscale_h2_slots`、`nfscale_h2_open_connections`、`nfscale_h2_dials_total` | 区分配置、实际连接及重拨 |
| `nfscale_go_sched_wait_seconds`、`nfscale_gomaxprocs` | 调度窗口分布和实际 P |
| `nfscale_heap_live_bytes`、`nfscale_heap_goal_bytes`、`nfscale_gc_assist_cpu_seconds_total` | 预算调节后是否降低真实代价 |
| `nfscale_procedure_attempts_total`、`nfscale_procedure_results_total`、`nfscale_procedure_duration_seconds` | 按 `procedure`、观测边界及适用的结果标签分别验收 REG/PDU |

例如，计算每个源 Pod 到各目标的写头等待 p95。将 `nfscale_h2_header_wait_seconds` 限定为复用连接上首次尝试且成功取得写头锁的样本，从竞争 `reqHeaderMu` 的 M 到获得锁的 M2。重试、取消和新建连接另计。这段时间包含等待者重新获得调度的开销，无法单独表示完整 HTTP 传输时间。先校验采集完整性及样本量，再使用以下查询。

```promql
histogram_quantile(
  0.95,
  sum by (pod_uid, peer, le) (
    rate(nfscale_h2_header_wait_seconds_bucket{nf_type="udm"}[15s])
  )
)
```

同时用 `sum by (pod_uid, peer) (increase(nfscale_h2_header_wait_seconds_count{nf_type="udm"}[15s]))` 估计每个池的样本量，样本不足就扩大窗口或保持。每条序列先算速率再聚合，不平均不同 Pod 的 p95。[Prometheus 查询函数](https://prometheus.io/docs/prometheus/latest/querying/functions/)

**数据新鲜度**　同一轮查询固定评估时间 T，同时检查 `up`、原始样本时间、NF 自报采集时间、样本覆盖、进程启动和配置是否稳定。Prometheus 可以返回回看期里的旧值。不同 Pod 的抓取也不保证同步。时间偏差过大、重启或配置切换跨越窗口时，继续观察安全指标，暂缓依赖这批数据的调整。[查询 API](https://prometheus.io/docs/prometheus/latest/querying/api/) · [回看语义](https://prometheus.io/docs/prometheus/latest/querying/basics/)

### 4.4 建议的控制时序

| 工作 | 实验初值 | 限制 |
|---|---|---|
| NF 本地计数，Prometheus 抓取，控制器读取 | 请求事件实时计数，关键指标每 1 秒抓取、每 1 秒查一次 | 查询复用同一批数据。同一个样本不能当成两次新证据 |
| HTTP | 每 1–5 秒检查，先看最近 15 秒 | 样本充分且目标关系清楚才能调，等待新槽实际承载再评估 |
| P | 每 5–15 秒检查 | 结合 CPU、调度、GC 和节流。P 改动期间冻结该进程其他试探 |
| 内存预算和副本 | 每 15–30 秒检查，节点压力和故障优先 | 预算单独核算。副本必须等启动、接流和稳定，回收需更长观察 |
| GOGC | NF 进程内随 GC/内存使用变化而调 | 无需为每轮 GC 发送网络请求 |

这些数字仅用于压测起步。以监测事件、抓取、查询、下发、实际生效五个时间点测量 p95 总反应时间。相互独立的两个 1 秒轮询，单是等待下一轮就可能接近 2 秒，另外还要计入统计窗口、命令及生效时间。若实测跟不上短突发，先检查样本窗口和抓取相位，再评估只为 HTTP 增加快路径。

<a id="example"></a>
## 5. 走一遍 UDM 调 UDR 连接池的完整过程

假设 UDM 有两个 Pod。观测到只有 UDM-A 发往某个 UDR 目标池的等待持续增长。为说明协议，假设该池已经从源码中的固定数组改成了动态池，当前为 2 槽，拟尝试 4 槽。下列数值和 ID 都是示例。

**第 1 步　发现** 控制器从 Pod 列表定位 UDM-A，读取 `/v1/status`。确认 Pod UID、bootId、应用版本、控制能力、当前策略版本 17 和本进程认可的池标识。UDM-B 是同类实例，使用不同身份。

**第 2 步　观测** Prometheus 拉取两者的 `/metrics`。控制器按 `pod_uid + peer` 查询等待、错误与实际连接，结合 CPU、调度、下游健康和业务基线，选中 UDM-A 的一个出向池。

**第 3 步　批准** 检查节点余量、每个进程 FD 预算、池上限、样本量、冷却期和在途动作。将旧值 2、目标值 4 和验证条件先持久化。

**第 4 步　下发** 用管理连接直达 UDM-A 的 Pod IP，调用 `PUT /v1/policy`。只有这一个源实例的一个池会变。UDR 和 UDM-B 不接收这条写命令。

```json
{
  "actionId": "trial-42",
  "target": {"podUid": "uid-udm-a", "bootId": "boot-a3"},
  "expectedVersion": 17,
  "version": 18,
  "mode": "trial",
  "trialTtlSeconds": 120,
  "change": {"kind": "httpPool", "peerRef": "pool-udr-01", "slots": 4}
}
```

`peerRef` 是当前进程在 status 里声明的池标识，禁止通过命令指定任意拨号地址。每个版本只调整一个明确对象，其他值保持。操作以绝对目标值表达，重复请求不会多增加两个槽。

**第 5 步　确认** NF 原子发布新池后返回变更结果。控制器用 `GET /v1/status` 读回版本、真实配置和进度。下面是可能的中间状态。

```json
{
  "podUid": "uid-udm-a",
  "bootId": "boot-a3",
  "actionId": "trial-42",
  "appliedVersion": 18,
  "phase": "warming",
  "pool": {"peerRef": "pool-udr-01", "slots": 4, "openConnections": 2, "slotsServing": 2}
}
```

**第 6 步　验证** 写入成功时，另外两个槽可能还没有请求。等新槽接流，并等采集窗口完全换到新配置，再比较负载相近时的本边等待、REG/PDU p99、按时成功率和资源代价。无流量时不能声称扩容有效。

**第 7 步　提交或撤回** 通过同一路径发送引用 `trial-42` 的新动作，携带新的动作 ID、预期版本 18、版本 19 和 `commit` 或 `rollback`。提交保留 4 槽，撤回则恢复原值 2 并排空多余槽。试验到期仍未确认时，本地执行器按预先保存的恢复值撤回、推进版本并报告。迟到的旧命令被拒绝。内存安全限制不得因回退被放宽。

**版本只跟踪控制命令。** gctuner 每次更新 GOGC 时单独记数，不改变控制器策略版本。HTTP 槽数变更也不影响到其他 NF 的策略版本。

### 副本调整哪里不同

实例数属于整个工作负载。若两个实例中只有一个过载，先查流量偏斜、现有绑定与可转移负载。确认同类容量不足、目标角色支持分流且节点能容纳新进程后，控制器才可以修改 [工作负载的 scale 子资源](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/)。同一工作负载只允许一个副本数写入者。

```text
预留节点和 DB 池容量 → 写期望副本数 → watch 新 Pod 和端点
→ 检查服务与依赖、角色、注册和可达性 → 少量新流量 → 核实份额 → 业务验收
```

- 新增 Pod 只解决进程数量。NRF、SBI 选址和客户端复用仍决定它能否接流。已有 HTTP/2 连接和已绑定上下文不会因修改 replicas 而自动重新分配。
- 首版把副本写入默认关闭。建议先评估隔离的 UDR 读池，仅让经过验证的 `QueryAmData` 等操作分流，原 UDR 保留写入、订阅与回调。普通 Service 或 NRF 发现不能误把写流量导入读池。AMF、SMF 保持原有实例数。
- 下线先停止新绑定、等路由确认并排空在途流和状态。Deployment 缩容无法指定任意一个特定受控实例。无法保证任一候选都能安全退出时，禁止自动缩容。详情见[路由和状态约束](autoscaler_design_zh.md#routing)。

<a id="validation"></a>
## 6. 需要从第一版就考虑的运行边界

| 情况 | 建议处理 |
|---|---|
| Prometheus 断开、数据不新鲜或关键指标缺失 | 停止受影响的调节和回收，缺样不填零。已有 NF 保持服务 |
| 控制命令超时 | 结果未知，先查实际版本。只有确认未执行且版本仍匹配才按原动作 ID 重试。相同 ID、不同内容直接拒绝 |
| 控制器重启或 NF 重启 | 控制器先核对在途记录。NF 启动后先使用安全初值，报告新 bootId。旧试验不能写回新进程 |
| 内存紧张、多个 NF 同时请求增长 | 节点预算统一核算，预留紧急空间和新副本常驻成本。未知实例仍占预算，压力期间停止放宽 |
| 参数改善但业务退化 | 停止其他试探，回退当前动作。另一类过程样本不足时不做激进回收，不删除慢尾或超时样本 |
| 版本升级、Helm 或人工修改 | 进入暂停模式，重新读回真实配置、镜像版本与启用开关，作废旧窗口。避免 HPA 或其他控制器覆盖同一个目标 |

**管理权限。** 给中央控制器独立 ServiceAccount，通过 `free5gc` 命名空间的 RoleBinding 只读必要的工作负载、Pod 和 EndpointSlice。允许扩容后再授予指定 `deployments/scale` 的 `get/update`，用 `resourceNames` 限定对象。业务 NF 无需写 Kubernetes。管理口单独启用 mTLS 和身份校验，网络策略仅放行受信来源，证书身份与实际寻址方式匹配。9091 的 metrics、拟用 9443 的管理 API、SBI 和 6060 调试口分开。部署前核对 CNI 对相关策略的支持。[Kubernetes RBAC](https://kubernetes.io/docs/reference/access-authn-authz/rbac/)

**控制器自身的可观测性。** 每个动作记录触发原因、样本时间、源配置、目标配置、ACK、实际生效、业务评估和回退原因。独立统计抓取耗时、控制器 CPU、每秒传输量、样本丢失率和控制总时延。比较同一镜像下关闭新增采集、只开采集、运行只读控制器和允许写入四种状态的开销。

<a id="code"></a>
## 7. 在这个仓库里怎样实现

以下目录为建议，尚未创建相应 Go 代码。

```text
autoscaler/
  agent/                  公共 Go module，链接进各 NF
    observe/              运行时、SBI 和连接池指标
    admin/                状态、身份校验、版本、试验超时
    transport/            动态连接池和排空
    runtimecfg/           GOMAXPROCS 和 GC 阈值
  controller/             单独构建的 Go module 和镜像
    inventory/            K8s watch、实例目录和能力发现
    metrics/              Prometheus 查询、数据检查、窗口
    policy/               HTTP、P、预算、实例数的独立策略
    reconcile/            写入、确认、验证、回退、恢复
  deploy/                 独立 Helm chart、权限、证书、采集配置
```

各 NF 是不同的 Go module，公共代码需暴露可导入的包。NF 专有绑定和业务计时保留在各自 `internal` 中。给本地 xnet 增加可选回调，由上层注入，避免底层包引入业务依赖。构建阶段把公共库加入镜像上下文并确认每个目标 module 的实际依赖。

| 本地代码入口 | 首个改动 |
|---|---|
| [AMF 注册指标](../NFs/amf/pkg/service/init.go#L81)、[UDM](../NFs/udm/pkg/service/init.go#L71)、[UDR](../NFs/udr/pkg/service/init.go#L66)、[UDM 默认配置](../NFs/udm/pkg/factory/config.go#L29) | 在现有 collector 表中追加自定义指标，确认渲染后配置、证书和监听地址 |
| [调度摘要](../NFs/udr/internal/accesslog/schedstat.go#L43)、[AMF worker](../NFs/amf/internal/ngap/scheduler.go#L107) | 保留完整分布，独立测量应用排队和运行时等待 |
| [UDM 客户端](../NFs/udm/internal/sbi/consumer/udr_service.go#L46)、[连接池固定数组](../NFs/udm/internal/accesslog/httptransport.go#L119)、[写头等待](../xnet/http2/transport.go#L1459)、[服务端交接](../xnet/http2/server.go#L1024) | 先实现 UDM 到 UDR 的一个动态池，独立于全量日志记录采样和实际 socket |
| [构建校验](../Build/Dockerfile.custom#L37)、[UDM go.mod](../NFs/udm/go.mod#L8)、[UDR go.mod](../NFs/udr/go.mod#L9) | 核对多 module、不同 util 版本、Go 构建信息和本地 xnet |
| [CloudLab 部署脚本](../../cloudlab/K8s/Deploy_Update_Free5gc/Free5gc_K8s_Setup.sh#L472)、[镜像更新](../../cloudlab/K8s/Deploy_Update_Free5gc/deploy_newtar.sh#L221) | NF 的 Helm 配置增加受管标签、Pod UID、端口及证书挂载。控制器独立发布，升级算法无需重启全部 NF |
| [注册统计](../../PacketRusher_TYCustom/internal/common/reglog/reglog.go#L10)、[建会话统计](../../PacketRusher_TYCustom/internal/common/pdulog/pdulog.go#L4) | 补齐到达和截止时间计数，暴露在线过程指标。不要等实验结束才结算超时 |

### 最小可验证版本

1. **只读**。接入 AMF、UDM、UDR 和节点。中央程序只生成建议。验证逐 Pod 采集、重启识别、业务计时和监控开销。
2. **只写一条边**。在隔离实验中固定 P、GC 和副本，控制器只改 UDM-A 到 UDR 的一个池。验证命令重复、超时、Pod 重启、错误目标拒绝、回滚和长响应不中断。
3. **逐项打开**。先调一个进程的 P，再启用单节点内存预算与 gctuner。每次独立确认实际生效和业务结果。
4. **最后开放副本**。先验证合格目标的路由、数据库容量、排空和状态正确性，再把该工作负载加入可写名单。

本文按本地源码、脚本和依赖版本设计，未连接线上集群、改变运行配置或测量控制性能。各指标阈值及 SLA 留给压测标定。更完整的实验依据见[指标与决策研究稿](autoscaler_design_zh.md#signals)。
