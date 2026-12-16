# free5GC 控制面自适应扩缩容设计

> **2026-12-14 实施版**　首版架构与接口见[分布式监控与集中决策](autoscaler_architecture_zh.md)。Prometheus 统一拉取指标，控制器按实例和调用方向独立决策，NF 在进程内执行。GC 由控制器分配预算，gctuner 在本地调节。下文保留直连快照、自行计算 GOGC 和性能预测等备选方案，供后续研究比较。

**设计评审稿 · 2026-12-13 · Free5gc-TYcustom @ 2e5cfae5**  
面向自有专用服务器、Kubernetes 每个 Pod 一个 NF 进程的场景。先考虑所有控制面 NF 共用一台机器，再推广到多个专用节点。本文给出建议接口和实验初值，未修改程序、部署或测得新性能结果。

**建议采用一个集中的 Kubernetes 控制器、每个节点一份资源采集和每个 NF 内嵌的 Go 库。** 控制器掌握两类业务的尾时延和整机预算。NF 进程掌握每条调用的等待位置、运行时和业务上下文，负责执行。Kubernetes 只负责 Pod 生命周期。控制器不转发业务，请求路径不依赖管理服务可用。

阅读顺序为 [组件与交互](#architecture) → [扩容后怎样分流](#routing) → [指标与采集](#signals) → [如何决策](#policy) → [验证与开发顺序](#rollout) → [论文与实现依据](#sources)。

<a id="architecture"></a>
## 1. 部署架构与控制边界

### 1.1 先定目标和粒度

把初始注册（REG）和 PDU 会话建立（PDU）作为两类独立的控制面过程。每类分别设延迟分位、时限、成功率门槛和评估窗口。两类同时达标才有回收空间。尚未提供运营商的 SLA 数字，以下用 p99 举例，所有生产阈值均待配置。没有目标时只运行观测和建议模式。

| 控制量 | 决策粒度 | 执行位置 | 由谁承担开销 |
|---|---|---|---|
| HTTP/2 并行连接能力 C | 源 Pod × 协议 × 目标实例/端点 × 服务端口 | 源 NF 的客户端连接池 | 两端 socket、FD、缓冲、读写协程、握手及缓存 |
| GOMAXPROCS P | 每个 Go 进程 | NF 内的 runtime.GOMAXPROCS | 进程可同时运行 Go 代码的并行度，CPU 时间仍由操作系统分配 |
| 内存预算 B 与 GC 策略 | 每节点分配给每个进程的预算 | 控制器分 B，进程执行 SetGCPercent 与 SetMemoryLimit | 用内存余量换取更少的 GC CPU 和请求协助标记 |
| NF 副本 R | NF 类型 × 可独立分流的角色 × 部署对象 | 控制器经 Kubernetes scale 子资源执行 | 每个副本重复的运行时、连接池、常驻状态和 Pod requests |

**硬件边界**　首版固定节点数和每 Pod 的 requests/limits，量化实际核秒、内存和可调度容量。扩副本会改变总预留量。提高 P 不会划拨 CPU，降低 P 也不保证释放预留核。若以后要直接改 CPU quota、cpuset 或 Pod requests，再增加独立的资源分配动作，与 P 分开试验。单机所有 NF、MongoDB、UPF、网络栈和监控进程仍会互相争用资源。

### 1.2 三种部署单元，五项职责

```mermaid
flowchart TB
  subgraph data["业务路径 · 沿用现有协议"]
    U["UE / gNB"] -->|"N2"| A["AMF + 进程内库"]
    A -->|"注册相关 SBI"| D["AUSF / UDM / PCF 等 + 进程内库"]
    A -->|"会话相关 SBI"| S["SMF + 进程内库"]
    S -->|"N4"| F["UPF"]
    D -->|"先选实例，再选连接"| R["UDR + 进程内库"]
    R --> M["MongoDB"]
  end
  subgraph control["管理路径 · 业务请求不经过此处"]
    E["过程观测 · 压测器或 AMF"] -->|"分类型速率、成败、直方图"| C["Controller Deployment · 唯一写入者"]
    N["节点采集 · 每节点 1 份"] -->|"CPU、内存、压力"| C
    L["每个 NF 内嵌库的管理端口"] -->|"每秒快照、实际值、执行结果"| C
    C -->|"版本化策略、路由权重"| L
    K["Kubernetes API"] -->|"Pod、EndpointSlice、资源配置"| C
    C -->|"仅允许的 scale 对象"| K
    C --> H["历史指标、决策记录与已验证配置"]
  end
  A -.-> E
  L -.->|"在所属进程执行，示例为 UDM"| D
  K -.->|"管理副本，示例为 UDR 读池"| R
```

图中业务线是依赖示意，省略 NRF 发现、部分回调及跨分支调用。管理端口在各自 NF 内，图中合画一次。首版若可从现有节点采集器拿到足够新鲜的数据，只新增一个常驻 Deployment。

| 职责 | 放在哪里 | 输入 | 产出与边界 |
|---|---|---|---|
| ① 业务过程观测 | 压测时在 PacketRusher，线上在 AMF 的过程状态机，必要时接 RAN 探针 | 初次请求、结果、截止时间、重传 | 按 REG/PDU 统计到达率、完成率、超时、延迟、未完成年龄。全局 SLO 的唯一指定口径 |
| ② 进程观测和执行 | 各 NF 链入同一个小型 Go module，进程内一份后台任务 | 本地 xnet、runtime/metrics、业务队列、目标实例列表、预算 | 聚合快照、切换池、调整 P 和 GC、报告生效值。NF 特有的 owner 选择留在 consumer |
| ③ 节点资源观测 | 复用现有 exporter 或在专用节点上部署只读 DaemonSet | 节点 CPU、MemAvailable、PSI、系统与非受管进程用量。各容器 cgroup 可由 NF 自读 | 各节点可用容量、压力和限制证据。无权修改参数 |
| ④ 诊断与规划 | 一个 Controller Deployment 内的 Go 模块 | 前三项快照、K8s 拓扑、压测查表、上次执行记录 | 预测需求，定位过程→实例→调用边，给候选动作排序，检查安全条件，输出一条可验证计划或维持原值 |
| ⑤ 执行协调与验证 | 同一 Controller 的 reconciler 加各 NF 的执行接口 | 计划、当前配置版本、实际就绪和流量 | 下发、确认、观察、保留或撤回。记录原因、前后效果和可恢复配置 |

**为什么把一部分放在进程内**　独立 sidecar 能读容器资源，但无法直接操作另一个 Go 进程的 P、GC 或客户端连接池，也不了解某个请求是否必须回到原实例。将热路径处理放在进程内，把跨 NF 优先级和整机分配放在外部，避免每个 NF 自行抢占同一块余量。首版不需要 Service Mesh、专用代理、Kafka、在线训练服务或常驻全量 tracing。

### 1.3 部署和软件接口

建议在现有 free5GC Helm release 旁放独立的 autoscaler chart。控制器运行在管理 namespace，通过目标 namespace 的 RoleBinding 只读 Pods、Services、EndpointSlices 和工作负载配置，只能改白名单对象的 `/scale`。节点采集器只调度到专用节点。控制器初期单副本，若部署备用实例，通过 Lease 选主，并给执行请求附带递增任期。避免 HPA、Helm 升级、GitOps 和自研控制器同时覆盖 replicas。

**拟新增的代码边界**，以下名字便于开发拆分。

```text
autoscaler/
  agent/           独立 Go module，供 NFs/<nf> 引入
    observe/       固定桶、运行时采集、进程和 cgroup 快照
    runtimecfg/    P、内存上限、GOGC 的唯一进程内写入点
    transport/     按端点管理的 HTTP/2 池、分流、排空和实际连接计数
    admin/         受限的管理接口、能力声明、版本检查
  controller/      独立 Go module
    topology/      Kubernetes watch、NF 身份和端点、可分流角色
    diagnose/      窗口增量、业务量映射、瓶颈证据
    planner/       节点预算、候选动作、互斥、回滚标准
    reconcile/     下发、读回、等待就绪、验证、保存决策记录
  node/            仅现有采集不能满足需要时启用
  deploy/          chart、权限、NetworkPolicy、默认只观测的配置
```

各 NF 是独立 Go module。共用库提供公开包，NF 专属适配器在 `NFs/<nf>/internal` 内，避免跨 module 访问 internal。`xnet/http2` 只暴露可选的轻量回调或采样结构，由上层注入，避免反向依赖 NF。先接 UDM、UDR 与 AMF，再推广。构建时验证 `go list -m` 和最终二进制 build info。

| 拟定接口 | 关键字段 | 语义 |
|---|---|---|
| `GET /v1/snapshot` | Pod UID、进程启动 ID、Go/build、能力、seq、采样时长、实际配置与版本、累计计数和桶 | 控制器按 Pod 地址并行读取，拒绝过期、重复和跨重启差分。按节点、进程和边保留身份 |
| `PUT /v1/policy` | 目标 UID 与启动 ID、任期、期望旧版本、新版本、有效期、变更字段、限制、动作 ID | 幂等的绝对值写入。相同动作重复返回结果，旧版本拒绝，地址复用时不会误写新 Pod |
| `GET /v1/status` | appliedVersion、实际 P/GC/池、连接与在途数、路由版本、context 数、拒绝原因 | 区分“收到”“已生效”和“有效果”。本地 GC 改动另带序号 |
| K8s watch 和 `/scale` | workload UID、resourceVersion、期望副本、实际 Pod、EndpointSlice | 按最新状态做条件更新。Pod Ready 后还要确认已接到正确的业务 |
| 已验证配置和审计 | 负载档、版本、动作前后观测、判断、上个可恢复值 | 低频持久化，重启后先读真实状态再接管。高频样本不写入 Kubernetes API |

可用独立 HTTPS 管理端口和双向认证，限制控制器身份、可写参数和边界。管理口与 SBI、pprof 分开。Prometheus 以较低频率保留长期趋势，控制器读取已聚合的内存快照，避免每次调用上报、每秒查询全量历史或开启调试接口。快照读取只复制已完成的桶，避免两个采集者互相清空数据。

### 1.4 一次完整交互

1. **建立事实表**。watch 获得 Pod UID、节点、资源、端点。NF 报告自身 NF instance ID、协议、池实现、实际 P、GOGC、软上限和支持的操作。把镜像 digest、Go 版本、部署模式与校准结果绑定。身份与能力对不上时保持只读。
2. **合并窗口**。按进程计算增量，按过程聚合成败和延迟。将节点压力、单实例偏斜、边等待和过程尾时延对齐。记录配置世代，跨越切换的窗口只用于安全监测。
3. **做一次选择**。例如注册接近时限，UDM→UDR 的写头等待增加，UDR 的数据库、两端调度与节点均正常。规划器只对该 UDM 到该 UDR 的连接池提议升一档，写下需要改善的指标及回滚条件。
4. **本地执行**。UDM 校验版本后切换可用槽集合，已有 stream 留在原连接。控制器读回策略版本，等目标槽真正承载请求。P、GC、其他连接和副本维持基线，紧急保护除外。
5. **验证并记忆**。相同流量级别和类型构成下，既检查写头等待，也检查两类业务尾时延、成功率、有效吞吐和整机代价。若无实益撤销额外开销。若负载发生大幅变化，标为不可比较，转用当前负载下的已验证策略。
6. **异常处理**。快照过期、控制器失联、执行超时或选主切换时不再试探和缩容。NF 保持最后的可用配置和保守内存保护，持续服务原有上下文。试验策略有到期恢复值，已提交策略续用。失联实例的预算暂不分给别人，直到证实已释放。

<a id="routing"></a>
## 2. 增加实例后，谁来分配流量

**需要负载分配逻辑，首版放在 SBI 客户端。** 普通 ClusterIP 可作为稳定入口，但已建立的 TCP 连接上的 HTTP/2 streams 通常仍落到同一个后端。增加副本可能完全没有分到流量。即便 L7 代理能按 stream 路由，也要知道哪些操作共享状态。应先选有资格的 NF 实例，再选该实例的连接，两个层级分别观测。

```text
业务操作 + 已有上下文
    ├─ 有 owner / 资源 URI / 回调绑定 → 原实例，不能静默换目标
    └─ 无绑定且允许分流 → 合格候选集 → 按权重与在途负载选择目标
                                             ↓
选定实例 → 该实例的连接池 → 选择 HTTP/2 槽 → 传输 → 反馈实际份额、成败和耗时
```

### 2.1 发现、绑定、连接分开维护

- **发现**。NRF 负责业务资格，K8s EndpointSlice 描述 Pod 及网络可用性，控制器发布允许接新流量的端点与权重。将候选实例按唯一 NF ID、端点和 Pod UID 对应起来。新流量需要同时满足注册、服务、切片、DNN、PLMN、用户范围等实际约束，以及 Ready、非 terminating、未排空和依赖自检。不能把任意同名 Pod 当作相同业务目标。
- **缓存**。现有 AMF 等 NF 有 20 分钟发现缓存，键基于目标、请求者和服务。UDM 取首个 UDR，且 UE 上缓存 `UdrUri`。多实例要缓存候选集，按有效查询条件区分，拓扑变更时主动更新并以 TTL 兜底。分开保存既有上下文的 owner，刷新候选集不能重绑存量。每个副本必须有独立可达的地址和身份。若 NRF 返回同一 Service 地址，先解决实例识别及定向访问，保持 authority、TLS 校验和授权语义。
- **分流**。只读白名单可用加权轮询，观察到请求代价差异再采用按容量归一化的在途请求数。对已有绑定的操作按 owner 直接寻址，禁止无条件重试写请求。控制器给策略和本地快照，选路在本地完成。对重试单独计数，避免把过载重试看成真实新需求。
- **预算**。跟踪每条逻辑边所有源和目的实例的总连接、每个实例的 FD、建连和内存。若源有 m 个实例、目标有 n 个实例、每对 k 个槽，潜在槽数为 m×n×k，实际 socket 还会溢出。改 R 后重新划分 C、P、B，不能给每个副本复制一套峰值配置。

### 2.2 哪些 NF 可以先放开

| NF / 业务 | 第一阶段 | 后续开放扩缩的条件 |
|---|---|---|
| UDR | 保留原 UDR 处理全部写、订阅和绑定。优先评估 UDM 调用的 `QueryAmData` 和 `QuerySmData` | 单独只读角色，核验端到端无副作用、一致性、认证和数据库容量。只按合格流量比例估计扩容收益 |
| AUSF | 固定副本 | 新鉴权可分配，后续确认必须按鉴权链接回原实例，链接地址不能重新随机负载均衡 |
| UDM、PCF、NSSF、CHF 等 | 首版固定，先调进程和连接 | 分别处理 UE、策略、订阅、计费及回调状态，按操作审查。只读接口也要实测其上下文依赖 |
| AMF | 固定副本 | NGAP/SCTP 关联、RAN、UE 和标识分配有本地状态。新 gNB/关联或支持相应选择的 RAN 才能分配给新 AMF。只有一条现有 SCTP 关联时，加 Pod 不会按 UE 重分 |
| SMF | 固定副本 | 按新 PDU 会话选择，原 `SmfUri`、`SmContextRef`、回调及 PFCP 会话继续归原实例。解决 IP、TEID、SEID 的作用域与分配冲突、UPF 关联和故障恢复 |
| NRF、MongoDB、UPF | 观测依赖、预留资源，首版不随注册率扩缩 | 需要专门的注册数据、高可用、数据库或用户面方案。PDU 路径另测 N4/PFCP 等待和 UPF 处理 |

**UDR 试点的隔离方式**　建议新增独立的 `udr-read` 工作负载和 Service selector，原 UDR 保持可回退。读副本只允许白名单操作，业务端和访问端双向检查。普通 NRF 发现和原 Service 均不能把写入分到该组。若当前注册方式无法表达这种隔离，先在实验中把读池作为原 UDR 逻辑服务的受控内部后端，保留原 UDR 为对外身份，做等价授权校验，不能直接启动第二份默认 UDR。未打通鉴权、地址或隔离前禁用 `/scale`。建议先从 `QueryAmData` 一种操作开始，验证后再加 `QuerySmData`。

**上线顺序**　先预留新副本常驻 CPU/内存、连接和数据库池额度，再增加 R。等待镜像启动、依赖连通、SBI 可用、身份和注册状态符合该角色、路由快照已确认，之后小比例放流。检查新实例实际收到的有效请求和下游开销，再增权。记录从下令到产生稳定有效吞吐的耗时分布，作为预测提前量。UDR 当前 `Start` 先尝试注册，再连接 MongoDB、启动 SBI，NRF 已登记不能代表可用。

**下线顺序**　停止接收新上下文，原绑定和回调仍可到达。等路由版本被调用端确认、在途请求及相关 owner 清零，再移出候选、注销、关闭池并缩 R。超时则取消缩容。普通 Deployment 减 replicas 不保证删除指定 Pod，优先对完全可替换的读池使用，所有候选都必须具备接到终止信号后安全排空的能力。需精确选定下线对象时，采用可预测序号的 StatefulSet 或按实例独立管理，并核验实际目标。先移除流量再删除，不能只依靠 preStop。状态迁移、故障接管须独立验证。

<a id="signals"></a>
## 3. 观测方案

### 3.1 先定义两类请求到底测什么

| 对象 | 压测主口径 | 线上可持续取得的代理口径 | 需单列的结果 |
|---|---|---|---|
| 初始注册 REG | PacketRusher `t4_complete − t2_gnb_send_amf`，从 gNB 准备发 Initial UE Message 到 UE 发 Registration Complete | AMF 收到初始请求到发送 Accept，另计收到 Complete 的闭环时长。入口时间尽量前移到 NGAP 入队前 | reject、超时、重复、未完成、成功率。区分初始注册与更新 |
| 会话建立 PDU | `p3_ue_recv_resp − p2_gnb_send_amf`，对 accept 统计延迟，至 UE 收 Accept | AMF 收会话建立请求到发出含建立结果的 N1/N2 消息，另计 N2 返回与 SMF 更新完成，分别观察 PFCP | 5GSM/5GMM reject、超时、N2/N4 失败、成功率。初建与修改分开 |

压测口径排除发包前 pacing。AMF 只能测到自己可见的边界。若 SLA 要求 UE 侧完成或者用户面已通，需要对应探针。不能把 AMF 代理值直接当成同一时限。绑定 `source + procedure + boundary + result`，建立不同的目标和校准误差。SBI 的 HTTP 2xx 仅说明一次子调用的结果。

**到达和成功分开统计**。以初次发送为一次业务尝试，关联键只在本地短时内存使用。记录 offered、admitted、completed、success、reject、timeout、inflight、oldest_age 和重传数。按发起窗口归组，期限到达后再结算成功率，未到期者暂挂。超时后的迟到响应单列，不把分母改小。协议拒绝和系统失败分项保留。成功 p99 与按时成功比例都要看，避免大量超时让成功样本显得更快。

现有 `reglog` 只落完成行，`pdulog` 的 no_response 在收尾时补齐。须在发送点增计数、给每次尝试设截止时间并在线结算。现有分阶段实验要等注册完成再启动 PDU。混合压测用两组独立 UE 标识与 pacing，一组持续新注册，另一组预先注册后发新建会话，并安排会话释放。分别验证计划速率、实际送达速率及压测器是否饱和。

### 3.2 采集和动作的时间尺度

以下为首轮实验建议。观测、决策、执行、评估的周期相互独立。低负载优先积累样本，高负载限制上报量。

| 观测点 | 热路径记录 | 聚合及读取 | 控制用途 |
|---|---|---|---|
| 过程入口和结果 | 全量分片计数、固定桶、超时队列 | 1 s 快照，5 s 看趋势，30–60 s 或 SLA 窗口看尾部 | 识别是哪一类变慢，保护低占比业务 |
| SBI 客户端与服务端 | 全量请求/错误计数，等待计时先抽 1/64，稀疏边可提高比例并封顶 | 1 s 汇总，5–15 s 查看等待和慢样本占比 | 按具体调用边调 C，诊断疑点再短时加采 |
| NF 运行时和容器 | 后台 `runtime/metrics.Read`、cgroup CPU/内存，不在请求路径读 | 1 s 一次，P 以 10–30 s 可比窗口评估 | 区分 P、限流、锁等待和整机争用 |
| GC 与节点内存 | 复用运行时样本，必要时本地 250–1000 ms 检查 cycle 变化 | 节点 1 s，常规预算重算 15–30 s，压力告警优先 | 抑制频繁 GC，防止多个进程同时吃满内存 |
| 拓扑、路由、冷启动 | watch 事件、各端点请求份额、存量 owner、在途数 | 事件更新并每秒读回，副本每 15–30 s 评估，缩容需更长稳定期 | 区分没分到流量、正在热身和真实容量不足 |

统计采用相邻快照的累计桶差分，保留桶边界版本。相同边界的桶先合并再取分位数，不能平均各 Pod 的 p99。重启、回绕、缺失、采样率变化和范围不全都标记。对 SLA 关键阈值保留精确边界计数。对稀疏数据报告样本数、观测区间和超限率的不确定性。以 1,000 个成功样本为例，p99 尾部约 10 个样本，只适合初筛。每秒 100 次请求的边若抽 1/64，5 秒期望仅约 8 个样本，不能拿它的 p99 触发动作。延长窗口、提高抽样或使用低成本全量阈值计数，仍不足时禁止试探性回收。

### 3.3 HTTP/2 究竟卡在哪里

**控制问题是增加一条并行通道能否缩短关键路径。** 首选一对本地等待分布，分别覆盖发送和接收端，再用少量成对样本校验传输相关耗时。socket 队列只看到内核中的字节。HTTP/2 在一个 TCP 连接上复用多个 stream，用户态的写入串行化、流控、帧读取和 goroutine 调度都可能发生在队列之外。

| 信号 | 取点和统计 | 用途与误判边界 |
|---|---|---|
| `h2_header_wait` | 客户端 `M2−M`，进入 `reqHeaderMu` 竞争到获取。按已复用连接、首次尝试统计 p95、超过本边预算的比例，取消另计 | 测同连接请求头入口的等待，含等待者重新获得调度。不覆盖接收端拥堵。M3−M2 近似临界区时长，含等流槽和写头 |
| `h2_frame_handoff` | 服务端新增抽样，`ReadFrame` 返回至 `serve` 收取，另测从收取至 `readMore` 放行。分 HEADERS、DATA、其他帧 | 前者看交接，后者看连接循环占用。都没有覆盖帧尚未被读到的时间。不能把全部读阻塞当作排队 |
| `h2_dispatch_start` | `G = HandlerGo` 至 `runHandler` 首行，另测进入 scheduleHandler 至 G | 区分 handler 准入和新 G 启动。G 在执行 go 语句之前。启动延迟含创建开销 |
| 池和流 | `GetClientConn` 耗时、拨号与复用、实际 socket 数、active/reserved/pending streams、对端上限、GOAWAY/reset、writer 和流控等待 | 池等待与握手分组。非严格模式可增开连接，pending 为零不排除争用。流控或慢消费者要结合下游判断 |
| 结果与排除项 | 本边 RPC 时延、两端调度、服务端本地处理、MongoDB checkout/命令、重试/错误、请求大小 | 排除服务变慢、数据库排队和 CPU 压力。必要时短时看 Send-Q、Recv-Q、RTT、重传，常态无需逐 socket 轮询 |

服务端若无法从连接稳定识别源 Pod，只按接收实例和操作聚合。要归因到某一源边，再用采样关联。不要假定经过 Service、NAT 或重连后两端字符串地址相同。

**校准传输相关时间**。对无请求体、无重试、无 1xx、已复用连接且有有效 W 的 GET，按同一次尝试的随机采样 ID 配对。两个差值分别在本地用单调时钟计算。

```text
D_edge = (客户端收到响应头回调 − 客户端 WroteRequest)
       − (服务端 W − 服务端 G)
G       = 服务端即将创建 handler goroutine
W       = 响应头最后一个字节所在的写入被 net.Conn.Write 接受
```

这一差值近似覆盖请求写后到派发前、响应头写后到客户端处理响应头的两段合计，包含用户态、内核和两端调度。它排除了大部分业务处理，也排除了写请求前的 M2−M。它无法直接测出单向物理链路延迟。若要对齐历史 `T5−T4`，仅在确认同一时间基准且误差足够小时，用匹配的 `G−WroteRequest` 作单向诊断。对带 body 或流式请求，HEADERS 可能早于 body 写完就触发派发，分别观测头、整请求和整响应事件。保留负差、丢失、取消和匹配率，不能裁掉慢尾，也不能用两组 p99 相减。

**低开销实现**。在现有 xnet 取点新增独立的 metrics-only 开关，既有 `Enabled=false` 会跳过一些 trace。只对选中的请求读单调时钟，锁内只取时、释放后更新分片固定桶。服务端交接采样可以按连接上的帧序号独立抽取。成对样本走限量缓冲异步合并，满了丢诊断样本并计数，不阻塞 I/O。按过程、NF、操作枚举、目标实例分组，避免把 SUPI、UE、动态 URI、socket 或 trace ID 放进时序标签。现有全量日志、runtime trace 和 pprof 留给短时校准。

### 3.4 如何判断 P 太小、太大，或者应该扩副本

**首选 `/sched/latencies:seconds` 的窗口分布。** 它观测进程内 goroutine 处于 runnable 直到获得运行机会的等待。它会采样，包含业务 G、后台 G 等，不能直接等同于调度器自身消耗的 CPU 或某一个注册流程的等待时间。等待锁、网络或 channel 的 blocked 阶段也不同于 runnable 等待。

```text
h[k]       = Counts_now[k] − Counts_prev[k]         同进程、同桶边界，先深拷贝旧桶
N          = Σ h[k]
sched_p99  = 累加 h 到 0.99N 所在的桶区间
slow_share = Σ h[k] / N                             只求和下界 ≥ τ 的桶
```

τ 对齐本版本直方图的桶边界并按 NF 校准。N=0 时返回缺样。分位数和比例不用乘采样系数。若最后一桶开放，报告下界与超限事件数。监测短时突发可将单个 1 s 桶序列保留在环形缓冲中。现有 `/debug/schedstat` 折叠后的 count 与 total_sec 只能估计均值，不能恢复这些信号。

| 同时采集 | 如何解释 |
|---|---|
| `/sched/gomaxprocs:threads`、`/sched/goroutines:goroutines`、容器 `Δusage_usec / (10^6 × Δ秒)` | 得到 P、存活 G 和实际使用核数。CPU 核数/P 仅是繁忙程度近似，包含内核等开销。G 总数不代表 runnable 数，启动时用 `metrics.All()` 检查版本支持 |
| `cpu.max`、`cpuset.cpus.effective`、affinity、`Δnr_throttled/Δnr_periods`、`Δthrottled_usec`、节点 CPU PSI | 区分 quota 节流与整个节点缺 CPU。无 quota 或分母为零时不造比例，检查父 cgroup。非 cgroup v2 环境做字段适配 |
| `/sync/mutex/wait/total:seconds`、AMF Submit 到 worker 开始、队列深度/热点、handler 启动 | 锁等待是全进程累计近似。AMF 要拆提交阻塞和队内等待，注意收发事件重叠。NGAP 的按关联串行和热点不一定能靠调 P 解除 |
| GC assist、STW、MongoDB checkout 与命令、PFCP RTT/重发、SBI 两端等待 | 判断慢请求来自运行时、业务队列或外部依赖。dbtrace 的包围时长还包含客户端等待和恢复调度，不能视作纯 MongoDB 执行 |
| 端点间到达率差异、实际可分流比例、新实例启动时间、故障和排空计数 | 区分单实例过热、分流失衡、所有实例过载。扩副本决策必须额外具备这些数据 |

精确到关键请求时，在隔离压测中做几秒 Go execution trace，用 task/region 标记选定阶段，结合 handler 启动、worker 时间、下游调用做关联。只计算关键路径上相关 G 的 runnable 区间并集，移除嵌套调用的重复区间。共享连接的读帧 G 同时服务多个请求，只能报告可观察的重叠。在线用进程分布和业务阶段联合预警，离线检验预警是否预测了动作收益。

### 3.5 GC 和内存

| 观察量 | 来源与作用 |
|---|---|
| 存活堆 L、堆目标、分配率、自动/强制 GC | `/gc/heap/live:bytes`、`/gc/heap/goal:bytes`、`Δ/gc/heap/allocs:bytes`、`/gc/cycles/{automatic,forced,total}:gc-cycles`。分别看每秒速率、每千次成功过程代价 |
| 根集估计与运行时占用 | `/gc/scan/stack:bytes + /gc/scan/globals:bytes` 近似根集。`Mgo = /memory/classes/total:bytes − /memory/classes/heap/released:bytes`。再记录 `/memory/classes/heap/objects:bytes` |
| 实际代价 | `/cpu/classes/gc/mark/assist:cpu-seconds`、`/cpu/classes/gc/total:cpu-seconds`、`/sched/pauses/total/gc:seconds`。用同类 CPU 计数的增量比较，如 `Δgc_total / (Δtotal − Δidle)`，分母太小时忽略，另报容器实测核秒 |
| 保护信号 | `/gc/limiter/last-enabled:gc-cycle` 是否前进、实际 GOGC 与软上限、容器 `memory.current/max/events`、节点 MemAvailable、memory PSI、kubelet MemoryPressure。区分 Go 管理内存、RSS、容器计费和整机余量 |

GC 频率高只说明回收轮次多。分配率、存活集、软上限和强制 GC 都可能造成该结果。只有 GC CPU、前台 assist、暂停或每成功请求成本有明显损失，且内存换 CPU 有收益时才扩大堆目标。P 变化会影响并行标记与调度，不能预设 P 越大必然 GC 越多。

<a id="policy"></a>
## 4. 决策与控制

### 4.1 把总请求量换成各 NF 的工作量

令 `λr, λs` 为独立注册和会话建立的实际新请求率。对每个 NF、调用边、操作 e，短时抽样得到各类过程平均访问次数 `v[r,e], v[s,e]`。按部署版本、缓存状态与负载区间维护标定表。

```text
预测调用率 λe = λr × v[r,e] + λs × v[s,e] + 后台调用率 + 额外重试率
预测 CPU 核数 ≈ Σ(各操作调用率 × 该操作本地 CPU 秒/次) + 基础消耗
```

若访问次数已含重试，不能再加一次。优先使用实测边流量校正，偏差大则降低预测置信度。CPU 秒可由控制负载组合的增量实验估计，不能用包含下游等待的 RPC 墙钟时长。内存还需输入活跃 UE、PDU 会话、订阅和缓存数量，避免速率下降后立即回收存量状态所需内存。

- **REG 上升**时，优先查看 AMF 的 NGAP worker 队列、认证链 AMF→AUSF→UDM→UDR、订阅数据与策略调用。部分步骤可重复访问 UDR。
- **PDU 上升**时，检查 AMF→SMF、SMF 与 UDM/PCF 的访问和 SMF→UPF 的 PFCP 等待。若慢在 N4，继续加 SBI 连接帮助有限。
- **混合比例变化**时，对共享 NF 合并容量预测，但保留每类的独立 SLO。按抽样过程还原实际关键路径，串行阶段计自身耗时，重叠区间按依赖关系取完成时刻。不要把各 NF 的 p99 相加。低占比业务样本不足时不牺牲它做缩容实验。

**优化顺序**　先约束两类时延、成功率、节点安全余量及协议正确性。给定负载下，在可行配置中减少每个成功过程消耗的核秒、驻留内存与连接开销，计入监控和副本自身成本。两种业务代价不同，比较不同策略时固定请求构成或分别归一化。容量实验固定节点预算和混合比例，寻找两类都达标的最大持续到达率，另报成功吞吐、峰值活跃 UE 和过载恢复时间。若无可行配置，报告容量缺口并触发现有过载保护，不能靠丢弃请求改善 p99。

### 4.2 如何确定阈值

对每个版本和典型流量组合，用固定配置阶梯压测，观察 SLO 开始恶化前的局部指标。再把某个动作单独升降一档，标记它是否改善了目标过程且未伤及另一类。在独立负载序列上评估该指标能提前多久预警、有多少次误触发、漏掉多少次有益调整。用这些结果定义各 NF 或边的高、低阈值与有效最小收益。一个跨所有 NF 的固定微秒数缺乏依据。

第一轮可用 `max(p99_REG/SLO_REG, p99_PDU/SLO_PDU)` 作为时延风险，另设失败率、积压和节点压力的独立触发条件。示例用 0.85 预警、低于 0.65 并稳定 2–5 分钟才回收。可按 3 个互不重叠的 5 s 窗中至少 2 个超局部高阈值启动常规动作。突发或预测会在准备完成前违约时，直接切已验证安全档或提前预热。不等三个窗口。上述数字只用于试验初始化，须由误报漏报和 SLO 目标替换。

### 4.3 诊断表与动作

| 观察到的联合现象 | 先做的动作 | 何时停止或改判 |
|---|---|---|
| 一条边 M2−M 高，或服务端帧交接/派发拥堵且成对样本同向升高，其他边、双方调度和下游稳定 | 只加该源到该目的地一档 C。观察实际 socket 和分流 | 排队下降但业务无收益、重拨增加或下游恶化，回退。只有 RPC 慢时先查业务和 DB |
| 同一 NF 多条边变慢，runnable 尾部升高，实际用核接近 P，节点和 quota 有余量，锁/GC/IO 低 | 试相邻更大 P，验证本地与端到端时延 | 加 P 不能缩短关键阶段或提高有效吞吐时回退，不连续上调 |
| P 远高于实际并行需求，低节流，调度或同步开销高，历史相邻小档更优 | 试小一档 P，同时观察积压、GC、核秒和两类 p99 | 队列增长或尾时延恶化即恢复。仅凭低 CPU 不足以降 P |
| GC assist 与分配率升高，尾时延或核秒受损，节点有可分配内存 | 提高该进程堆目标或 B，保持其他动作不变 | 软限制已在压低堆目标时只加 GOGC 可能无效。压力上升先保节点 |
| P 邻域无益、边和 GC 可接受，单实例仍排队且存在可分离流量、节点有余量 | 先纠正流量偏斜。确认容量不足后预热一个合格副本 | 新实例不接流量、DB 变慢、旧 owner 不可迁移或整机无余量则停止 |
| CPU PSI 普遍高、多个 NF 同时恶化、quota 节流或 DB/PFCP 先慢 | 定位共享瓶颈，停止该节点的盲目扩容。可跨节点时选择有余量节点 | 无可用节点时给出容量告警和受影响业务，采用已批准的接入保护 |

**没有固定的 C→P→R 顺序。** 同一节点同一关键路径首版只做一种性能试验。预计扩容需要很久时可提前预留、预热，标记这段窗口不可归因。过载时优先恢复可用配置，暂停未知动作。下调动作逐一进行，若收益相近优先撤销占用稀缺资源最多的变更。

### 4.4 连接池和 P 如何在线调整

**C**　把固定数组替换为按端点维护的池，每个槽一份独立 Transport。候选可从 1、2、4、8 开始。增加时复用既有槽并惰性建连或有限预热，通过原子快照切换。减少时先让被移除的槽停止接新流，维持在途计数直至响应 body EOF/Close 或请求失败，排空后只关闭该端点的空闲连接。控制面不可强杀活跃流。现有 h2c 服务端 500 ms idle timeout 在低负载下可能引发重连。若目标是硬限制物理 socket 数，要另外实现每端点的连接管理和流准入，测量新引入的排队，不直接切换 Strict 模式。

**P**　用压测按 NF、负载、混合比例、CPU 边界和副本数建立候选表，粗扫后只在相邻档位查找。记录容器 CPU 上限、cpuset、affinity 和节点余量，允许小范围实验验证配额对应的 P，不能把 CPU request 当成并行度上限。以同等 SLA 下成本较低且稳定的档位为工作点，不宣称全局最优。只在值有变化时调用 `runtime.GOMAXPROCS(p)`，避开在请求处理函数内频繁修改。Go 1.25 手动设 P 会关闭默认自动更新，控制器接管后需处理 quota/affinity 变化。退出托管时区分恢复初始显式 P 与用 `runtime.SetDefaultGOMAXPROCS()` 恢复运行时默认。

### 4.5 没有每 Pod 内存 limit 时，如何实现 70% 和 GC 调节

**先分预算，后调 GOGC**。下面将 70% 明确定义为每个实例总预算的候选堆目标比例。每个实例有独立的 B，控制器先保留系统、非受管服务和突发空间。不能让每个 NF 都按整机内存的 70% 计算。

```text
Mpool = 节点物理内存 − 系统及 K8s 预留 − 非受管工作负载预算 − 安全及扩容预留
F_i   = 实例 i 的最低存活预算，覆盖存活堆、堆外、运行时和最低分配余量
B_i   = F_i + (Mpool − ΣF) × w_i / Σw              仅在 ΣF ≤ Mpool 时分配
ΣB_i ≤ Mpool
```

资源预留口径须互斥。若从 Node Allocatable 开始，不重复扣已预留的系统部分。首版 w 可取平滑分配速率加正的最小权重，后续根据额外内存可节约的 GC CPU 和关键路径收益调整。无需求的实例设上界并将剩余退回。新副本需先占预算，旧实例释放得到确认后再分配，不能假设下调软上限会立即释放 RSS。无容器硬限制时 B 只是协调预算。另用 MemAvailable、PSI、实际 cgroup 用量和节点驱逐阈值限制增长。若最低预算都放不下，暂停扩容和试探，告警并重新放置或降低准入。

```text
X_i      = 非 Go 管理内存及误差预留
Bgo_i    = min(B_i, 有限的容器上限如存在) − X_i
O_i      = 保守估计的 Go 非对象内存和缓冲，可参考 Mgo − heap_objects 的近期高位
H_i      = min(0.70 × B_i, Bgo_i − O_i)           候选堆目标
L_i      = 最近完成 GC 的 live heap
Roots_i  ≈ scan_stack + scan_globals
GOGC_raw = 100 × (H_i − L_i) / (L_i + Roots_i)
```

本地执行器用 `debug.SetMemoryLimit(Bgo_i)` 设 Go 运行时软上限，并把有效 `GOGC_raw` 平滑、限制单次幅度和上下界后交给 `debug.SetGCPercent`。这是基于 Go 堆目标公式的近似逆推，最终以实际 `heap/goal`、assist 和内存压力验证。该目标影响 GC 节奏，无法指定下一轮的精确启动时间。若拟设置的预算非正、尚无有效 live、原有限制更严格，或 H≤L，进入保守路径，保留有效保护值并请求重算。绝不把负的计算结果直接传给 SetGCPercent。有效存活集已接近上限时持续下压会造成 GC 抖动，应申请预算或停止接新负荷。

**算例**　假设 B=2,000 MiB，扣除外部与非对象预留后仍允许 1,400 MiB 的堆，L=600 MiB，Roots≈40 MiB。则候选 GOGC 为 125。若实际部署时 GC CPU 已很低，不必为了用足 70% 主动扩大堆。该例不代表当前任何 NF 的测量值。

**如何响应 GC 结束**　不修改 Go runtime 时，建议后台检查 `/gc/cycles/total:gc-cycles` 是否前进，用最新一轮数据合并更新。高频 GC 下会跳过中间轮次。finalizer 也没有严格逐轮准时执行保证。若要比较字节 gctuner，将其作为可替换的本地执行器单独实验，由控制器提供每实例阈值，同一进程只有一个 GOGC 写入者。常规调节设死区和最小间隔，紧急内存收紧立即生效，不能等到下次 GC。失联时禁止放宽预算。既有 `GOGC=off`、强制 GC 脚本或其他自动调优库必须在启动时识别并隔离。

### 4.6 哪些情况下才扩副本

先通过同等流量组合的测试求每个实例在可用 P、C、B 下的安全服务率 `μ_safe`。若实例同质且能均匀分流，可用下式估算需要的总服务实例数。

```text
预估新负载 = 当前可分流到达率 + 正向增长率 × 启动至有效承载的 p95 时间
R_need     = ceil(预估新负载 / μ_safe)
```

μ_safe 已含安全余量。UDR 读池只计算白名单读操作，若原 UDR 也承担部分读流量，先扣掉其在保留写容量后的安全余量。异构副本按实际可用容量逐项相加。初期每次加一个，达到就绪、承载和稳定三个条件才评估下一步。回收前模拟去掉一个实例后的负载并留出突发余量。

**关键判据是增加进程是否有增量容量**。在相同节点上比较单实例和多实例，先保持总 CPU 预算、总内存、总 DB 池及总连接能力近似相等，再分别测试允许使用额外空闲资源的场景。若固定预算下调度和端到端尾时延都改善，可以支持“拆分进程有益”的判断。若只有增加实际核数才有收益，应把增益归为额外 CPU 容量。若节点已饱和，多一个 Go runtime 还可能加重抢占、GC 和缓存开销。

### 4.7 控制器每一轮具体做什么

管理面每秒收快照，按第 3.2 节不同周期判断哪些动作到了评估时间。每个试验保存基线、命中证据、负载区间、配置世代、执行截止时间和验证截止时间。首版单机只允许一个影响性能的在途试验，避免两条不同边通过共享 CPU 或内存相互影响。

```text
节点已危险或发生错路       → 先保护内存和业务归属，终止性能试验，保留安全配置
数据过期、版本不符         → 冻结新动作，重新建立快照，失联实例继续占预算
有在途动作且尚未确认       → 读回实际状态，超时后对账，不能盲目重复加一
已生效但正在热身           → 核实实际流量和资源，暂不比较收益
进入验证期                 → 若业务恶化则撤回。负载变档则停止归因
样本充分且负载可比         → 达到目标才提交，收益不足则撤回并记录冷却期
没有在途动作且有风险       → 选出受影响最大的过程，定位可缓解的关键阶段
没有风险且持续有余量       → 从最昂贵且可安全回收的候选中试一项
其他                       → 保持
```

候选不止一个时，先剔除违反预算、路由约束或冷却时间的动作。若预计短期会违约，优先选能在违约前生效且有同类负载收益记录的动作。若都有足够时间，优先选历史上能最大程度降低最差一类 SLO 风险的动作，收益相近时选成本小、可快速撤回的动作。若没有证据支持任何动作，输出待核查的瓶颈与缺失证据，触发短时诊断。验证期到期仍缺样本时，停止探索并回到当前负载已验证的安全配置，保留应急保护，不能无期限处于试验中。

**记录示例**　一次 UDM→UDR 连接调整记录源实例、目标端点、旧档和新档、前后 REG/PDU 发起率、两类按时成功率与 p99、写头及帧交接等待、实际 socket 变化和回退原因。若检测到流量已从注册为主转成会话为主，保留这段数据用于分析，但不更新原注册档的推荐配置。

<a id="rollout"></a>
## 5. 实施路线与验收

### 5.1 历史数据已经能排除两条简单规则

**排队少了，时延未必更短。** [历史未派发请求分析](../../analysis/req_recv_queue_20260905/report_zh.md) 的 RQ1000、UDM→UDR、未截尾单次请求统计如下。积压指本次请求写完时，同一 socket 上还有其他请求写完但尚未到服务端派发点。它需要两端记录配对，适合作校准。

| 连接配置 | 有其他未派发请求 | 平均其他未派发数 | 写完到准备派发的平均间隔 |
|---:|---:|---:|---:|
| 4 | 31.16% | 0.625 | 0.3534 ms |
| 8 | 19.65% | 0.348 | 0.4062 ms |

[另一组按 UE 累加的对照](../../analysis/t4_t5_20260905/analysis_zh.md) 在 RQ1600 下，UDM→UDR 同一时间段由 1 槽的 57.177 降到 8 槽的 10.975 ms/UE。该分析筛除了最高 2% 的 UE，不能用作 SLA p99，也不能与上一表的单请求均值相除。两例共同支持按负载和边做调整，再用业务结果复核。

**HTTP 变慢也可能与 P 有关。** [历史 GOMAXPROCS 对照](../../analysis/maxprocs_20261012/report_zh.md) 中，readFrameCh 容量固定为 1，AMF 固定 128，其他 NF 一起变化。以下为注册均值，单位 ms/UE。

| 组别 | 其他 NF 取 128 | 取 64 | 取 32 |
|---|---:|---:|---:|
| RQ200 注册 | 30.34 | 30.64 | 31.23 |
| RQ1800 注册 | 124.60 | 100.76 | 87.14 |
| RQ1800 的 HTTP 分量 | 48.53 | 35.54 | 29.20 |

这些结果不能识别某个 NF 的最优 P。当前代码 `readFrameCh` 已改回无缓冲，不能照搬过去的阈值。下一轮实验应固定其他 NF，仅改变 UDM 或 UDR 一个进程的 P。

### 5.2 建议的开发顺序

| 阶段 | 改什么 | 进入下一阶段的依据 |
|---|---|---|
| 0　建立可复现基线 | 导出 Helm 实际生效配置、Pod imageID、版本、资源边界、真实连接、worker、GC 和调试开关，固定压测器与数据集 | 能复现两类过程的速率、成功率、分位数和资源消耗，确认冷启动与稳态 |
| 1　只观测 | AMF 与压测器补过程成败。UDM→UDR 加轻量收发信号，三进程导出调度桶、GC、cgroup。控制器只记录建议 | 采样与短时全量诊断对齐，丢失率、误判率和开销可接受。数据缺失不产生危险动作 |
| 2　先闭合一条边 | 固定副本、P 和 GC，动态改变 UDM→UDR 槽数，测试重连、取消、长 body、回滚 | 实际连接可核对，无流中断，在独立测试负载上有稳定收益，在无收益时能撤销 |
| 3　接入 P 和内存 | 先逐进程扫 P，再固定 P 做按预算 GC。最后做 C×P 和 P×GC 的交互实验 | 节点安全、无 GC 抖动，能说明改善来自哪个动作。动态策略与每负载最佳固定档比较 |
| 4　启用只读副本 | 接入 UDR 读池、路由版本、预热、排空与失败恢复 | 写、订阅、回调无错路，真实读份额达到预期，MongoDB 未过载，总体容量或单位成本改善 |
| 5　扩展到多节点和有状态角色 | 在身份、绑定、协议、分配器与故障恢复测试通过的角色上逐个放开 | 新负载能分走，旧流程不中断。每个角色支持单独停用自动调节 |

### 5.3 实验和停止条件

- **负载矩阵**。固定总速率切换 REG/PDU 比例，固定比例做升降阶梯、尖峰、持续高压和低负载回收。覆盖冷/热缓存、不同活跃 UE、单/多 gNB，固定版本和数据库初始条件。按独立运行随机交错顺序，报告运行间置信区间。
- **监控代价**。对比同构建的最小埋点基线、仅进程/节点聚合、再加 HTTP 采样、最后接只读控制器。单独保留现有全量日志版本作校准。比较系统总 CPU 核秒/成功过程、内存、p99、最大达标速率、采集带宽和样本丢失。可先将增量 CPU ≤2%、p99 回归 ≤3% 设为实验验收目标，需用重复试验确认，当前无达标实测值。
- **诊断精度**。将“加一档是否让过程 SLO 风险显著下降或安全容量显著上升”作为真值。分别测试仅 socket、仅客户端等待、客户端加服务端等待、再加双方调度和 DB 排除项。画出误报、漏报、提前量和采集成本之间的关系。若两种方法收益相近，采用开销更小的组合。
- **控制收益**。对照现有固定配置、重新标定的固定配置、仅调 C、仅调 P、仅调 GC、仅调合格副本和联合策略。记录达标吞吐、违约窗口比例、尾部、超时、拒绝、核秒、内存峰值、socket 峰值、动作次数和恢复时间。以相同业务比例和资源边界比较。
- **失败处理**。演练控制器重启、Pod 重启换 UID、延迟 ACK、端点失效、数据库变慢、GC 压力及扩容后无流量。失败率突增、内存危险、路由错误或存量上下文受损时停止实验，恢复安全策略。回退新副本先撤新流量并排空。若新实例已拥有状态，不可用强制删除代替回退。

<a id="sources"></a>
## 6. 设计依据与代码定位

### 6.1 七篇论文各自解决了什么

页码为所给 PDF 文件中的页序，含封面。以下为设计借鉴，free5GC 策略和实验参数为本文建议。

| 论文与定位 | 可迁移的方法 | 对本设计的取舍 |
|---|---|---|
| [ATOM](../../../paper_reading/microservice/ATOM-ICDCS19.pdf) · 第 5 页图 6 | 监测、分析、规划、执行共享模型和历史配置。业务组合决定各服务需求 | 保留访问次数和组合模型，以开放到达率代替已知闭环用户数，暂不在线求解完整 LQN |
| [Sinan](../../../paper_reading/microservice/sinan-ASPLOS21.pdf) · 第 6 页图 8、§4.1 | 中央调度、每节点执行和预测，结合当前时延与后续违约风险 | 节点与进程提供局部信息，控制器做短期预测。保留实例偏斜，初期不训练 CNN 和提升树 |
| [PEMA](../../../paper_reading/microservice/PEMA-HDPC22.pdf) · 第 5–6 页、§3.2–3.3 | 从可达标配置开始，依 SLO 余量逐步回收，结合 CPU 与节流避开瓶颈 | 回收比扩容审慎。每 NF 单独校准，P 和连接的收益可能非单调 |
| [µConAdapter](../../../paper_reading/microservice/uconadapter-socc23.pdf) · 第 7–8 页图 6、§4 | 识别关键服务，独立调软件并发，同时与硬件扩缩配合 | 最接近四类控制量的组织方式。采用不同控制周期和统一仲裁，初期不做在线 DQN 探索 |
| [µTune](../../../paper_reading/microservice/utune-OSDI18.pdf) · 第 6–7 页图 5、§4 | 离线标定不同负载下的线程配置，在线快速检测负载和切换，保留在途处理 | 建立 P 与连接档位表，切换后排空旧池。线程池大小与 Go 的 P 语义不同 |
| [SHOWAR](../../../paper_reading/microservice/SHOWAR-SOCC21.pdf) · 第 8 页图 3、§3.4–4 | K8s 水平与垂直扩缩联动，考虑共置时不同服务的资源竞争 | 单机先做节点预算，扩到多机再加入放置策略。避免让所有 NF 同时追逐同一块空闲资源 |
| [FIRM](../../../paper_reading/microservice/FIRM-OSDI21.pdf) · 第 6 页图 6、§3 | 从动态关键路径定位关键实例，再选择缓解措施 | 按业务过程做稀疏关联和关键路径校准，常态只传聚合数据。所给文件封面为 OSDI 2020 |

### 6.2 在本分支从哪里接入

以下链接相对本文所在位置。行号对应本次检查的源码。工作区的压测器、分析目录、部署脚本和论文在 NF 仓库外，单独克隆 NF 仓库不会包含它们。

| 项目 | 代码依据及需要处理的差距 |
|---|---|
| 部署与镜像 | [Helm 脚本](../../cloudlab/K8s/Free5gc_K8s_Setup.sh#L238) 第 238–242、302–305、442–445 行设置 UDR Mongo 池并上传部分 P 配置，上传不代表生效。若沿用 minPoolSize=200、maxPoolSize=1000、maxConnecting=10，要核算副本总池额度。[工作区镜像覆盖](../../free5gc-all-custom.yaml) 指向含 8HTTP 的旧标签，不能当作集群当前状态 |
| 构建 | [Dockerfile.custom](../Build/Dockerfile.custom#L37) 校验九个 NF 的本地 xnet。以 [AMF go.mod](../NFs/amf/go.mod#L3) 为例，Go 指令 1.25.5，openapi 来自模块依赖。不能只修改旁边的 openapi 副本。还要核对实际编译器和镜像 |
| 池与客户端 | [UDM→UDR client](../NFs/udm/internal/sbi/consumer/udr_service.go#L46) 注入共享 HTTP client。[transport](../NFs/udm/internal/accesslog/httptransport.go#L119) 固定 1 槽，按协议和 host:port 轮询。[底层连接池](../xnet/http2/client_conn_pool.go#L76) 可增开连接。[写头打点](../xnet/http2/transport.go#L1459) 第 1459–1550 行。[采样门控](../xnet/http2/instrument_client.go#L98) 需脱离全量日志 |
| 服务端 | [server.go](../xnet/http2/server.go#L463) 第 463、880–896、1024–1038、2456–2504 行对应无缓冲通道、交接与 handler。响应头 [W 定义](../xnet/http2/instrument_server.go#L181)。[h2c 接线](../NFs/amf/internal/sbi/server.go#L220) 仅在已验证协议路径使用，HTTPS 需另检 |
| 调度、队列与日志 | [schedstat](../NFs/amf/internal/accesslog/schedstat.go#L43) 只保留摘要。[worker](../NFs/amf/internal/ngap/scheduler.go#L107) 至第 201 行展示 Submit 和默认 worker 数，其默认值按 NumCPU×60 并封顶 10000，不随 P 同步变化。[profiling](../NFs/amf/cmd/main.go#L62) 与 [accesslog](../NFs/amf/internal/accesslog/accesslog.go#L49) 需区分实验和常态。可复用 [Prometheus 接线](../NFs/amf/pkg/service/init.go#L81)，现有 [GMM 状态桶](../NFs/amf/internal/metrics/business/states.go#L50) 无法代替完整过程 |
| 业务时间 | [REG](../../PacketRusher_TYCustom/internal/common/reglog/reglog.go#L10)、[PDU](../../PacketRusher_TYCustom/internal/common/pdulog/pdulog.go#L4)、[分阶段压测](../../PacketRusher_TYCustom/internal/templates/test-multi-ues-in-queue.go#L267)。线上结合 [GMM](../NFs/amf/internal/gmm/handler.go#L380) 第 43、222、380、2226 行与 [NGAP](../NFs/amf/internal/ngap/handler.go#L616) 第 616、963 行 |
| 发现与读池 | [发现缓存](../NFs/amf/internal/disccache/disccache.go#L40)、[UDM 选择首实例](../NFs/udm/internal/sbi/consumer/nrf_service.go#L125)、[UE 缓存 URI](../NFs/udm/internal/sbi/consumer/udr_service.go#L56)、[UDM 调用位置](../NFs/udm/internal/sbi/processor/subscriber_data_management.go#L40)、[QueryAmData](../NFs/udr/internal/sbi/processor/access_and_mobility_subscription_data_document.go#L22)、[QuerySmData](../NFs/udr/internal/sbi/processor/session_management_subscription_data.go#L28)、[数据库调用包围计时](../NFs/udr/internal/dbtrace/dbtrace.go#L48) |
| 生命周期与状态 | [UDR 启停](../NFs/udr/pkg/service/init.go#L186)、[实例 ID](../NFs/udr/pkg/factory/config.go#L112)、[UDR 订阅](../NFs/udr/internal/context/context.go#L60)、[AMF 本地状态](../NFs/amf/internal/context/context.go#L52)、[鉴权确认链接](../NFs/amf/internal/sbi/consumer/ausf_service.go#L114)、[SMF 绑定](../NFs/amf/internal/sbi/consumer/smf_service.go#L474)、[SMF 会话](../NFs/smf/internal/context/sm_context.go#L511) |

### 6.3 实现语义核对

- [Go 1.25.5 runtime/metrics 指标定义](https://pkg.go.dev/runtime/metrics@go1.25.5) 和 [调度采样源码](https://github.com/golang/go/blob/go1.25.5/src/runtime/proc.go#L1238-L1294) 给出直方图与采样语义。手动接管和释放 P 参见 [GOMAXPROCS](https://pkg.go.dev/runtime@go1.25.5#GOMAXPROCS) 与 [SetDefaultGOMAXPROCS](https://pkg.go.dev/runtime@go1.25.5#SetDefaultGOMAXPROCS)。
- [Go GC 指南](https://go.dev/doc/gc-guide) 给出包括根集的堆目标近似式。[runtime/debug](https://pkg.go.dev/runtime/debug@go1.25.5#SetMemoryLimit) 说明软限制覆盖范围。[字节 gctuner](https://pkg.go.dev/github.com/bytedance/gopkg@v0.1.4/util/gctuner) 提供按堆阈值调节的参考，[finalizer 语义](https://pkg.go.dev/runtime@go1.25.5#SetFinalizer) 不保证逐轮回调时机。
- Kubernetes 的 [Service 转发](https://kubernetes.io/docs/reference/networking/virtual-ips/)、[EndpointSlice 状态](https://kubernetes.io/docs/concepts/services-networking/endpoint-slices/)、[资源请求与限制](https://kubernetes.io/docs/concepts/configuration/manage-resources-containers/)、[副本管理](https://kubernetes.io/docs/concepts/workloads/autoscaling/horizontal-pod-autoscale/) 和 [StatefulSet](https://kubernetes.io/docs/concepts/workloads/controllers/statefulset/) 用来界定管理权限和生命周期。Linux [cgroup v2](https://www.kernel.org/doc/html/latest/admin-guide/cgroup-v2.html) 与 [PSI](https://docs.kernel.org/accounting/psi.html) 用来区分节流和节点压力。
