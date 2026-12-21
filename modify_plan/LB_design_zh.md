# Free5GC 按 UE 分配 NF 实例

适用代码为 Free5gc-TYcustom 的 `9544f93`。本文是设计建议，尚未实现。先验证 PacketRusher 的首次注册和首个 PDU 会话建立，假设每类 NF 都有本地 UE 状态，同一批实验的实例能力相同，每个 UE 只发起一次初始注册。重注册、跨 gNB 移动和故障接管需要单独验证。

**每个 UE 在每类 NF 上只选一次实例。** 例如 UE-1 可以依次使用 AMF-2、AUSF-1、UDM-2、UDR-1、PCF-2、SMF-1、CHF-2、UPF-1。任何调用方再次访问 UE-1 的 PCF 时都要到 PCF-2。扩容只改变新绑定的分配。

## 1. 先用两台 PCF 验证设计

保持一个 AMF、一个 SMF 和一个 UPF，启动两个 PCF。让 AMF 在注册时创建绑定，让 SMF 在 PDU 建立时只查询这条绑定。

```mermaid
sequenceDiagram
    participant A as AMF 内的 LB
    participant D as 共享绑定目录
    participant P as PCF-2
    participant S as SMF 内的 LB
    A->>D: 为 UE-1 分配 PCF
    D-->>A: 已记录 UE-1 → PCF-2
    A->>P: 创建 AM Policy
    P-->>A: 创建成功
    Note over A,S: 随后 UE-1 建立 PDU 会话
    S->>D: 查询 UE-1 的 PCF
    D-->>S: PCF-2
    S->>P: 创建 SM Policy
    P-->>S: 复用注册时的 AM Policy
```

这个测试能查出仅靠本地表无法解决的问题。即使 PCF-1 此时更空闲，SMF 也必须找到 PCF-2。[PCF 创建 SM Policy](../NFs/pcf/internal/sbi/processor/smpolicy.go#L51) 先按 SUPI 查询本地 UE，再按接入类型和服务网络查 [AM Policy](../NFs/pcf/internal/sbi/processor/smpolicy.go#L98)。若前一步落在别的实例，这里可能返回 `USER_UNKNOWN` 或 `POLICY_CONTEXT_DENIED`。

## 2. 模块边界

| 建议位置 | 职责 |
| --- | --- |
| `lb/agent` | 共用 Go 包，编入 Gateway 和各 NF。在发出请求前查本地绑定、筛选可用实例、按需访问目录，并返回具体实例的服务地址。 |
| `lb/directory` | 独立的 Go 服务。保存全局绑定、实例清单和负载。只有它能确认一条新绑定。NF 之间仍然直接发送 SBI 请求。 |
| `lb/ngapgw` | 终止 gNB 侧 SCTP，管理通往各 AMF 的 SCTP 关联、NG Setup 和 NGAP 双向路由。 |
| 现有 `autoscaler` | 决定副本数、GOMAXPROCS 和连接数。与目录复用实例身份和指标，缩容前请求排空。关闭自动调参后，LB 仍要工作。 |

参考 TEGRA 第 4.2.2 节的客户端 UELB 和第 5 节的共享信息机制。这里把所有 UE 相关调用都纳入绑定，实验版用单写入者保证并发首次选择一致。NRF 继续负责服务发现。目录只存路由信息，UE 的鉴权、策略和会话内容留在对应 NF。

首版可用单进程内存表和按 NF 类型划分的锁。目录进程要独立于经常重启或关闭的 autoscaler controller。单目录是可用性和性能风险。若目录丢失记录，停止接受新分配，从可信快照和在运行实例核对恢复，或结束本轮实验并同步重置。不能拿空表继续服务旧 UE。

### 目录与本地缓存

| 索引 | 值 | 写入时机 |
| --- | --- | --- |
| 实例类型、实例 ID、BootID | 可直达的 SBI 地址、能力、就绪状态、已绑定数、待确认数 | 实例启动、健康变化、分配与释放 |
| 实验批次、UE 标识、目标 NF 类型 | 实例 ID、BootID、版本、绑定状态 | 首个有权创建上下文的请求 |
| 实验批次、临时标识 | 正式 UE 标识或同一条内部 UE 记录 | UDM 获得 SUPI 后 |
| 实例及资源类型、资源 ID | 对应 UE 和实例 | 创建鉴权、策略、会话或订阅资源后 |

实例 ID 对 SBI 使用唯一的 `nfInstanceId`，对 UPF 使用独立的 PFCP Node ID。BootID 区分同一个 Pod 里的不同进程。地址只用于连接。为每个调用方缓存自己用过的绑定，并订阅相关实例的地址、就绪和排空变化。版本跳跃或重连时重新拉取快照，过期记录回目录确认。禁止把不同调用方、不同 API 名称放进同一目标 NF 的绑定键里。

可以直接复用 [AmfUe 的 UdmId、AusfId、PcfId 和各服务 URI](../NFs/amf/internal/context/amf_ue.go#L98)，补充启动代次和版本。AMF 第二次调用 PCF 时直接读本地记录。SMF 第一次访问该 UE 的 PCF 时才需要向目录查询。各 agent 可缓存下游的负载快照、提出候选顺序，最终分配以目录原子确认的结果为准。

### 三个接口足以启动 PCF 实验

1. `GetOrBind(ue, nfType, eligible)`。只允许创建上下文的步骤调用。目录在一次加锁期间检查旧绑定、选择合格实例、保存绑定并增加待确认计数。并发请求拿到同一结果。先完成这一步再发送业务请求。
2. `Lookup(ue, nfType)`。后续步骤只读。查不到时区分尚未创建、创建中、状态丢失。创建中可限时等待，其余情况返回明确错误。不能因为本地没命中就创建第二个上下文。
3. `Finish(binding, version, outcome)`。成功则待确认转为已绑定。明确未创建时撤回预留。结果不明时保持原归属并核查，避免跨实例重试。只有对应上下文确实清理完毕才能释放已确认绑定。重试必须幂等，旧版本的迟到释放不能删除新记录。

**首版负载定义为已绑定的 UE 数加正在分配的 UE 数。** 只在同类、可接新 UE、满足 PLMN、切片、DNN 和服务条件的实例间比较。同分轮转。对已有绑定只检查归属、实例身份和可服务性，排空中的实例继续处理原有 UE。目录在每次分配时立即计数，避免所有发送方在同一采样周期都选中同一个空闲 Pod。

对于所有用户只做一次注册的压测，已注册总数可能与当下处理压力偏离很大。第二轮可将分配标准改成在途 UE 流程数加预留数，按可用处理能力归一化，用调度等待和请求耗时验证。不要把 HTTP/2 连接数当作 UE 负载。单独记录目录每秒调用数、命中率和 p99 开销。

## 3. 从首次接入到 PDU 建立

### Gateway 怎样把一条 gNB 连接分给多个 AMF

1. 先部署一个 Gateway。每个 gNB 到 Gateway 有自己的 SCTP 关联，Gateway 给每个 `(gNB, AMF 实例)` 建立独立的后端关联。保存 NG Setup Request，逐个完成后端 NG Setup，检查服务能力一致。对一次前端 Setup 仅返回一次结果。扩容后给新 AMF 补做 Setup，成功后才能接这个 gNB 的新 UE。[AMF 的 Dispatch](../NFs/amf/internal/ngap/dispatcher.go#L41) 会丢弃新连接上的非 Setup 首包。
2. 对首次注册，Gateway 以 `(前端 SCTP 关联代次, RAN UE NGAP ID)` 查询。未命中才选 AMF，转发前就写入。一个 Gateway 可独立维护这部分分配和计数，无须每条 NGAP 都访问目录。已有 5G-S-TMSI 的接入需要查原归属，超出首轮首次注册实验。参见 [TS 38.413 第 9.2.5 节](https://www.etsi.org/deliver/etsi_ts/138400_138499/138413/17.10.00_60/ts_138413v171000p.pdf#page=158)。
3. 收到 AMF 首条带两侧 ID 的下行消息时，核对后端关联和 RAN ID，补记 AMF UE NGAP ID。后续按两侧 ID 查找并交叉校验，按原关联返回下行，包括 AMF 主动发起的消息。保持同一 UE 的消息顺序和 SCTP 流映射。未知的后续包不可触发新分配。
4. [现有 ExtractUEID](../NFs/amf/internal/ngap/ue_id_extractor.go#L57) 对首包取 RAN ID，对上行 NAS 取 AMF ID。抽出公共解析包，返回消息类型、两个独立可选的 ID 和 5G-S-TMSI。单个不区分类型的整数无法正确关联两者。NG Reset 等非 UE 消息单独处理，不能进入按 UE 选择的分支。
5. [AMF 的两个 ID 分配器](../NFs/amf/internal/context/context.go#L41) 都从 1 开始。对外表现为同一个逻辑 AMF 时，给各实例分配互不重叠的 AMF UE NGAP ID 号段。共用 GUAMI 时也要隔离 TMSI 号段。两副本实验可预分区，扩缩容时保持已发号段不变。确认老上下文已释放前不复用号段。

### SUCI 和 SUPI 如何接起来

首次注册的 Gateway 只处理 NGAP 路由。AMF 收到 SUCI 后，向目录登记自己是已选 AMF，不再做一次分配。Gateway 统计 AMF 分配时只计一次，不能再叠加目录的同一条记录。单轮首次注册可以用实验批次和 SUCI 做临时索引，AMF 到 AUSF、AUSF 到 UDM 两段都能拿到它。若输入已是 SUPI，直接使用正式索引。

在 [UDM 得到 SUPI](../NFs/udm/internal/sbi/processor/generate_auth_data.go#L125) 后、访问 UDR 前，将临时索引和 SUPI 原子关联到同一条路由记录，确认当前 UDM 与已选实例一致。保留临时索引供未结束的鉴权使用。这里仅合并路由，鉴权结果仍由原流程确认。若已有 SUPI 指向不同实例，停止新建并报告冲突，不能覆盖。这样后续 AMF 和 SMF 用 SUPI 查 UDM 时都会命中鉴权时的实例。

同一 SUPI 多次注册时 SUCI 可能变化。扩展到该场景前，应增加注册尝试 ID、旧上下文查找和冲突处置流程。日志只记录实验用匿名 UE 编号和路由版本。

### SBI 和 N4 的实例选择

下表中的“创建”都先检查是否已有绑定。请求方在自己的 UE 或会话上下文中缓存选择结果。接收方校验预期实例和启动代次，再执行有状态操作。普通响应沿原请求返回，回调属于新的请求，必须指定原实例。

| 请求路径 | 应做的选择 | 当前代码入口 |
| --- | --- | --- |
| AMF → AUSF | 用临时标识创建。确认请求和重同步回同一 AUSF。保留现有确认链接，检查其主机确实能直达该 Pod。 | [鉴权入口](../NFs/amf/internal/gmm/handler.go#L1682)、[PodUrl 生效条件](../NFs/ausf/internal/context/ausf_context_init.go#L55)、[AMF 解析确认链接](../NFs/amf/internal/sbi/consumer/ausf_service.go#L114) |
| AUSF → UDM | 用临时标识创建。给 GetUdmUrl 增加 UE 参数，保存选中 UDM 的 UEAU 地址，后续确认沿用。 | [现有选择](../NFs/ausf/internal/sbi/consumer/nrf_service.go#L231)、[调用与保存](../NFs/ausf/internal/sbi/processor/ue_authentication.go#L281) |
| AMF、SMF → UDM | 用 SUPI 查询鉴权时的 UDM。UEAU、UECM 和 SDM 可以使用不同服务 URI，但实例 ID 要一致。 | [AMF 选 UDM](../NFs/amf/internal/gmm/handler.go#L1013)、[另一个 SDM 入口](../NFs/amf/internal/sbi/consumer/nrf_service.go#L121)、[SMF 选 UDM](../NFs/smf/internal/sbi/consumer/nrf_service.go#L314) |
| UDM、PCF → UDR | UDM 先按 SUPI 创建，PCF 复用。已有的 ue.UdrUri 用作本地缓存，校验 BootID 和版本。 | [UDM 侧](../NFs/udm/internal/sbi/consumer/udr_service.go#L56)、[PCF 侧](../NFs/pcf/internal/sbi/processor/ampolicy.go#L341) |
| AMF、SMF → PCF | AMF 创建，SMF 只查。保留 BSF 时要检查返回实例与绑定一致，避免回退到任意 PCF。首选实例需同时支持 AM 和 SM 策略服务。 | [AMF 侧](../NFs/amf/internal/gmm/handler.go#L709)、[SMF 的 BSF 路径](../NFs/smf/internal/sbi/consumer/bsf_service.go#L158)、[NRF 回退](../NFs/smf/internal/sbi/consumer/nrf_service.go#L460) |
| AMF → SMF | 第一条建会话请求创建。首版每个 UE 固定一个 SMF。同步保存选中实例 ID、URI 和会话引用。当前 smfID 声明后在选择循环中没有赋值。 | [选择及保存](../NFs/amf/internal/sbi/consumer/smf_service.go#L142)、[后续按引用查询](../NFs/smf/internal/sbi/processor/pdu_session.go#L346) |
| SMF → AMF | 复用 AMF 发来的 ServingNfId，核对解析出的实例与目录一致。 | [AMF 发送](../NFs/amf/internal/sbi/consumer/smf_service.go#L225)、[SMF 定向查找](../NFs/smf/internal/sbi/consumer/nrf_service.go#L287) |
| AMF → NSSF、SMF → CHF | 在实际需要时分别创建，后续复用。计费资源的后续操作按已保存的引用路由。 | [NSSF](../NFs/amf/internal/sbi/consumer/nrf_service.go#L149)、[CHF](../NFs/smf/internal/sbi/consumer/nrf_service.go#L422) |
| 各 NF → NRF | 先保留单个 NRF。携带 UE 上下文且需保持归属的调用可走同一目录。注册、心跳和不携带 UE 的发现请求按实例或服务处理，没有 UE 身份时不构造虚假绑定。 | [发现请求和缓存](../NFs/amf/internal/sbi/consumer/nrf_service.go#L81) |
| SMF → UPF | 首版单 UPF。多 UPF 时由 SMF 从满足拓扑、切片、DNN 和 PFCP 关联条件的候选中为 UE 选择，存入 SMContext。后续按会话及对端 SEID 寻址。 | [选择 UPF 和地址](../NFs/smf/internal/context/user_plane_information.go#L875)、[SelectedUPF](../NFs/smf/internal/context/sm_context.go#L574) |

所有 NF 使用同一套库时，按角色启用功能即可。例如 UDR 可以只报告本实例的状态、校验接收请求和处理回调。UPF 用 N4 关联及会话识别对端，不必在每个用户面包上查目录。

## 4. 实现时要一起改的地方

### 选中实例以后必须能直达

- 各 Pod 发布唯一实例 ID、BootID 和可达的独立地址。NRF 的 NFProfile 提供能力及服务，目录以实例 ID 对接就绪信息。确认实际监听 IP、端口、TLS 名称与证书匹配，不能把同一个 ClusterIP 填给所有实例。回调、通知和资源 Location 也要指向拥有状态的 Pod。检查 [AMF 构造地址](../NFs/amf/internal/context/context.go#L485) 和 [SMF 策略通知地址](../NFs/smf/internal/sbi/consumer/pcf_service.go#L74)。
- [disccache](../NFs/amf/internal/disccache/disccache.go#L41) 的 TTL 为 20 分钟，原有键按单实例实验设计。缓存只存候选集合，保留影响候选范围的过滤条件。目录观察到实例增减或启动代次变化后，递增该 NF 类型的版本，并使相关发现缓存失效。新实例必须完成业务就绪检查及能力登记。旧绑定暂时不在发现结果里时，先核对目录，不能直接重选。
- [UDR 的启动顺序](../NFs/udr/pkg/service/init.go#L187) 是先注册 NRF、后连接 MongoDB 和启动 SBI。等数据库和 SBI 都可用再分流。多个 AMF 共用 GUAMI 时，还要检查 [PCF 按 GUAMI 去重的 AMF 状态订阅](../NFs/pcf/internal/sbi/processor/ampolicy.go#L272)，需要关注单实例状态时按实例身份分别订阅。
- 在 SBI consumer 知道 UE、操作类型和服务要求的地方选择目标，再创建或复用该地址的客户端。[现有 HTTP/2 选连接逻辑](../NFs/amf/internal/accesslog/httptransport.go#L277) 按 host 选择槽位，可以继续使用。旧实例退出或 IP 被复用时，清掉旧客户端、连接和指标。并发时不要原地改共享的 NFProfile、客户端 BasePath 或默认请求头。
- 参考 [AMF 引用本地模块](../NFs/amf/go.mod#L34) 的方式接入公共库。若 UPF 引用该库，还要让 [独立的 UPF 构建阶段](../Build/Dockerfile.custom) 复制对应目录。不能直接跨 Go 模块导入其他 NF 的 internal 包。

### SMF 的 UDM 选择必须按会话保存

[SMFContext.UDMProfile](../NFs/smf/internal/context/context.go#L47) 是进程共享字段。[发现函数](../NFs/smf/internal/sbi/consumer/nrf_service.go#L337) 写入它，[GetSmData 等调用](../NFs/smf/internal/sbi/consumer/udm_service.go#L188) 再从它读取。假设 UE-A 刚选了 UDM-1，UE-B 随即选了 UDM-2，UE-A 的下一次读取就可能拿到 UDM-2。即使用锁分别保护读和写，也无法表达两个不同的归属。

把 SelectedUDMProfile 放入 [每个 SMContext](../NFs/smf/internal/context/sm_context.go#L161)，和现有 SelectedPCFProfile 并列。在 [建立会话](../NFs/smf/internal/sbi/processor/pdu_session.go#L115) 时传入当前 SMContext，查到绑定后才继续。GetSmData、订阅、退订、UECM 注册及注销统一从该上下文取 URI。

### 扩 SMF 前先隔离 N4 和分配器

[UPF 接收 Association Setup](../NFs/upf/internal/pfcp/association.go#L27) 时，若同一个 Node ID 已经存在，会执行 [Reset 并删除原有关联的会话](../NFs/upf/internal/pfcp/node.go#L627)。每个 SMF 必须有独立、可回程的 N4 地址和 Node ID。共享同一 UPF 和地址域时，还要分开 [UE IP 地址池](../NFs/smf/internal/context/user_plane_information.go#L143) 和 [TEID 分配范围](../NFs/smf/internal/context/context.go#L260)，并按 PFCP 对端区分 SEID。先验证多 SMF 直连 UPF，首轮不引入 PFCP 代理。

### 对接现有 autoscaler

复用 [集群 Pod 清单](../autoscaler/controller/cluster.go#L45) 和 [agent 指标](../autoscaler/agent/agent.go#L142)。补充 nfInstanceId、业务就绪、当前在途请求、活跃上下文数和待释放数。实例清单可以由目录独立维护，让 autoscaler 关闭时 LB 仍可运行。现有 [受管 NF 清单](../autoscaler/controller/config.go#L21) 不含 UPF 和新 Gateway。

先验证手动扩容，再接自动扩容。新增 Pod 就绪后，检查它是否真的收到新 UE。缩容要先停止该实例接收新绑定，继续服务旧绑定，等目录绑定数、实际业务上下文数和在途请求都为零，再断开后端关联并移除指定实例。超时取消缩容。也要防止实际删除了另一个有状态的 Pod。

当前 [缩容判断](../autoscaler/controller/instances.go#L124) 看 AMF 的 NGAP 连接数。Gateway 常驻连接后，该数字不能代表 UE 数。[现有停止流程](../autoscaler/agent/drain.go#L16) 只等待 HTTP 请求安静下来，无法证明 UE 上下文已释放。实验只有 REG 和 PDU 建立时，保留所有已有绑定到本轮结束，关闭自动缩容。后续支持释放时，PDU Release 只清会话资源，不能连同仍有效的注册绑定一起清掉。

## 5. 实验顺序与验收

| 步骤 | 测试 | 通过条件 |
| --- | --- | --- |
| 1 | 单元测试。并发申请同一个 UE 的 PCF、重复确认、迟到释放、分配途中排空 | 只有一个归属和一份计数。排空实例不接新绑定。旧版本请求无法删掉新绑定。 |
| 2 | 单 AMF、单 SMF、双 PCF。注册后改变两个 PCF 的负载，再建立 PDU | 每个成功 UE 的 AM Policy 和 SM Policy 落在同一进程。两个 PCF 都收到新 UE。 |
| 3 | 逐个扩 AUSF、UDM、UDR、CHF 和 NSSF。交错发起不同 UE 的注册与 PDU | 鉴权确认命中原 AUSF。AUSF、AMF、SMF 选中的 UDM 一致，UDM 和 PCF 访问相同的 UDR。 |
| 4 | 单 gNB、单 Gateway、双 AMF。加入第二个 gNB，故意复用相同 RAN ID，再动态新增 AMF | 同一 gNB 的不同 UE 可落到不同 AMF。相同 RAN ID 不串线。原 UE 归属不变，新 AMF 在完成 Setup 后收到新 UE。 |
| 5 | 双 SMF、同一 UPF。先建立一批会话，再上线第二个 SMF | 原 PFCP 会话保留，UE IP 和同一接收端的 TEID 不冲突，回调到原实例。 |
| 6 | 压测、实例重启和目录失联 | 对比单实例基线的 REG/PDU 成功率、p50/p95/p99、目录调用量及各实例新建数。同一 UE 同一 NF 同一有效期出现多个归属的次数必须为零。故障时明确报告状态丢失，不能把原 UE 静默改派。 |

每条路由日志至少关联实验批次、匿名 UE 编号、操作、目标 NF、实例 ID、BootID、绑定版本、创建或复用、耗时和结果。在目标端独立记录实际处理实例，和调用方选择结果交叉核验。只有这样才能发现普通 Service 二次分流以及回调地址错误。
