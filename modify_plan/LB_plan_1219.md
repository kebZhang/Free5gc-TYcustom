# 负载均衡（LB）：N2 gateway + 按 UE 绑定 NF instance（1219）

> **状态：第 4 版（12-19），代码已按本文实现（12-19，未提交，未上集群），代码标记 `[LB 1219]`；实现时和本文不同的 3 处见第 18 节。** 基于 Free5gc-TYcustom `9544f93`。
> 本文取代同目录 `LB_design_zh.md` 里与之冲突的部分：那份用"共享绑定目录"决定 UE 用哪个 instance，本文改为 **AMF 一次定好链路，用请求头逐跳传给下游**，不再需要目录服务。
>
> **第 4 版的改动（你 12-19 定的，见 1.2 节 E22–E27）**：AMF 的 NGAP 调度器不再会被 gateway 连接锁成单 worker（6.1 节）；gateway 拦下单个 AMF 发的 AMF Status Indication（5.4 节）；gateway 和 LB 不新增时延和瓶颈的具体做法（5.6、6.1、7.1、7.2 节）；编译问题的处理（第 17 节）；新增 gateway 和 LB 的时延日志（第 16 节）。帧头从 5 字节改为 21 字节（5.2 节）。第 4 版后续补充（12-19）：gateway 非阻塞发送 + 按 AMF 的积压队列、关 Nagle、自己封 SCTP 收发（5.6 节 P3、P8、P9）；日志加内核收包时间 `kin`、说明全部异步写、按 instance 列出 LB 的每项开销记在哪（16.0–16.5 节）。换链路后的 UE 状态、选择时的本地修正、扩容只对新 UE 有效这三件本版不处理（R19–R21）。
> 第 3 版的改动（你 12-19 定的，见 1.2 节 E12–E15）：CHF 按 UE 选；缩容改为"标 retiring 后等一个可配置的超时（默认 5 s）就删 pod"；**SMF 本版要扩容，UPF 不扩容**，按你给的 SMF 规则写进第 14 节；SMF 按 UE 选。
> 第 2 版的改动：链路不用版本号；选 CPU 最低，刷新周期放进 yaml；AMF 编号由 gateway 的 HELLO 分配；非 UE 回复的处理；CHF 加入 LB；一个总开关；开 LB 时 controller 必须运行；所有 NF 注册 pod IP。
>
> 文中的标记：
> - 没有标记 = 你给的设计；
> - **【补充】** = 设计里没写、但不定下来就没法写代码，我先给了一个默认做法；
> - **【风险】** = 按你的决定实现，但实现或实验时需要注意的地方；
> - **【实现时确认】** = 我没能在代码里核实，写代码时先查。
>
> 代码里的新改动统一标 `[LB 1219]`。改原有选择逻辑时**保留原代码作为退路**（LB 关闭时走原来的 NRF 选法），不删除。

---

## 0. 一页总结

| 项 | 内容 |
|---|---|
| 总开关 | `autoscaler.yaml` 的 `lb.enabled`（第 9 节）。关闭时所有 NF 的行为和现在一样，PacketRusher 直连 AMF |
| 新组件 | **n2gw**（N2 gateway）：gNB 只连它；它和每个 AMF instance 各保持一条 SCTP，按 NGAP id / 5G-TMSI 里的 AMF 编号转发 |
| AMF 编号 | gateway 建立 SCTP 时用 HELLO 分配，只增不复用；AMF 用它划分 NGAP id 和 5G-TMSI 号段（编号 × 100000 + 本实例计数） |
| gateway ↔ AMF 格式 | 【补充】每条 SCTP 消息 = 21 字节帧头（类型、gNB 编号、UE 键、序号）+ 原始 NGAP；自定义 PPID 区分，AMF 同时兼容直连 gNB（PPID 60） |
| 不新增瓶颈 | gateway：轻量解析、读写在同一协程、零拷贝零分配、无锁、非阻塞发送加按 AMF 的积压队列、关 Nagle、自己封 SCTP 收发（5.6 节）。高负载时仍有单读协程排队和抢 CPU 两项，只能压小，由 `kin` 测出；AMF：gateway 连接永远按 UE 键哈希，不再整条解码（6.1 节）；NF：头就地设置、零分配，连接预热（7.1、7.2 节）。gateway 多出的一跳本身去不掉（R22），由第 16 节的日志测出 |
| 时延日志 | gateway 每条消息 4 个时间点（内核收到、读到、开始写、写完）；AMF 侧帧日志；各 NF 记 LB 每项处理的耗时；全部异步写（第 16 节） |
| SBI 链路 | AMF 为新 UE 选定 AUSF/UDM/UDR/PCF/CHF 各一个 instance，SMF 在该 UE 第一次建会话时选、之后所有会话沿用；都存在 UE 上下文；每个请求用 `x-ty-udm`、`x-ty-udr`、`x-ty-pcf`、`x-ty-chf` 头逐跳传给下游；新值覆盖旧值，不用版本号 |
| 负载 | controller 按 yaml 里的周期（默认 1 s）把全局实例表（地址、就绪/retiring/down、CPU 使用量）推给各 NF 和 gateway；新 UE 选 CPU 使用量最低的 instance |
| SMF 多实例 | 每个 SMF 有独立的 PFCP NodeID（pod IP）、UE IP 子池、TEID 号段；编号由 controller 分配；和 UPF 建好 PFCP association 后才会被选中（第 14 节） |
| 缩容 | 被选中缩容的 instance 先标 retiring（不再分到新 UE），等 `lb.drain_timeout_s`（默认 5 s）后删 pod |
| 注册地址 | 9 个 NF 都在 NRF 注册 pod IP |
| 公共代码 | 【补充】`autoscaler/agent/lb` 包（agent 模块内），9 个 NF 已经 replace 了 agent 模块，不用再改 go.mod |
| 开销 | 每个请求平均多约 1.4 字节（HPACK 压缩后；带 2 个头的 AMF→AUSF 约 3.9 字节）；关键路径上没有新增的网络往返 |
| 本版范围 | **除 NRF 和 UPF 外，所有 NF 都可多实例**（AMF、AUSF、UDM、UDR、PCF、CHF、SMF、NSSF）；NRF、UPF 各 1 个。AMF 本版只扩不缩 |

---

## 1. 设计

### 1.1 你的原始设计（按编号引用）

**D1 总体。** gNB 和 AMF 之间加一个 gateway，解除 gNB 和 AMF 的耦合，gateway 在 gNB 和多个 AMF instance 之间转发控制面请求和响应。每个 NF instance 和 gateway 都内置 LB 模块：记录 UE 和 instance 的绑定，保证 UE 被正确的 instance 处理；记录每个 instance 的负载，把新 UE 分给负载最低的 instance。

**D2 两个 ID。**
- UE 第一次注册时，第一条 Registration Request 带 SUCI。
- AMF 一收到 UE 的第一条消息（InitialUEMessage）就分配 AMF UE NGAP id，在第一条回复里下发给 gNB；之后 gNB 发给 AMF 的、和这个 UE 有关的每条消息都带它。NGAP id 只在本次连接内有效，UE 空闲后回收，重连时重新分配。
- 注册完成时，AMF 在 Registration Accept 里下发 5G-GUTI（含 5G-TMSI），UE 保存。UE 空闲后重连或重新注册时带 5G-TMSI，用来找到原来的 AMF。

**D3 连接。** gateway 和每个 gNB、每个 AMF instance 各维护一条持久 SCTP 连接；gateway 给每个连上来的 gNB 分配一个编号（gNB id）。

**D4 AMF 的 ID 分配。** NGAP id 和 5G-TMSI 都带 AMF instance 编号：`id = 编号 × 100000 + 本实例计数`，每个 instance 最多同时 10 万个。

**D5 gateway 上行转发规则。**
1. 新 UE 的第一条消息（SUCI）→ 当前负载最低的 AMF；
2. 带 NGAP id 的消息 → `NGAP id ÷ 100000` 对应的 AMF；
3. 带 5G-TMSI 的消息（重新注册、空闲后重连）→ `5G-TMSI ÷ 100000` 对应的 AMF；
4. 不属于任何 UE 的消息（NG Setup 等）→ 所有 AMF。

**D6 gNB id 的收发。** 上行：gateway 在每条 NGAP 前加 gNB id 转给 AMF；AMF 先取出 gNB id 找到对应 gNB 的上下文再处理，处理时 AMF 本来就会记录 UE 所在的 gNB。下行：AMF 发出的每条 NGAP 前也加 gNB id；gateway 读出 gNB id，去掉后转给对应 gNB。

**D7 前提。** NF 在 NRF 注册自己的 pod IP（现在注册的是 K8s Service 名）。

**D8 AMF 的链路。** 新 UE 到达时，AMF 根据各 NF instance 的负载为它选定完整链路，记录在该 UE 的上下文里；老 UE 直接用上下文里的链路。

**D9 请求头。** 每种 NF 一个头，值为该 instance 的 `IP:端口`，例如 `x-ty-udr: 10.244.4.22:8000`；不带 SUPI，不带版本号。只带接收方及其下游会用到的 NF；每个与 UE 相关的请求都带，不只第一次带。CHF 加入后的完整表：

| 请求 | 带的头 |
|---|---|
| AMF→AUSF | `x-ty-udm`、`x-ty-udr` |
| AMF→UDM、AMF→PCF、AUSF→UDM、SMF→PCF、SMF→UDM | `x-ty-udr` |
| AMF→SMF | `x-ty-pcf`、`x-ty-udm`、`x-ty-udr`、`x-ty-chf` |
| 发往 UDR、CHF 的请求，通知/回调，响应 | 不带 |

开销：平均每个请求多约 1.4 字节；带 2 个头的 AMF→AUSF 请求约多 3.9 字节。

**D10 AMF 存什么。** 每个 UE 的链路（在 UE 上下文里，随上下文删除）和全局 instance 表（地址、是否就绪/retiring、负载）。

**D11 负载。** 中心决策器定期给 AMF 推送全局所有 NF instance 的负载和运行状态（是否 down 等）；负载用每个 instance 的 CPU 使用量，不考虑 GOMAXPROCS；新 UE 选 CPU 使用量最低的 instance。AMF 在本地维护这张表。

**D12 其他 NF。** 收到带链路的请求（可能来自 AMF/AUSF/UDM/SMF/PCF）时，把链路存进该 UE 的上下文，新值覆盖旧值；处理中如需调用下游，按链路选 instance，并把下游需要的头带上；通知/回调（如 UDM→AMF 去注册通知）不用链路，用对方留下的回调地址；链路随该 UE 的上下文一起删除。

**D13 异常。** 链路上某 instance 挂了：AMF 为该 UE 换一条链路，后续请求带新链路。AMF 挂了：UE 回来时在新 AMF 上走完整注册，选新链路。

**D14 结论。** 对一个 NF 的多个 instance，每个 UE 的链路只存在负责它的那一个 instance 上；所有选择由 AMF 完成，下游只有读头、查本地的微秒级开销，没有选择和远程查询。

### 1.2 后续你定的（12-19）

| # | 决定 |
|---|---|
| E1 | 链路按"新值直接覆盖旧值"实现，不用版本号 |
| E2 | 选 CPU 使用量最低的 instance；推送/刷新周期放进 yaml（`lb.push_interval_ms`，默认 1000） |
| E3 | gateway 连上 AMF 时用 HELLO 分配编号，只增不复用 |
| E4 | 非 UE 消息的回复：同一 gNB 的广播类请求只转第一个回复；AMF 发起的非 UE 过程，回复送回发起的 AMF |
| E5 | UPF 保持 1 个，不做 UPF 选择，不扩容 |
| E6 | CHF 也保存 UE 状态，加入 LB：AMF 为 UE 选 CHF，经 AMF→SMF 的 `x-ty-chf` 传给 SMF |
| E7 | 开 LB 时 controller 必须运行；autoscaler mode=off 时只推送实例表，不发任何调参命令 |
| E8 | 增加一个开关，控制是否打开 LB 模块 |
| E9 | 需要缩容：决定缩容的 instance 不再接收新 UE，之后删 pod。以后会加"定期把 UE 状态外置"，本版不做 |
| E10 | 所有 NF 都注册 pod IP |
| E11 | instance 选择规则用"CPU 最低"（`min`） |
| E12 | CHF 按 UE 选：一个 UE 的所有会话用同一个 CHF |
| E13 | 缩容用超时判断：标 retiring 后超过 `lb.drain_timeout_s`（默认 5 s）直接删 pod，不判断 UE 上下文是否处理完 |
| E14 | SMF 本版要扩容，UPF 不扩容 |
| E15 | SMF 的扩容和 LB 规则：<br>① SMF 和 UPF 之间维护持久的 PFCP association；free5gc 的 UPF 支持和多个 SMF 建立 association；新扩出的 SMF 要先和 UPF 建好 association；<br>② SMF 给 UE 分配 IP 和 TEID，所以不同 SMF instance 分配的 UE IP、TEID 要分块，否则会重复。每个 SMF instance 创建后获得：独立的 PFCP NodeID、独立的 UE IP 子池、独立的 TEID 号段；<br>③ 按 UE 分配 SMF，不按会话：一个 UE 的所有会话选同一个 SMF；<br>④ 其他 LB 的部分和其他 NF 一样 |
| E16 | AMF 本版不缩容（只扩容） |
| E17 | gateway 的 Deployment 名字由实现决定（本文用 `free5gc-n2gw`） |
| E18 | 某类 NF 一个可用实例都没有时，退回 NRF 的选法 |
| E19 | 不管哪一跳出错，都清空该 UE 的整条链路，UE 重试时全部重新选 |
| E20 | 多实例时日志脚本需要重新写（单独做） |
| E21 | 除 NRF 和 UPF 外，每个 NF 都可以有多个 instance（包括 NSSF） |
| E22 | LB 不能新增瓶颈：AMF 的 NGAP 调度器不能因为 gateway 连接被锁成单个 worker，高 RQ 时不能卡在这里 |
| E23 | 处理"任何一个 AMF 退出，gNB 都会以为全部 AMF 不可用"的问题 |
| E24 | 加入 LB 模块不能带来额外的时延或额外的瓶颈点 |
| E25 | 处理编译时的问题（第 17 节） |
| E26 | 以下三件本版不处理（实验中不会有 instance 失败和 down）：换链路后新链路上没有该 UE 的状态；选 CPU 最低时没有本地修正；扩容只对新 UE 有效、controller 不知道 |
| E27 | gateway 和 LB 模块都加上必需的时延日志，用来算出它们给注册时延带来了多少额外时延 |
| E28 | AMF 一侧的 Nagle 不处理：AMF 的 socket 保持默认（直连 gNB 和 AMF→gateway 两个方向都不动），只在 gateway 自己的 socket 上关 Nagle |

---

## 2. 问题和风险

### 2.1 已按你的决定处理的问题

| 问题 | 处理 |
|---|---|
| 版本号前后矛盾 | E1：不用版本号 |
| AMF 编号来源 | E3：gateway HELLO |
| 非 UE 回复 | E4 |
| controller 在 mode=off 时不运行 | E7（第 10 节） |
| 现有缩容立刻删 pod | E9、E13：标 retiring 后等超时再删（第 10.4 节） |
| CHF 存 UE 状态 | E6、E12 |
| 只给部分 NF 注册 pod IP | E10：全部注册（第 8 节说明代价和处理） |
| SMF 共用 UPF 时 N4 冲突（NodeID、TEID、UE IP） | E14、E15（第 14 节） |
| AMF 调度器被 gateway 连接锁成单 worker | E22（6.1 节） |
| 单个 AMF 退出时发出的 AMF Status Indication 让 gNB 以为全部 AMF 不可用 | E23（5.4 节） |
| gateway 单协程完整解码、写阻塞 | E24（5.6 节） |
| 新扩出的 instance 收到第一份表之前不读头 | 读头不看开关；`lb_ready` 要求已收到表（7.1 节） |
| 编译问题：consumer 内部新建 ctx、lb 与 agent 成环、`AmfRanPool` 换 key、PPID 字节序 | E25（第 17 节） |

### 2.2 仍需注意

| # | 风险 | 说明 / 本文的处理 |
|---|---|---|
| R1 | **【风险】严格选最低 + 周期刷新会"一窝蜂"**（本版不处理，E26、R20） | 两次推送之间，所有新 UE 都会选中同一个 instance（周期 1 s、RQ2000 时就是 2000 个），下一周期又全部换到另一个；新扩出的 instance CPU 为 0，会一下子接下这一周期的全部新 UE。可以调小 `push_interval_ms` 缓解（不能低于 controller 的采样周期 100 ms）。实验时看各 instance 每秒新 UE 数是否来回跳 |
| R2 | **【风险】超时删 pod 时，绑定在它上面的 UE 会丢状态** | 5 s 内没走完的 UE 状态随 pod 一起消失：<br>• 这些 UE 下一次请求会失败，AMF 在 UE 重试时换 instance（D13）；<br>• 删的是 AMF 时，它的已注册 UE 下次带旧 TMSI 回来，按新 UE 重新注册；<br>• 删的是 SMF 时，它的会话丢失，且 UPF 里的对应会话不会被清理（第 14.4 节）。<br>背景：判断"处理完"本来就很难——AUSF、UDM、CHF 从不删 UE 上下文（UePool 只存不删：[ausf context.go:121](../NFs/ausf/internal/context/context.go#L121)、[udm context.go:287](../NFs/udm/internal/context/context.go#L287)、[chf context.go:68](../NFs/chf/internal/context/context.go#L68)），PCF 只在出错分支删（[ampolicy.go:219](../NFs/pcf/internal/sbi/processor/ampolicy.go#L219)），它们自己的上下文数永远降不到 0。这正是你以后要做 UE 状态外置的原因 |
| R3 | **【风险】全部注册 pod IP 后，pod 重启的旧 IP 问题** | 原来注册 Service 名，pod 重启对调用方透明。改成 pod IP 后，仍通过 NRF 发现选实例的地方会把结果缓存 20 分钟（disccache），对方 pod 重启后最多 20 分钟拿到旧 IP。处理：LB 打开时，所有"选实例"都查实例表、不走 disccache（NSSF 也一样，第 7.3 节）；LB 关闭时恢复原行为，只有一轮实验中途单独重启某个 NF 时才会遇到，此时重启调用方或等缓存过期。NRF 本身不受影响：各 NF 找 NRF 用的是配置里的地址 |
| R4 | **【风险】LB 打开时，UE 必须从一开始就按 LB 处理** | 如果 AMF 还没收到实例表时就来了 UE，这个 UE 会按旧方式选 instance；之后不能再给它选新链路（它的状态已经在旧方式选中的 instance 上）。【补充】AMF 在 UE 上下文创建时记下"本 UE 是否走 LB"，之后不变。部署顺序见第 9 节 |
| R5 | gateway 是新的串行点和单点 | 只有 1 个 gNB 时，gateway 只有一个上行读协程。按 E24，第一版就用轻量解析、读写在同一协程、零拷贝（5.6 节），每条消息只剩一次读、一次写和亚微秒级的解析；用第 16 节日志的 `tx0 − rx`、`tx1 − tx0` 确认。gateway 挂了全部中断，本版不做高可用 |
| R6 | 不考虑 GOMAXPROCS 的 CPU 比较 | 你已定。同类 instance 配置相同时没问题；autoscaler 单独改了某个 instance 的 GOMAXPROCS 后，用核数相同不代表一样忙 |
| R7 | "10 万"是同时存活的上限 | `TmsiAllocate` 分配失败返回 −1，调用方不检查（[context.go:200](../NFs/amf/internal/context/context.go#L200)），本版加检查。去注册后 AMF 会删 UE 上下文并回收 TMSI（[ngap/handler.go:336](../NFs/amf/internal/ngap/handler.go#L336)），多轮实验不会累积 |
| R8 | AMF 挂了以后的残留 | 旧链路上 UDM/UDR/PCF/CHF 里该 UE 的状态不会再收到去注册，会一直留着；UE 带旧 TMSI 回来时按新 UE 处理。本版接受 |
| R9 | PCF 订阅 AMF 状态按 GUAMI 去重（[ampolicy.go:272](../NFs/pcf/internal/sbi/processor/ampolicy.go#L272)） | 所有 AMF 共用 GUAMI，PCF 只会订阅其中一个 AMF。当前没有用到这条通知，记录在案 |
| R10 | 规范里"发给同组任意 instance"的做法不能用 | UDR 隐式订阅（29.504 §5.2.2.6.1 任选一个 UDM）、按 UDM Set 域名回调、绑定到 NF Set、经 SCP 选实例，都假设同组共享 UE 状态。free5gc 没实现，作为约束记录 |
| R11 | 用到 gNB IP 的地方会变成 gateway 的 IP | [gmm/handler.go:1227](../NFs/amf/internal/gmm/handler.go#L1227) 的 `AnN2IPv4Addr` 和 [ran_ue.go:128](../NFs/amf/internal/context/ran_ue.go#L128) 的日志取 `Ran.Conn.RemoteAddr()`。注册和建会话不用 |
| R12 | HTTP 连接数增加 | 每个调用方对每个目标 pod 各建连接。autoscaler 的 HTTP 连接旋钮按 host:port 生效，会自动按 pod 分开；controller 里按 peer 汇总的地方【实现时确认】 |
| R13 | 多轮实验之间的残留 | 同一批 SUPI 再跑一轮时 AMF 会选新链路；上一轮没去注册干净时旧 instance 上会留着旧状态。按现有习惯每轮之间去注册或重启 NF |
| R14 | 开关只能在两轮实验之间切换 | 运行中切换会出现一部分 UE 走 LB、一部分不走。【补充】切换时重启 NF（第 9 节） |
| R15 | **【风险】UPF 是所有 SMF 共用的串行点** | UPF 用一个协程处理全部 PFCP，所有 SMF 的会话建立都在这里排队；按 1209 的结果约 3150 UE/s 饱和。加 SMF 越不过这个上限 |
| R16 | **【风险】SMF 的 NodeID 改成 pod IP 后，SMF 重启不再清理 UPF 里的旧会话** | 现在所有 SMF 用同一个 NodeID，SMF 重启后重新建 association 时，UPF 会 `Reset` 删掉这个 NodeID 的旧会话。改成 pod IP 后，重启的 SMF 换了 IP、也就换了 NodeID，UPF 不会删旧会话；UPF 又不支持 Association Release（[association.go:62](../NFs/upf/internal/pfcp/association.go#L62)）。旧会话和它们的 TEID 会一直留到 UPF 重启。所以 SMF 编号只增不复用（第 14.3 节），每轮实验前重启 UPF |
| R17 | pod IP 被新 pod 复用 | pod 删除后，K8s 可能把它的 IP 分给新的 pod。之后发往旧 IP 的请求（UE 链路里的旧地址、其他 NF 存的旧回调地址）会到达新 pod，它没有这个 UE，会返回错误或忽略：请求类的按 E19 由 AMF 重新选链路；通知类的（如 UDM 发给旧 AMF 的去注册通知）被忽略，无害。如果新的 SMF 恰好拿到旧 SMF 的 IP，NodeID 相同，UPF 会顺带删掉旧 SMF 的残留会话 |
| R18 | UPF 的 DNN 网段只有 /24，和 SMF 的地址池 /16 本来就不一致 | chart 里 UPF 的 DNN `cidr` 是 10.60.0.0/24，SMF 的地址池是 10.60.0.0/16（已核对）。现在 1 万个 UE 已经会分到 /24 以外的地址；切成 4 个 /18 子池后，编号 1–3 的子池完全在 /24 以外。只影响用户面转发（UPF 按这个网段设路由），不影响 PFCP 和控制面。PacketRusher 不开隧道时没有影响；以后要跑用户面，把 UPF 的 `cidr` 改成 /16 |
| R19 | **本版不处理（E26）**：换链路后，新链路上没有该 UE 的状态 | UE 注册时在链路上的 instance 里留下后续请求要读的内存状态：PCF 的 AM 策略（建会话时 SM 策略要读）、UDM 的 AMF 注册记录（去注册 PATCH 要读）、UDR 的 sdm-subscription（去注册 DELETE 要读）。注册完成后如果按 E19 清空并重选链路，新 PCF 里没有 AM 策略，SM 策略创建返回 `USER_UNKNOWN` 或 `POLICY_CONTEXT_DENIED`（[smpolicy.go:54-60、98-104](../NFs/pcf/internal/sbi/processor/smpolicy.go#L54)），UE 重试也一样失败。E13 超时删 pod 也会碰到：被删 pod 上所有已注册的 UE 之后建会话、去注册都会失败。以后的做法：注册之后链路失效时，AMF 发网络侧去注册并要求重新注册（已有 `SendDeregistrationRequest(…, reRegistrationRequired, …)`，[gmm/message/send.go:511](../NFs/amf/internal/gmm/message/send.go#L511)） |
| R20 | **本版不处理（E26）**：选 CPU 最低时没有本地修正 | 即 R1。以后的做法：每个选择方本地记"上次收到表以来分给每个 instance 的新 UE 数"，比较 `CPU + 本地计数 × 每 UE 的 CPU 估计`，收到新表时清零 |
| R21 | **本版不处理（E26）**：扩容只对新 UE 有效 | 链路只在注册时选、不迁移，已注册 UE 的后续负载（建会话时的 PCF/UDM/UDR 请求）留在原 instance 上。只建会话、没有新注册的阶段扩 PCF/UDM/UDR，新 instance 分不到负载，controller 会按现有规则一直扩到上限。扩容实验要有新 UE 持续到达 |
| R22 | gateway 必然多一跳 | 每条 NGAP 消息多一次内核 SCTP 收发，和一次 gateway 读协程从阻塞读中返回。5.6 节把 gateway 内部的处理压到亚微秒级，但这一跳本身去不掉；高负载时 veth 转发的软中断可能被推迟到 ksoftirqd，这一跳也会变慢。另外两项随负载变化的等待（单个读协程的排队、抢 CPU）见 5.6 节末尾。注册过程约有 8–10 条 NGAP 消息经过 gateway（上行约 5 条、下行约 4 条），都在关键路径上。第 16 节的日志直接测出每个 UE 多了多少 |

---

## 3. 待定事项（12-19 已全部确定）

1. ~~SMF 最多能有几个编号~~ **已定（12-19）：`lb.smf_max_instances` 默认 4。** 编号只增不复用（R16），所以这是"一次部署里最多创建过的 SMF 个数"，用完后 controller 不再扩 SMF，重新部署才恢复。UE IP 池要按它切分：现在每个 DNN 的池如果是 /16，切 4 份每份 /18（约 1.6 万个地址），够装下 1 万个 UE 全落在一个 SMF 的情况。如果要更多份，就要把地址池改大（SMF 和 UPF 配置里的 DNN 网段都要改）。
2. ~~超时的含义~~ **已定（12-19）：标 retiring 后满 `drain_timeout_s`（默认 5 s）就删，不提前删。**
3. ~~SMF 的 NodeID 是否不论 LB 开关都用 pod IP~~ **已定（12-19）：是**，和第 8 节注册 pod IP 一样不受开关控制；R16 的限制你已知晓，不再单独处理。

---

## 4. 改动清单

| 组件 | 改动 | 节 |
|---|---|---|
| **新增 `NFs/n2gw`** | gateway：SCTP 两侧连接、帧格式、HELLO、上行路由、下行转发、NG Setup 处理 | 5 |
| AMF NGAP | 收发自定义帧、gNB 上下文按（连接，gNB 编号）存、ID 号段、调度器 | 6 |
| **新增 `autoscaler/agent/lb`** | 开关状态、头的读写、ctx 传递、实例表、选 instance | 7.1 |
| 9 个 NF 的 `accesslog/httptransport.go` | RoundTrip 开头注入头 | 7.2 |
| AMF/AUSF/UDM/PCF/SMF 的 SBI | 选 instance、存链路、带头 | 7.3–7.7 |
| 9 个 NF 的 context 初始化 | 注册 pod IP | 8 |
| SMF 的 N4 | NodeID、编号、TEID 号段、UE IP 子池、就绪条件 | 14 |
| agent | 新接口 `POST /agent/v1/lbview`；metrics 增加 `lb_ready`、`lb_index` | 10.3 |
| controller | 推实例表；mode=off 也运行；分配 SMF 编号；缩容改为两步（retiring → 超时 → 删除） | 10 |
| 构建、部署 | Dockerfile 加 n2gw；gateway 的 Deployment + SCTP Service；按开关决定 PacketRusher 连 gateway 还是 AMF；拉日志脚本遍历所有 pod | 12 |
| 时延日志 | gateway 的 `N2GW_log`；AMF 的 `AMF_gw_log`、AMF_log 和 AMF_worker_log 加字段；9 个 NF 的 HTTP_log 加字段、新增 `LB_log` | 16 |
| 编译问题 | consumer 里包 ctx 的位置、lb 不 import agent、`AmfRanPool` 改名、PPID 和帧格式放进 lb 包 | 17 |

---

## 5. Gateway（`NFs/n2gw`）

### 5.1 模块和依赖
- 新的 Go 模块 `NFs/n2gw`，依赖和 AMF 相同版本的 `free5gc/ngap`、`free5gc/sctp`、`free5gc/aper`，以及 `tycustom.local/autoscaler/agent`（含 `agent/lb`，replace 指向本地）。
- 进程里调 `agent.Start(NF: "N2GW")`：controller 能采到它的 CPU，并通过 `/agent/v1/lbview` 把实例表推给它。
- 配置（yaml 或环境变量）：gNB 侧监听地址和端口（默认 `0.0.0.0:38412`）。
- 只在 LB 打开时部署（第 9 节）。

### 5.2 连接和帧格式
- **gNB 侧**：监听 SCTP，每个 gNB 一条 association，PPID 60，内容是原始 NGAP。gNB 连上时分配 gNB 编号（uint32，从 1 递增，不复用）。
- **AMF 侧**：gateway 主动连接每个 AMF instance 的 `podIP:38412`（地址来自实例表），每个 AMF 一条 association，所有 gNB 共用。
- 【补充】AMF 侧每条 SCTP 消息的格式，PPID 用自定义常量 `PPIDGateway`（AMF 据此区分 gateway 连接和直连 gNB；常量的写法见第 17 节 C4）：

| 字节 | 内容 |
|---|---|
| 0 | 类型：1 = NGAP，2 = GNB_DOWN，3 = HELLO，4 = HELLO_ACK |
| 1–4 | gNB 编号（uint32，大端）；HELLO、HELLO_ACK 填 0 |
| 5–12 | UE 键（uint64，大端）。上行由 gateway 填（5.3 节），AMF 直接拿它做 worker 哈希键，不再解码 NGAP（6.1 节）；下行由 AMF 填该 UE 的 AMF UE NGAP ID，非 UE 消息填 0 |
| 13–20 | 序号（uint64，大端）。上行由 gateway 递增分配，下行由各 AMF 自己递增分配；只用于第 16 节的日志对齐 |
| 21– | NGAP：原始 NGAP PDU；HELLO：建议的 AMF 编号（uint32）；HELLO_ACK：AMF 实际使用的编号（uint32）；GNB_DOWN：空 |

  比你的设计多 17 字节：类型用来区分控制消息和 NGAP；UE 键让 AMF 的读协程不用再整条解码；序号用于日志对齐。SCTP 保留消息边界，不需要长度字段。帧头的编码、解码放在 `agent/lb` 包里，AMF 和 gateway 共用一份（第 17 节 C5）。

### 5.3 上行（gNB → AMF）路由

gateway 用轻量解析（5.6 节 P1）读出过程码和 AMF-UE-NGAP-ID、RAN-UE-NGAP-ID、FiveG-S-TMSI 三个 IE，按顺序判断：

| 情况 | 识别方法 | 发给谁 |
|---|---|---|
| InitialUEMessage 且带 `FiveG-S-TMSI` IE | IE 里的 5G-TMSI；PacketRusher 在 UE 有 GUTI 时会带这个 IE（[initial-ue-message.go:103](../../PacketRusher_TYCustom/internal/control_test_engine/gnb/ngap/message/ngap_control/nas_transport/initial-ue-message.go#L103)） | 编号 = 5G-TMSI ÷ 100000 的 AMF；该 AMF 不存在时按下一行处理 |
| InitialUEMessage，不带 5G-S-TMSI（新 UE） | — | 可用 AMF（已握手、就绪、非 retiring、非 down）中 CPU 使用量最低的 |
| 带 AMF-UE-NGAP-ID IE 的消息 | 该 IE | 编号 = NGAP id ÷ 100000 的 AMF（retiring 的也照常转发）；不存在则丢弃并记日志 |
| 非 UE 的请求：NG Setup、RAN Configuration Update、NG Reset、不带 UE id 的 Error Indication | 过程码 | 发给所有已握手的 AMF；NG Setup Request 按 gNB 保存一份，供新 AMF 补发 |
| 非 UE 的回复（gNB 回应 AMF 发起的非 UE 过程） | successful/unsuccessfulOutcome 且无 UE id | 按 5.4 节记录的"（gNB, 过程码）→ 发起的 AMF"送回；查不到则丢弃并记日志 |

所有转给 AMF 的消息都加上 5.2 节的帧头（类型 1、该 gNB 的编号、UE 键、gateway 序号）。UE 键的取法和 AMF 现在 `ExtractUEID` 的取法一致（InitialUEMessage 用 RAN id，其他用 AMF id）：
- 带 AMF-UE-NGAP-ID：UE 键 = AMF UE NGAP ID（< 2⁴⁰）；
- 只带 RAN-UE-NGAP-ID（InitialUEMessage）：UE 键 = `1<<63 | gNB 编号<<32 | RAN UE NGAP ID`，不同 gNB 的 RAN UE NGAP ID 不会撞到一起；
- 非 UE 消息：UE 键 = gNB 编号。

UE 键只用来选 AMF 的 worker，不影响正确性：AMF 找 UE 上下文仍按（gNB，RAN UE NGAP ID）或 AMF UE NGAP ID 查。

### 5.4 下行（AMF → gNB）和控制消息
- **NGAP（类型 1）**：按帧头里的 gNB 编号找到 gNB 连接，去掉帧头后转发，**不解码**。只读 NGAP 的前两个字节（PDU 类型 + 过程码），用于三件事：
  - 回复去重：同一 gNB 的 NG Setup、RAN Configuration Update、NG Reset 的回复只转第一个，其余丢弃；
  - **拦下只属于单个 AMF 实例的消息（E23）**：所有 AMF 共用一个 GUAMI，单个 AMF 发出的这些消息如果转给 gNB，gNB 会把它当成全部 AMF 的状态。
    - AMF Status Indication（过程码 1）：AMF 退出时向每个 RAN 发，内容是"本 GUAMI 不可用"（[init.go:320-329](../NFs/amf/pkg/service/init.go#L320)）。gateway 不转发，把这个 AMF 标成"退出中"：不再给它分新 UE，指向它的上行消息照常转发，直到连接断开。
    - Overload Start / Overload Stop（22 / 23）、AMF Configuration Update（0）：不转发，记日志。free5gc 的 AMF 现在不发这三种（已核对），这里只是兜底。
  - AMF 发起的其他非 UE 过程（initiatingMessage 且属于非 UE 过程）：记录"（gNB, 过程码）→ 该 AMF"，供 5.3 节最后一行使用。
- **HELLO**：gateway 连上一个 AMF 后先发 HELLO（建议编号 = 下一个未用过的编号，从 1 开始）。AMF 回 HELLO_ACK：没有编号就采用建议值；已有编号（gateway 重启后重连的情况）就回自己的。gateway 以 HELLO_ACK 为准，把"下一个编号"调到已知最大值 + 1。编号在 gateway 进程内只增不复用。收到 HELLO_ACK 后，把已保存的每个 gNB 的 NG Setup Request 补发给这个 AMF（回复不转给 gNB）。**【补充】等这个 AMF 对每个 gNB 都回了 NG Setup Response 之后，它才可以接新 UE**：AMF 按 UE 键把 NG Setup 和 InitialUEMessage 分到不同的 worker，如果新 UE 的消息先被处理，AMF 还没有这个 gNB 的上下文，会把消息丢掉（[dispatcher.go:41](../NFs/amf/internal/ngap/dispatcher.go#L41) 只接受 NG Setup 新建）。
- **gNB 断开**：向所有 AMF 发 GNB_DOWN（该 gNB 编号）。
- **AMF 断开或被删除**：该 AMF 从可用列表移除并关闭连接；指向它的上行消息丢弃并记日志；带指向它的 5G-TMSI 的新接入按新 UE 处理。

### 5.5 选 AMF
用实例表里 AMF 的 CPU 使用量，选最低的（E11）。只在"已握手 + 就绪 + 非 retiring + 非 down"的 AMF 中选。

### 5.6 不新增时延和瓶颈（E22、E24）

gateway 对每条消息必须做的只有三步：读一次、解析几个字段、写一次。下面每一条都是为了让 gateway 除这三步外没有别的开销：

| # | 做法 | 避免的问题 |
|---|---|---|
| P1 | **第一版就用轻量解析**：只遍历 NGAP 的 IE 列表，解出 AMF-UE-NGAP-ID、RAN-UE-NGAP-ID、FiveG-S-TMSI，其他 IE 按长度跳过。解析失败时退回 `ngap.Decoder` 完整解码并计数（第 16 节日志的 `full_decode`）。单元测试：用 `ngap.Encoder` 生成注册、建会话、释放用到的各类消息，核对两种解析的结果一致 | 完整解码较重（AMF 的 `ExtractUEID` 现在就对每条消息整条解码一次，[ue_id_extractor.go:14](../NFs/amf/internal/ngap/ue_id_extractor.go#L14)）；1 个 gNB 时 gateway 只有一个上行读协程，完整解码会成为新瓶颈 |
| P2 | **每个方向在读协程里一次做完**：读 → 解析 → 选目标 → 写，不经过 channel、不唤醒别的协程。上行每个 gNB 一个读协程，下行每个 AMF 一个读协程 | 协程交接要多一次唤醒，高负载时唤醒延迟是你之前测到的主要开销之一 |
| P3 | **零拷贝、零分配**：每个读协程一块复用的缓冲区。上行读的时候在前面留出 21 字节，帧头直接填进去再整块写出；下行写给 gNB 时从第 21 字节开始写。gateway 的收发**不用 free5gc/sctp 的 `SCTPRead`**：它每读一次都新分配一个 254 字节的 oob 缓冲（sctp_linux.go:147），也拿不到内核时间戳（16.1 节 `kin`）。gateway 自己用 `golang.org/x/sys/unix` 封一层 SCTP socket（socket、bind、listen、accept、connect、recvmsg、sendmsg、setsockopt），oob 缓冲也复用。日志写盘协程同样格式化到复用的缓冲里。热路径上没有分配，GC 基本不会触发 | 每条消息的内存分配和 GC |
| P4 | **写不加锁**：多个 AMF 读协程会同时写同一个 gNB 连接。每条消息只调一次 `sendmsg`，SCTP 保证一次 `sendmsg` 就是一条完整消息，内核按 socket 串行处理，不需要用户态的锁 | 锁竞争 |
| P5 | **选 AMF 不加锁**：实例表是 `atomic.Pointer` 快照，选的时候只扫 AMF 那几行 | — |
| P6 | **日志不在转发路径上**：每个读协程把记录写进自己的环形缓冲（固定大小的结构体，不格式化、不分配、不唤醒任何协程），写盘协程每 10 ms 取一次再格式化写文件；缓冲满时丢弃并计数。编译期常量开关，关掉时这些代码不存在（第 16 节） | 日志带来的时延 |
| P7 | **部署和 CPU**：gateway 和 AMF 放在同一节点；GOMAXPROCS ≥ 读协程数 + 2，读协程从阻塞的系统调用返回时总有空闲的 P。CPU：高 RQ 时节点上的 NF 很忙，gateway 的线程被唤醒后可能要排队等 CPU。最好的做法是 Guaranteed QoS（request = limit，整数核）配合 kubelet 的 static CPU manager，让 gateway 独占几个核。【实现时确认】节点的 `cpuManagerPolicy`；如果不是 static、也不改，就只能不设 CPU limit（避免 CFS 限流造成 100 ms 级的停顿），这部分等待由 16.2 节的 `tx1 − kin` 测出来 | 调度、限流、抢 CPU |
| P8 | **一个 AMF 收得慢不能拖住别的 AMF**：上行写 AMF 连接时用非阻塞发送（`sendmsg` 带 `MSG_DONTWAIT`）。正常情况下直接发出，不经过别的协程。如果返回 EAGAIN（这个 AMF 的发送缓冲满了），就把消息复制进这个 AMF 自己的积压队列，交给它专属的发送协程按顺序阻塞发送；积压没清空之前，发往这个 AMF 的后续消息也进队列，保证顺序。读协程从不阻塞在写上。积压队列有上限（默认 65536 条），超过就丢弃并记日志（实验中不应出现） | 一个 AMF 拖住全部 AMF，且正常路径上没有协程交接 |
| P9 | **关掉 SCTP 的攒包（Nagle）**：Linux SCTP 默认开着；有未确认数据时，小消息要等对方的 SACK 才发（对方的延迟 SACK 最长 200 ms）。PacketRusher 已经在自己这一端关掉了（[PR service.go:67](../../PacketRusher_TYCustom/internal/control_test_engine/gnb/ngap/service.go#L67)），AMF 没有关。gateway 的所有 socket 都设 `SCTP_NODELAY = 1`。**AMF 一侧不动（E28）**：AMF→gateway 方向和现在 AMF→PacketRusher 方向一样开着 Nagle，和直连时相同，不算 gateway 多出来的 | 高负载时小消息被攒着等 SACK |

本版每个 AMF 只有一条 association，所有 gNB 共用。

**高负载时 gateway 仍然会有的、随负载变化的时延**（除了多一跳本身）。P1–P9 能消掉的是：解码、协程交接、内存分配和 GC、锁、写阻塞、Nagle。消不掉、只能压小并测出来的有两项：
1. **单个上行读协程的排队**：1 个 gNB 就只有一条 association，只能由一个协程按顺序读，每条消息要做两次 SCTP 系统调用（读一次、写一次）。按每条 10–25 µs 估算，RQ3000 时上行约 1.5 万条/秒，读协程忙的比例约 15–40%，平均排队几 µs；接近饱和时排队会迅速变长。直连时 AMF 的读协程也是这样一个串行点，加了 gateway 等于在它前面再串一个。要彻底消掉，得让 PacketRusher 对同一个 gNB 开多条 association，本版不做。
2. **抢 CPU**：见 P7。

这两项的等待都发生在 gateway 读到消息之前（消息在内核接收队列里等），所以 16.1 节加了内核收包时间 `kin`，16.2 节的 `tx1 − kin` 把它们包括在内。多出来的那一跳本身在高负载时也会变慢：veth 转发靠软中断，软中断可能被推迟到 ksoftirqd（R22）。

---

## 6. AMF 的 NGAP 改动

| 位置 | 现状 | 改成 |
|---|---|---|
| [service.go:128](../NFs/amf/internal/ngap/service/service.go#L128) accept 时设默认 PPID 60 | 所有连接都用 60 发送 | 某条连接收到的第一条消息 PPID 是 `PPIDGateway` 时，标记为 gateway 连接，把它的默认发送 PPID 改成 `PPIDGateway`（不设 `SCTP_NODELAY`，E28）；是 60 时标记为直连 gNB（6.1 节用这个标记） |
| [service.go:266](../NFs/amf/internal/ngap/service/service.go#L266) PPID≠60 就丢弃 | 只收直连 gNB | PPID 60：原路径，gNB 编号 = 0。PPID `PPIDGateway`：解析 21 字节帧头——HELLO 在读协程里直接处理（设编号、回 HELLO_ACK）；GNB_DOWN 删除（连接，gNB 编号）对应的 gNB 上下文；NGAP 带着 gNB 编号、UE 键、序号进入 `dispatchToWorkerPool`，**不调用 `ExtractUEID`**（6.1 节） |
| [service.go:291](../NFs/amf/internal/ngap/service/service.go#L291) `dispatchToWorkerPool`、[scheduler.go:30](../NFs/amf/internal/ngap/scheduler.go#L30) `Task` | `Task` 带 `RecvTime`；UE id 由读协程整条解码得到；按连接数锁存多 gNB 模式（[scheduler.go:212](../NFs/amf/internal/ngap/scheduler.go#L212)） | `Task.RecvTime` 换成 `RecvInfo{Time, GnbID, Seq, ViaGW}`；handler 和一路传到 NAS 层的 `recvTime` 参数都换成 `RecvInfo`（只改一处类型，编译器会列出所有调用点，第 17 节 C6）。gateway 连接的 `UEID` 直接取帧头的 UE 键。调度见 6.1 节 |
| [dispatcher.go](../NFs/amf/internal/ngap/dispatcher.go) `Dispatch`、`HandleSCTPNotification`、`HandleSCTPConnError` | 按连接找唯一一个 gNB 上下文；连接断开删一个 | `Dispatch(conn, gnbID, msg, …)` 按（连接，gNB 编号）查找；没有时仍只接受 NG Setup 并新建（[dispatcher.go:41](../NFs/amf/internal/ngap/dispatcher.go#L41) 的规则不变，gateway 保证每个 gNB 编号的第一条是 NG Setup）。连接断开、SCTP 通知时删除这条连接上**所有** gNB 上下文 |
| [context.go:57](../NFs/amf/internal/context/context.go#L57) `AmfRanPool`；[:367](../NFs/amf/internal/context/context.go#L367) `NewAmfRan`；[:383](../NFs/amf/internal/context/context.go#L383) `AmfRanFindByConn`；[:426](../NFs/amf/internal/context/context.go#L426) `DeleteAmfRan` | key 是 `net.Conn` | key 改为 `ranKey{conn, gnbID}`；`AmfRan` 加 `GnbID` 字段；新增 `AmfRanFind(conn, gnbID)`、`RemoveAllRanOfConn(conn)`；[amf_ran.go](../NFs/amf/internal/context/amf_ran.go) 的 `Remove` 按 key 删除。**字段改名、所有访问走方法**（第 17 节 C3），防止漏改。遍历的地方（寻呼等）只用 value，语义不变 |
| [send.go:20](../NFs/amf/internal/ngap/message/send.go#L20) `SendToRan`（[:52](../NFs/amf/internal/ngap/message/send.go#L52) 写出） | 直接写 NGAP | `ran.GnbID != 0` 时一次写出"21 字节帧头 + NGAP"（一次 Write = 一条 SCTP 消息）：UE 键 = 该 RanUe 的 AMF UE NGAP ID（非 UE 消息为 0），序号 = 本 AMF 的原子递增计数；写完后按第 16 节记 `AMF_gw_log`。否则不变。UE 和 gNB 的对应关系沿用现有的 `RanUe.Ran`，不用新增 |
| [context.go:41-43](../NFs/amf/internal/context/context.go#L41) ID 生成器 | TMSI 1..MaxInt32，NGAP id 1..2⁴⁰−1 | 新增 `SetLBIndex(idx)`：两个生成器都改成 `[idx×100000+1, idx×100000+99999]`，在 HELLO 时调用（早于任何 UE 消息）。直连 gNB（LB 关闭）时不调用，保持原范围。编号上限：TMSI 是 int32，编号 ≤ 21473 |
| [context.go:200](../NFs/amf/internal/context/context.go#L200) `TmsiAllocate` | 失败返回 −1，调用方不查 | 【补充】`AllocateGutiToUe` 检查 −1，记错误日志 |
| GUAMI | 所有 instance 用同一份配置 | 不改。所有 AMF 共用 GUAMI，UE 带来的 GUTI 和本 AMF 的 GUAMI 一致（[gmm/handler.go:491](../NFs/amf/internal/gmm/handler.go#L491)），找不到 UE 上下文时走现有的"要求 UE 重报 SUCI"（[gmm/handler.go:1673](../NFs/amf/internal/gmm/handler.go#L1673)） |

AMF 按 PPID 自动区分 gateway 连接和直连 gNB，NGAP 这部分不需要单独的开关。

### 6.1 调度器不能被锁成单 worker（E22）

**问题**：AMF 每 accept 一条 SCTP 连接就把活跃连接数加 1，≥2 就永久切到"每条连接固定一个 worker"，不会切回（[service.go:175-177](../NFs/amf/internal/ngap/service/service.go#L175) → [scheduler.go:212-219](../NFs/amf/internal/ngap/scheduler.go#L212)、[:255-258](../NFs/amf/internal/ngap/scheduler.go#L255)）。经 gateway 时，这个 AMF 上所有 gNB 共用一条连接，一旦切过去，全部 NGAP 都在一个 worker 上串行处理。gateway 重连时 AMF 还没发现旧连接断开，活跃数短暂为 2，就会触发。

**改法**：
1. **锁存只看直连 gNB 的连接数**：新增计数 `directConns`。某条连接收到第一条消息、按 PPID 确认是直连 gNB（PPID 60）之后才加 1，并用它调用 `NotifyActiveConns`；断开时减 1。gateway 连接不计入。accept 时不再调用 `NotifyActiveConns`。原来的 `activeConns` 保留，只给 agent 的 `ngap_conns` 指标用（[service.go:60](../NFs/amf/internal/ngap/service/service.go#L60)），controller 的"AMF 有连接就不缩容"不受影响（E16）。
2. **gateway 连接永远按 UE 键哈希**：`DispatchTask` 先看 `Task` 是否来自 gateway 连接，是就按 UE 键哈希，不看锁存状态；直连 gNB 的消息保持现有逻辑。
3. **AMF 读协程不再整条解码**：gateway 连接的消息直接用帧头的 UE 键，不调用 `ExtractUEID`（它对每条消息做一次完整 NGAP 解码）。读协程每条消息只剩读、解析 21 字节帧头、入队。

**结果**：经 gateway 时，AMF 读协程的工作比现在直连还少；worker 的并行度和现在单 gNB 直连时相同；gateway 重连、以后多个 gateway 都不会触发锁存。UE 键的取法和 `ExtractUEID` 一致（InitialUEMessage 用 RAN id，其他用 AMF id），同一个 UE 的消息顺序和现在一样。

---

## 7. SBI 侧：LB 库和各 NF 的改动

### 7.1 `autoscaler/agent/lb` 包（只用标准库，不 import agent）
- **开关状态**：`On() bool` = 最近一次收到的实例表里 `enabled` 为真。进程启动时为假，直到 controller 推来 `enabled: true`（第 9 节）。`On()` 只决定 AMF 是否给新 UE 选链路、是否加头。**读头不看 `On()`**：请求里有 `x-ty-*` 头就用（头只可能由开了 LB 的上游带来），所以新扩出的 instance 在收到第一份表之前也按头处理。
- **头名**：`HdrUDM = "x-ty-udm"`、`HdrUDR = "x-ty-udr"`、`HdrPCF = "x-ty-pcf"`、`HdrCHF = "x-ty-chf"`。
- `type Path struct{ UDM, UDR, PCF, CHF string }`，值为 `ip:port`：
  - `FromHeader(http.Header) Path`；
  - `(p Path) For(dst string) Path`：按 D9 的表返回发往 dst 时该带的子集（AUSF→{UDM, UDR}；UDM、PCF→{UDR}；SMF→{PCF, UDM, UDR, CHF}；其他→空）；
  - `WithPath(ctx, Path) ctx`、`PathFrom(ctx)`；
  - `Inject(req)`：ctx 里有 Path 时**直接在 `req.Header` 上设头**，不 `req.Clone`（7.2 节说明为什么安全）；头名用规范形式直接写 map，值用实例表里为每个 instance 预先建好的 `[]string{addr}`，不分配；
  - `APIRoot(addr) = "http://" + addr`。free5gc 的客户端用 `{apiRoot}` 模板拼服务路径（openapi 的 `SetBasePath`），只需给出 `http://ip:port`。
- **实例表**：
  - `Instance{NF, Pod, Addr, NGAPAddr, Index, Ready, Retiring, Down, CPU}`，`Index` 只对 AMF（gateway 分配，仅供参考）和 SMF（controller 分配）有意义；
  - 用 `atomic.Pointer` 保存一份只读快照，整表替换，读时不加锁；
  - `HandleView`：供 agent 的 `/agent/v1/lbview` 调用，替换快照；
  - `Self()`：按本 pod IP 找到表里自己的那一行（SMF 用它取编号）。pod IP 由 `agent.Start` 调 `lb.SetSelfIP(PodIP())` 传进来（lb 不能 import agent，第 17 节 C2）；
  - `Pick(nf) (Instance, bool)`：在 `Ready && !Retiring && !Down && 未被本地标记失败` 的实例中选 CPU 最低的（并列取第一个）。【补充】某类 NF 没有可选实例时（表里没有、全部 retiring/down/未就绪）返回 false：调用方对这一类退回原来的 NRF 选法、不带这一类的头，并记一条 alert；
  - `MarkDown(addr)`：本地标记失败，直到下一份快照到达。
- **本实例的就绪状态**：agent 报给 controller 的 `lb_ready` = **已收到至少一份实例表** 且 `SetReady` 的值为真。`SetReady(bool)` 默认真；SMF 在拿到编号并和 UPF 建好 association 之前设为假（第 14 节）。这样新 pod 在收到表之前不会被选中；gateway 也不会把新 UE 分给还没收到表的 AMF（否则这个 UE 按 R4 永久走旧方式）。
- **帧格式和 PPID**：gateway 帧头的编码/解码和 `PPIDGateway` 常量放在这里，AMF 和 gateway 共用（第 17 节 C4、C5）。
- **【补充】连接预热**：free5gc 的 HTTP/2 连接在第一次请求时才建。改成按 pod IP 调用后，每出现一个新 pod，每个调用方发给它的第一个 UE 请求都要等建连接，这是 LB 带来的额外时延。处理：每次收到实例表，对表里新出现的、本 NF 会调用的那几类 NF 的 instance，在后台发预热请求（`GET /lb-warmup`，对方回 404 即可，按 `connsPerPeer` 发几次，把每个连接槽都建好）；AMF 选 instance 时只选本地已预热完的。预热请求会出现在 HTTP_log 里，分析时按 uri 排除。

### 7.2 注入请求头
9 个 NF 的 `internal/accesslog/httptransport.go` 里，`RoundTrip` 的第一行（在 `if !Enabled` 提前返回之前，所以和日志开关无关）加 `lb.Inject(req)`（如 [amf httptransport.go:248](../NFs/amf/internal/accesslog/httptransport.go#L248)）。openapi 客户端会把它收到的 ctx 带进请求（[openapi/client.go:557](../openapi/client.go#L557)），各 NF 的客户端通过 `SetHTTPClient(accesslog.Client())` 用这个 RoundTripper（[httptransport.go:619](../NFs/amf/internal/accesslog/httptransport.go#L619)）。【实现时确认】每个 consumer 的客户端都设置了这个 HTTPClient。

**就地设头为什么安全**：openapi 客户端每次调用都新建一个请求，调用结束后不再使用；HTTP/2 transport 重试同一个请求时，再设一次是同样的值。所以不用 `req.Clone`（它会复制整个 Header map 和 URL，每个请求多几次分配）。

**ctx 在哪里包（第 17 节 C1）**：所有 NF 的 consumer 函数都在函数内部用 `GetTokenCtx` 新建 ctx，OAuth2 关闭时它返回 `context.TODO()`（如 [amf context.go:565-566](../NFs/amf/internal/context/context.go#L565)），调用方传进来的 ctx 进不了请求。所以 `ctx = lb.WithPath(ctx, path.For(目标))` 必须写在每个 consumer 函数里、`GetTokenCtx` 之后。写错的话编译能过，运行时一个头都不带；第 A 步用 HTTP_log 的 `lb_hdr` 字段（第 16 节）检查。

### 7.3 AMF

| 内容 | 位置 | 改法 |
|---|---|---|
| 链路字段 | [amf_ue.go](../NFs/amf/internal/context/amf_ue.go) `AmfUe` | 新增 `LBOn bool`，`LBAusf, LBUdm, LBUdr, LBPcf, LBChf, LBSmf string` |
| 是否走 LB | UE 上下文创建时（`NewAmfUe`，[context.go:305](../NFs/amf/internal/context/context.go#L305) 附近） | `LBOn = lb.On()`，之后不变（R4） |
| 何时选 | 鉴权开始、选 AUSF 之前（[gmm/handler.go:1692](../NFs/amf/internal/gmm/handler.go#L1692) 附近） | `LBOn` 且字段为空时，用 `lb.Pick` 一次选好 AUSF、UDM、UDR、PCF、CHF |
| 选 AUSF | [gmm/handler.go:1692](../NFs/amf/internal/gmm/handler.go#L1692) | `LBOn` 时 `AusfUri = APIRoot(LBAusf)`，跳过 NRF；否则走原代码 |
| 选 UDM | [gmm/handler.go:1020](../NFs/amf/internal/gmm/handler.go#L1020)、[consumer/nrf_service.go:130](../NFs/amf/internal/sbi/consumer/nrf_service.go#L130) | `NudmUECMUri = NudmSDMUri = APIRoot(LBUdm)`，否则原代码 |
| 选 PCF | [gmm/handler.go:716](../NFs/amf/internal/gmm/handler.go#L716) | `PcfUri = APIRoot(LBPcf)`，否则原代码 |
| 选 SMF | [consumer/smf_service.go:143](../NFs/amf/internal/sbi/consumer/smf_service.go#L143) | 按 UE 选（E15③）：`LBOn` 且 `LBSmf` 为空时 `lb.Pick("SMF")`，之后该 UE 的每个会话都 `SetSmfUri(APIRoot(LBSmf))` |
| 选 NSSF | [consumer/nrf_service.go:149](../NFs/amf/internal/sbi/consumer/nrf_service.go#L149) 附近 | NSSF 可多实例（E21），但不存 UE 状态，不放进链路、不加头；`LBOn` 时**每次请求**查实例表选 CPU 最低的，不走 disccache（R3） |
| 带头 | `consumer/` 下 ausf、udm、pcf、smf 四个 service 文件里所有带 UE 参数的发送函数（这些函数都有 `ue` 参数） | 在函数里 `GetTokenCtx` 之后 `ctx = lb.WithPath(ctx, ue 的链路.For(目标))`（7.2 节）；发往 SMF 的带 pcf、udm、udr、chf |
| 失败 | 上述发送函数的错误分支 | 【补充】直接目标连接失败时 `lb.MarkDown(addr)`。**不论哪一跳失败，都清空该 UE 的整条链路**，UE 重试时全部重新选（D13）。原因：下游的下游出错（如 UDM→UDR 失败）时，AMF 只收到 UDM 返回的 5xx，分不清是哪一跳坏了，只换 UDM 可能一直失败 |
| 回调地址 | [udm_service.go:407](../NFs/amf/internal/sbi/consumer/udm_service.go#L407)、[pcf_service.go:65](../NFs/amf/internal/sbi/consumer/pcf_service.go#L65) 用 `GetIPv4Uri()` | 不改代码，第 8 节注册 pod IP 后自动指向本 pod |

### 7.4 AUSF
- [ue_authentication.go:281](../NFs/ausf/internal/sbi/processor/ue_authentication.go#L281)：请求头有 `x-ty-udm` 时 `udmUrl = APIRoot(值)`，否则走原来的 `GetUdmUrl`（[consumer/nrf_service.go:231](../NFs/ausf/internal/sbi/consumer/nrf_service.go#L231) 取 `NfInstances[0]`）。结果仍存进 `UdmUeauUrl`（[:305](../NFs/ausf/internal/sbi/processor/ue_authentication.go#L305)），确认步骤沿用（[:133](../NFs/ausf/internal/sbi/processor/ue_authentication.go#L133)）。
- 鉴权上下文新增 `LBUdr`，从请求头取，确认请求再带来时覆盖。
- AUSF→UDM 的两个调用（生成鉴权向量、上报鉴权结果）带 `x-ty-udr`。这两个 consumer 函数 `GenerateAuthDataApi(udmUrl, supiOrSuci, authInfoReq)`、`SendAuthResultToUDM`（[udm_service.go:86、47](../NFs/ausf/internal/sbi/consumer/udm_service.go#L86)）的参数里没有链路，各加一个 `lb.Path` 参数，在函数里 `GetTokenCtx` 之后包进 ctx。

### 7.5 UDM
- UDM 调 UDR 时用 UE 上下文里的 `UdrUri`（[udr_service.go:56](../NFs/udm/internal/sbi/consumer/udr_service.go#L56) `getUdrURI`），所以只需在请求入口把头里的值写进去：
  - 【补充】UDM 加一个 gin 中间件：请求带 `x-ty-udr`、且路由参数是 SUPI 时，取（没有就新建）该 SUPI 的 UDM UE 上下文，设 `UdrUri = APIRoot(值)`；
  - 生成鉴权向量的请求路径里是 SUCI，在 [generate_auth_data.go:125](../NFs/udm/internal/sbi/processor/generate_auth_data.go#L125) 解出 SUPI 后做同样的设置。
- UDM→UDR 不带头。UDM 主动通知 AMF 用 AMF 留下的回调地址，不改。

### 7.6 PCF
- `getUdrUri`（[ampolicy.go:341](../NFs/pcf/internal/sbi/processor/ampolicy.go#L341)）被 AM 策略（[ampolicy.go:216](../NFs/pcf/internal/sbi/processor/ampolicy.go#L216)）和 SM 策略（[smpolicy.go:62](../NFs/pcf/internal/sbi/processor/smpolicy.go#L62)）调用。改为：请求头有 `x-ty-udr` 时直接用它，并写进 `ue.UdrUri`；没有就走原代码。
- AMF 和 SMF 按头找到同一个 PCF，SM 策略就能找到 AM 策略，不会出现 `USER_UNKNOWN`（[smpolicy.go:56](../NFs/pcf/internal/sbi/processor/smpolicy.go#L56)）。

### 7.7 SMF 的 SBI 部分（N4 部分见第 14 节）
- [pdu_session.go:28](../NFs/smf/internal/sbi/processor/pdu_session.go#L28) 创建会话时读 4 个头，存进 smContext（新增 `LBPcf, LBUdm, LBUdr, LBChf`）。
- **UDM**：现在 [pdu_session.go:115](../NFs/smf/internal/sbi/processor/pdu_session.go#L115) 调发现，结果写进**全局**的 `smfContext.UDMProfile`（[nrf_service.go:337](../NFs/smf/internal/sbi/consumer/nrf_service.go#L337)），[udm_service.go:84](../NFs/smf/internal/sbi/consumer/udm_service.go#L84) 等 4 处再从全局读，所有 UE 共用一个 UDM。改为每个 smContext 一个 UDM 地址：有 `LBUdm` 就用，否则回到全局 profile。那 4 个函数如果参数里没有 smContext，需要加上。
- **PCF**：[nrf_service.go:499](../NFs/smf/internal/sbi/consumer/nrf_service.go#L499) 和 [bsf_service.go:198](../NFs/smf/internal/sbi/consumer/bsf_service.go#L198) 写 `SelectedPCFProfile`，[pcf_service.go:62](../NFs/smf/internal/sbi/consumer/pcf_service.go#L62) 等 3 处从 profile 取地址。有 `LBPcf` 时跳过发现，这 3 处优先用 `APIRoot(LBPcf)`。
- **CHF**：[nrf_service.go:453](../NFs/smf/internal/sbi/consumer/nrf_service.go#L453) 写 `SelectedCHFProfile = NfInstances[0]`，[chf_service.go:126](../NFs/smf/internal/sbi/consumer/chf_service.go#L126) 从 profile 取地址。有 `LBChf` 时跳过发现，优先用 `APIRoot(LBChf)`。AMF 按 UE 选 CHF（E12），同一个 UE 的每个会话带来的 `x-ty-chf` 相同。
- SMF→PCF、SMF→UDM 带 `x-ty-udr`；SMF→CHF 不带。要包 ctx 的 consumer 函数：[pcf_service.go](../NFs/smf/internal/sbi/consumer/pcf_service.go) 的 `SendSMPolicyAssociationCreate`、`SendSMPolicyAssociationUpdateByUERequestModification`、`SendSMPolicyAssociationTermination`；[udm_service.go](../NFs/smf/internal/sbi/consumer/udm_service.go) 的 `UeCmRegistration`、`UeCmDeregistration`、`GetSmData`、`Subscribe`、`UnSubscribe`。`GetSmData`、`Subscribe` 的 ctx 由调用方传入（如 [pdu_session.go:141](../NFs/smf/internal/sbi/processor/pdu_session.go#L141)），在调用方 `GetTokenCtx` 之后包；其他几个在函数内部 `GetTokenCtx` 之后包。
- SMF→AMF 仍按 `ServingNfId` 去 NRF 查（[nrf_service.go:413](../NFs/smf/internal/sbi/consumer/nrf_service.go#L413)）。AMF 注册 pod IP 后查到的就是具体 instance，不改。

### 7.8 CHF、UDR、NRF、NSSF
- **CHF**：只被 SMF 调用，自己只调用 NRF（consumer 里只有 NRF），不读、不发头；只按第 8 节注册 pod IP。CHF 发给 SMF 的通知用 SMF 留下的地址。
- **UDR**：不读、不发头；只注册 pod IP。
- **NSSF**：可多实例；不存 UE 状态，AMF 每次请求按实例表选（7.3 节），不读、不发头；只注册 pod IP。已核对：只有 AMF 调用 NSSF，其他 NF 的代码里只在日志模块的 NF 名称表中出现 NSSF。
- **NRF**：单实例；只注册 pod IP。各 NF 通过配置里的 NRF 地址（Service 名）访问它，不受影响。

---

## 8. 在 NRF 注册 pod IP（全部 9 个 NF）

在每个 NF 的 context 初始化里，`RegisterIPv4` 赋值之后加：`agent.PodIP()`（[drain.go:54](../autoscaler/agent/drain.go#L54)）非空时，`RegisterIPv4 = pod IP`。HTTP 服务仍监听 0.0.0.0，不改 chart。**这一步不受 LB 开关控制**：单实例时注册 pod IP 和注册 Service 名效果相同。

| NF | 位置 |
|---|---|
| AMF | [context.go:125](../NFs/amf/internal/context/context.go#L125) |
| AUSF | [ausf_context_init.go:26-30](../NFs/ausf/internal/context/ausf_context_init.go#L26) |
| UDM | [context.go:109-115](../NFs/udm/internal/context/context.go#L109)、[util/init_context.go:22-28](../NFs/udm/internal/util/init_context.go#L22) |
| UDR | [context.go:129-134](../NFs/udr/internal/context/context.go#L129)、[util/init_context.go:20-25](../NFs/udr/internal/util/init_context.go#L20) |
| PCF | [context.go:103-110](../NFs/pcf/internal/context/context.go#L103)、[util/init_context.go:36-43](../NFs/pcf/internal/util/init_context.go#L36) |
| SMF | [context.go:151-154](../NFs/smf/internal/context/context.go#L151)（PFCP 的 NodeID 和地址另见第 14 节 S2） |
| NSSF | [context.go:36](../NFs/nssf/internal/context/context.go#L36)、[:79](../NFs/nssf/internal/context/context.go#L79) |
| CHF | [chf_context_init.go:33](../NFs/chf/internal/context/chf_context_init.go#L33) |
| NRF | 【实现时确认】NRF 自己的注册地址是否被其他 NF 使用（各 NF 找 NRF 用配置里的地址） |

UDM、UDR、PCF 各有两处初始化，【实现时确认】哪一处在启动路径上（或两处都改）。

**已核对 chart（gradiant/free5gc 0.1.2，12-19 下载）**：
- 所有 NF 的 `registerIPv4` 默认填 Service 名（如 `free5gc-smf-sbi`），`bindingIPv4` 都是 0.0.0.0，所以只改注册地址即可，监听不用改；
- 没有任何 NF 用 Multus 或 hostNetwork（free5gc 的部署脚本里也没有，只有 Aether 的脚本用了 Multus），每个 pod 只有一块网卡。`agent.PodIP()` 取"第一个非回环 IPv4 网卡"，就是 pod IP，不会取错（AUSF 的 PodUrl 已经这样用过，[AS 1216]）。

**效果：**
- NRF profile 里的地址变成 pod IP；
- 各 NF 自己拼的回调地址和 Location 都指向本 pod（AMF 的去注册回调、策略通知地址，SMF 的策略通知地址等）；
- 别人按实例 ID 去 NRF 查地址（如 SMF 按 ServingNfId 找 AMF），查到的就是具体 pod；
- 代价见 R3。

**【实现时确认】** AMF 在 NGAP 消息里也用 `RegisterIPv4` 填自己的 TNL 地址（[build.go:3081](../NFs/amf/internal/ngap/message/build.go#L3081) 等 3 处）。要确认这些消息在实验里是否会发出；经过 gateway 时，不能让 gNB 拿到 AMF 的 pod IP 后直接去连 AMF。

---

## 9. LB 总开关（E8）

**一个开关：`autoscaler/config/autoscaler.yaml` 里的 `lb.enabled`。**

| | `lb.enabled: true` | `lb.enabled: false` |
|---|---|---|
| controller | 一定运行（mode=off 时只推表、不调参，E7）；推送的实例表带 `enabled: true` | 按 mode 决定是否运行；运行时推 `enabled: false`（或不推） |
| 各 NF | 收到 `enabled: true` 后，新建的 UE 走 LB：AMF 按表选 instance、加头。各 NF **读头不看开关**，请求里有头就用（7.1 节） | 和现在一样：按 NRF 选 instance，不加头；也不会收到头 |
| gateway | 部署；PacketRusher 连 gateway | 不部署；PacketRusher 直连 AMF 的 Service（现状） |
| AMF ID 号段 | 由 gateway 的 HELLO 设定 | 原范围（没有 HELLO） |
| SMF 编号、TEID 号段、UE IP 子池 | 由 controller 分配的编号决定（第 14 节） | 原范围（没有编号，单 SMF） |
| 缩容 | 两步：retiring → 超时 → 删除（10.4） | 原缩容逻辑 |
| pod IP 注册、SMF NodeID 用 pod IP | 都用 pod IP | 同左（不受开关影响） |

- NF 进程启动时默认 LB 关闭，直到收到 controller 推来的 `enabled: true`。所以只有一个开关，不需要重编镜像或改 chart。
- 【补充】开关只在两轮实验之间切换：`apply_config.sh` 读到 `lb.enabled` 变化时，重启各 NF 和 controller，并按开关部署或删除 gateway、改 PacketRusher 的 AMF 地址（R14）。
- 启动顺序（R4）：UPF → 各 NF → controller → 等实例表推到各 NF 和 gateway、SMF 报告就绪 → gateway 连上所有 AMF → 启动 PacketRusher。

---

## 10. controller 和 agent

### 10.1 配置（`autoscaler.yaml` 新增）
```yaml
lb:
  enabled: true              # E8 总开关
  push_interval_ms: 1000     # E2：推送/刷新周期，不能小于 sampling.interval_ms
  sbi_port: 8000
  ngap_port: 38412
  down_after_failures: 3     # 连续拉取 metrics 失败几次算 down
  drain_timeout_s: 5         # E13：标 retiring 后等多久删 pod
  smf_max_instances: 4       # 第 14 节：SMF 编号上限，也是 UE IP 池切分的份数（第 3 节第 1 问）
```
12-22 新增 `lb.pick` 和 `instance.initial`，见第 19 节。

### 10.2 推送实例表
- **mode=off 也运行**：`lb.enabled` 为真时，[config.go:95](../autoscaler/controller/config.go#L95) 允许 mode=off，`apply_config.sh` 不再停掉 controller。mode=off 时只采样、推表、分配 SMF 编号，不发调参命令，跳过各个 decide 函数。（12-22 起 mode=off 还会保持初始 instance 数、给每个进程发一次初始值，见第 19 节。）
- **建表**：每 `push_interval_ms` 从 `c.instances` 建一次：
  - NF、pod 名、`IP:sbi_port`（AMF 另加 `IP:ngap_port`）；
  - 就绪 = pod 就绪（[cluster.go:65](../autoscaler/controller/cluster.go#L65)）且最近一次拉取成功且 agent 报告的 `lb_ready` 为真；
  - retiring：正在等待删除的 instance；
  - down：连续拉取失败次数 ≥ `down_after_failures`，或 pod 不在运行；
  - CPU：最近一个推送周期的 `cpuCores`（[controller.go:368](../autoscaler/controller/controller.go#L368)），即用掉的核数，不除以 GOMAXPROCS（D11）；
  - SMF 的编号（10.3、第 14.3 节）；
  - 表头带 `enabled`。
- **推送**：并发 `POST http://<pod IP>:7070/agent/v1/lbview` 给所有 NF 和 N2GW 的 pod，每个超时 300 ms，失败只记日志。AMF 和 gateway 用全表选 instance；SMF 从表里取自己的编号；其他 NF 只用 `enabled`。
- **采样对象**：把 `N2GW` 加入采样列表（[config.go:21](../autoscaler/controller/config.go#L21) `nfNames`），但不参与任何调参和扩缩决策。

### 10.3 agent
- [agent.go:135](../autoscaler/agent/agent.go#L135) 的 `handler()` 加路由：`POST /agent/v1/lbview` → `lb.HandleView`。
- metrics 回复（[agent.go:142](../autoscaler/agent/agent.go#L142)）新增：
  - `lb_ready`：已收到至少一份实例表，且 `lb.SetReady` 的值为真（7.1 节）；
  - `lb_index`（仅 SMF）：当前使用的编号，未分配时为 −1。controller 重启后据此找回已分配的编号。

### 10.4 缩容：retiring → 超时 → 删除（E9、E13）

现在的 [removeInstance](../autoscaler/controller/instances.go#L243) 先发 retiring，再立刻删 pod 并减副本数。开 LB 时拆成两步：

1. **决定缩容**（沿用现有缩容决策选出要删的 pod）：给该 pod 的 agent 发 retiring，并在实例表里把它标成 retiring。从下一次推送起，AMF 和 gateway 不再把新 UE 分给它；已绑定它的 UE 照常发给它。
2. **等待并删除**：标 retiring 满 `drain_timeout_s`（默认 5 s）后，调用现有的 `deleteFirst` 和 `scale`（[cluster.go:79](../autoscaler/controller/cluster.go#L79)），指定删这个 pod。pod 收到 SIGTERM 后按现有的 `agent.Drain` 等 HTTP 安静再退出。删除时仍绑定在它上面的 UE 会丢失状态（R2）。

补充规则：
- **AMF 本版不缩容（E16）**：现有缩容决策里有一条"AMF 上挂着 gNB 连接就不能删"（[instances.go:126](../autoscaler/controller/instances.go#L126) 检查 `ngap > 0`）。有了 gateway 后每个 AMF 都连着 gateway，这个条件永远成立，正好实现"AMF 不缩容"，代码不改。以后要缩 AMF 时，LB 打开的情况下跳过这条检查即可（gateway 本来就不会给 retiring 的 AMF 分新 UE）。
- 【补充】等待期间不再对同一个 NF 做新的缩容决策；扩容不受影响。
- 被删的 AMF 编号不再复用（E3）；之后带它 TMSI 的 UE 回来按新 UE 处理。
- 被删的 SMF 编号也不再复用（第 14.3 节）。

---

## 11. 异常处理

| 情况 | 处理 |
|---|---|
| AMF 发 SBI 请求时连接失败 | `lb.MarkDown(addr)` 并清空该 UE 对应的字段；本次流程按原有错误处理失败，UE 重试时重新选（D13） |
| 下游 NF 调用失败（如 UDM→UDR） | 下游不能自己换 instance（只有 AMF 做选择），把错误逐级返回；由 AMF 在 UE 重试时换 |
| 实例表里出现 down 的 instance | `Pick` 不再选它；已绑定它的 UE 下次请求失败后按第一行处理 |
| controller 停止推送 | 沿用最后一份表 |
| AMF 挂了 | gateway 把它移出可用列表；UE 带旧 TMSI 回来时按新 UE 处理，在新 AMF 上完整注册并选新链路；旧 instance 上的残留状态本版不清理（R8） |
| SMF 挂了 | 它的会话丢失；UPF 里它的会话留到 UPF 重启（R16）；它的编号不复用 |
| gNB 断开 | gateway 发 GNB_DOWN，AMF 删除该 gNB 上下文及其上的 RanUe |
| 扩容 | 新 instance 出现在表里并就绪后才会被选中；新 AMF 要先完成 HELLO、NG Setup 补发，并对每个 gNB 都回了 NG Setup Response（5.4 节）；各 NF 先对它预热连接（7.1 节）；新 SMF 要先拿到编号并和 UPF 建好 association |
| 缩容 | 10.4 节 |

---

## 12. 构建和部署

- **构建**：[Dockerfile.custom](../Build/Dockerfile.custom) 中所有 `for nf in amf ausf …` 的循环（第 37、57、72、81、112、131、152 行）加入 `n2gw`，n2gw 的 go.mod 也要通过"agent 指向本地副本"的检查（第 79–83 行）；`build.sh` 同步。
- **K8s**：
  - 新增 gateway 的 Deployment（1 个副本，镜像同 free5gc-custom，启动 `/free5gc/n2gw`）和 SCTP Service（38412），只在 `lb.enabled` 时部署。**Deployment 必须命名为 `free5gc-n2gw`**：controller 按"`free5gc-` + NF 名小写"找 Deployment，按这个前缀找 pod（[cluster.go:44-62](../autoscaler/controller/cluster.go#L44)），名字不对就采不到 gateway，也推不了实例表给它；
  - 每次 helm upgrade 后仍要删除 chart 自带的 HPA（[HPA 1218]），否则扩出的 pod 会被删回 1 个。
- **PacketRusher**：按开关，gNB 配置里的 AMF 地址指向 gateway 或 AMF 的 Service；代码不改。
- **AMF**：SCTP 仍监听 38412，chart 里 `ngapIpList` 是 0.0.0.0（已核对），gateway 可以直接连各 pod IP。
- **SMF**：chart 里 PFCP 的 `listenAddr` 是 0.0.0.0，`nodeID` 和 `externalAddr` 默认填 Service 名 `free5gc-smf-pfcp`（已核对）。按第 14 节 S2 把后两者改成 pod IP，UPF 直接访问 SMF 的 pod IP:8805。
- **chart 自带的各 NF Service**：保留。LB 打开时 SBI 不再经过它们（NRF 除外）；UPF 仍用 `free5gc-upf-pfcp` 这个 Service 名作为 NodeID，不改。
- **UPF**：每轮实验前重启（R16）。
- **日志脚本（E20，单独做，不在本计划的代码改动里）**：PFCP_log、HTTP_log、AMF_log 等写在各自 pod 里。拉日志的脚本要遍历每类 NF 的所有 pod，文件名里带上 pod 名；分析脚本现在按"每类 NF 一个日志文件"读取，要先把同一类 NF 各 pod 的日志合并，再按 UE 关联。

---

## 13. 实施顺序和验证

每一步的检查都是**数据正确性检查**：成功率、日志齐全、配置生效、归属唯一，不做开/关对比实验。

| 步骤 | 内容 | 检查 |
|---|---|---|
| A | pod IP 注册 + `agent/lb` + RoundTripper 注入 + agent 路由和新指标 + controller 推送 + 各 NF 读写头 + 开关。所有 NF 各 1 个 instance，PR 仍直连 AMF | LB 开、关两种状态下注册和 PDU 都全部成功；HTTP_log 里目标 URI 是 pod IP；LB 开时发往 AUSF/UDM/PCF/SMF 的请求带了 D9 规定的头（HTTP_log 新字段），发往 UDR/CHF 的不带；LB 关时都不带；第 16 节 HTTP_log 的 `lb_hdr`、`lb_inj_ns`、`lb_ns` 都有值（按 16.5 节的表，该有的 NF 都有）；每个 pod 的 LB_log 每秒有 `view` 行；各 NF 的 accesslog `Dropped()` 和 `LineReallocs()` 都是 0 |
| B | AUSF、UDM、UDR、PCF、CHF 各 2 个，AMF、SMF 各 1 个；注册 + PDU | 按 UE 汇总 HTTP_log：每个 UE 在每类 NF 上只出现一个目标地址；两个 instance 都分到 UE；PCF 没有 `USER_UNKNOWN`；各 instance 每秒新 UE 数的变化（R1） |
| C | gateway + 2 个 AMF | AMF_log：每个 UE 的 NGAP 全在一个 AMF；NGAP id 和 TMSI 落在各自号段；Service Request 和重新注册（PR 会带 5G-S-TMSI）回到原 AMF；运行中加第 3 个 AMF，它只收到新 UE；gateway CPU。**6.1 节**：AMF 日志里没有 "latching into dGNB mode"；中途重启一次 gateway 后，AMF 的 `worker_num.txt` 里 used_workers 继续增长（没有被锁到一个 worker）。**5.4 节**：删掉一个 AMF pod，gNB 侧没有收到 AMF Status Indication，N2GW_log 里有一条 `route=swallow`。**第 16 节**：N2GW_log 的每条上行能按序号在 AMF_gw_log 里找到对应行，反之亦然；每行 `kin ≤ rx ≤ tx0 ≤ tx1`，`kin` 不为 0；`full_decode` 次数为 0；N2GW_log 和 AMF_gw_log 的环形缓冲丢弃数都为 0；AMF_gw_log 下行行有 `frame_ns`；用 AMF_log 的 `gnb`、`amf_ue_id`、`ran_ue_id` 能把每条 UE 相关的 N2GW_log 行归到唯一一个 SUPI；运行中加的第 3 个 AMF，各 NF 的 LB_log 里对它的 `warm` 行早于第一个发往它的 UE 请求；用 `nstat` 或 `/proc/net/sctp/snmp` 确认 gateway 的 SCTP 没有重传 |
| D | 2 个 SMF + 1 个 UPF（第 14 节） | 先建立一批会话，再上线第二个 SMF：原有会话没被删；两个 SMF 分配的 UE IP 和 TEID 不重复；UPF 的会话报告回到原 SMF；同一个 UE 的多个会话都在同一个 SMF；新 SMF 在 association 建好前没有被选中 |
| E | 缩容 | 让 controller 缩掉一个 instance：retiring 之后它不再收到新 UE；`drain_timeout_s` 后 pod 被删；记录删除时还有多少 UE 的请求失败（R2） |

---

## 14. SMF 扩容（UPF 不扩容）

### 14.1 规则（E15）
1. SMF 和 UPF 之间维护持久的 PFCP association。free5gc 的 UPF 支持和多个 SMF 建立 association（UPF 按对端 NodeID 分别保存节点和会话，[association.go:20-33](../NFs/upf/internal/pfcp/association.go#L20)）。新扩出的 SMF 要先和 UPF 建好 association。
2. SMF 给 UE 分配 IP 和 TEID，所以不同 SMF 分配的 UE IP、TEID 要分块。每个 SMF instance 创建后获得：**独立的 PFCP NodeID、独立的 UE IP 子池、独立的 TEID 号段**。
3. 按 UE 分配 SMF：一个 UE 的所有会话选同一个 SMF（7.3 节"选 SMF"）。
4. 其他 LB 部分和其他 NF 一样：按头选 PCF/UDM/UDR/CHF（7.7 节）、注册 pod IP、实例表、选 CPU 最低、超时缩容。

### 14.2 改动

| # | 内容 | 现状（已核对） | 改法 |
|---|---|---|---|
| S1 | 按 UE 选 SMF | SMF 自己按 SUPI 保存每 UE 数据：每个 UE 的 PDU 会话数（[sm_ue.go:5-38](../NFs/smf/internal/context/sm_ue.go#L5)） | AMF 的链路加 `LBSmf`，UE 第一次建会话时选定，之后的会话沿用（7.3 节） |
| S2 | 独立的 PFCP NodeID 和地址 | `ListenAddr`、`ExternalAddr`、`CPNodeID` 在 [context.go:186-202](../NFs/smf/internal/context/context.go#L186) 从配置读，所有 pod 相同。UPF 收到 Association Setup 时，若 NodeID 已存在，会 `Reset` 删除该节点的全部会话（[association.go:33](../NFs/upf/internal/pfcp/association.go#L33)、[node.go:627](../NFs/upf/internal/pfcp/node.go#L627)） | 三者都改成本 pod IP，在 context 初始化时完成（pod IP 启动时就知道，不用等编号）。UPF 会把各 SMF 当成不同节点；UPF 发出的会话报告回到对应的 SMF；SEID 也不冲突（UPF 按节点分别保存会话） |
| S3 | 和 UPF 建 association | SMF 启动时 `ToBeAssociatedWithUPF` 发 Association Setup，失败会重试（[association.go:18](../NFs/smf/internal/sbi/processor/association.go#L18)）；分配规则前检查 `upf.IsAssociated()`（[upf.go:616](../NFs/smf/internal/context/upf.go#L616)） | 不改建立流程。新增就绪条件：所有配置的 UPF 都 `IsAssociated()` 且已拿到编号时，`lb.SetReady(true)`；在那之前 controller 不把它标成就绪，AMF 不会选它 |
| S4 | SMF 编号 | 没有 | controller 分配（14.3），随实例表推送；SMF 用 `lb.Self()` 取自己的编号 |
| S5 | TEID 号段 | SMF 替 UPF 分配本地 TEID（[sm_context.go:251](../NFs/smf/internal/context/sm_context.go#L251) `GenerateTEID`），生成器是 1..MaxUint32（[context.go:260](../NFs/smf/internal/context/context.go#L260)） | 编号 i（从 0 起）的 SMF 用 `[i×2²⁴+1, (i+1)×2²⁴−1]`，即每个 SMF 约 1677 万个 TEID |
| S6 | UE IP 子池 | 启动时用配置为每个 DNN 建地址池（[user_plane_information.go:143](../NFs/smf/internal/context/user_plane_information.go#L143)；静态池在 [:151](../NFs/smf/internal/context/user_plane_information.go#L151)） | 把每个动态池按 `smf_max_instances` 平均切成不重叠的子网，编号 i 用第 i 份。UPF 配置里的 DNN 网段仍是整个池，覆盖所有子池，不用改。静态池实验不用；如果要用，需要另行按 UE 固定 SMF |
| S7 | 拿到编号前不建会话 | TEID 生成器和地址池在启动时就建好 | LB 打开时，SMF 收到编号后才按号段重建 TEID 生成器和地址池（此时还没有会话）；收到之前，建会话请求返回 503（正常情况下 AMF 不会选未就绪的 SMF，这只是兜底） |

### 14.3 SMF 编号
- **controller 分配**：第一次看到某个 SMF pod 时，分配一个还没用过的编号（从 0 开始），写进实例表里该 SMF 那一行。
- **只增不复用**：SMF 被删（超时缩容）或崩溃时，它在 UPF 里的会话和 TEID 不会被清理（R16），号段如果给了新 SMF 会冲突。所以编号不复用，直到下一次部署（UPF 也重启）。
- **上限**：编号达到 `smf_max_instances` 后，controller 不再扩 SMF，记一条 alert（第 3 节第 1 问）。
- **controller 重启**：从各 SMF 的 agent 读回 `lb_index`，下一个编号 = 已知最大值 + 1。
- **LB 关闭时**：不分配编号，SMF 用原来的完整 TEID 范围和地址池（只有 1 个 SMF）。

### 14.4 风险
- UPF 是所有 SMF 共用的串行点（R15）。
- SMF 被删或崩溃后，UPF 里的旧会话留到 UPF 重启（R16）；每轮实验前重启 UPF。
- 编号用完后不能再扩 SMF（14.3）。

---

## 15. 不在本版范围

- UE 状态定期外置（你以后加），以及基于外置状态的无损缩容和故障接管；
- 已绑定 UE 的迁移、按负载重新分配老 UE；
- UPF 扩容和 UPF 选择（E5、E14）；
- NRF 多实例；
- AMF 缩容（E16）；
- 多实例时的日志脚本重写（E20，单独做）；
- 多个 gateway、gateway 高可用；
- AMF 之间的 UE 上下文转移；
- 规范里"发给同组任意 instance"的做法（R10）；
- gateway 的轻量 NGAP 解析（只在完整解码成为瓶颈时做）；
- SMF 退出时主动清理 UPF 上自己的会话（UPF 不支持 Association Release，需要逐个发 Session Deletion；做了之后 SMF 编号才能复用）；
- 换链路后让 UE 重新注册（R19）、选择时的本地修正（R20）、controller 知道"扩容只对新 UE 有效"（R21）（E26）；
- PacketRusher 对同一个 gNB 开多条 association（消掉 gateway 单读协程的排队，5.6 节末尾）；每个 AMF 多条 association；
- AMF 一侧的 Nagle（E28，不处理）。

---

## 16. 时延日志（E27）

目标：**不做开/关对比，直接从日志算出每个 UE 的注册时延里，gateway 和每个 instance 的 LB 模块各多了多少。**

### 16.0 所有日志都异步写，不给请求增加时延

**规则**：gateway 和 LB 的日志，在请求路径（转发一条 NGAP 消息、处理一个 SBI 请求、AMF worker 处理一条消息）上只允许做两件事：**读时钟、把原始数值写进内存**。格式化、加锁入队、唤醒别的协程、写文件，都不在请求路径上。所有新日志都受编译期常量开关控制：gateway 和 lb 包各新增一个开关，NF 侧沿用 `accesslog.Enabled`；关掉时这些代码不会被编译进去。

| 日志 | 写法 | 请求路径上多做的事 |
|---|---|---|
| N2GW_log（gateway，新） | 每个读协程（以及 P8 的发送协程）有自己的环形缓冲。记录是固定大小的结构体，只有整数和时间。写盘协程每 10 ms 取一次，格式化到复用的缓冲里再写文件。缓冲满了就丢弃并计数（5.6 节 P6） | 读 3 次时钟（`rx`、`tx0`、`tx1`；`kin` 由内核带回，不用读），写一个结构体。不加锁，不唤醒，不分配 |
| AMF_gw_log（AMF，新） | **不走 AMF 现有的 accesslog channel**：那个 channel 是全部日志共用的，发一次要加一次锁，写盘协程空闲时还要把它唤醒，高负载时所有 worker 都在争这把锁。改成单独的无锁环形缓冲：按序号分成 64 片，每片用一个原子下标，生产者占一个槽、写入结构体、置就绪标志；单独的写盘协程每 10 ms 扫一遍，格式化后写文件。缓冲满了就丢弃并计数 | 上行：不读时钟（`t` 用现有的 `RecvTime`），写一个结构体。下行：读 3 次时钟（`frame_ns` 两次、`t` 一次），写一个结构体。每条一次原子加，不加锁，不唤醒，不分配 |
| LB_log（各 NF，新，16.5 节 L6） | lb 包自己的写盘协程，入队的是原始数值 | 不在 UE 的路径上：收实例表在 agent 的 HTTP 协程里（每秒一次），预热在后台协程里 |
| 现有日志新加的字段（L1–L4，以及 AMF_log 的 `gnb`、`amf_ue_id`、`ran_ue_id`） | 写文件仍是异步的（写盘协程）。但这些现有日志的整行，**本来就是在请求路径上同步拼好再入队的**：HTTP_log 那一行在 RoundTrip 返回响应之前拼（[httptransport.go:424-427](../NFs/amf/internal/accesslog/httptransport.go#L424)）；AMF_log 上行那一行在处理 NAS 之前拼（[nas/handler.go:202](../NFs/amf/internal/nas/handler.go#L202)）。新字段跟着这一行一起拼 | 每个请求多拼几个整数和一个最长约 90 字节的字符串（`lb_hdr`），加上 L1、L3、L4 各自读 2 次时钟，合计约 0.1–0.2 µs（估算）。`httpLineCap` 必须同时加大（第 17 节 C7），否则这一行会多一次分配和整行复制。不加入队次数，不加锁 |

**还剩一点没有降到 0**：最后一行的 0.1–0.2 µs。要降到 0，就得把现有日志改成"只记原始数值、由写盘协程格式化"，这会动到所有现有日志的写法，本 plan 不做。计时用的读时钟（每次约 25 ns）在所有方案里都需要，并且会算进测出的值。

### 16.1 gateway 记的 4 个时刻

你要的 4 个时刻都在 N2GW_log 里（每条消息一行，`dir` 区分方向）：

| 你要的时刻 | 字段 |
|---|---|
| 收到 gNB 消息的时间 | 上行行的 `kin`（内核收到）、`rx`（gateway 读到） |
| 转发给对应 AMF 的时间 | 上行行的 `tx0`（开始写）、`tx1`（写完） |
| 收到 AMF 消息的时间 | 下行行的 `kin`、`rx` |
| 转发给对应 gNB 的时间 | 下行行的 `tx0`、`tx1` |

"收到"要记两个时刻：高负载时，消息可能先在内核接收队列里等（读协程忙、或者没抢到 CPU，见 5.6 节末尾），`rx` 只是读到的时刻，看不到这段等待。`kin` 是内核收到这条消息的时刻：gateway 的 socket 开 `SO_TIMESTAMPNS`，每次 `recvmsg` 时内核会在控制信息里带回来（所以 gateway 要自己封 recvmsg，5.6 节 P3）。【实现时确认】SCTP 在 veth 上带回的时间戳是有效的：先验证 `kin ≤ rx` 且差值合理。如果无效，`kin` 记 0，这段等待就测不到。

### 16.2 gateway 多出来的时延怎么算

对每条经过 gateway 的消息：

| 段 | 定义 | 含义 |
|---|---|---|
| G | `tx1 − kin` | 消息在 gateway 里的全部时间，分成下面三段 |
| Q | `rx − kin` | 读到之前的等待：排队、读协程被唤醒、抢 CPU |
| P | `tx0 − rx` | 解析、选目标 |
| W | `tx1 − tx0` | 写的系统调用；走了 P8 积压队列的消息，`tx1` 是发送协程写完的时刻 |

- **一个 UE 的注册里 gateway 多出来的时延 = 该 UE 所有 NGAP 消息的 G 之和 + 每条消息多一次 pod 间传输**。注册过程的 NGAP 消息一条接一条，都在关键路径上，所以直接相加。
- **多出的那次 pod 间传输**：没有 gateway 时 gNB→AMF 本来就有一次传输，有了 gateway 变成两次。同一节点上，veth 转发通常在发送方的 `sendmsg` 返回之前，就已经把消息放进了对方的接收队列，所以这次传输大部分已经算在 W 里。软中断被推迟到 ksoftirqd 时会多出一段，这一段不在 G 里。
- **H 作为参考**：上行 `H = amf.t − gw.tx1`（gateway 写完到 AMF 读到），下行 `H = gw.rx − amf.t`（AMF 写完到 gateway 读到）。H 包含传输时间和接收方的读等待。接收方是 AMF 时，这个读等待没有 gateway 也存在，不算 gateway 多出来的，所以 H 只用来看传输有没有异常变大，不加进 G。
- **时钟**：G、Q、P、W 都是 gateway 一个进程里的时刻，不存在时钟对不齐的问题。H 跨进程；gateway 和 AMF 在同一节点上时用的是同一个时钟（5.6 节 P7）。

### 16.3 gateway：`/tmp/N2GW_log.txt`（JSONL，每条转发的消息一行）

| 字段 | 含义 |
|---|---|
| `dir` | UL / DL |
| `gnb`、`amf` | gNB 编号；AMF 编号（广播的上行为 −1） |
| `seq` | 帧头里的序号：上行由 gateway 分配，下行由 AMF 分配 |
| `proc`、`pdu` | NGAP 过程码；PDU 类型（initiating / successful / unsuccessful） |
| `amf_ue_id`、`ran_ue_id` | 上行由轻量解析得到；下行 `amf_ue_id` 取帧头的 UE 键，`ran_ue_id` 为空 |
| `route` | 上行：`new` / `ngapid` / `tmsi` / `tmsi_miss`（TMSI 指向的 AMF 不存在，按新 UE 处理）/ `bcast` / `reply`；下行：`fwd` / `dedup`（重复的回复，丢弃）/ `swallow`（5.4 节拦下的） |
| `kin` | 内核收到这条消息的时刻（16.1 节） |
| `rx` | 读协程的 `recvmsg` 返回 |
| `tx0` | 开始写（解析、选目标结束） |
| `tx1` | 写完 |
| `queued` | 上行写 AMF 时走了 P8 的积压队列（这一行由发送协程在写完时记） |
| `full_decode` | 轻量解析失败、退回完整解码时为 true |

另外每秒一行汇总：环形缓冲丢弃数、完整解码次数、各 AMF 积压队列的最大长度、各方向消息数。

### 16.4 AMF 侧为对齐 gateway 加的日志

- **新增 `/tmp/AMF_gw_log.txt`**（只对 gateway 连接记，每条 NGAP 一行）：`dir`、`seq`、`t`，下行另有 `frame_ns`。
  - 上行：`t` = 读协程的 SCTPRead 返回（就是现在 `Task.RecvTime` 的那个时刻，经 `RecvInfo` 带进 worker）。在 worker 开始处理这条消息时记，不在读协程里记。
  - 下行：`t` = `SendToRan` 写完；`frame_ns` = 加 21 字节帧头的耗时。在写完之后记。
  - 为什么要单独一个文件：现在的 AMF_log 只记带 NAS 的消息（上行在 NAS 层记，[nas/handler.go:202](../NFs/amf/internal/nas/handler.go#L202)；下行只记有待发 NAS 的，[send.go:85](../NFs/amf/internal/ngap/message/send.go#L85)）。注册里不带 NAS 的消息（如 InitialContextSetupResponse）在 AMF 侧没有时间，算不出它的 H。
  - 和 N2GW_log 对齐：上行按 `seq`；下行按（AMF 编号，`seq`）。
- **AMF_log（`LogNGAP`，[accesslog.go:869](../NFs/amf/internal/accesslog/accesslog.go#L869)）每行加 `gnb`、`amf_ue_id`、`ran_ue_id`**：N2GW_log 里只有 NGAP id，没有 SUPI，要靠这三个字段把 gateway 的每一行归到 UE 上。注册请求那一行同时有（gnb，ran_ue_id，amf_ue_id，SUCI），之后的行有 amf_ue_id 和 SUPI。直连 gNB 时 `gnb` 为 0。

### 16.5 每个 instance 的 LB 模块：加哪些日志

**加的 6 项**（gateway 的日志见 16.1–16.4，不在这里）：

| # | 日志 | 加什么 | 定义：计时从哪到哪 | 什么时候写 |
|---|---|---|---|---|
| L1 | HTTP_log 发送方记录（现有，`LogHTTP`，[accesslog.go:728](../NFs/amf/internal/accesslog/accesslog.go#L728)） | 字段 `lb_inj_ns` | （AMF 还要加上：上一次请求之后做的选择的耗时，见 L4）`WithPath` 开始→结束，加上 `Inject` 开始→结束。`WithPath` 在 consumer 函数里，`Inject` 在 RoundTrip 开头，两段都在现有的 `req_time` 之前，所以现有的 `latency_us` 不包含它们。`WithPath` 把自己的耗时存进放到 ctx 里的 Path，`Inject` 取出来和自己的耗时相加 | 随这条请求现有的记录一起写 |
| L2 | 同上 | 字段 `lb_hdr` | 不是时延：本请求带出去的 `x-ty-*` 值，如 `udm=10.244.4.22:8000,udr=10.244.3.9:8000`，不带为空。用来按下游 instance 归类，以及第 13 节检查头带得对不对 | 同上 |
| L3 | HTTP_log 接收方记录（现有，`LogHTTPInbound`） | 字段 `lb_ns` | 从读第一个 `x-ty-*` 头之前，到链路写进 UE 上下文之后。AUSF：读 2 个头、存进鉴权上下文、拼出 UDM 地址；UDM：中间件读头、取（或新建）UE 上下文、写 `UdrUri`（生成鉴权向量的请求在解出 SUPI 之后做，同样计入）；PCF：读头、写 `ue.UdrUri`；SMF：读 4 个头、存进 smContext。LB 代码把值 `c.Set` 进 gin.Context，入站日志中间件在 `c.Next()` 之后取（如 [udm httptransport.go:563](../NFs/udm/internal/accesslog/httptransport.go#L563)），所以 LB 中间件要排在入站日志中间件后面 | 随这条请求现有的入站记录一起写 |
| L4 | **实现时改为计入 L1**（第 18 节） | — | AMF 每次选择（从调 `lb.Pick` 之前，到选中的地址写进 AmfUe 之后）的耗时，计入用到这次选择的第一个请求的 `lb_inj_ns`：选链路→发给 AUSF 的鉴权请求；选 SMF→CreateSmContext；选 NSSF→那次发给 NSSF 的请求。原因：AMF_worker_log 只有注册里 3 种 NAS 消息的行，建会话时选 SMF 的那条消息没有 worker 记录，放不进去 | 随那个请求的 HTTP_log 记录一起写 |
| L5 | AMF_gw_log（新文件，16.4 节） | 下行行的 `frame_ns` | 拼 21 字节帧头开始（分配缓冲）→拼完（写之前）。只有 gateway 连接有 | 这条下行消息写完之后 |
| L6 | **新文件 `/tmp/LB_log.txt`**（JSONL；写法见 16.0 节） | 两种行：`view` 和 `warm` | `view`：每收到一份实例表一行，记收到的时刻、表的序号、`enabled`、实例数、处理耗时（解析 JSON 开始→替换快照之后）。`warm`：每完成一次连接预热一行，记目标地址、开始、结束、是否成功 | `view` 每秒约 1 行；`warm` 只在表里出现新 instance 时 |

**每个 NF 有哪些**（9 个 NF 的 HTTP_log 都会有 L1、L2 两个字段；表里标"≈0/空"的是这个 NF 发出的请求本来就不带头）：

| NF | L1 `lb_inj_ns` | L2 `lb_hdr` | L3 `lb_ns` | L4（计入 L1） | L5 `frame_ns` | L6 LB_log |
|---|---|---|---|---|---|---|
| AMF | 有（发往 AUSF/UDM/PCF/SMF） | 有 | — | 有 | 有 | 有 |
| AUSF | 有（发往 UDM） | 有 | 有 | — | — | 有 |
| UDM | ≈0（发往 UDR 不带头） | 空 | 有 | — | — | 有 |
| PCF | ≈0 | 空 | 有 | — | — | 有 |
| SMF | 有（发往 PCF/UDM） | 有 | 有 | — | — | 有 |
| UDR、CHF、NSSF、NRF | ≈0 | 空 | — | — | — | 有 |

**怎么算**：
- **某个 instance（pod）在 UE 路径上的 LB 额外时延** = 这个 pod 日志里 L1 + L3 + L4 + L5 之和。可以按请求、按 UE 或按时间窗汇总；日志本来就按 pod 分文件（E20 的脚本按 pod 拉取）。
- **某个 UE 的 LB 额外时延** = 它经过的各个 pod 上这 4 项之和，按 UE id 关联（和现在关联 HTTP_log 的方式一样）。
- L6 不在 UE 的路径上，单独看：每个 pod 每秒花在处理实例表上的时间，以及预热有没有在第一个 UE 到来之前完成。

**注意**：
- 每段计时读两次时钟，约 50 ns，这部分会算进测出的值。
- UDM 的 `lb_ns` 会略偏高：中间件新建 UE 上下文的那一次，没有 LB 时原代码稍后也会建（`getUdrURI` 找不到就新建），LB 只是把它提前了。
- 这些日志只算 LB 多做的事。LB 也省掉了一些事：AUSF 找 UDM、PCF 和 UDM 找 UDR、SMF 找 PCF/CHF/UDM，原来要查 NRF（有缓存），现在直接用头里的地址。省下的时间不计入；要算的话需要做对比实验。
- 加字段后 `httpLineCap` 要相应加大（第 17 节 C7）。
- L6 由 lb 包自己的异步写盘协程写（agent 不在各 NF 的 accesslog 包里），开关是 lb 包里的编译期常量。

### 16.6 不单独记的，以及原因

| 项 | 原因 |
|---|---|
| 多出来的请求头的 HPACK 编码、解码 | 发生在 Go 的 HTTP/2 库内部，没有可以插桩的点；每个头只有几个字节，时间包含在现有 HTTP_log 的时间点里 |
| 按 pod 建新连接 | 7.1 节的预热让 UE 请求不会碰上建连接；现有 HTTP_log 的 `conn_reused=false` 能看出有没有漏网的 |
| 实例表推送、HELLO、NG Setup 补发 | 不在 UE 的路径上（实例表的处理耗时见 16.5 节 L6） |
| AMF 上行读 21 字节帧头、按 UE 键选 worker | 只有几十纳秒；而且省掉了原来对每条消息的整条解码（6.1 节），合起来是减少 |
| 读 `On()`、原子读实例表指针 | 几纳秒，测量本身（读两次时钟约 50 ns）比它还贵 |

---

## 17. 编译问题的处理（E25）

| # | 问题 | 处理 |
|---|---|---|
| C1 | 所有 NF 的 consumer 函数在函数内部用 `GetTokenCtx` 新建 ctx（OAuth2 关闭时是 `context.TODO()`），调用方的 ctx 进不了请求。编译能过，运行时不带头 | `WithPath` 写在 `GetTokenCtx` 之后（7.2 节）。要改的函数：AMF 见 7.3 节"带头"；AUSF 的 `GenerateAuthDataApi`、`SendAuthResultToUDM` 加 `lb.Path` 参数（7.4 节）；SMF 的 8 个函数见 7.7 节。UDM、PCF、CHF、UDR、NSSF 不发头，不用改 |
| C2 | lb 和 agent 互相 import 会成环：agent 要 import lb（注册 `/agent/v1/lbview` 路由、报 `lb_ready`），而 7.1 节的 `Self()` 要用 `agent.PodIP()` | lb 只用标准库、不 import agent；`agent.Start` 时调 `lb.SetSelfIP(PodIP())` |
| C3 | `AmfRanPool` 是 `sync.Map`，key 是 `interface{}`。key 从 `net.Conn` 换成 `ranKey` 后，漏改的 `Load(conn)`、`Delete(conn)` 照样能编译，运行时静默找不到 | 字段改名（如 `AmfRanPool` → `ranPool`，不导出），所有访问都走 context 的方法：`NewAmfRan`、`AmfRanFind(conn, gnbID)`、`DeleteAmfRan(ran)`、`RemoveAllRanOfConn(conn)`、`RangeAmfRan(f)`。改名后旧的直接访问全部编译报错，逐个改：[context.go](../NFs/amf/internal/context/context.go) 378、384、394、427、519 行，[send.go](../NFs/amf/internal/ngap/message/send.go) 875、892 行，[init.go:325](../NFs/amf/pkg/service/init.go#L325)，[amf_ran.go:55](../NFs/amf/internal/context/amf_ran.go#L55)，[dispatcher.go](../NFs/amf/internal/ngap/dispatcher.go) 4 处 `AmfRanFindByConn`。原有语义不变 |
| C4 | free5gc/ngap v1.1.2 定义 `PPID uint32 = 0x3c000000`（ngap.go:13）：free5gc/sctp 不做字节序转换，常量按主机序（小端）直接写进内核，线上看到的才是 60 | `PPIDGateway` 用同样的写法定义在 lb 包里，AMF 和 gateway 共用；gateway 发给 gNB 的消息用 `ngap.PPID`，不能写 60 |
| C5 | 帧头在 AMF 和 gateway 两边各写一份，容易不一致 | 编码/解码（`PutHeader`、`ParseHeader`）放在 lb 包，两边都调它；附单元测试 |
| C6 | AMF 的 NGAP handler、`Task`、`Worker.handler`、`NGAPHandler.HandleMessage` 以及一路传到 NAS 层的 `recvTime` 都要多带 gNB 编号、序号 | 把 `recvTime time.Time` 换成 `RecvInfo` 结构体：只改一处类型，编译器列出全部调用点 |
| C7 | HTTP_log 加字段后超出 `httpLineCap`（每个 NF 的 accesslog 在格式化后会和这个常量比较） | 按新增字段的最大长度加大常量（`lb_hdr` 最长约 90 B），9 个 NF 各一份 |
| C8 | 新模块 n2gw | go.mod 用和 AMF 相同版本的 ngap v1.1.2、aper（只在轻量解析失败时完整解码用到）；SCTP 收发用 `golang.org/x/sys/unix` 自己封（5.6 节 P3），不用 free5gc/sctp 收发；agent 用 replace 指向本地；Dockerfile 里 agent replace 的检查加入 n2gw（第 12 节） |

---

## 18. 实现记录（12-19）

代码已按本文实现，未提交，未上集群。和前面各节不同的地方：

| # | 本文原来的写法 | 实现 | 原因 |
|---|---|---|---|
| I1 | 16.5 L4：AMF 的选择耗时记在 AMF_worker_log 的 `lb_pick_ns` | 计入用到这次选择的第一个请求的 `lb_inj_ns`（16.5 L1、L4） | AMF_worker_log 只记注册里的 3 种 NAS 消息，建会话时选 SMF 的那条消息没有 worker 记录 |
| I2 | 14.2 S6：SMF 按 `smf_max_instances` 切 UE IP 池，没写 SMF 从哪里知道这个数 | 实例表顶层加 `smf_max`（= `lb.smf_max_instances`），controller 每次推送都带；SMF 把每个动态池的地址范围平均分成 `smf_max` 段，用第 i 段，其余段在池里预留掉（池的网段不变） | SMF 需要知道切几份 |
| I3 | E19：任何一跳失败都清空整条链路，没写在哪里判断 | 统一在各 NF 的 RoundTrip 结束处判断：带着 AMF 链路的请求连接失败或收到 5xx，就清空该 UE 的链路；连接失败的那个地址在本进程里标记为不可选，直到下一份实例表 | 不用改每个 consumer 的出错分支 |
| I4（12-21） | 5.6 P8 只给上行（gateway→AMF）加了非阻塞发送和积压队列，下行写 gNB 是阻塞的 | 下行也一样：写 gNB 用 `MSG_DONTWAIT`，发不进去就进这个 gNB 自己的积压队列（上限 65536 条，超了丢弃并计数），由它专属的发送协程按顺序发；N2GW_log 汇总行加 `gnb_backlog_dropped`、`gnb_backlog_max`，走了积压的下行行 `queued=true` | 原来一个 gNB 不读，会卡住这个 AMF 发往所有 gNB 的下行，再反压到 AMF 的 worker（1k 个 gNB 时风险大） |

部署相关的改动：
- `autoscaler/deploy/apply_config.sh`：`lb.enabled` 为 true 时 `mode: off` 也让 controller 运行（只推表）；按开关部署或删除 gateway；开关变化时重启除 NRF 外的 8 个 NF（R14）。
- `autoscaler/deploy/n2gw-deploy.yaml`：gateway 的 Deployment（`free5gc-n2gw`，镜像同 AMF，启动 `/free5gc/n2gw`，不设 CPU limit）和 SCTP Service。
- `cloudlab/K8s/entry_free5gc.sh`：Service `free5gc-n2gw` 存在时，PacketRusher 连 gateway，否则连 AMF 的 Service。

---

## 19. LB 单独运行 + 每个 NF 的初始 instance 数（12-22）

需求：初始化时能配置每个 NF 有几个 instance；autoscaler 不启动时，LB 能单独运行。代码标记 `[LB 1221]`。

### 19.1 怎么用
`~/autoscaler/autoscaler.yaml` 里改三处，再运行 `~/autoscaler/apply_config.sh`：
```yaml
mode: off                    # 不调参、不扩缩、不开 gctuner
instance:
  initial: {default: 1, AMF: 2, UDM: 2, UDR: 2}   # 每个 NF 几个 instance
lb:
  enabled: true
  pick: round_robin          # 或 cpu
```
脚本会等到每个 instance 都能接 UE 才结束；等不到就报错，并列出还缺什么。每组实验前照常运行 `~/reset_autoscaler.sh`，它回到 `initial` 个 instance。

"单独运行"时 controller 进程仍然在：各 NF 和 gateway 靠它推的实例表选 instance。

### 19.2 `instance.initial`
| 模式 | 行为 |
|---|---|
| off（且 `lb.enabled`） | 副本数始终等于 `initial`：少了就补，多了就先 retiring 再删；被别人改掉（如 helm upgrade 改回 1）也会自动改回来 |
| act | 启动时补到 `initial`，缩容不低于它；再往上由扩容规则决定 |
| observe | 不改副本数；只有 reset 会用到它 |

启动时检查：整数且 ≥ 1；NRF 只能是 1；大于 1 必须开 LB；SMF 不超过 `lb.smf_max_instances`；act 和 observe 下不超过 `instance.max`。不写等于全部为 1。

mode off 下，controller 还给每个 NF 进程发一次 `http_conn.initial` 和 `gomaxprocs.initial`，所以 GOMAXPROCS 以 yaml 为准，不是 helm 里的环境变量。

### 19.3 `lb.pick`
- `cpu`（默认）：选上一个推送周期里 CPU 用得最少的（E11，不变）。两次推送之间的新 UE 全部去同一个 instance（R1）。
- `round_robin`：在可用的 instance 之间轮流。gateway 用它选 AMF，每个 AMF 用它选其他 NF；计数器在各自进程里，按 NF 分开。

### 19.4 其他改动
- controller 新增 `GET 127.0.0.1:7071/status`：core 是否齐全、缺什么、哪些 pod 多于 `initial`、SMF 编号。`apply_config.sh`、`reset_autoscaler.sh`、`deploy_shell/restart_free5gc.sh` 用它判断。
- reset 的报告改成每个 instance 一行。
- `lb.enabled` 从 true 改成 false 时，`apply_config.sh` 把各 NF 缩回 1 个：没有 LB 时，同一个 UE 的请求会落到不同 instance。
- `apply_config.sh` 先检查配置再重启 NF（原来先重启）。
- `deploy_shell/`：从 cloudlab/K8s 复制并改过的脚本，原脚本不动。日志收集脚本（E20）处理每类 NF 的所有 pod，合并后的每行末尾加 `"pod"` 字段，并收 N2GW_log、AMF_gw_log、LB_log。

### 19.5 注意
- 两个镜像要一起重编、一起换：`reset_autoscaler.sh` 在 NF 镜像里，新脚本需要新 controller 的 `/status`。
- controller 运行时滚动重启 SMF 会用掉新编号；编号用完后新 SMF 一直不就绪，运行 `~/reset_autoscaler.sh` 从 0 重新编号。

状态：单元测试通过，部署脚本用假的 kubectl 跑过；未上集群。

---

## 20. gateway 到每个 AMF 的多条连接（12-29）

代码标记 `[N2 conns 1229]`。取代 D3、5.1、5.2 节里"每个 AMF 一条 association，所有 gNB 共用"。

**原因**：1000 个 gNB 汇到一条 SCTP 上。首跑（C6320，1000 req/s）中一条连接最多读 7,000–10,000 条/s，并反复停顿，认证往返平均 90 ms；3200 req/s、2 个 AMF 时每条就需要 9,600 条/s。停顿的根本原因还没查清。

### 20.1 设计
- 环境变量 `N2GW_CONNS_PER_AMF`（`autoscaler/deploy/n2gw-deploy.yaml`）：`0`（默认）= 每个 gNB 一条；`N` = 所有 gNB 共用 N 条，按 gNB 编号 % N；`1` = 原来的做法。
- 每个 gNB 一条时：gNB 连上就给它向每个 AMF 各开一条，gNB 断开就关掉（AMF 按直连 gNB 断开处理，不再发 GNB_DOWN）。同一个 gNB 的消息始终走同一条，顺序不变。
- 每个 AMF 另有 0 号连接，不属于任何 gNB：最先建立，用 HELLO 拿到 AMF 编号，拿到之后才开其他连接。没有 gNB 时它也在，controller 靠它判断 AMF 可用。
- AMF 编号属于 AMF，不属于连接：后开的连接在 HELLO 里带已有的编号。AMF 的最后一条连接断开后才忘掉这个 AMF，重连时用新编号。
- 一条连接断开只影响它自己的 gNB；1 s 后重连，并补发 NG Setup。
- 每个 AMF 同时最多 64 个连接在建立（AMF 的 accept 队列是 128）。
- 顺带修正：NG Setup 和 HELLO_ACK 同时发生时，同一个请求可能发给 AMF 两次；现在只发一次。

AMF 的功能代码不变：gNB 上下文的键本来就是（连接，gNB 编号）。

### 20.2 一起要改的设置（`deploy_shell/deploy_LB.sh`）
- `ngapWorkerPoolSize: 7681`：调度器仍按 UE 键取模（6.1 节）。默认的 CPU 数 × 60 = 7680 和 2^32 的公因数太大，1000 个 gNB 的首条消息只落到 15 个 worker；7681 是质数，会落到 1000 个。脚本写进 chart 的 `amfcfg.yaml`，由 helm upgrade 生效。
- `lb.pick: round_robin`：见 R1。
- AMF 2 个，UDM 3 个，UDR 2 个，其他 NF 各 1 个。UDR 只有 1 个时会是下一个瓶颈：R7525 单 instance 实测，3200 req/s 时它平均用 13.8 核，GOMAXPROCS 是 16。

### 20.3 代价
- gateway 的线程数约等于 gNB 数 ×（1 + AMF 数）：1000 个 gNB、2 个 AMF 约 3000。Go 的上限是 10000，所以 1000 个 gNB 最多 8 个 AMF。
- N2GW_log 的每秒 summary 新增 `amf_conns`：可用连接总数，每个 gNB 一条时应等于（gNB 数 + 1）× AMF 数。

状态：单元测试通过（1000 个 gNB × 2 个 AMF 的模拟连接，含竞态检测），Linux 编译通过；没有用真实 SCTP 测过，未上集群。
