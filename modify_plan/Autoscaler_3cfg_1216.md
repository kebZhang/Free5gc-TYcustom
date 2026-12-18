# 控制面 NF 自动调整三种资源（HTTP 连接数 / GOMAXPROCS / instance 数）—— 需求文档（1216）

> **状态：第 8 版，代码已实现并提交（12-16），两个 `NF1HTTP_alllog_autoscaler_1216` 镜像已编出，还没上集群。总开关 `mode: off` 是之后加的，NF 那部分要重编镜像才有。**想快速看懂怎么实现，读第 3.1 节；怎么用，读第 12 节；测过什么，读第 13 节。
> 和 12-14 的 `autoscaler_design_zh.md`、`autoscaler_architecture_zh.md` 不一致的地方，以本文为准。主要区别：控制器直接拉 agent，不经过 Prometheus；不做 GC（12-18 起 GOGC 见 `AS_gctuner_plan_1218.md`）；GOMAXPROCS 查离线表。
>
> 文中的标记：
> - 没有标记 = 你给的需求；
> - **【补充】** = 原需求没写、但不定下来就没法写代码，我先给了一个默认做法。

---

## 0. 一页总结

架构：每个 NF 进程里编进一份 **NF monitor agent**（采集 + 执行），外面一个单独的 **controller pod**（收集 → 分析 → 协调 → 下发）。

| 资源 | 看什么 | 什么时候改 | 谁执行 | 范围 |
|---|---|---|---|---|
| HTTP 连接数（每个源 instance × 每个目标 NF） | 发送端每个请求的平均等锁时间 | 连续 2 个 100 ms 窗口 > 10 µs → +1 条，然后跳过 1 个窗口 | 源 NF 的 agent | 1–8 条，初值 1，只加不减 |
| GOMAXPROCS（每个 instance） | 该 instance 每秒实际收到的请求数 | 每 500 ms 查一次离线表，**每个 UE 能省 ≥ 1 ms 才改**，否则不动 | 该 instance 的 agent | 32 / 64 / 128<br>初值所有 NF 128（节点逻辑核更少时用逻辑核数） |
| instance 数（每个 NF service） | 端到端时延 + 每个 instance 的每秒调度等待 | 加：3 个窗口平均时延 > baseline × 1.5，且前两种资源已到最优，且该 service 平均调度等待 > 6，且整机 CPU 余量 > 20%。一次只加一个，先加超得最多的<br>减：三个条件持续 5 s | controller 调 kube-apiserver | 1–2 个，所有 NF |

所有可以调整的值都在一个单独的配置文件里：`autoscaler/config/autoscaler.yaml`（第 7 节）。

压测时注意：**现在每档 1000 个 UE 太短。** RQ1400 只持续 0.7 s，而连接从 1 条加到 8 条最快也要 2.0 s，后面的 instance 规则根本轮不到（第 10 节）。

---

## 1. 已经定的决定

| # | 决定 | 写进哪一节 |
|---|---|---|
| 1 | 离线表里几档差不多时，**不改 GOMAXPROCS**，因为每改一次都会让整个进程停顿一次（STW）。界线：换档后每个 UE 能省 ≥ 1 ms 才改 | 6.3 |
| 2 | 所有 NF（包括 AMF），只要监测出来需要，就加 instance。现在没有分流，新 instance 可能收不到请求，这一点已知并接受 | 6.4 |
| 3 | 多个 NF 同时超过阈值时，instance 每次只加一个，先加超得最多的。HTTP 连接和 GOMAXPROCS 不受这条限制，各 instance 各自调 | 5.3、6.4 |
| 4 | 缩容条件用 N−1 | 6.5 |
| 5 | HTTP 连接只加不减 | 6.1 |
| 6 | 这一版不做 GOGC。**【12-18 作废】GOGC 改由 gctuner 管，见 `AS_gctuner_plan_1218.md`** | 2.2 |
| 7 | 初值：每对 NF 1 条 HTTP 连接；GOMAXPROCS **所有 NF 都是 128**【12-17 改：原来是 AMF 128、UDR 128、其他 32】。**节点的逻辑核少于 128 时，改用节点的逻辑核数**（例如 56） | 6.1、6.3 |
| 8 | 所有可调的值放进单独的配置文件 | 7 |
| 9 | controller 收集数据用单独的端口和接口，和现有的 `:6060`（pprof、trace、手动 GC、schedstat）分开 | 4.3 |
| 10 | 给某个 NF 加 instance 之前，如果表里的最优档比它当前的 GOMAXPROCS 小，并且每个 UE 能省 > 0.1 ms，先降到那一档，不加 instance | 6.4 |
| 11 | 扩容仍然看 3 个窗口，不加"持续 1 s"或"改完先等"的条件 | 6.4 |
| 12 | HTTP 连接每次只加 1 条，不翻倍 | 6.1 |
| 13 | 加 instance 只要求看到动作发出。新 pod 就绪慢（chart 里要先等 30 s）这一版不处理 | 6.4 |
| 14 | 每次决策、下发、instance 收到和执行的时间，都写进一个单独的日志，异步写，不增加 NF 的时延 | 5.5 |
| 15 | 提供复位脚本 `reset_autoscaler.sh`，由部署和更新脚本放到节点的 `~` 下 | 5.7 |
| 16 | PacketRusher 的变速功能和 MongoDB 的 `ueId` 索引由你来做，在写代码之前完成。建好索引后，baseline 29.5 和调度等待阈值 6 要重测，只改配置文件 | 10 |
| 17 | 日志和 profiling 保持打开，和现有阈值的测试条件一致 | 10 |
| 18 | AMF 多记一个注册时延的分布（固定分桶），以后能算 p95 / p99。只记录，不参与决策 | 4.1 |
| 19 | 做 PDU 之前要处理 SMF：两个 SMF pod 的 PFCP NodeID 相同，UPF 会删掉原来的全部会话（[association.go:31](../NFs/upf/internal/pfcp/association.go#L31)）。只测注册不会触发 | 11 |
| 20 | 整个 autoscaler 只用一个总开关 `mode`。`off` = 完全不用：不采集、不判断、不写日志，一起关，不分开控制 | 4.1、7、12 |

---

## 2. 范围

### 2.1 各 NF 在这一版做什么

| NF | agent 采集 | 调 HTTP 连接（作为发送方） | 调 GOMAXPROCS | 加减 instance |
|---|---|---|---|---|
| AMF | ✓，外加端到端时延 | ✓（→AUSF / UDM / PCF） | 保持 128。三组数据里 AMF 都是 128，没有可查的表 | ✓ |
| AUSF | ✓ | ✓（→UDM） | ✓ 查表，初值 128 | ✓，要先改一处代码（6.4） |
| UDM | ✓ | ✓（→UDR） | ✓ 查表，初值 128 | ✓ |
| PCF | ✓ | ✓（→UDR） | ✓ 查表，初值 128 | ✓ |
| UDR | ✓ | 注册时不调其他 NF | ✓ 查表，初值 128 | ✓ |
| NRF、NSSF、SMF、CHF | ✓ | ✓ 同一规则 | 保持初值 128，没有数据可建表 | ✓ 规则相同。只测注册时它们几乎没有请求，预计不会触发 |
| UPF | ✗（Go 1.21.8 单独编译，也没有 SBI） | ✗ | ✗ | ✗ |

### 2.2 这一版不做

- 分流（按 SUPI 选 instance）。所以每个 service 最多 2 个 instance，并且这一版只能验证"能不能正确扩、正确缩"，不能证明"扩了以后时延下降"。
- 全局最优算法、NF 之间相互影响的模型、用端到端 SLA 决定调整时机、跨 NF 防振荡。代码里留出位置（第 5.3 节）。
- GOGC、CPU limit。（GOGC 12-18 起由 gctuner 管，见 `AS_gctuner_plan_1218.md`）
- PDU 会话建立。端到端时延按事件类型分开记，以后加 PDU 只需要加一个事件名和它的 baseline。
- 多节点。整机 CPU 余量只算 controller 所在的那一台，也就是现在的单节点部署。

---

## 3. 软件架构

```
                        ┌─────────────── controller pod（单独镜像，1 个副本）───────────────┐
                        │  collector ──→ analyzer/planner ──→ coordinator ──→ executor     │
                        │  每 100 ms 拉     HTTP / P / instance   一次只动该动的   下发、重试    │
                        └──▲──────────────────────────────────────────────┬──────────┬─────┘
       GET  /agent/v1/metrics（每个 pod）                                   │          │ 改 replicas
                           │          POST /agent/v1/config（绝对目标值）     │          ▼
        ┌──────────────────┴──────────────────────────────────────────────▼───┐  kube-apiserver
        │ NF pod（AMF / AUSF / UDM / UDR / PCF / …）= 一个 Go 进程                │
        │   agent：监控模块 ＋ 执行模块（单独端口 :7070，和现有 :6060 分开）          │
        │   xnet/http2：等锁时间、请求到达计数      accesslog：HTTP 连接槽            │
        └─────────────────────────────────────────────────────────────────────┘
```

- **agent 必须在 NF 进程里**：GOMAXPROCS 和 HTTP 连接池只能由本进程修改，sidecar 做不到。
- **agent 是一份公共代码**：放在仓库根目录的 `autoscaler/agent/`，是一个独立的 Go module。各 NF 在 go.mod 里用 `replace` 指向它，和现在的 `xnet`、`pfcp` 一样。以后改指标只改这一处。
- **controller 单独出镜像**【补充】：改规则时只重建这个小镜像，不用重编、重启 NF。改参数连镜像都不用重建，只改配置文件。
- **controller 停了，业务不受影响**：agent 继续按最后一次的配置运行。

### 3.1 怎么实现（先看这一节）

**NF 里的 agent：平时只做加法，被问到才回答。**

- 请求经过时，只给几个计数器加一下（请求数、等锁时间），不写文件，不发网络。
- agent 开一个 `:7070` 端口。controller 来问，就把计数器的当前值返回；controller 发来指令，就立刻执行，然后告诉它"什么时候收到、什么时候做完"。
- agent 里没有定时任务。没人问它，它就什么都不做。

**controller：一个主循环做所有判断，慢的事情交给别的 goroutine。**

```
每 100 ms 一轮：
  1. 收数据     给每个 instance 开一个临时 goroutine 去拉，同时进行
  2. 到一个算一个  某个 instance 的数据一到，主循环马上算它的 HTTP 和 GOMAXPROCS，
                要改就立刻交给一个临时 goroutine 去发，不等其他 instance
  3. 最后算 instance 数  所有数据到齐，或者等满 80 ms，再算一次
  4. 写日志     放进队列，由专门的一个 goroutine 写文件
```

| goroutine | 数量 | 做什么 |
|---|---|---|
| 主循环 | 1 个 | 做所有判断，保存所有状态 |
| 拉数据 | 每轮每个 instance 1 个，拉完就结束 | 只负责网络请求 |
| 发指令 | 每条指令 1 个，发完就结束 | 只负责网络请求和重试 |
| 写日志 | 1 个 | 写文件 |

**一个主循环不等于一次只能调一个 instance。** 判断是一个接一个算的，但发指令不占用主循环，各条指令互不等待。所以同一个 100 ms 里，可以同时给 AMF 加连接、给 UDM 加连接、给 UDR 改 GOMAXPROCS。只有加减 instance 数是规定一次一个（决定 3）。

**某个 instance 的数据来晚了怎么办？**

- 不影响 UE 的请求：NF 处理请求时从不等 controller。
- 不影响其他 instance 的 HTTP 和 GOMAXPROCS：谁的数据先到就先算谁。
- 只有 instance 数的判断会晚一点，最多晚 80 ms。到时还没来的 instance，这一轮跳过；它所在的 NF 这一轮不加也不减。
- 数据不会丢：agent 返回的是累计值，下一轮的差值会自动包含这一段，窗口长度按实际时间算。

**为什么不给每个 instance 一个 goroutine 自己做决定？**

- 加减 instance 要同时看所有 instance 的数据，分开算还得互相等、互相加锁；
- 判断本身只是几次加减和比较，十几个 instance 一轮很快就算完，慢的是网络，而网络已经并行了。

每个 instance 在主循环里有**自己的一份状态**（连续超标几次、还要跳过几次、上次的值），互不影响，所以逻辑上仍然是"每个 instance 一个独立的控制器"。

### 3.2 HTTP 和 GOMAXPROCS 的决定，要不要放到 NF 内部？

**不是一定要放在中心。** 按现在的规则，这两个决定只用到本 NF 自己的数据（自己的等锁时间、自己收到的请求数 + 一张固定的表），放在 NF 里算，结果和放在中心一样。只有 instance 数必须放中心，因为它要看 AMF 的端到端时延、同一个 NF 的所有 instance、整机 CPU，还要调 kube-apiserver。

| | 放在中心（现在的设计） | 放在 NF 内部 |
|---|---|---|
| 改规则 | 只重建 controller 镜像 | 要重编 9 个 NF、重新部署 |
| 看决策过程 | 一个日志文件里全有 | 分散在每个 pod |
| 以后加跨 NF 协调、防振荡、按 SLA 决定时机 | 直接加在 coordinator | 要另外设计中心怎么约束各 NF |
| 反应速度 | 100 ms 窗口下没有差别 | 可以用更短的窗口，例如 10 ms |
| controller 停了 | 不再调整，保持最后的值 | 照常调整 |
| instance 很多时 | 每个都要 100 ms 拉一次、下发一次 | 中心只需要慢速拉取 |

**建议：第一版留在中心，规则稳定以后再下放。** 现在规则还在改，改一次只重建一个小镜像很重要；而放在中心的代价（9 个 NF、单机、100 ms）可以忽略。

为了以后下放时不用重写，三条规则各写成一个独立的函数：输入是窗口数据和当前状态，输出是目标值，里面不碰网络（5.6 节）。下放时 agent 直接调用同一个函数，中心改为只下发参数和上限。

这种"本地快速调整 + 中心慢速给目标"的两级结构有先例：Autothrottle（NSDI'24）在每个服务本地按 CPU 节流情况快速调 CPU，中心每分钟下发一次目标。如果你以后确定不做全局优化，就应该直接下放，因为那时放在中心没有额外好处。

---

## 4. NF monitor agent

### 4.1 监控模块：采集什么

所有指标都是**从进程启动开始的累计值**，agent 不清零。controller 用相邻两次的差算出窗口内的值。

| 指标 | 含义 | 在哪里测 | 现状 |
|---|---|---|---|
| `http[目标].waitlock_ns`（即 HTTP_req_waitlock_totaltime） | 发往该目标的所有请求，从开始抢发送锁到拿到锁的时间之和 | xnet 客户端 [transport.go:1466](../xnet/http2/transport.go#L1466) 的 `reqHeaderMu` | 已有逐请求时间戳，但跟着日志开关走，需要新加累加 |
| `http[目标].req_count`（即 HTTP_req_count） | 发往该目标、已拿到锁的请求数 | 同上 | 新加 |
| `http[目标].conns` | 该目标当前启用几个连接槽 | accesslog 的连接池 | 新加 |
| `req_count` | 本 instance 收到的请求数，**到达时** +1 | xnet 服务端 [server.go:2446](../xnet/http2/server.go#L2446)，启动 handler 之前 | 已有同类计数器，但关日志后不工作，需要新加 |
| `gomaxprocs` | 当前生效值 | `runtime.GOMAXPROCS(0)` | 新加 |
| `sched_total_sec` | 所有 goroutine 等待运行的总时间，**没有乘 8** | agent 自己读 `runtime/metrics`，算法和现有 `/debug/schedstat` 相同 | 新加，不调用 `:6060` 上的接口 |
| `event[registration].done`、`latency_ns` | 完成的注册数、时延之和（只有 AMF） | 见 4.2 | 新加 |
| `event[registration].buckets` | 注册时延的分布，固定分桶（只有 AMF）。**只记录，不参与决策** | 见 4.2 | 新加 |
| `event[registration].started` | 收到的初始注册请求数（只有 AMF） | 见 4.2 | 新加 |
| `ngap_conns` | 当前连着几个 gNB（只有 AMF），AMF 缩容时用 | AMF 现有的 `activeConns` | 已有变量，需要导出 |
| `cpu_sec` | 进程用掉的 CPU 时间（user + system）。controller 换算成每个 pod 的 `cpu_cores`（用了几个核）和 `cpu_util`（`cpu_cores` ÷ GOMAXPROCS；NF pod 没有设 CPU limit，所以不除以 limit） | 进程 rusage | 新加。controller 按窗口保留在内存里（`cpuCores(k)`、`cpuUtil(k)`），并写进 `autoscaler_samples.txt`。**目前没有规则用它** |
| `gc_cycles` | GC 次数 | `runtime/metrics` | 新加。**只记录，不参与决策** |

**等锁时间怎么测才便宜**【补充】：先试着直接拿锁；拿到了，等待就是 0，不读时钟。拿不到才读两次时钟并等待。放锁之后再累加，锁里面不做累加。空闲时每个请求只多两次原子加。

**只在有人读的时候才采集**：controller 第一次来读时，agent 开始统计等锁时间和注册时延；5 s 没有人读，就自己停下。所以 `mode: off` 只要停掉 controller，不需要给 NF 发指令，NF 重启后也不用再关一次。返回里的 `collecting` 表示这次读之前是否在采集。例外：`req_count` 一直在数（每个请求几次原子加），因为 NF 退出前要靠它判断请求是否处理完（6.5）。

**"目标 NF"怎么区分**：按请求地址里的 `host:port`，例如 `free5gc-udr-sbi:8000`，和现在连接池用的键一致。AUSF 会有两种地址（Service 名和 pod IP，见 6.4），按两个目标分别计数、分别加连接。

**高频数据**：你提到采样率高的指标可以先存在 agent 里，再交出分布或数组。这一版用到的指标都是累计值，100 ms 内的变化用差值就够了，所以不需要数组。返回格式里保留一个 `series` 字段，以后加高频指标时使用。

### 4.2 端到端时延（AMF）

- 定义：**AMF 从 SCTP 读到该 UE 的 RegistrationRequest → AMF 把 RegistrationAccept 写进 SCTP**。只算 3GPP 接入的初始注册。
- 这两个点正是现有 AMF_log 的第一条和最后一条，所以口径可以用旧数据核对。它比 PacketRusher 测的 t4−t2 略小：

| | RQ200 | RQ1000 | RQ1200 | RQ1400 | RQ1600 | RQ1800 |
|---|---|---|---|---|---|---|
| AMF 侧（1005v8，GOMAXPROCS = 32） | 29.8 | 34.8 | 36.6 | 45.6 | 55.5 | 79.9 |
| PacketRusher t4−t2（同一轮） | 31.2 | 36.7 | 38.9 | 49.3 | 61.2 | 87.1 |

  单位 ms。baseline 取 AMF 侧的 RQ200 值，四组 1005v8 数据是 29.0–29.8 ms，所以初值设 **29.5 ms**，× 1.5 ≈ 44 ms，大约在 RQ1400 触发。换新镜像后要重测一次。

- 实现方式【补充】：在 AMF 里直接累加，不读日志文件。这样日志关掉时也能工作。现在 SCTP 读取时间只在日志打开时才记录（[service.go:229](../NFs/amf/internal/ngap/service/service.go#L229)），要改成 agent 打开时也记录。
- 重传处理【补充】：以第一次 RegistrationRequest 为起点；Accept 发出后清掉起点，重发的 Accept 不重复计数。

### 4.3 controller 和 agent 之间的接口

**用单独的端口 `:7070`，和现有的 `:6060` 完全分开。** 9 个 NF、配置文件和部署脚本里现在都没有用到 7070。

| 端口 | 谁用 | 内容 |
|---|---|---|
| `:6060`（现有，不动） | 采集脚本和手动操作 | pprof、runtime trace、手动 GC（`heap?gc=1`）、`/debug/schedstat` |
| `:7070`（新） | 只给 controller | 下面两个接口 |

gctrace 本身不走端口，是写在 pod 日志里的，所以也不会混在一起。两个端口用各自独立的路由，关掉 `:6060` 时 autoscaler 照常工作，反过来也一样。走普通 HTTP/1.1 + JSON，不占用 NF 之间的 HTTP/2 连接。

**`GET /agent/v1/metrics`**

```json
{
  "nf": "UDM", "boot_id": "a3f1…", "uptime_ns": 81234567890,
  "recv": "…T06:20:01.389402Z", "done": "…T06:20:01.389466Z",
  "last_decision": {"id": 1797433201288, "recv": "…T06:20:01.289113Z", "done": "…T06:20:01.289131Z"},
  "gomaxprocs": 32, "req_count": 152340,
  "http": {"free5gc-udr-sbi:8000": {"conns": 3, "req_count": 171382, "waitlock_ns": 913847201}},
  "sched_total_sec": 12.318, "cpu_sec": 96.2, "gc_cycles": 41,
  "event": {}, "series": {}
}
```

- `uptime_ns`：controller 用它算窗口的实际长度，不依赖两边的时钟，也不怕某次拉取晚到或丢失。
- `recv` / `done`（12-18 加）：这次拉取的墙钟时间。`recv` 是请求进到 handler 的时刻，`done` 是计数器读完、开始写回复的时刻（和 `uptime_ns` 是同一刻）。和指令回复里的 `recv` / `done` 是同一个意思。controller 原样写进 samples（见 5.5）。12-18 之前编的 NF 没有这两个字段，controller 照常工作，日志里这两项留空。
- `boot_id`：每次进程启动都不同。变了就说明进程重启过，controller 丢掉旧的累计值重新开始。
- `last_decision`：最近一次执行的下发编号，以及收到和做完的时间。编号为 0 表示还没收到过任何下发。某次回复丢了的时候，controller 下一轮拉数据能从这里补上时间。编号用 controller 发送时的毫秒时间戳，不从 1 开始数；否则 controller 重启后编号变小，agent 会把新指令当成旧的拒绝掉。controller 只对编号为 0 的进程发一次初值（第 7 节的 `initial`）。这样 controller 自己重启时，不会把已经加到 5 条的连接改回 1 条【补充】。

**`POST /agent/v1/config`**

```json
{"decision_id": 1797433201389, "boot_id": "a3f1…", "gomaxprocs": 32, "http_conns": {"free5gc-udr-sbi:8000": 4}}
```

返回：

```json
{"decision_id": 1797433201389, "gomaxprocs": 32, "http_conns": {"free5gc-udr-sbi:8000": 4},
 "recv": "…T06:20:01.390207Z", "done": "…T06:20:01.390251Z"}
```

| 返回码 | 什么时候 | controller 怎么做 |
|---|---|---|
| 200 | 已执行，返回的是修改后的实际值 | 记录 |
| 400 | 字段名不认识、数值超范围 | 记为错误，不重试 |
| 404 | 目标地址不存在（该 NF 还没给它发过请求） | 丢弃 |
| 409 | `boot_id` 不对（进程重启过），或者 `decision_id` 比已执行的旧 | 丢弃，下一轮重新判断 |

- 只带要改的字段。有一个字段不合法时，整条都不执行。
- 缩容前多发一个字段 `retiring: true`，告诉这个 pod 它要被删掉，而不是重启。只有 NRF 用到，原因见第 8 节。
- 发初值时多带一个字段 `http_conns_default`：以后新出现的目标从几条连接开始（初值 1）。
- **发目标值，不发"+1"**【补充】：controller 用当前值算出 4，再发"改成 4"。这样超时重发也不会多加一条。
- agent 检查范围：连接数 1–16，GOMAXPROCS 1 到机器核数。
- GOMAXPROCS 只有和当前值不同才真正调用，避免多余的 STW。

### 4.4 HTTP 连接数怎么做成运行时可调

现在 `connsPerPeer` 是编译期常量，而且对所有目标共用一个值（[httptransport.go:119](../NFs/udm/internal/accesslog/httptransport.go#L119)）。改为：

- 启动时准备好 16 个连接槽，没被用到的槽不会建连接。配置里的上限是 8，以后想试更多条，改配置即可，不用重编。
- 每个目标有自己的"启用槽数"，初值 1。请求在前 n 个槽之间轮流发。
- 加 1 条 = 启用槽数 +1。新槽在收到第一个请求时才真正建连接，这段切换时间正好落在"跳过的那个窗口"里。

启用槽数不等于实际 TCP 连接数：空闲 500 ms 会断开；一条连接上同时超过 250 个请求时，底层会自己多开一条。后者本版不管。

### 4.5 agent 库给 NF 用的函数【补充】

```go
package agent                                   // autoscaler/agent

func Start(nf string)                           // main() 里调一次：启动 :7070
func PeerFor(hostport string) *Peer             // 取得（或新建）一个目标
func (p *Peer) NextSlot() int                   // 在已启用的槽里轮流选一个，连接池用

func EventStarted(name string)                  // AMF：收到初始注册请求
func EventDone(name string, d time.Duration)    // AMF：注册接受已发出
func SetNGAPConns(read func() int32)            // AMF：交出读取 gNB 连接数的函数

func Drain(deregister, goAway func())           // 收到停止信号后调用，6.5 节的 5 步
```

xnet 是底层库，不能反过来引用 agent，所以由 xnet 提供两个挂接点：

```go
// xnet/http2
type LockStats struct{ WaitNs, Reqs atomic.Int64 }
Transport.LockStats func(addr string) *LockStats // 建连接时调一次，之后该连接直接累加到它
func InboundRequests() uint64                    // 本进程收到的请求总数
```

---

## 5. Controller

### 5.1 主循环

每 100 ms 一轮，由**一个** goroutine 顺序执行判断，所以内部状态不需要加锁（思路见 3.1）：

1. 并行拉取所有 instance 的 metrics，超时 80 ms。拉不到的记为缺失，下一轮的差值自然覆盖更长的时间。谁的数据先到，就先更新谁、先跑它的 HTTP 规则（每轮）和 GOMAXPROCS 规则（每 500 ms），要改的马上下发；
2. 读本机 `/proc/stat`，算整机 CPU 余量；
3. 所有数据到齐或等满 80 ms 后，跑 instance 规则（每轮），经 coordinator 筛选后异步下发。

流量估算：9 个 NF × 每秒 10 次 × 约 1 KB ≈ 100 KB/s，可以忽略。

发现 instance【补充】：每 1 s 从 kube-apiserver 列一次 pod，名字前缀 `free5gc-<nf>-`，取 Running 且 Ready 的，直接访问 `podIP:7070`。不走 Service，否则不知道访问到了哪个 pod。

### 5.2 内部状态

- **每个 instance 一份**：最近的采样、每个目标"连续超标几个窗口"和"还要跳过几个窗口"、上次 GOMAXPROCS 决定。这就是需求里的"每个 instance 一个单独的 controller"。
- **每个 service 一份**：instance 数、上次扩容时间、缩容条件已持续多久。

controller 重启后先读各 agent 的当前值再开始判断，不需要把状态存到磁盘。

### 5.3 Coordinator（这一版只做最少的检查）

1. 整个系统同一时刻只有一个加或减 instance 的动作在进行。新 pod 就绪（或等满 60 s）之后，再用 3 个新窗口判断，才能加下一个。配置里的 `wait_pod_ready: false` 可以关掉这个等待，动作发出后过 3 个窗口就能加下一个；
2. 有 instance 正在加或减时，HTTP 和 GOMAXPROCS 照常调；
3. 某个 instance 刚改过 GOMAXPROCS，它的 HTTP 规则跳过下一个窗口【补充】，因为那次 STW 会让等锁时间变大；
4. 预留一个函数位置：输入是本轮所有提议，输出是批准的提议。以后的防振荡、全局最优、SLA 判断都加在这里。到那时 HTTP 和 GOMAXPROCS 也要先收齐所有提议再一起筛选，不能再到一个发一个。

### 5.4 Executor

- 改连接数、GOMAXPROCS：发给对应的 agent。失败重试 1 次；仍失败就等下一轮重新判断。下一轮会拉到实际值，所以不会越改越偏。
- 改 instance 数：PATCH `deployments/free5gc-<nf>/scale`。
- 两种运行模式【补充】：`observe` 只判断、只写日志，不下发；`act` 真正下发。默认是 `act`（12-16 定）。

### 5.5 日志

**决策日志单独一个文件：`autoscaler_decisions.txt`**，每个动作一行：

```json
{"id": 1797433201389, "round": 4821, "nf": "UDR", "pod": "free5gc-udr-7d9c…", "type": "gomaxprocs", "from": 128, "to": 32,
 "reason": "req_rate=14650/s gain=1.22ms/UE",
 "t_decide": "…01.388902Z", "t_send": "…01.389015Z", "t_recv": "…01.390207Z", "t_done": "…01.390251Z", "t_reply": "…01.390498Z",
 "result": "ok"}
```

| 时间 | 谁记 | 含义 |
|---|---|---|
| `t_decide` | controller | 做出决定 |
| `t_send` | controller | 指令开始发送 |
| `t_recv` | NF 的 agent | instance 收到指令 |
| `t_done` | NF 的 agent | instance 执行完 |
| `t_reply` | controller | 收到回复 |

- `type` 有：`http_conn`、`gomaxprocs`、`scale_out`、`scale_in`、`initial`（给新进程发初值）、`reset`、`pod_ready`、`alert`（只告警，不动作）。
- 加减 instance 时没有 agent 参与，`t_recv` / `t_done` 留空，`t_reply` 是 kube-apiserver 的回复时间。新 pod 就绪时另写一行 `pod_ready`。
- 所有 pod 在同一台机器上，用的是同一个时钟，这些时间可以直接相减。

**怎么做到不影响 NF 的时延**：NF 不写这个日志。agent 只在收到和做完时各读一次时钟，放在回复里带回去，由 controller 写文件。controller 这边也是异步的：主循环只把这一行放进队列，连转成 JSON 也由写文件的那个 goroutine 做（12-18 起；之前是在主循环里转好再放进队列）。队列满了就丢行，丢了多少每 200 ms 打一次到 controller 的 stderr。

另有一个文件 `autoscaler_samples.txt`，每轮每个 instance 写一行窗口值，画图和排查时用。

**拉数据的时间（12-18 加）**：samples 里每个 instance 行带上这次拉取的四个时间，和指令的四个时间一一对应，同一个时钟，可以直接相减：

| 拉数据（samples instance 行） | 谁记 | 含义 | 对应的指令时间（decisions） |
|---|---|---|---|
| `t_send` | controller | 发出 GET metrics（拉取 goroutine 里，发请求前） | `t_send` |
| `t_recv` | NF 的 agent | 请求进到 handler | `t_recv` |
| `t_done` | NF 的 agent | 计数器读完、开始写回复 | `t_done` |
| `t_reply` | controller | 回复读完并解析完（拉取 goroutine 里） | `t_reply` |
| `t` | controller | 这个回复在主循环里处理完（算完差值、跑完 HTTP / GOMAXPROCS 规则），比 `t_reply` 晚 | — |

所以 `t_recv − t_send` 是去程，`t_done − t_recv` 是 agent 处理，`t_reply − t_done` 是回程，`t − t_reply` 是主循环处理这个回复用的时间（含排在同一轮其他回复后面的等待）。12-18 之前编的 NF 不返回 `t_recv` / `t_done`，这两项不写。

拉取失败（超过 `timeout_ms`、pod 没了、agent 拒绝）时，samples 写一行 `"type": "fetch_error"`，带 `nf`、`pod`、`t_send`、`t_reply`（出错返回的时刻）和 `error`。之前失败的拉取什么都不留。

**轮次号 `round`（12-18 加）**：两个文件的每一行（samples 的 `instance` / `fetch_error` / `round` 行，decisions 的每一行）都带 controller 的轮次号，每 100 ms 加 1。用它对齐拉数据和决策，不用再按时间猜：

- `http_conn` / `gomaxprocs` / `initial` 这类改单个 instance 的决策：samples 里**同一个 `round`、同一个 `pod`** 的 instance 行，就是这条决策依据的那次读数。决策器端的时间：`t_decide − t_reply` 是等主循环 + 算窗口，`t_send − t_decide` 是跑规则 + 起发送 goroutine。
  - 例外：`initial` 是第一次接触这个进程时发的，那一轮没有 instance 行（没有上一次读数可减）。
- `scale_out` / `scale_in` / `alert` / `pod_ready` / `reset`：对应同一个 `round` 的 round 行（所有 instance 的数据到齐、instance 规则跑完）。
- 同一条指令改了几项时，会有几行同一个 `id`、同一个 `round` 的决策；统计延迟时按 `id` 去重。
- controller 重启后 `round` 从 1 重新数，同一个文件里 `round` 变小就是 controller 重启过；对齐时只在同一次 controller 运行内对齐。

两个文件都写到宿主机的 `/local/autoscaler_log/`，controller 重启不会丢。

NF 自己的日志仍然只在 pod 的 `/tmp` 里。原来打算挂到宿主机，实现时没有做：挂载要依赖一个环境变量，而现有的 GOMAXPROCS values 文件会整组覆盖环境变量，以后用其他 values 文件时 NF 会起不来。现在的处理是：复位脚本会先把多出来的 pod 的日志拷到 `~/autoscaler/removed_logs/<pod>/`。**自动缩容删掉的 pod，日志会丢。** 需要保留时，把配置里的 `scale_in.hold_s` 改得很大（例如 100000），让它不自动缩，实验后用复位脚本缩。

### 5.6 三条规则的函数【补充】

放在单独的包 `autoscaler/policy/`，只做计算，不碰网络和时钟，所以可以直接写单元测试，以后也可以搬进 agent。

```go
func DecideHTTP(st *PeerState, w PeerWindow, c HTTPConfig) (target int, change bool)
func DecideGOMAXPROCS(st *ProcState, reqRate float64, t *Table, c ProcConfig) (target int, change bool)
func DecideInstance(svcs []ServiceWindow, e2e EventWindow, cpuFree float64, c InstanceConfig) (nf string, delta int, reason string)
```

模块之间的数据流：`collector → []InstanceWindow → policy → []Proposal → coordinator → []Proposal → executor`。

### 5.7 复位脚本 `reset_autoscaler.sh`

在节点上直接运行 `~/reset_autoscaler.sh`，不需要参数。它只通知 controller 复位，由 controller 按配置文件里的 `initial` 执行，所以初值只有一处：

1. 暂停所有自动调整；
2. 每个 NF 的 instance 数改回 1，等多余的 pod 退出；
3. 每个 NF 的 HTTP 连接数改回 1 条，GOMAXPROCS 改回初值（所有 NF 128）。多出来的连接不再分配请求，空闲 500 ms 后自己断开；
4. 清空 controller 里的计数和冷却期，恢复自动调整，在决策日志里写一行 `reset`，方便分清是哪一轮实验；
5. 脚本打印每个 NF 复位后的 instance 数、GOMAXPROCS 和连接数。有一项不对就报错退出。

`mode: off` 时不需要复位，脚本会直接说明并退出。

它不重启 NF，也不清 UE 数据和旧日志。要在没有负载时运行。运行前会先把多余 pod 的日志拷出来（5.5 节）。

怎么放到 `~`：

| 脚本 | 在哪里运行 | 做法 |
|---|---|---|
| `Free5gc_K8s_Setup.sh` | 本地 | 加进现有的 `HOME_FILES` 列表，和其他工具脚本一起传 |
| `deploy_newtar.sh`、`Update_*.sh` | 节点上，访问不到本地文件 | 脚本随 NF 镜像打包（`/free5gc/tools/`）；更新完以后从运行中的 NRF pod 里取出来，覆盖 `~/reset_autoscaler.sh`，保证和镜像版本一致 |

---

## 6. 三种资源的调整规则

### 6.1 HTTP 连接数

初值 1 条。对每个"源 instance → 目标 NF"单独判断，每 100 ms 一次：

```
平均等锁时间 = 窗口内 waitlock_ns 的增量 ÷ 窗口内 req_count 的增量

连续 2 个窗口 > 10 µs，并且当前 < 8 条  →  +1 条，跳过 1 个窗口，重新开始数
窗口内请求少于 10 个                     →  算作没有超标【补充】，避免个别请求左右平均值
```

- 从 1 条加到 8 条最快需要 **2.0 s**（第一次 200 ms，之后每次 300 ms）。
- 已经 8 条仍然超标时不再动作，视为"HTTP 已到头"，交给 instance 规则。
- 只加不减。依据：0914 数据里，UDM→UDR 和 AMF→UDM 在 RQ200–1600 的每一档，8 条要么最好，要么每个请求的传输时间只比最好的多 ≤ 25 µs，所以负载下降后保留 8 条没有明显代价。

### 6.2 GOMAXPROCS：离线表

**数据**：`cloudlab/Ty_log/Free5gc/` 下的三个文件夹，AMF 都是 128，其余 NF 一起改：

- `R6525_NF8HTTP_ch1_max128128_noGC_1020`
- `R6525_NF8HTTP_ch1_max12864_noGC_1020`
- `R6525_NF8HTTP_ch1_max12832_noGC_1020`

**横轴：请求速率**。用该 NF 的 `server_handler_go_time` 数实际到达数。去掉最前和最后各 5% 的请求，避开启动和收尾，再用剩下的请求数 ÷ 经过的时间。不用 RQ 乘系数。

**格子里的时延**：

```
每个请求在本 NF 的时间 = (T4 − T1) − (T3 − T2) − 查库时间（只有 UDR）
  T1 = server_handler_go_time                  本 NF 收到请求
  T2 = wrote_time                              本 NF 把发给下游的请求写进 TCP
  T3 = got_first_byte                          本 NF 读到下游回复的头
  T4 = server_response_headers_flushed_time    本 NF 把回复写进 socket
```

- T1 和 T4 在不同的日志行，用 `(dst, server_request_id)` 对上。已核对：四个 NF、三个文件夹、五档 RQ 全部能对上，没有缺失。
- 有几次下游调用就减几次。表里要的是平均值，所以直接用（T4−T1 的总和 − 下游的总和 − 查库的总和）÷ 请求数，不需要逐个请求配对。

**算出来的表**（µs/请求；三档的实际到达速率略有不同，已插值到同一速率）：

| NF | 请求/s | 128 | 64 | 32 | 时延最小的档 | 用 32 每个 UE 多花 |
|---|---|---|---|---|---|---|
| UDR | 10.2k | 218 | 188 | 215 | 64 | 0.27 ms |
| | 12.1k | 219 | 219 | 209 | 32 | 0 |
| | 14.1k | 293 | 264 | 190 | 32 | 0 |
| | 15.6k | 385 | 329 | 241 | 32 | 0 |
| | 17.1k | 441 | 355 | 259 | 32 | 0 |
| UDM | 8.2k | 534 | 533 | 557 | 64 | 0.19 ms |
| | 9.6k | 552 | 539 | 593 | 64 | 0.43 ms |
| | 11.2k | 648 | 584 | 600 | 64 | 0.13 ms |
| | 12.5k | 801 | 693 | 663 | 32 | 0 |
| | 13.7k | 852 | 896 | 762 | 32 | 0 |
| AUSF | 2.0k | 573 | 576 | 589 | 128 | 0.03 ms |
| | 2.4k | 584 | 565 | 565 | 32 | 0 |
| | 2.8k | 609 | 602 | 660 | 64 | 0.12 ms |
| | 3.2k | 697 | 650 | 690 | 64 | 0.08 ms |
| | 3.6k | 827 | 778 | 735 | 32 | 0 |
| PCF | 1.0k | 606 | 593 | 583 | 32 | 0 |
| | 1.2k | 591 | 582 | 775 | 64 | 0.19 ms |
| | 1.4k | 579 | 592 | 619 | 128 | 0.04 ms |
| | 1.6k | 586 | 621 | 609 | 128 | 0.02 ms |
| | 1.7k | 597 | 650 | 632 | 128 | 0.04 ms |

"每个 UE 多花" = 每个请求的差 × 一次注册里该 NF 收到的请求数（UDR 10、UDM 8、AUSF 2、PCF 1）。

**使用这张表时要知道的限制**：

- 每格只有一次实验，数值会波动。例如 PCF 在 1.2k 的 775 明显是个别值。
- 数据是 GC 关着、8 条连接、日志打开时测的。线上 GC 是开着的，绝对值会不同。
- 查库时间按你的定义扣掉了。GOMAXPROCS 对 UDR 的影响有一部分就在查库那段（UDR 处理数据库回复也要等调度），所以表会低估降低 GOMAXPROCS 的好处。

**产物**：一个建表脚本 + 一个 JSON 表文件，放在 `cloudlab/Ty_log/Free5gc/Autoscaler/GOMAXPROCS_table/`。controller 和配置文件一起读取，补测后换文件即可，不用改代码。以后要补的是 32 以下的档（例如 8 / 12 / 16 / 24）和 RQ1000 以下的负载，每次只改一个 NF。

### 6.3 GOMAXPROCS：在线查表

初值所有 NF 128【12-17 改】。每 500 ms，对每个 AUSF / UDM / UDR / PCF instance：

```
请求速率 = 最近 500 ms 的 req_count 增量 ÷ 实际时长
每一档在这个速率下的时延 = 在表里按速率线性插值；超过最后一行就用最后一行
好处 = (当前档的时延 − 最优档的时延) × 一次注册里该 NF 收到的请求数

好处 ≥ 每 UE 1 ms，并且连续 2 次都选出同一档【补充】  →  改成最优档
好处 < 每 UE 1 ms                                    →  差不多，不改
速率低于表的第一行                                    →  没有数据，不改【补充】
```

- 1 ms 大约是注册时延（36–72 ms）的 1.4%–2.8%。每个 NF 可以单独设。
- 表的第一行对应 RQ1000：UDR 约 10k 请求/s、UDM 约 8k、AUSF 约 2k、PCF 约 1k。低于这个速率时保持当前值，也就是初值 128。
- 表的横轴是**单个 instance** 的速率，所以加 instance 后，每个 instance 按自己实际收到的速率查表，不需要特殊处理。

**节点逻辑核少于 128 时**（例如 c6320 是 56）：controller 启动时把初值和表都按核数调整。初值超过核数的改成核数；表里超过核数的档（64、128）去掉，再加一档等于核数的，数值在相邻两档之间按直线估算（56 用 32 和 64 估）。这样 UDR 从 56 开始也能和 32 比较。56 这一档是估出来的，而且整张表是在 128 核的 r6525 上测的，在别的机器上只能当参考，准确的做法是在那台机器上重新建表。

按现在的表，56 核时 UDR 换到 32 最多省 0.62 ms，**达不到 1 ms 的界线，所以不会自己改**；只有准备加 instance 之前会先降到 32（约 12.2k 请求/s 起，见 6.4）。想看它自己调，把 `min_gain_ms_per_ue` 写成 `{default: 1, UDR: 0.5}`。

128 核时，用这条规则在表的范围内从低到高扫一遍速率，结果是：

| NF | 初值 | 结果 |
|---|---|---|
| UDR | 128 | **约 14.0k 请求/s（RQ1400 左右）时改成 32**，之后不再变 |
| UDM | 128 | **只在 12.2k–13.1k 请求/s（约 1530–1640 UE/s，RQ1600 附近）时改成 32**；RQ1400、RQ2000 时好处只有 0.5–0.6 ms，不改，留在 128 |
| AUSF | 128 | 一直不改（最多省 0.25 ms） |
| PCF | 128 | 一直不改（最多省 0.02 ms） |
| AMF、NRF、NSSF、SMF、CHF | 128 | 不在表里，一直不改 |

- RQ1400 时 UDR 实际收到 14.1k 请求/s，刚好在切换点上，可能切也可能不切。要稳定看到切换，用 RQ1600。
- 改成 32 以后，负载再降下来也不会改回 128，因为低负载下 128 没有好处。
- UDR 的 pod 重启，或者新加的 UDR pod，都从 128 重新开始。
- 这张表是 GC 关着测的，而线上 GC 开着。GC 开着时降到 32 省得更多：RQ1600 时 UDR 每个 UE 省 3.7 ms（1019），表里只有约 1.4 ms。所以线上可能在该改的时候还没到 1 ms。以后补测时建议直接用 GC 开着的数据建表。另外 1005v8 有 GC 开着、RQ200–2000 的完整数据，可以补上 RQ1000 以下；但它只跑了一次，RQ1600 有波动，直接用会让 UDR 在 32 和 64 之间多切两次，要先补重复实验。

### 6.4 instance 数：增加

每 100 ms 检查一次，按顺序全部通过才加：

1. **端到端时延变差**：最近 3 个窗口合起来的平均注册时延 > baseline × 1.5。
   - "事件少于 100 个就跳过"按 **3 个窗口合计**算【补充】。如果按单个 100 ms 窗口算，只有 RQ ≥ 1000 才够 100 个。合计后 RQ ≥ 334 就够；再低的负载视为没有变差。
   - 用"3 个窗口的平均"，不要求每个窗口都超，和你写的一致。
2. **HTTP 和 GOMAXPROCS 都已最优**，检查所有 service 的所有 instance【补充：定义】：
   - GOMAXPROCS：按 6.3 的规则这一轮不需要改；
   - 每个目标：当前没有要加连接，或者已经到上限 8 条。
   - 不满足时，这一轮只调这两种资源。
3. **看调度等待**。每个 instance 的每秒调度等待 = `sched_total_sec` 的增量 × 8 ÷ 窗口长度，取最近 3 个窗口的平均。它的含义是：平均同时有多少个 goroutine 在排队等 CPU。

| 情况 | 动作 |
|---|---|
| service 平均 > 6，整机 CPU 余量 > 20% | 先做下面的"降 GOMAXPROCS"检查，没有可降的才加 1 个 instance。多个 service 同时满足时，只处理"平均值 ÷ 该 NF 阈值"最大的那个 |
| 该 service 已经有 2 个，或者在配置里被关掉【补充】 | 跳过，看下一个满足条件的 service；都没有就告警 |
| service 平均 > 6，CPU 余量 ≤ 20% 【补充】 | 不加，告警"整机 CPU 不足" |
| 个别 instance > 6，service 平均 < 4.8（0.8 × 6） | 不加，告警"负载不均" |
| 个别 instance > 6，service 平均在 4.8–6 之间【补充】 | 不加，继续观察 |
| 所有 service 都 ≤ 6 | 不加，告警"瓶颈不在这些 NF"（Mongo、RAN；PDU 时还有 UPF） |

整机 CPU 余量取同样 3 个窗口的平均。注意 PacketRusher 也跑在这台机器上，它用的 CPU 也算在内。

从下发到新 pod 能用要多久还没有测过，controller 会记录这个时间。

#### 加之前：先看 GOMAXPROCS 能不能降

选中要加 instance 的 NF 以后，对它的每个 instance 查一次离线表：

```
最优档 < 当前值，并且每个 UE 能省 > 0.1 ms  →  先改成最优档，这次不加 instance，
                                              等 3 个新窗口后从第 1 步重新判断
否则（最优档更大、差别 ≤ 0.1 ms、没有表）   →  直接加 instance
```

- 只降不升。现在只有从 128 开始的 UDR 会用到；其他从 32 开始的 NF 没有更小的档，AMF 没有表，都直接加。
- 为什么需要：平时的界线是 1 ms，UDR 要到约 14.0k 请求/s 才会自己切到 32。但停在 128 时，RQ1200 就可能触发扩容：

| RQ1200 | UDR 每秒调度等待（阈值 6）：128 / 32 | 注册时延 ms（扩容线约 44）：128 / 32 |
|---|---|---|
| 1005v8 | 7.7 / 5.5 | 49.9 / 36.6 |
| 1019 | 6.8 / 6.2 | 45.7 / 44.8 |

  （这里的 128 是除 AMF 外所有 NF 一起用 128；只有 UDR 用 128 的情况没有测过。）

- 按现有的表，UDR 在 128 时这条检查的结果：

| UDR 收到的请求/s | 大约对应 RQ | 结果 |
|---|---|---|
| 10.2k–11.5k | 1000–1140 | 降到 64 |
| 11.5k–12.1k | 1140–1200 | 三档差别 ≤ 0.1 ms，不降，直接加 instance |
| > 12.1k | > 1200 | 降到 32 |

  RQ1200 时 UDR 收到约 12.1k 请求/s，刚好在边界上，可能降也可能不降。

#### 加了以后，请求会怎么走

同一个 NF 的所有 pod 共用一个 Service 地址（例如 `free5gc-udr-sbi:8000`）。连到哪个 pod，是在**每条 TCP 连接建立时**由 kube-proxy 决定的，之后这条连接上的请求都去同一个 pod。所以：

- 已有的连接全部留在旧 pod。如果已经加到 8 条、负载又不断，新 pod **一个请求都收不到**；
- 只有新建的连接（加连接，或空闲 500 ms 断开后重连）才可能落到新 pod。请求在各连接之间轮流发，所以**同一个 UE 的前后两个请求可能落到不同 pod**。

第二种情况对每个 NF 的影响：

| NF | 影响 | 这一版怎么处理 |
|---|---|---|
| AUSF | 第二步认证要用第一步存在内存里的上下文。落到另一个 pod 就返回 `USER_NOT_FOUND`（[ue_authentication.go:515](../NFs/ausf/internal/sbi/processor/ue_authentication.go#L515)），**注册失败** | **必须先改**，见下 |
| UDM | 注册路径上找不到 UE 上下文时会新建。我看过的几处是这样，没有逐个接口核对 | 不改，步骤 5 单独验证 |
| UDR | 注册数据在 MongoDB。只有 SDM / 事件订阅在内存里，后续查询或退订可能找不到 | 不改 |
| PCF | 注册时只有一次创建，没有影响。AM policy 在内存里，以后做 PDU 会话时会受影响 | 不改，做 PDU 时再处理 |
| AMF | gNB 的 SCTP 连接建好以后不会换 pod，新 AMF 收不到已有 gNB 的消息 | 不改，已知并接受 |
| NRF、NSSF、SMF、CHF | 没有核对 | 只测注册时预计不会触发，做 PDU 之前要核对 |

**预计的扩容顺序**：RQ ≥ 1400 时，现有三次实验（AMF 128、其他 32、8 条连接）都是 AMF 的调度等待最高，所以第一个加的会是 AMF，然后才是 UDM 或 UDR。看到这个顺序是正常的。

| RQ1400 的每秒调度等待 | AMF | UDR | UDM | AUSF | PCF |
|---|---|---|---|---|---|
| 1005v8 / 1002v8 / 1019 | 7.5 / 8.2 / 10.2 | 7.3 / 7.6 / 8.0 | 7.0 / 7.0 / 7.8 | 2.4 / 2.3 / 2.4 | 1.1 / 1.1 / 1.1 |

加完以后，如果新 pod 没有请求，该 service 的平均值会减半，低于阈值，所以不会再触发，只会告警"负载不均"。

**AUSF 的改法**【补充】：AUSF 在第一步的回复里会带上第二步要访问的地址，AMF 就按这个地址发第二步（[ausf_service.go](../NFs/amf/internal/sbi/consumer/ausf_service.go) 的 `SendAuth5gAkaConfirmRequest` 直接取其中的主机名）。现在这个地址里填的是 Service 名，改成**本 pod 的 IP**，第二步就一定回到处理第一步的那个 pod。只改 AUSF 生成地址的两处（`ue_authentication.go:201` 和 `:310`），AMF 不用改。

### 6.5 instance 数：减少

每个 service 单独判断，同时满足并**持续 5 s**：

- 这 5 s 的平均注册时延 < baseline × 1.2（按 5 s 合计，事件少于 100 个视为满足，否则低负载时永远不会缩）【补充】；
- 该 service 所有 instance 的调度等待之和 ÷ (N−1) < 0.6 × 6 = 3.6，也就是减掉一个以后，剩下的每个预计承担的量；
- 距离上次扩容 > 30 s（冷却期，可改）；
- N > 1；
- 如果是 AMF，要删的那个 pod 上没有连着的 gNB（`ngap_conns` = 0）【补充】，否则会断开 gNB。

满足后减 1 个，顺序是：先从 NRF 和分流里摘掉 → 等正在处理的请求做完 → 删 pod。

**现有代码做不到这个顺序，需要改**：

- 现在收到停止信号后是**先关 HTTP 服务、再从 NRF 注销**（[udr init.go:239](../NFs/udr/pkg/service/init.go#L239)），顺序是反的；
- 关 HTTP 服务时**不会等正在处理的请求**。NF 之间用的是明文 HTTP/2，这种连接不归 Go 标准库的关闭流程管，函数会直接返回。

建议做法【补充】：把"摘掉并等待"做进 NF 收到停止信号后的流程，controller 只改 replicas。这样手动缩容时也是安全的：

1. 从 NRF 注销；
2. 等 1 s，让 kube-proxy 不再把新连接分过来；
3. 通知对端换连接（HTTP/2 的 GOAWAY），对端会自动新建连接到剩下的 pod；
4. 等到连续 1 s 既没有正在处理的请求、也没有新请求到达，最多等 10 s。等待期间继续接受请求，所以 AUSF 那些只做完第一步的 UE 还能回来做第二步；
5. 进程退出。

选哪个 pod 被删：controller 先给要删的 pod 打上 `controller.kubernetes.io/pod-deletion-cost` 标注，再改 replicas。默认删最近加的那个。这需要 K8s ≥ 1.22，集群版本还没确认。

---

## 7. 配置文件

只有一个文件：`autoscaler/config/autoscaler.yaml`，部署后在节点的 `~/autoscaler/autoscaler.yaml`。要调的值都在这里，代码里不再写死。下面是带中文说明的版本，数值和实际文件一致。

```yaml
# 在节点上改 ~/autoscaler/autoscaler.yaml, 然后执行 ~/autoscaler/apply_config.sh
# 只重启 controller, 不重启任何 NF, 已经调好的连接数和 GOMAXPROCS 也不会被重置。

mode: act                      # 总开关: off = 完全不用 (不采集、不判断、不写日志); observe = 采集、判断、写日志, 但不改任何东西; act = 真正下发 (默认)

sampling:
  interval_ms: 100             # 多久向所有 instance 拉一次数据, 也就是一个"窗口"的长度
  timeout_ms: 80               # 单次拉取的超时, 要小于 interval_ms
  agent_port: 7070             # NF 里 agent 的端口; 改它要同时改 agent 里的常量并重编 NF

http_conn:                     # 规则见 6.1
  enabled: true
  initial: 1                   # 每对 NF 的初始连接数
  max: 8                       # 每对 NF 的上限 (最大可填 16)
  lockwait_threshold_us: 10    # 平均等锁时间超过它算超标
  windows_over: 2              # 连续几个窗口超标才加 1 条
  skip_windows_after_add: 1    # 加完以后跳过几个窗口
  min_requests_per_window: 10  # 窗口内请求比它少, 算没有超标

gomaxprocs:                    # 规则见 6.3
  enabled: true
  initial: {default: 128}      # 所有 NF; 节点逻辑核比它少时, 用节点的逻辑核数
  table_file: gomaxprocs_table.json   # 离线表; 表里没有的 NF 不调
  decide_interval_ms: 500      # 多久查一次表, 要是 interval_ms 的整数倍
  min_gain_ms_per_ue: {default: 1}    # 每个 UE 至少省这么多才改; 可以单独写某个 NF, 例如 UDR: 0.5
  confirm_rounds: 2            # 连续几次选出同一档才改
  min_gain_before_scale_out_ms_per_ue: 0.1   # 加 instance 之前先降档的界线 (6.4), 只降不升

instance:                      # 规则见 6.4, 6.5
  enabled: true
  max: 2                       # 每个 NF 最多几个 instance (没有分流之前保持 2)
  allow:                       # 哪些 NF 允许自动加减; false = 只告警
    {AMF: true, AUSF: true, UDM: true, UDR: true, PCF: true,
     NRF: true, NSSF: true, SMF: true, CHF: true}
  sched_wait_threshold: {default: 6}  # 每秒调度等待的阈值, 可以单独写某个 NF, 例如 UDM: 5.5
  cpu_headroom_min: 0.20       # 整机 CPU 余量低于它就不加
  baseline_ms: {registration: 29.5}   # 每种事件的端到端时延基准
  scale_out:
    e2e_factor: 1.5            # 时延超过 baseline 的几倍算变差
    windows: 3                 # 看最近几个窗口的平均
    min_events: 100            # 这几个窗口合计至少完成多少个事件
    imbalance_factor: 0.8      # service 平均低于 阈值 x 它, 算负载不均
    wait_pod_ready: true       # 加下一个之前, 是否先等上一个新 pod 就绪
    pod_ready_timeout_s: 60    # 最多等多久; 超过只记日志, 不撤回
  scale_in:
    e2e_factor: 1.2
    sched_wait_factor: 0.6
    hold_s: 5                  # 条件要持续多久
    min_events: 100
    cooldown_s: 30             # 距离上次扩容至少多久

log:
  dir: /local/autoscaler_log   # 决策日志和采样日志写在宿主机的哪个目录
```

- **怎么生效**：`~/autoscaler/apply_config.sh` 先让 controller 检查这个文件和离线表，没问题才更新 ConfigMap、重启 controller。有错就直接报出来，正在运行的 controller 不受影响。
- **`mode: off` 怎么生效**：`apply_config.sh` 先看有没有 NF 收到过指令；有就先调用 `~/reset_autoscaler.sh` 恢复初值，再把 controller 的副本数改成 0。没有收到过（一直是 observe）就不动 NF 的当前值。再改回 `observe` / `act` 并运行同一个脚本就重新启用。
- **`enabled: false` 也会发初值**，只是之后不再调整。所以"固定 8 条连接 + 固定 32"这种对照组，改 `http_conn.enabled: false`、`http_conn.initial: 8` 和 `gomaxprocs` 的对应两项就行，不用重编镜像。
- **写错了怎么办**：controller 启动时检查。字段名拼错、数值超范围、`decide_interval_ms` 不是 `interval_ms` 的整数倍，都直接报错退出，不会悄悄用默认值。
- **改 `interval_ms` 时要注意**：`windows_over`、`windows` 这些是按窗口个数算的。窗口从 100 ms 改成 200 ms，"3 个窗口"就从 300 ms 变成 600 ms。
- **GOMAXPROCS 初值**：pod 的环境变量也要设成同样的值，否则启动时会多一次 STW。所有 NF 都是 128 以后【12-17】，用 `Update_opengctrace_Max128_GCon.sh`，它也按节点的逻辑核数（`nproc`）封顶，和 controller 一致（12-16 到 12-17 用的是 `Update_opengctrace_AMF128UDR128_32_GCon.sh`）。两边不一致时以这个配置文件为准。
- **不在这个文件里的**：NF 停止时的等待时间（6.5 节的 1 s 和 10 s）。它在 NF 进程里执行，controller 不在时也要能用，所以是 agent 里的常量。

来源：除了下面几项是我补的默认值，其余都来自你的需求。补的是：`timeout_ms`、`agent_port`、`min_requests_per_window`、`confirm_rounds`、`wait_pod_ready`、`pod_ready_timeout_s`、`cooldown_s`、`baseline_ms` 的数值、`mode`。

---

## 8. 异常情况

| 情况 | 处理 |
|---|---|
| 某个 instance 拉不到数据 | 不对它做任何决定。service 平均值只要缺一个 instance，就不加也不减 |
| NF 进程重启 | `boot_id` 变化，丢掉旧数据；连接数和 GOMAXPROCS 回到初值，重新调 |
| controller 重启（包括改配置文件） | 从各 agent 读当前值后继续，不重发初值 |
| 新 pod 超过 60 s 没有就绪 | 只记日志，不撤回，继续后面的判断 |
| 注册大量卡住，完成的事件反而变少 | 时延规则会因为事件不够而不触发。用 `started` 和 `done` 的差发现，只告警 |
| 实验中途执行 `helm upgrade`（如 `deploy_newtar.sh`） | helm 会把 replicas 改回 chart 里的 1。controller 每秒读一次实际的 replicas，会跟着更新 |
| 缩掉第 2 个 NRF | NRF 正常退出时会清空数据库里**所有** NF 的注册信息。所以缩容前先发 `retiring`，NRF 收到后退出时不清。发不出去就放弃这次缩容 |

---

## 9. 代码改动清单

接口和函数的定义在 4.3、4.5、5.6 节，这里只列改了哪些文件。

| 位置 | 改动 |
|---|---|
| `autoscaler/agent/`（新，只用标准库） | `agent.go` 两个接口；`peer.go` 连接槽和计数器；`event.go` 注册时延；`runtime.go` 调度等待；`drain.go` 停止流程 |
| `autoscaler/policy/`（新） | 三条规则的函数，只做计算 |
| `autoscaler/controller/`（新） | `controller.go` 主循环、HTTP 和 GOMAXPROCS；`instances.go` 加减 instance；`reset.go` 复位；`logfile.go` 两个日志；`cluster.go` 访问 K8s；`config.go` 读配置并检查 |
| `autoscaler/config/`（新） | `autoscaler.yaml` 和离线表 |
| `autoscaler/deploy/`（新） | controller 的部署文件、`deploy_autoscaler.sh`、`apply_config.sh`、`reset_autoscaler.sh` |
| `xnet/http2/` | `transport.go` 等锁时间和请求数；`server.go` 请求到达数；新文件 `autoscale_tycustom.go`（含通知对端换连接的 `GoAway`） |
| 9 个 NF 的 `internal/accesslog/httptransport.go` | 固定的连接数组改成 16 个槽，用几个由 agent 决定。9 份相同 |
| 9 个 NF 的 `cmd/main.go`、`go.mod` | 启动 agent |
| 9 个 NF 的 `pkg/service/init.go` | 停止顺序改成：注销 → 等请求做完 → 关服务 |
| AMF 另外 4 个文件 | 注册时延的起点（`nas/handler.go`）和终点（`gmm/message/send.go`）、gNB 数（`ngap/service/service.go`）、`context/amf_ue.go` 加一个字段 |
| AUSF 另外 3 个文件 | 第二步认证的地址改成本 pod 的 IP（6.4） |
| `Build/` | `Dockerfile.custom` 加检查和复位脚本；新增 `Dockerfile.autoscaler`、`build_autoscaler.sh` |
| `cloudlab/K8s/` | 两份 `Free5gc_K8s_Setup.sh` 多传 6 个文件；`deploy_newtar.sh` 和两个旧 Update 脚本会更新 `~/reset_autoscaler.sh`；新增 `Update_opengctrace_AMF128UDR128_32_GCon.sh`（12-17 起初值改成全 128 后，改用 `Update_opengctrace_Max128_GCon.sh`，并给它加了 `nproc` 封顶） |
| `cloudlab/Ty_log/Free5gc/Autoscaler/GOMAXPROCS_table/`（新） | 建表脚本和结果 |

代码统一标 `[AS 1216]`，被替换的原代码注释保留。关掉整个 agent：把 `autoscaler/agent/agent.go` 的 `Enabled` 改成 false，和 `accesslog.Enabled` 无关。

---

## 10. 实施顺序和验收

| 步骤 | 做什么 | 通过标准 |
|---|---|---|
| 1 | 建表脚本 | 输出和 6.2 节的表一致 |
| 2 | agent + controller，`observe` 模式，日志打开 | 同一轮实验里，agent 的数和日志对得上：等锁时间对 HTTP_log，请求数对服务端行数，注册时延对 AMF_log，调度等待对 `/debug/schedstat` |
| 3 | 打开 HTTP 规则，从 1 条开始 | 持续 RQ1400 下连接数自动上升，平均等锁降到 10 µs 以下或到 8 条；没有请求失败 |
| 4 | 打开 GOMAXPROCS 规则 | HTTP 规则同时打开，持续跑 RQ1600：等连接数加上来、UDR 收到的请求超过约 14.0k/s 后，UDR 应从 128 改成 32，其他 NF 一直不改 |
| 5 | 打开 instance 规则，每轮之间用 `reset_autoscaler.sh` 复位。用 `allow` 一次放开一个：UDR → UDM → AUSF → PCF → AMF，最后全部放开 | 该加时加、该减时减；UDR 在 128 时先降档、再加 instance；全部放开时预计先加 AMF；整个过程注册成功率 100%；记录新 pod 就绪时间和它实际收到的请求比例。AUSF、PCF 在现有负载下到不了阈值 6，测试时临时把它们的阈值调低 |

**正式评估的对照组**：固定 32 + 固定 8 条 + 1 个 instance，这是现有数据下最好的静态配置。

**写代码之前由你完成**：

1. PacketRusher 支持变速，并且能让负载持续足够久。步骤 3、4 至少要几秒；步骤 5 要看到不止一个 NF 被加时，需要 30 s 以上，或者把 `wait_pod_ready` 设成 false。
2. MongoDB 的 `ueId` 索引。
3. 索引建好后，重测 RQ200 的 baseline 和 RQ1200–1600 的调度等待，把新值填进配置文件。现在的 29.5 ms 和 6 是没有索引时测的；而且没有索引时，注册时延会随 UE 编号上升（RQ200 时第 1–200 个 26.1 ms，第 801–1000 个 33.5 ms）。

**建议记录的评估指标**：时延超标的时间占比、从负载变化到恢复正常的时间、用掉的 CPU 核·秒、调整次数。前三项能从两个日志文件算出来。

另外，现有的日志收集脚本每个 NF 只取第一个 pod，有 2 个 instance 时会漏掉第二个的日志，步骤 5 之前要改。

---

## 11. 还没有核实的点

- K8s 版本是否 ≥ 1.22（6.5 节的标注）。
- UDM 所有接口在"找不到 UE 上下文"时的行为，只看过注册路径上的几处。
- NRF、NSSF、CHF 有 2 个 instance 时能不能正常工作。
- SMF 有 2 个 pod 时怎么处理 PFCP NodeID，做 PDU 之前要定（决定 19）。

已经核实（下载了部署用的 chart `gradiant/free5gc` 0.1.2）：

- SBI 和 NGAP 的 Service 都是 ClusterIP，没有会话保持，所以是按连接分配 pod。
- NF 配置里没有写 `nfInstanceId`，每个进程自己生成一个，两个 pod 在 NRF 里不会互相覆盖。
- 没有设置 `terminationGracePeriodSeconds`，用 K8s 默认的 30 s，够 6.5 节的停止流程用（最多约 12 s）。
- replicas 写在 chart 的模板里，所以 `helm upgrade` 会把它改回 1。

---

## 12. 怎么用

**1. 编镜像**（在能跑 docker 的机器上）：

```bash
bash Build/build_5gc_autoscaler.sh NF1HTTP_alllog_autoscaler_1216v1   # 一次编出 NF 镜像和 controller 镜像
```

只改了一边时也可以单独编：NF 用 `Build/build.sh <tag>`，controller 用 `Build/build_autoscaler.sh <tag>`。

**2. 部署**（节点上；`Free5gc_K8s_Setup.sh` 已经把脚本传到 `~` 和 `~/autoscaler/`）：

```bash
./deploy_newtar.sh free5gc-custom-v4.2.2-NF1HTTP_alllog_autoscaler_1216v1.tar
./Update_opengctrace_Max128_GCon.sh
~/autoscaler/deploy_autoscaler.sh ~/free5gc-autoscaler-NF1HTTP_alllog_autoscaler_1216v1.tar
```

**3. 部署完就是开启的**：默认 `mode: act`，controller 一启动就采集、判断、写日志，并真的调整资源。只想看它会怎么判断、不想让它动手时，把 `~/autoscaler/autoscaler.yaml` 里的 `mode` 改成 `observe`，运行 `~/autoscaler/apply_config.sh`。

**不想用 autoscaler 时**：把 `mode` 改成 `off`，在没有负载时运行同一个 `~/autoscaler/apply_config.sh`。采集、判断、写日志一起关掉。

**4. 每轮实验之间**：先收日志，再运行 `~/reset_autoscaler.sh`。

**5. 看结果**：`/local/autoscaler_log/autoscaler_decisions.txt`（每个动作一行）和 `autoscaler_samples.txt`（每 100 ms 每个 instance 一行）。

---

## 13. 实现时测过什么

| 内容 | 结果 |
|---|---|
| 三条规则（单元测试，用真实的离线表） | 通过。1→8 条正好 2.0 s；UDR 从 128 开始在约 14.0k 请求/s 改成 32；其他 NF 从 32 开始不改 |
| controller（假 NF + 假 K8s，真的走 HTTP） | 通过。覆盖：加连接、改 GOMAXPROCS、按顺序加 instance、扩容前先降档、缩容、复位、observe 模式、NF 重启、controller 重启、某个 NF 不回复 |
| xnet | 新测试和原有的整套 HTTP/2 测试都通过 |
| 竞态检查（`-race`） | policy、agent、controller、xnet 新测试都没有问题 |
| 9 个 NF 编译 | 通过（linux/amd64） |
| NF 原有的单元测试 | 33 个包，改动前后结果完全相同。其中 4 个包有失败用例、AMF 有 2 个包编译不过，改动前就是这样 |
| 真实连接池 + 真实 agent 端口 | 1 / 4 / 8 / 1 条连接下，200 个请求正好平均分到对应数量的连接上，计数准确 |
| 真实的 UDM、UDR、AUSF 程序（WSL） | `:7070` 和 `:6060` 互不影响，改 GOMAXPROCS 生效，旧编号的指令被拒绝，UDM 停止用时约 2 s |
| 节点上的脚本 | 用假的 kubectl / docker 跑过复位和应用配置，含失败情况 |
| 节点逻辑核少于初值 | 真实 agent + 真实 controller，在 16 核的机器上用正式配置：初值 128 → 16 下发成功，连接照常增加，复位成功（改之前整条指令会被拒绝，复位失败）。56 核用假 NF 测过初值、调整和复位。Update 脚本用假命令跑过 16 / 56 / 128 / 256 核 |
| 总开关 `mode: off` | 脚本用假的 kubectl 跑了 9 种情况（从未部署、observe→off、act→off、重复关、复位失败、写错等）。另外用真实 agent + 真实 controller + 每秒 4000 个请求：controller 没开时等锁计数为 0，开始读就逐个计数，停掉约 5 s 后又回到 0，没有失败的请求 |

**还没有测的**：真实集群、AMF 的注册时延（WSL 不支持 SCTP，只做了编译和代码检查）。第 10 节的步骤 2 就是用来核对这些的。
