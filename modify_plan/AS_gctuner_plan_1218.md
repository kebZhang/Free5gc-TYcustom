# autoscaler 加 gctuner：controller 按堆用量给每个 instance 分配 GC 预算（1218）

> **状态：第 3 版，代码已实现（12-18，标记 `[GCT 1218]`），本地测试通过（Windows go1.26 + WSL go1.25.5 `-race`），未提交，镜像未编，未上集群。** 在 `Autoscaler_3cfg_1216.md` 已实现的 autoscaler 上加第四个旋钮 GOGC。1216 文档决定 #6"这一版不做 GOGC"由本文取代。
> 第 2 版的改动：加了 gctuner 的单独开关（第 2 节）和两次实验之间的重置脚本（第 6 节）；库用官方最新版，GOGC 公式保持和库一样；首次下发改为第 1 轮；补上审阅时发现的兼容、拒绝、饿死等问题。
> 第 3 版的改动（你 12-18 定的）：gctuner **默认开启**；所有 instance **要么都跑 tuner、要么都不跑**，不允许有的 GC 有的 noGC（第 2 节）。写代码时多定了一条：有 instance 的 initial 命令还没执行完时，这一轮先不分配（5.2）。
>
> 文中的标记：
> - 没有标记 = 你给的设计；
> - **【补充】** = 设计里没写、但不定下来就没法写代码，我先给了一个默认做法。

---

## 0. 一页总结

| 项 | 内容 |
|---|---|
| 开关 | yaml 里 `gctuner.enabled`，一个开关同时管 controller 的分配和所有 NF instance 的 tuner，和其他三个旋钮互不影响。默认 `true` |
| 全有或全无 | 只要有一个 instance 不能跑 tuner（环境变量 `GOGC=off`/`GOMEMLIMIT`，或旧镜像），所有 instance 都不跑，并写一行 alert 说明原因 |
| 谁算预算 | controller。每 `allocate_interval_s`（默认 60 s）一次；另外在启动、reset、gctuner 重置之后的第一轮，以及 instance 增减时各算一次 |
| 预算公式 | 每个 instance 的预算 = (机器总内存 × `mem_ratio` 0.7 − 机器总内存 × `reserve_ratio` 0.5) × 该 instance 的最大堆用量 ÷ 所有 instance 的最大堆用量之和 |
| 谁算 GOGC | 每个 NF 进程里的 gctuner。每轮 GC 结束后，按库原来的公式用自己的预算重新算一次 |
| GOGC 范围 | 50 – 500，在 yaml 里 |
| 初始 | 不开 tuner，GOGC = 默认 100；controller 开始运行后的第一轮（约 100 ms）就下发第一次预算 |
| 实验之间重置 | `~/force_gctuner_gc_1218.sh`：关掉所有 tuner，GOGC 恢复启动值，每个 NF 做一次完整 GC，controller 回到"刚启动"的状态 |
| 用的库 | bytedance/gopkg 官方最新版 **v0.1.4** 的 `util/gctuner`，复制 3 个文件，只改两处实现，公式不改（第 3 节） |
| NF 代码 | 不用改：9 个 NF 的 main 里已经调用了 `agent.Start` |

---

## 1. 设计（你定的）

1. controller 每 `allocate_interval_s`（默认 60 s，yaml 可调）获取一次整个机器的 instance 数量，以及每个 instance 自上次分配以来、GC 结束时的最大堆用量。这个值说明了每个 instance 正常要用多少堆内存。
2. 根据整个机器的总内存，给每个 instance 分配堆内存预算：

   ```
   NF 总预算        = 机器总内存 × mem_ratio(0.7) − 机器总内存 × reserve_ratio(0.5)
   instance i 的预算 = NF 总预算 × i 的最大堆用量 ÷ 所有 instance 的最大堆用量之和
   ```

   `mem_ratio` 和 `reserve_ratio` 都在 yaml 里可调。预留部分给 MongoDB、PacketRusher 和系统用。
3. 每个 instance 把自己的预算设进自己的 gctuner。
4. instance 增减时，controller 重新计算所有 instance 的预算。
5. 初始 GOGC 是默认的 100。controller 开始运行后，第一轮（约 100 ms）就第一次给所有 instance 下发预算。
6. GOGC 最大 500、最小 50，都放进 yaml。
7. 有一个单独的开关，同时控制 controller 和所有 NF instance 是否启用 gctuner。可以开着 autoscaler、但不开 gctuner（第 2 节）。
8. 有一个脚本 `force_gctuner_gc_1218.sh`，在两次实验之间把 gctuner 重置到从没运行过 autoscaler 的状态（第 6 节）。
9. GOGC 的计算公式和库保持一致。库用 bytedance 官方适配当前 free5gc 的最新版本（第 3 节）。
10. gctuner 默认开启。
11. 所有 instance 要么一起 GC（都跑 tuner），要么一起 noGC，不出现有的 instance noGC、有的 GC 的情况（第 2 节）。

**名词：**
- **"预算"**：库里的 threshold，即希望下一轮 GC 在堆涨到多大时触发。它不是硬上限，堆可以超过它；超过后 GOGC 取最小值 50。
- **"最大堆用量"**（分配时用）：每个 instance 最近一次 GC 结束时还活着的堆，用 `runtime/metrics` 的 `/gc/heap/live:bytes` 读；controller 取自上次分配以来所有读数的最大值。
- **"整个机器的 instance"**：所有编进了 agent 的 NF 进程，即 AMF AUSF UDM UDR PCF NRF NSSF SMF CHF 的全部 pod。UPF、MongoDB、PacketRusher 不参与分配，它们用的内存算在预留里。

---

## 2. gctuner 开关

**只有一个开关：yaml 里的 `gctuner.enabled`。** NF 进程启动时不开 tuner，只有收到 controller 的命令才开；所以 controller 这一个开关就能同时管住所有 NF instance。不用在 NF 里另设开关，也不用重启 NF。

| `mode` | `gctuner.enabled` | 结果 |
|---|---|---|
| act | true | 分配预算并下发，NF 里的 tuner 运行 |
| act | false | 不分配。哪个 instance 报告 tuner 还开着，就给它发关闭命令，它的 GOGC 回到启动值。连接数、GOMAXPROCS、instance 数照常调 |
| observe | true / false | 照常计算并写日志，但什么都不下发。从 act 切到 observe 时，原来开着的 tuner 保持原样（和其他三个旋钮的 observe 一样） |
| off | — | `apply_config.sh` 先做 reset（关 tuner、GOGC 回到启动值），再停 controller |

- **切换**：改 `~/autoscaler/autoscaler.yaml` 里的 `enabled`，执行 `~/autoscaler/apply_config.sh`。controller 重启后的第一轮：开 → 分配；关 → 给开着的 tuner 发关闭命令。
- **yaml 里没有 `gctuner:` 这一段，等于 `enabled: false`。** 旧的 yaml 不改也能用新 controller（第 10 节）。
- 默认是 `true`（你 12-18 定的）。

**全有或全无**：controller 每轮检查所有在看的 instance（ready、没在缩容、读到过）。只要有一个满足下面任一条，就**所有** instance 都不跑 tuner：已经开着的发关闭命令（每个进程只发一次，`gctuner_off`），并且原因变化时写一行 `alert`（`gctuner not used: ...`）：
- agent 报告 `blocked`：它的环境变量设了 `GOGC=off` 或 `GOMEMLIMIT`（noGC 实验）；
- agent 没有 `gctuner` 字段：12-18 之前编的 NF 镜像；
- controller 读不到节点内存（`/proc/meminfo`）。

原因消失后（例如那个 instance 被删了、换了镜像），下一轮按"刚启动"重新分配。所以 noGC 部署（所有 NF 都 `GOGC=off`）时 gctuner 自然全部不开；如果只有部分 NF 设了 `GOGC=off`，这是部署本身的问题，alert 里会列出是哪几个 pod。

---

## 3. 库：官方最新版 v0.1.4，复制 3 个文件，只改两处实现

**版本**：Go 模块代理查到的最新版就是 v0.1.4（2026-03-17 发布，`proxy.golang.org/github.com/bytedance/gopkg/@latest`），本机模块缓存里已有。它的 go.mod 是 `go 1.18`，比 free5gc 用的 Go 1.25.5 低，不会把 NF 的 Go 版本往上拉。gctuner 这个包只用标准库。

**做法**：把 `util/gctuner` 的 `tuner.go`、`finalizer.go`、`mem.go`（约 200 行，Apache-2.0）复制到 `autoscaler/agent/gctuner/`。保留原版权头，每个文件加一行"modified from bytedance/gopkg v0.1.4"，并在 `THIRD-PARTY-NOTICES.txt` 里补 bytedance/gopkg 的许可声明。agent 仍然只依赖标准库（[agent.go:44](../autoscaler/agent/agent.go#L44)），9 个 NF 的 go.mod 和 Dockerfile 都不用动。

**GOGC 公式不改**，仍然是库原来的 `GOGC = (预算 − HeapInuse) ÷ HeapInuse × 100`，截到 [最小值, 最大值]；HeapInuse ≥ 预算时取最小值。

**只改两处实现，读的量和公式都和原版一样：**

| # | 文件 | 原版 | 改成 | 为什么 |
|---|---|---|---|---|
| 1 | `mem.go` | 用 `runtime.ReadMemStats` 读 HeapInuse | 用 `runtime/metrics` 读 `/memory/classes/heap/objects:bytes` + `/memory/classes/heap/unused:bytes`，两者之和就是 HeapInuse（`metrics.go:393` 中 unused = inHeap − objects；Go 1.26 `mstats.go:453-465` 在调试模式下校验，停住世界时 `heapInUse == inHeap`）。不停世界读，可能和 STW 下读到的有极小的瞬时差 | `ReadMemStats` 每次都会停住整个进程（`mstats.go:358` `stopTheWorld`）。GC 本身每轮 2 次 STW，原版等于每轮再多 1 次。改完后读的是同一个量，但不会 STW |
| 2 | `tuner.go` | ① 回调里直接读 `maxGCPercent` / `minGCPercent`，而 setter 是原子写；② `stop()` 和正在执行的回调之间没有同步 | ① 改成原子读；② 回调和 `stop()` 共用一把锁，`stop()` 之后回调不再调用 `SetGCPercent` | ① 否则 `-race` 测试会报数据竞争；② 否则关 tuner 时，如果回调正在执行，它可能在我们恢复 GOGC 之后又把值改回去 |

---

## 4. agent 改动（每个 NF 进程里）

### 4.1 新文件 `autoscaler/agent/gctuner.go`（包装层，约 120 行）

- **进程启动时**（agent 包初始化时，比 `main` 还早，所以读到的就是环境变量给的值）：
  - 记下启动时的 GOGC（`start_gogc`）：读 `/gc/gogc:percent`。这个指标是 uint64，环境变量 `GOGC=off` 时读出来是 2^64−1，按 −1（关）处理。
  - 检查环境变量：有 `GOGC=off`，或者设了 `GOMEMLIMIT`，就记为 `blocked`（noGC 实验就是这样设置的）。
- **开 tuner**（命令里 `enabled: true`）：
  - `blocked` 时整条命令拒绝（409）。原因：库的 init 用 `ParseInt` 读 GOGC，读到 `off` 会当成 100；只要手动强制 GC 一次，回调就会重新打开 GC。正常情况下 controller 不会给 `blocked` 的 instance 发开启命令（5.2），这里只是兜底。
  - 否则依次调用 `SetMinGCPercent`、`SetMaxGCPercent`、`Tuning(budget)`。tuner 已经在跑时，`Tuning` 只是换一个预算值。
- **关 tuner**（`enabled: false`）：tuner 在跑时，先 `Tuning(0)`，再 `debug.SetGCPercent(start_gogc)`，因为库的 `Tuning(0)` 不会恢复 GOGC。tuner 没在跑时什么都不做，因为库对未启动的 tuner 调 `Tuning(0)` 会建一个空跑的 tuner。
- **强制 GC**（命令里 `force_gc: true`，只有重置时用，第 6 节）：先在 `configMu` 里把命令其余部分执行完，然后**释放锁**，再调用 `runtime.GC()`（会一直阻塞到清扫也做完），最后才回复。这样 GC 期间 metrics 请求不会被卡住。如果 controller 重发这条命令，就会多做一次 GC，没有副作用。
- **并发**：`Tuning`、`SetMin/MaxGCPercent` 只在 `configMu` 里调用。库的 `Tuning` 用全局指针，不是并发安全的。

### 4.2 [agent.go](../autoscaler/agent/agent.go) 和 [runtime.go](../autoscaler/agent/runtime.go)

- `configRequest` 加两个字段。沿用原来的规则：整条命令都合法才执行（`budget_bytes > 0`，`1 ≤ min_gogc ≤ max_gogc`）。

  ```json
  {"decision_id": 1734567890123, "boot_id": "…",
   "gctuner": {"enabled": true, "budget_bytes": 5637144576, "max_gogc": 500, "min_gogc": 50},
   "force_gc": false}
  ```

- `configReply` 加 `gogc`、`start_gogc`、`gctuner`（执行后的状态）和 `heap_live_bytes`；做了强制 GC 时再加 `gc_ms`。`gc_ms` 只在 GC 真的跑了时才有这个字段，值可以是 0（Windows 的时钟精度粗，一次很小的 GC 量出来是 0），所以 controller 判断 GC 有没有跑，看的是字段在不在。
- `metricsReply` 加：

  ```json
  "gogc": 500,                 // 当前 GOGC, -1 = 关
  "start_gogc": 100,           // 进程启动时的 GOGC
  "heap_live_bytes": 61234567, // 最近一次 GC 结束时的存活堆
  "gctuner": {"enabled": true, "budget_bytes": 5637144576, "max_gogc": 500, "min_gogc": 50, "blocked": ""}
  ```

  旧镜像的 agent 没有 `gctuner` 字段，controller 据此判断它不支持 gctuner（第 10 节）。
- `runtimeSamples` 加 `/gc/gogc:percent` 和 `/gc/heap/live:bytes`。agent 原来就用 `runtime/metrics` 读调度和 GC 次数，不会 STW。
- agent 的原则"只采集、只执行，不做决定"有一个例外：每轮 GC 后算 GOGC 是在本进程里做的。这一步是库的固定公式，决定预算的仍是 controller。

---

## 5. controller 改动

### 5.1 读机器内存

启动时读 `/proc/meminfo` 的 `MemTotal`，路径做成可替换的（和现有 `cpuMeter.path` 一样），方便在 Windows 上跑测试。controller pod 只设了 request、没设内存 limit（[autoscaler-deploy.yaml:64](../autoscaler/deploy/autoscaler-deploy.yaml#L64)），所以读到的是整机内存。读到的值写进日志。

### 5.2 分配（新文件 `autoscaler/controller/gctuner.go`）

```
每一轮 (100 ms)，每个 instance 的 metrics 到了以后:
    记下 heap_live、gogc、start_gogc、gctuner 状态
    heap_max[i] = max(heap_max[i], heap_live[i])

本轮末尾 (所有回答收完或超时之后; 和 decideInstances 一样, reset 和 gctuner 重置期间不做):
    先发上一轮推迟的命令
    P = 在看的 instance (ready、没在缩容、读到过)
    如果 gctuner.enabled = false, 或者 P 里有一个不能跑 tuner (第 2 节, 全有或全无):
        给报告 tuner 开着的 instance 发 {enabled: false} (每个进程一次)
        结束
    如果 P 为空, 或者 P 里有 instance 的 initial 命令还没执行完: 这一轮不分配
    满足任一条件就分配:
        ① P 不为空的第一轮 (controller 启动、reset、gctuner 重置之后)
        ② 距离上次分配 ≥ allocate_interval_s
        ③ P 的集合变了 (加了、删了、某个进程重启了)
    分配:
        total     = MemTotal × mem_ratio − MemTotal × reserve_ratio
        h[i]      = max(heap_max[i], 4 MiB)
        budget[i] = total × h[i] / Σ h
        给 P 里每个 instance 发 {enabled: true, budget[i], max_gogc, min_gogc}
        heap_max[i] 重设为 i 的最近一次读数
```

【补充】的规则：

- **P（在看的 instance）**：ready、没在缩容、至少读到过一次。P 里有一个不能跑 tuner（旧镜像、`blocked`），所有 instance 都不跑（第 2 节）。
- **有 instance 的 initial 命令还没执行完时（metrics 里 `last_decision.id = 0`，即新进程或重启的进程出现后的那一轮），这一轮先不分配，等下一轮所有 instance 一起分。** 两个原因：
  - agent 会拒绝编号比上一条已执行命令小的命令（[agent.go:265](../autoscaler/agent/agent.go#L265)）。如果新进程的预算命令先于它的 initial 命令到达，initial 会被拒绝，GOMAXPROCS 初值就设不上了。
  - 如果不等、先在其余 instance 之间分，下一轮又要带上它再分一次，平白多一次分配。
- **本轮没回答的 instance**：用它最近一次的读数，分配照常进行，不会因为一个 instance 一直不回答而永远不分配。
- **在本轮末尾发，本轮已经发过命令的 instance 推到下一轮末尾再发。** 每个 instance 记下最后一次发命令的轮次，`send()` 里更新。
  - 这样同一轮里每个 instance 最多只收到一条命令，不会被 agent 按编号拒绝；预算命令也不和连接数/GOMAXPROCS 命令合并，一条被拒不会连累另一条。
  - **controller 启动、reset 之后的第 1 轮，所有 instance 都是"第一次接触"**：`onMetrics` 在 [controller.go:273-282](../autoscaler/controller/controller.go#L273-L282) 就 return 了，不会调用 `tune()`，也就没有别的命令。所以第 1 轮末尾就能发出预算，也就是约 100 ms。
  - 唯一例外是从没被配置过的全新进程：它第 1 轮要先收 initial，预算在第 2 轮。
- **4 MiB 下限**：进程从没 GC 过时 `/gc/heap/live:bytes` 可能是 0。4 MiB 是 Go 在 GOGC=100 下的最小堆目标；运行时至少每 2 分钟强制 GC 一次，所以跑过 2 分钟的进程都有真实值。
- **只在 GC 结束时更新**：`heap_live_bytes` 只在 GC 结束时变。controller 每 100 ms 读一次，如果 100 ms 内连续发生两次 GC，前一次的值会漏掉；相邻两轮的存活堆差别很小，可以接受。
- **observe 模式**：照常算、照常写日志，不下发。这一点由现有的 `send()` 保证。
- **改 GOGC 不需要像改 GOMAXPROCS 那样跳过一个 HTTP 窗口**：`SetGCPercent` 不会 STW（Go 1.26 `mgcpacer.go:1352`，只拿堆锁）。

### 5.3 reset 和 mode: off

- reset（每组实验前的 `reset_autoscaler.sh`，以及 `mode: off` 时 `apply_config.sh` 调的 reset）用的 `initialCommand`（[controller.go:397](../autoscaler/controller/controller.go#L397)，[reset.go:160](../autoscaler/controller/reset.go#L160)），给支持 gctuner 的 instance 加上 `gctuner: {enabled: false}`。
- reset 的回读核对（[reset.go:170](../autoscaler/controller/reset.go#L170)）加两项：`gctuner.enabled == false`，`gogc == start_gogc`。
- `endReset` 清空 gctuner 状态（预算、heap_max、上次分配时间、P 的集合），下一轮满足条件 ①：开关开着就重新分配。
- 新进程的 initial 命令也会带上 `enabled: false`。新进程本来就没开 tuner，所以这条无害；之后由 ③ 分配预算。

### 5.4 gctuner 重置接口 `POST /gctuner/reset`

和现有的 `POST /reset` 在同一个只对本 pod 开放的端口 `127.0.0.1:7071` 上（[main.go:65](../autoscaler/controller/main.go#L65)）。

1. 正在做 reset、增减 instance 或另一次 gctuner 重置时，直接拒绝，回复"稍后再试"（和 `beginReset` 一样）。
2. 进入"重置中"状态：和 reset 一样，这期间不做任何决定，也不分配。
3. 后台给**所有**支持 gctuner 的 instance 并行发 `{gctuner: {enabled: false}, force_gc: true}`，`blocked` 的也发：关闭对它是空操作，GC 照样做。这条命令单独用 30 s 超时，现有命令是 1 s；原因是 AMF 存活堆约 1 GB，一次完整 GC 加清扫可能超过 1 s。
4. 收齐回复后核对每个 instance：`gctuner.enabled == false`、`gogc == start_gogc`、`gc_ms` 有值。
5. 下一轮开头清空 gctuner 状态（同 `endReset`，另外把每个 instance 的读数也清掉），退出"重置中"，写一行 `gctuner_reset` 决定日志，并把报告回给脚本。
6. 同一轮里读完各 instance 后满足条件 ①：开关开着就像 controller 刚启动一样重新分配，用的是刚 GC 完的堆读数；开关关着就保持关。

### 5.5 日志

- `autoscaler_decisions.txt`：
  - 每次分配，每个 instance 一行 `type: gctuner`。`from`/`to` 是预算，单位 MB；`reason` 写明触发原因（start / interval / instances）、`heap_max`、占比、`total`、按公式估的 `expect_gogc`。
  - 开关关着时发出的关闭命令：`type: gctuner_off`。
  - 重置：一行 `type: gctuner_reset`，NF 为 ALL，结果是 ok 或错误原因。
  - 有 instance 不能跑 tuner（旧镜像、`blocked`、读不到节点内存）时：所有 instance 都不跑，原因变化时写一行 `alert`（`gctuner not used: ...`，列出是哪几个 pod）；开着的 tuner 各收到一条 `gctuner_off`。
- `autoscaler_samples.txt` 的 instance 行加 `gogc`、`heap_live_mb`、`gc_budget_mb`。实际 GOGC 以这里为准。

---

## 6. 重置脚本 `force_gctuner_gc_1218.sh`

**用途**：两次实验之间（没有负载时），把 gctuner 重置到从没运行过 autoscaler 的状态：
- 所有 NF instance 的 tuner 关掉，GOGC 回到进程启动时的值（默认 100）；
- 每个 instance 做一次完整 GC，清掉上一组实验在 GOGC=500 下攒下的垃圾。以 AMF 为例，堆最多可能涨到存活堆的 6 倍，约 6 GB；
- controller 里 gctuner 的状态全部清空。

脚本结束时的状态，等于 controller 刚启动、还没跑第一轮的状态。所以 controller 下一轮（约 100 ms 后）会像刚启动一样重新做第一次分配；开关关着就一直保持关。

**位置**：`autoscaler/deploy/force_gctuner_gc_1218.sh`，和 `reset_autoscaler.sh` 放在一起，用同样的方式分发到节点 `~`（第 11 节）。

**内容**（按"小工具脚本保持最小"：只做这件事，再加失败判断）：结构和 `reset_autoscaler.sh` 一样。
1. autoscaler 没部署就报错；`replicas` 是 0（`mode: off`）就直接退出，因为 off 时 tuner 已经全部关了。
2. `kubectl exec deploy/autoscaler -- wget ... POST http://127.0.0.1:7071/gctuner/reset`，等最多 120 s。
3. 用 python3 把回复打印成表：pod、NF、GOGC、start、tuner、GC ms；有问题的行标 `<- WRONG`。全部正常时最后打印 `gctuner reset done.`，否则以 1 退出。

**和 `reset_autoscaler.sh` 的关系**：`reset_autoscaler.sh` 把所有旋钮都恢复成 initial，其中也包括关掉 gctuner（5.3），但不做 GC。`force_gctuner_gc_1218.sh` 只管 gctuner，外加一次完整 GC。两个都要跑时，先跑 `reset_autoscaler.sh`。

---

## 7. 配置文件（加在 `autoscaler/config/autoscaler.yaml`）

```yaml
# [GCT 1218] plan modify_plan/AS_gctuner_plan_1218.md. Leaving the whole section out = enabled: false.
gctuner:
  enabled: true                # THE SWITCH of gctuner, on its own, for the controller and every NF instance.
                               # false = no instance runs a tuner (one that runs is switched off and its GOGC goes
                               # back to what the process started with); the other three knobs are not affected.
                               # All instances GC the same way: if one cannot run a tuner (GOGC=off or GOMEMLIMIT
                               # in its environment, or an older NF image), none runs one, and an alert says why.
  allocate_interval_s: 60      # allocate the budgets again this often; also on the first round after a start, a reset
                               # or a gctuner reset (~/force_gctuner_gc_1218.sh), and when the set of instances changes
  mem_ratio: 0.7               # share of the node's memory that may be planned at all
  reserve_ratio: 0.5           # share of the node's memory kept for MongoDB, PacketRusher and the system
                               # all NF budgets together = node memory x (mem_ratio - reserve_ratio); each instance gets
                               # a share in proportion to its live heap (largest at the end of a GC since the last allocation)
  max_gogc: 500                # upper limit of the GOGC a tuner may set
  min_gogc: 50                 # lower limit, used when the heap is above its budget
```

**校验规则**：只有 `enabled: true` 时才校验，不合法就报错退出，和现有各项一样。规则是 `0 ≤ reserve_ratio < mem_ratio ≤ 1`、`1 ≤ min_gogc ≤ max_gogc`、`allocate_interval_s ≥ 1`。

改 yaml 后照常执行 `~/autoscaler/apply_config.sh`。它只重启 controller；重启后的第一轮满足条件 ①，用新参数重新分配。

---

## 8. 预期结果（R6525）

- MemTotal ≈ 251.8 GiB（1218 Cpu_Mem：9281 MiB = 3.6%）。NF 总预算 = 251.8 × (0.7 − 0.5) ≈ **50.4 GiB**。
- 9 个 NF 的 RSS 峰值合计 2.79 GB（R6525_1wUE_1218 RQ2400），存活堆比这更小（例如 AMF 约 1 GB，RSS 1.8 GB）。所以总预算 ÷ 堆用量之和 ≥ 18，公式算出的 GOGC 远超 500，**所有 instance 都应该是 GOGC = 500**。
- 集群验证就对照这一点（第 13 节）。

---

## 9. 已知行为（写代码和看数据时要知道）

1. 某个 instance 的堆超过预算时，它的 GOGC 取 50：每轮只允许堆再长 50%，GC 比默认的 100 更频繁。
2. 两次分配之间（最长 `allocate_interval_s`），堆的增长不会被跟上。一次 run 只有 5–7 s，如果中间 instance 没有增减，整个 run 用的都是第一轮按空闲状态算的预算。在 R6525 上没有影响，因为所有 instance 都卡在 500。
3. 新加的 instance 刚启动时堆很小，按比例分到的预算也小。之后它接到流量、堆变大，在下一次分配之前，它的 GOGC 会往下掉，最低到 50。
4. 分配用的是存活堆，tuner 用的是 HeapInuse（库原来的口径，还包括没清扫的垃圾和碎片）。所以各 instance 的 GOGC 大致相同，但不会完全一样。
5. 后续（不在本计划内）：GOMAXPROCS 表、baseline、sched_wait 阈值都应该在 gctuner 开着的情况下重测。现在的表是 1020 noGC 测的。

---

## 10. 部署与兼容

- **NF 镜像、controller 镜像、节点上的 yaml 要一起换。** 用 `Build/build_5gc_autoscaler.sh` 重编两个镜像，再把新的 `autoscaler.yaml` scp 到节点的 `~/autoscaler/`。
- 混用时的表现：

| 组合 | 结果 |
|---|---|
| 新 controller + 旧 NF 镜像 | 旧 agent 的 metrics 里没有 `gctuner` 字段 → 按全有或全无，所有 instance 都不跑 tuner，写一行 alert；也不给旧 agent 发任何 gctuner 字段。其他三个旋钮照常。（如果真发了，旧 agent 的 `DisallowUnknownFields`（[agent.go:234](../autoscaler/agent/agent.go#L234)）会回 400） |
| 新 controller + 旧 yaml（没有 `gctuner:` 段） | 等于 `enabled: false`，正常运行 |
| 旧 controller + 新 yaml | yaml 用严格模式解析（[config.go:52](../autoscaler/controller/config.go#L52) `KnownFields(true)`），不认识 `gctuner:` → controller 报错退出。所以 yaml 不能比 controller 新 |
| 旧 controller + 新 NF 镜像 | 能正常运行：新 agent 只是多报几个字段，controller 解析 metrics 用的是普通的 `json.Unmarshal`，多出的字段会被忽略。tuner 不会开 |

- **noGC 实验照常能做**：values 里设了 `GOGC=off` 的 instance 会被标成 `blocked`，于是所有 instance 都不跑 tuner（全有或全无），alert 里写明原因；重置脚本对它只做 GC。
- **新脚本的分发**：和 `reset_autoscaler.sh` 走同样的路径：
  - 加进两份 `Free5gc_K8s_Setup.sh` 的 `HOME_FILES`（[Deploy_Update_Free5gc/Free5gc_K8s_Setup.sh:98](../../cloudlab/K8s/Deploy_Update_Free5gc/Free5gc_K8s_Setup.sh#L98)）；
  - `Build/Dockerfile.custom` 把它复制进镜像的 `/free5gc/tools/`（[Dockerfile.custom:232](../Build/Dockerfile.custom#L232)）；
  - `deploy_newtar.sh` 和 3 个 `Update_opengctrace_*.sh` 里从 nrf pod 取出 `reset_autoscaler.sh` 的那一段，同样取出这个脚本。

---

## 11. 改动清单（12-18 已全部改完，未提交）

| 文件 | 改什么 |
|---|---|
| `autoscaler/agent/gctuner/tuner.go`、`finalizer.go`、`mem.go`（新） | 从 bytedance/gopkg v0.1.4 复制，按第 3 节改两处（finalizer.go 原样） |
| `autoscaler/agent/gctuner/gctuner_test.go`（新） | mem.go 读数等于 HeapInuse；库公式；`Tuning(0)` 之后不再改 GOGC |
| `autoscaler/agent/gctuner.go`（新） | 包装层（4.1）；包初始化时记 `start_gogc` 和 `blocked` |
| `autoscaler/agent/agent.go` | 命令、回复、metrics 字段，`force_gc`（4.2）；`handleConfig` 拆出 `configure()`，强制 GC 在锁外做 |
| `autoscaler/agent/runtime.go` | 加两个 `runtime/metrics` 样本，`readRuntime` 改为返回结构体 |
| `autoscaler/agent/agent_test.go` | 见第 13 节 |
| `autoscaler/policy/gctuner.go`（新）、`policy_test.go`、`config.go` | 配置类型 `GCTunerConfig`、`Total`、按堆比例分配 `GCBudgets`、日志用的 `ExpectGOGC`（纯计算，和其他规则一样放在 policy 包） |
| `autoscaler/controller/gctuner.go`（新） | 读 MemTotal，开关，全有或全无，分配，本轮末尾下发，`POST /gctuner/reset`（5.1、5.2、5.4） |
| `autoscaler/controller/controller.go` | `onMetrics` 记读数；`round()` 末尾调用分配（reset 和 gctuner 重置期间不做）；`send()` 记最后发命令的轮次；`initialCommand` 加 `enabled: false`；`run()` 接重置请求 |
| `autoscaler/controller/main.go` | 读 `/proc/meminfo`（gctuner 开着却读不到就退出）；注册 `POST /gctuner/reset`；启动日志写节点内存和 NF 总预算 |
| `autoscaler/controller/logfile.go` | 决定类型注释加 gctuner / gctuner_off / gctuner_reset |
| `autoscaler/controller/agentapi.go` | `agentCommand`、`agentMetrics`、`agentReply` 加字段；重置命令单独用 30 s 超时 |
| `autoscaler/controller/config.go` | 读取 `gctuner:` 段，没有这一段时等于关闭，只在开着时校验 |
| `autoscaler/controller/reset.go` | 回读核对加 GOGC 和 tuner 状态；`endReset` 清 gctuner 状态 |
| `autoscaler/controller/instances.go` | samples 的 instance 行加 `gogc`、`heap_live_mb`、`gc_budget_mb` |
| `autoscaler/controller/controller_test.go` | 见第 13 节 |
| `autoscaler/config/autoscaler.yaml` | 加 `gctuner:` 段（第 7 节） |
| `autoscaler/deploy/force_gctuner_gc_1218.sh`（新） | 第 6 节 |
| `Build/Dockerfile.custom`、两份 `Free5gc_K8s_Setup.sh`、`deploy_newtar.sh`、3 个 `Update_opengctrace_*.sh` | 分发新脚本（第 10 节） |
| `THIRD-PARTY-NOTICES.txt` | 加 bytedance/gopkg 的 Apache-2.0 声明 |
| `modify_plan/Autoscaler_3cfg_1216.md` | 决定 #6、2.2 节"不做 GOGC"改为指向本文 |
| `cloudlab/K8s/Deploy_Update_Free5gc/readme_activate_autoscaler.md` | 加三条：怎么开关 gctuner；两次实验之间跑 `~/force_gctuner_gc_1218.sh`；部署时 yaml 必须一起传 |

NF 自己的代码不用改。

---

## 12. 已按默认做法实现的决定

| # | 问题 | 实现的做法 |
|---|---|---|
| D1 | 库是复制过来改两处（第 3 节），还是直接 import 官方 v0.1.4 一行不改 | **已按默认做法实现**：复制并改两处，读的量和公式都和原版一样。直接 import 的代价：每轮 GC 多一次 STW；关 tuner 时有可能被回调改回去；agent 多一个外部依赖（NF 的 go.sum 会在 Dockerfile 的 `go mod tidy` 里自动补上，x/sys v0.30 比 NF 现在的 v0.38 低，不会拉高版本），`agent.go:44` 和 NF go.mod 里"只依赖标准库"的说明要改 |

---

## 13. 测试

**单元测试（Windows go test + WSL `-race`，和 1216 一样）。** 改 GOGC、调 `runtime.GC()` 的测试会改动整个测试进程的状态，所以不能并行跑，跑完要恢复原值。

**12-18 结果**：agent、agent/gctuner、policy、controller 四个包在 Windows go1.26.0 和 WSL go1.25.5 `-race` 下都通过（原有测试 + 下面新加的）；gctuner 相关测试连跑 3 次稳定；交叉编译 UDM（linux/amd64）通过，二进制里有 gctuner 包。原有的 controller 测试都在 `gctuner.enabled: false` 下跑（`newWorld` 里关掉），所以它们数的命令和日志行数不变；gctuner 的测试用 `gcWorld` 打开。

**和计划不同的一处**：agent 的强制 GC 用时，在 Windows 上一次很小的 GC 可能量成 0 ms，所以判断"GC 跑了没有"改成看 `gc_ms` 字段在不在，而不是看它是否大于 0。

- agent
  - 环境变量 `GOGC=off` 或设了 `GOMEMLIMIT` 时，开 tuner 的命令被拒绝，GOGC 不变；关闭命令和 `force_gc` 照常执行。
  - 开 tuner 后调用 `runtime.GC()`，GOGC 等于库公式算出的值，并且被截在 [min, max] 内。
  - 关 tuner 后 GOGC 回到 `start_gogc`；之后再 GC，不会被回调改回去。
  - `force_gc` 在锁外执行：GC 期间 metrics 请求能正常返回；回复里有 `gc_ms`。
  - 命令里有任何一项不合法（预算为 0、min > max），整条命令拒绝，什么都不改。
  - 改过的 `mem.go` 读出的值和 `ReadMemStats().HeapInuse` 一致（先 `runtime.GC()` 再连续读两次，允许极小误差）。
- controller
  - 分配比例：budget 之和等于 total，4 MiB 下限生效；没回答的 instance 用最近一次读数。
  - 触发条件：第一轮、到了 `allocate_interval_s`、加/删/重启 instance 各触发一次；没满足条件时不分配；reset 和 gctuner 重置期间不分配。
  - 有 instance 的 initial 没执行完时整轮等待，下一轮一起分；有一个 `blocked` 或旧镜像（没有 `gctuner` 字段）时所有 instance 都不跑 tuner，开着的被关掉，只写一行 alert；旧镜像收到的命令里没有 gctuner 字段。
  - 同一轮已经发过命令的 instance 推到下一轮；controller 启动后的第 1 轮就发出预算。
  - 开关：`enabled: false` 时不分配，并给开着的 tuner 发关闭命令；observe 模式只写日志；yaml 没有 `gctuner:` 段时等于关闭，开着时才校验。
  - `POST /gctuner/reset`：并行发出关闭 + `force_gc`；核对失败的 instance 标 WRONG；重置后下一轮重新分配；正在 reset 时拒绝。
  - reset 发出 `enabled: false`，回读核对检查 `gogc == start_gogc`。

**集群上只核对正确性（不做开/关对比）：**

1. 默认 `enabled: true` 部署（yaml 和两个镜像一起换）：controller 启动后约 100 ms 内，每个 instance 都有一行 `"type":"gctuner"`，`result` 是 ok；之后 samples 里 `gogc` 都是 500（第 8 节），各 instance 的 `gc_budget_mb` 之和等于日志里的 total。没有 `gctuner not used` 的 alert。
2. 改成 `enabled: false` 并执行 `apply_config.sh`：每个 instance 出现一行 `gctuner_off`，`gogc` 回到 100，其他旋钮照常；再改回 `true`，下一轮重新分配。
3. 之后每 `allocate_interval_s` 出现一组新的 gctuner 行。手动加一个 instance，下一轮就出现一组新的。加之前先确认 chart 自带的 HPA（min=max=1）已经删掉，否则新 pod 会被 HPA 删掉（[HPA 1218]，脚本里已经加了 `kubectl delete hpa --all`）。
4. 跑 `~/force_gctuner_gc_1218.sh`：表里每个 instance 的 GOGC 都等于 start（100），tuner 是 off，最后打印 `gctuner reset done.`；decisions 里有一行 `gctuner_reset`，紧接着一组 `start:` 开头的 gctuner 行，samples 里 `gogc` 回到 500。
5. 用 noGC 的 values（`GOGC=off`）部署：只有一行 `gctuner not used: the environment sets the GC of ...` 的 alert，所有 instance 都没有 gctuner 行，`gogc` 一直是 −1；重置脚本对它们只做 GC。
