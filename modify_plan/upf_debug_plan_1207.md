# UPF main G 下发规则打点：拆分一个 PFCP 请求的处理时间 —— 代码修改计划（1207）

> **状态：已实施（2026-12-07），未提交，镜像未出。** 基于 HEAD `1c6592f`。从 1124 镜像 `c717d59` 到 HEAD，`NFs/upf` 没有改动。
> - **改动**：
>   - 新增 `NFs/upf/internal/pfcplog/nl.go`、`NFs/upf/internal/forwarder/nllog_conn.go`；
>   - 修改 `pfcplog/pfcplog.go`、`forwarder/gtp5g.go`（21 处 `NlAckGot` + 安装包装 + import）、`pfcp/node.go`（16 处 `NlRule` + import）、`pfcp/pfcp.go`、`pfcp/pfcplog_hooks.go`；
>   - go.mod、go.sum 没动。
> - **和第 5 节片段的差别**（以实际代码为准）：
>   - 改写 `return gtp5gnl.X(...)` 时变量名用 `nlErr`，避免和函数里已有的 `err` 冲突；
>   - `NlBegin` 同时清 `seq`。
> - **本机验证**（go1.26.0，目标 linux/amd64、`CGO_ENABLED=0`）：
>   - `NFs/upf/cmd` 编译通过；改动的 3 个包 `go vet` 通过、`gofmt` 无差异；
>   - 临时单测覆盖了 Est 6 次、Mod 的 GetFAR+UpdateFAR 共用 `rule_idx`、请求外不记录、漏打 `ack_got`、超过 32 次，输出的行都能被 JSON 解析。测试已删除，不留在仓库；
>   - `internal/pfcp` 原有测试在 WSL 里通过。
> - **未验证**：在真实 gtp5g 上的运行（本机没有 gtp5g），以及用 go1.21.8 编译（新代码只用到 1.21 就有的语法和标准库）。第一次跑完按第 10 节检查。
> 对照数据：`cloudlab/Ty_log/Free5gc/PDUSessionEst/R6525_NF1HTTP_alllogson_SMFUPFcache_CHFcache_1124`。
> 只改 UPF 的 Go 代码。go-nl、go-gtp5gnl、gtp5g 内核模块、go.mod、Dockerfile、采集脚本都不动。

---

## 0. TL;DR

| # | 项 | 内容 |
|---|---|---|
| 1 | 目的 | 把 UPF main G 处理一个 PFCP 请求的时间（req_deq → rsp_written）拆成三类：**main G 处理**、**内核段（含 gtp5g）**、**收 ACK 的交接** |
| 2 | 新增 | 每次 netlink 调用记 4 个时间：`rule_setup`、`send_start`、`send_end`、`ack_got`（定义见第 2 节） |
| 3 | 已有，已核对 | main G 从 rcvCh 取出请求的时间 `req_deq`，发出 PFCP 响应的时间 `rsp_written`（另有 `req_recv`、`rsp_start`）。代码和 1124 数据都核对过（第 3 节） |
| 4 | 输出 | **不新增文件。** 写进现有 PFCP_log 里 UPF 的 `rx` 行，新增字段 `nl_n`、`nl`（数组，每次 netlink 一项）。采集脚本不用改 |
| 5 | 改动 | UPF 的 `internal/pfcplog`（新增 `nl.go`，`pfcplog.go` 小改），新增 `internal/forwarder/nllog_conn.go`，改 `forwarder/gtp5g.go`、`pfcp/node.go`、`pfcp/pfcp.go`、`pfcp/pfcplog_hooks.go` |
| 6 | 开关 | 常量 `pfcplog.NlEnabled`，改成 false 就不记、不输出这些字段。代码统一标 `[NLlog 1207]`，改写的原行以注释保留 |
| 7 | 开销 | main G 每次 netlink 多取 3 次时间，每条规则多取 1 次，每个请求多一次约 0.3 KB 的分配（第 9 节） |
| 8 | 不做 | gtp5g 内部的拆分。Go 代码看不到内核里面，要靠 eBPF 或 ftrace（第 8 节） |

---

## 1. 背景：main G 处理一个请求的步骤

UPF 只有一个 PFCP 主循环 goroutine（下称 main G），所有请求在 rcvCh 里排队，按 FIFO 一个一个处理。以 Session Establishment 为例：

1. 从 rcvCh 取出请求，记 `req_deq`（`pfcp/pfcp.go:129-133`）。
2. `message.Parse` 解码（`pfcp.go:139`），查或建 rx 事务，`reqDispacher` 进入 handler（`pfcp.go:146-166`）。
3. 找对端节点，`NewSess` 分配 SEID、建会话表（`pfcp/session.go:31-49`）。
4. **逐条下发规则**，顺序是 FAR×2 → QER×2 → PDR×2（`session.go:52-85`）。每条规则：
   - `Sess.CreateXxx` 从 IE 取规则 ID、记会话表（`pfcp/node.go`）；
   - `Gtp5g.CreateXxx` 把这条规则的子 IE 解析成 netlink 属性（`forwarder/gtp5g.go`）；
   - `gtp5gnl.CreateXxxOID` 组成 netlink 消息（带 `NLM_F_ACK`）；
   - go-nl `Client.Do`：sendmsg 下发，然后**等这条规则的 ACK 回来，才处理下一条**。
5. 组响应：从 dnscache 取 UPF IP，构造 Cause、F-SEID、Created PDR（`session.go:94-110`）。
6. `rx.send`：记 `rsp_start`，Marshal，sendto 发给 SMF，记 `rsp_written`（`pfcp/transaction.go:169-190`）。

Session Modification 的不同之处：
- 第 3 步改为按 SEID 查已有会话；
- 第 4 步是 UpdateFAR、UpdatePDR 两条规则，但有 **3 次 netlink**。UpdateFAR 构建到 Apply Action 时，会先插一次 `GetFAROID` 把 FAR 从内核读回来（`gtp5g.go:719` → `:1590`），然后继续构建，再下发 UpdateFAR。

**一次 netlink 调用内部**（go-nl v1.0.5 `client.go:19-47`、`mux.go`）：

```
main G: ─ sendmsg 系统调用 ─────────────────────────────────┐
          内核里同步执行：消息进入内核 → genl 分发 → gtp5g 处理（含 rtnl_lock）
          → 内核 netlink 核心生成 ACK，放进 UPF 这个 netlink socket 的接收队列
        ─ sendmsg 返回 ◄──────────────────────────────────────┘
        ─ PushHandler：新建 64 KiB 缓冲，epoll ADD 注册这个 fd
        ─ 阻塞在 channel 上
Serve G:  被 epoll 唤醒 → recvfrom 读出 ACK → 解码 → 按 seq 匹配 → 通过 channel 交给 main G
main G: ─ 被唤醒后等 P ─ PopHandler：epoll DEL ─ Do 返回
```

"sendmsg 返回时 ACK 已经在 socket 接收队列里"是读内核代码得出的推断：genl 的处理函数在 sendmsg 里同步执行。没有实测过。

---

## 2. 新增的 4 个时间点（每次 netlink 调用一组）

| 字段 | 准确定义 | 打在哪里 | 执行的 G |
|---|---|---|---|
| `rule_setup` | main G **开始构建这条规则**的时刻：还没从 IE 取规则 ID，也还没解析子 IE。同一条规则的多次 netlink（UpdateFAR 的 GetFAR + UpdateFAR）共用同一个值 | `pfcp/node.go` 里每个 `Sess` 规则方法的第一行（第 5.4 节） | main |
| `send_start` | main G **即将进入 sendmsg** 的时刻。规则已经组成 netlink 消息 | 包装 `nl.Conn` 的 `Writev`，在调原 `Writev` 之前（第 5.2 节） | main |
| `send_end` | **sendmsg 返回** 的时刻。内核已经处理完：gtp5g 建好规则，ACK 已生成并放进 socket 接收队列（推断，见第 1 节）。**main G 这时还没读到 ACK** | 同上，原 `Writev` 返回之后 | main |
| `ack_got` | **main G 拿到 ACK、从 gtp5gnl 函数返回**、继续往下走的时刻。包括 Serve G 读 ACK、交给 main G、main G 等 P、epoll DEL 都完成之后 | `forwarder/gtp5g.go` 里每处 `gtp5gnl.XxxOID(g.client, …)` 返回之后（第 5.3 节） | main |

每项还带这些字段：
- `rule`：哪种规则，例如 CreateFAR；
- `rule_idx`：这条规则是请求里的第几条，从 0 开始；
- `op`：这次 netlink 调的是哪个 gtp5gnl 函数，例如 GetFAR、UpdateFAR；
- `nl_seq`：netlink 序号，以后用 eBPF 拆 gtp5g 内部时和内核侧逐次对上；
- `err`：gtp5gnl 函数是否返回错误。

**命名提醒：** `send_end` 不是"main G 收到 ACK"，`ack_got` 才是。两者之间就是 go-nl 收 ACK 的交接开销。按 1124 的 trace，这段每次约 77–80 µs，而 `send_start → send_end` 每次约 21–25 µs。

---

## 3. 已有的时间点（不用加，已核对）

UPF 的 PFCP_log `rx` 行（`pfcplog.Enabled = true`，`internal/pfcplog/pfcplog.go:74`；由 `pfcp/pfcplog_hooks.go:17-39` 的 `logRx` 写出）：

| 字段 | 准确定义 | 打点位置 |
|---|---|---|
| `req_recv` | receiver G 的 `ReadFrom` 返回，请求还没放进 rcvCh | `pfcp.go` 的 `receiver` |
| **`req_deq`** | **main G 从 rcvCh 取出这个请求**，开始处理 | `pfcp.go:129-133` |
| `rsp_start` | main G 已组好响应，进入 `rx.send`，还没 Marshal | `transaction.go:170-173` |
| **`rsp_written`** | **响应的 `WriteTo`（sendto）返回**，已交给内核发往 SMF | `transaction.go:187-189` |
| `done` | handler 返回到主循环 | `pfcplog_hooks.go:30` |

**数据核对：** 1124 的 9 个 run（RQ200–1800）里，UPF `rx` 行都是 1000 Est + 1000 Mod，全部 2000 行的 `req_deq` 和 `rsp_written` 都非空。

**采集核对：** `cloudlab/K8s/collect_HTTPDBAMFPFCPlog_Free5gc_1122.sh` 已经拉取 smf 和 upf 的 PFCP_log.txt。新字段在同一行里，采集脚本不用改。

---

## 4. 输出格式

UPF `rx` 行在 `done` 之后、`rsp_msg_type` 之前，插入：

```json
"nl_n":6,
"nl":[
  {"rule":"CreateFAR","rule_idx":0,"op":"CreateFAR","nl_seq":1201,
   "rule_setup":"2026-…Z","send_start":"…","send_end":"…","ack_got":"…","err":false},
  {"rule":"CreateFAR","rule_idx":1,"op":"CreateFAR","nl_seq":1202, …},
  …
]
```

Mod 的例子：
- UpdateFAR 那条规则：`rule_idx` 0、`op` GetFAR；再一项 `rule_idx` 0、`op` UpdateFAR，`rule_setup` 相同；
- UpdatePDR：`rule_idx` 1、`op` UpdatePDR。

时间格式与其它字段一样：RFC3339Nano、UTC；值为 0 的写成 `""`。

两个特殊字段：
- `nl_over`：只在超过 32 次时出现，表示没记下的次数；
- Deletion 走 `Sess.Close`，直接调 driver，不经过 `Sess` 的规则方法，所以它的 netlink 项 `rule` 为 `""`、`rule_idx` 为 -1。本实验没有 Deletion。

SMF 的行和 UPF 的其它 role 不变。现有分析脚本用 `json.loads` 读，多出的键会被忽略。

---

## 5. 代码改动

### 5.1 `NFs/upf/internal/pfcplog/nl.go`（新文件，只在 UPF 那份 pfcplog 里）

```go
package pfcplog

// [NLlog 1207] Per-netlink-call stamps of one PFCP request. Every function here
// runs on the UPF's PFCP main goroutine (see 6), so the state below has no lock.

// NlEnabled switches the netlink fields; they ride on the rx line, so they need Enabled.
const NlEnabled = Enabled && true // [NLlog 1207] change true to false to turn them off

type RuleKind uint8 // the Sess method (one PFCP rule IE) that issued the call

const (
	RuleNone RuleKind = iota
	RuleCreatePDR
	RuleUpdatePDR
	RuleRemovePDR
	RuleCreateFAR
	RuleUpdateFAR
	RuleRemoveFAR
	RuleCreateQER
	RuleUpdateQER
	RuleRemoveQER
	RuleCreateURR
	RuleUpdateURR
	RuleRemoveURR
	RuleQueryURR
	RuleCreateBAR
	RuleUpdateBAR
	RuleRemoveBAR
)

type NlOp uint8 // the gtp5gnl function: the RuleKind ones plus GetFAR/GetPDR/GetQER/GetReport/GetMultiReports

type NlCall struct {
	Rule    RuleKind
	Op      NlOp
	Err     bool
	RuleIdx int8 // -1: no Sess rule method before this call (e.g. Sess.Close)
	NlSeq   uint32
	RuleSetup, SendStart, SendEnd, AckGot int64 // UnixNano, 0 = not reached
}

const nlMax = 32

var cur struct {
	active  bool // between NlBegin and NlTake (one request's handler)
	open    bool // a call is past send_start and has no ack_got yet
	n, over int
	rule    RuleKind
	ruleIdx int
	ruleAt  int64
	seq     uint32
	calls   [nlMax]NlCall
}

// NlBegin: right before reqDispacher.
func NlBegin() {
	cur.active, cur.open, cur.n, cur.over = true, false, 0, 0
	cur.rule, cur.ruleIdx, cur.ruleAt = RuleNone, -1, 0
}

// NlRule: first line of a Sess rule method.
func NlRule(k RuleKind) {
	if !cur.active {
		return
	}
	cur.rule, cur.ruleIdx, cur.ruleAt = k, cur.ruleIdx+1, Now()
}

// NlSeq: go-nl Client.Do took this sequence number (called just before Writev).
func NlSeq(seq int) {
	if cur.active {
		cur.seq = uint32(seq)
	}
}

// NlSendStart / NlSendEnd: around the sendmsg in Writev.
func NlSendStart() {
	if !cur.active {
		return
	}
	if cur.open { // previous call had no ack_got (an uninstrumented call site): keep it, ack_got ""
		cur.n++
	}
	if cur.n >= nlMax {
		cur.over++
		cur.open = false
		return
	}
	c := &cur.calls[cur.n]
	*c = NlCall{Rule: cur.rule, RuleIdx: int8(cur.ruleIdx), NlSeq: cur.seq, RuleSetup: cur.ruleAt}
	cur.open = true
	c.SendStart = Now() // last, closest to sendmsg
}

func NlSendEnd() {
	t := Now()
	if cur.active && cur.open {
		cur.calls[cur.n].SendEnd = t
	}
}

// NlAckGot: right after a gtp5gnl function on g.client returned.
func NlAckGot(op NlOp, err error) {
	t := Now()
	if !cur.active || !cur.open {
		return
	}
	c := &cur.calls[cur.n]
	c.AckGot, c.Op, c.Err = t, op, err != nil
	cur.n++
	cur.open = false
}

// NlTake: in logRx. Copies the calls out (one small allocation) and ends the request.
func NlTake() ([]NlCall, int) {
	if !cur.active {
		return nil, 0
	}
	cur.active = false
	if cur.open { // ended without ack_got
		cur.n++
	}
	var calls []NlCall
	if cur.n > 0 {
		calls = make([]NlCall, cur.n)
		copy(calls, cur.calls[:cur.n])
	}
	return calls, cur.over
}
```

这个文件里还要放 `ruleName(RuleKind)`、`opName(NlOp)` 两张名字表，写法同现有的 `msgName`。

`pfcplog.go` 的改动：
- `Record` 加 `Nl []NlCall` 和 `NlOver int`。Record 每条只多一个切片头和一个 int；队列 8192 条预分配，共多约 260 KB。
- `appendRecord` 的 `RoleRx` 分支在 `done` 之后加 `if NlEnabled { b = appendNl(b, r) }`，按第 4 节的格式输出，时间沿用 `appendTime`。
- 包注释补一句：UPF 这份 pfcplog 多了 `[NLlog 1207]` 字段，SMF 那份不变，两份不再完全相同。

### 5.2 `NFs/upf/internal/forwarder/nllog_conn.go`（新文件）

```go
package forwarder

// [NLlog 1207] nlLogConn wraps the main goroutine's gtp5g netlink socket (g.conn).
// go-nl's Client.Do calls TakeSeq, then Writev (= the one sendmsg that carries a rule
// into the kernel) on it; the Mux reads the ACK through the same value, and Read,
// Fd, Close, Write are inherited unchanged. go-nl and go-gtp5gnl are not modified:
// nl.NewClient takes the nl.Conner interface.

import (
	"syscall"

	"github.com/khirono/go-nl"

	"github.com/free5gc/go-upf/internal/pfcplog"
)

type nlLogConn struct{ *nl.Conn }

func (c *nlLogConn) TakeSeq() int {
	seq := c.Conn.TakeSeq()
	pfcplog.NlSeq(seq)
	return seq
}

func (c *nlLogConn) Writev(iovs []syscall.Iovec) (int, error) {
	pfcplog.NlSendStart()
	n, err := c.Conn.Writev(iovs)
	pfcplog.NlSendEnd()
	return n, err
}
```

### 5.3 `NFs/upf/internal/forwarder/gtp5g.go`

**(a) 换上包装：** 在 `OpenGtp5g` 的 `g.bsnl = bsnl`（`:109`）之后加：

```go
	// [NLlog 1207] calls on g.client go through nlLogConn from here on. checkVersion
	// already ran; bsnl keeps the plain *nl.Client it was given at :104.
	if pfcplog.NlEnabled {
		c.Client = nl.NewClient(&nlLogConn{Conn: conn}, mux)
	}
```

**(b) `ack_got`：** 每处 `gtp5gnl.XxxOID(g.client, …)` 的返回点。把原来的 `return gtp5gnl.X(...)` 保留为注释，改成：

```go
	// return gtp5gnl.CreateFAROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	err := gtp5gnl.CreateFAROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpCreateFAR, err)
	}
	return err
```

| 行 | 调用 | 本实验会走到 |
|---|---|---|
| 468 / 549 / 558 | CreatePDROID / UpdatePDROID / RemovePDROID | Create、Update |
| 686 / 748 / 757 | CreateFAROID / UpdateFAROID / RemoveFAROID | Create、Update |
| 893 / 1029 / 1038 | CreateQEROID / UpdateQEROID / RemoveQEROID | Create |
| 1201 / 1287 / 1331 | CreateURROID / UpdateURROID / RemoveURROID | — |
| 1403 / 1445 / 1454 | CreateBAROID / UpdateBAROID / RemoveBAROID | — |
| 1590 / 1613 / 1621 | applyAction 的 GetFAROID / GetPDROID / GetQEROID | GetFAR |
| 1473 / 1531、1545 | queryURR 的 GetReportOID / queryMultiURR 的 GetMultiReportsOID | — |

**queryURR、queryMultiURR 只在 `ps == false` 时调 `NlAckGot`。** `ps == true` 时用的是 `g.psClient`，跑在 perio goroutine 上，不能碰 `cur`（第 6 节）。

`checkVersion` 里的 `GetVersion`（`:145`）不用加：它在换包装之前、主循环开始之前执行。

### 5.4 `NFs/upf/internal/pfcp/node.go`

16 个规则方法的第一行加 `if pfcplog.NlEnabled { pfcplog.NlRule(pfcplog.RuleXxx) } // [NLlog 1207]`，并补 `pfcplog` 的 import：

`CreatePDR :97`、`UpdatePDR :163`、`RemovePDR :213`、`CreateFAR :240`、`UpdateFAR :254`、`RemoveFAR :267`、`CreateQER :287`、`UpdateQER :301`、`RemoveQER :314`、`CreateURR :334`、`UpdateURR :369`、`RemoveURR :401`、`QueryURR :425`、`CreateBAR :448`、`UpdateBAR :462`、`RemoveBAR :475`。

打在第一行，所以 `rule_setup → send_start` 包括：从 IE 取规则 ID、记会话表、在 `Gtp5g.CreateXxx` / `UpdateXxx` 里解析子 IE 成 netlink 属性、在 gtp5gnl 里组消息。

### 5.5 `NFs/upf/internal/pfcp/pfcp.go`

在 `err = s.reqDispacher(msg, rcvPkt.RemoteAddr)`（`:166`）之前加：

```go
				if pfcplog.NlEnabled { // [NLlog 1207] collect this request's netlink calls
					pfcplog.NlBegin()
				}
```

netlink 调用只发生在 handler 里，所以只在请求分发前开始收集。response 路径、`rx_dup`、srCh、trToCh 都不开启。

### 5.6 `NFs/upf/internal/pfcp/pfcplog_hooks.go`

`logRx` 里构造 `rec` 之后加：

```go
	if pfcplog.NlEnabled { // [NLlog 1207]
		rec.Nl, rec.NlOver = pfcplog.NlTake()
	}
```

`logRx` 只在 `reqDispacher` 返回后调用（`pfcp.go:167-169`），所以 `NlBegin` 和 `NlTake` 一一配对。

---

## 6. 为什么不用锁（单 goroutine 假设）

`cur` 只被 main G 读写：
- `NlBegin`、`NlTake` 在主循环里调用；
- `NlRule` 在 handler 调用的 `Sess` 方法里；
- `NlSeq`、`NlSendStart`、`NlSendEnd` 在 main G 执行的 `Client.Do` 里；
- `NlAckGot` 在 main G 调用的 forwarder 方法里。

这和 go-upf 本身的假设一样：`internal/pfcp` 里没有任何 mutex，靠"只有 main G 碰"保证安全。

以下几处会违反这个假设，所以都排除了：

| 位置 | 处理 |
|---|---|
| perio goroutine 用 `g.psClient`（另一个 `nl.Conn`） | 不包装；queryURR、queryMultiURR 在 `ps == true` 时不调 `NlAckGot` |
| buffnetlink 用自己的 conn，启动时拿到的是不带包装的 `c.Client` | 不经过包装 |
| Mux.Serve G 通过包装调 `Read` | 包装没有改写 `Read`，Serve G 不碰 `cur` |
| 启动时的 `checkVersion` | 在换包装之前执行，而且此时 `cur.active == false` |

以后如果有人从别的 goroutine 用 `g.client`，就会出现数据竞争。在 `nllog_conn.go` 的注释里写明这一点。

---

## 7. 拿到数据后怎么算

对一个请求，设它的 netlink 调用为 c[0..n-1]：

| 段 | 公式 | 类别 |
|---|---|---|
| 前置 | `req_deq → c[0].rule_setup` | main G：解码、事务、建会话或查会话 |
| 构建 | 规则的第一次调用：`rule_setup → send_start`；同一规则的后续调用：`上一次 ack_got → send_start` | main G：IE 转成 netlink 格式 |
| 内核段 | `send_start → send_end` | 内核：消息进入内核、gtp5g 处理、生成 ACK。是 gtp5g 时间的上限 |
| 交接 | `send_end → ack_got` | go-nl 收 ACK：64 KiB + epoll、Serve G 读 ACK、交给 main G、等 P、epoll DEL |
| 规则之间 | `上一条规则最后的 ack_got → 下一条的 rule_setup` | main G：返回、handler 循环 |
| 组响应 | `c[n-1].ack_got → rsp_start` | main G |
| 发送 | `rsp_start → rsp_written` | Marshal（main G）+ sendto（内核 UDP） |

这些段首尾相接，加起来正好等于 `rsp_written − req_deq`，不会有没归类的时间。

按 1124 trace 的估计（RQ1800，用来判断数据是否合理，不是对照实验）：
- 每次 netlink：内核段约 21–25 µs，交接约 77–80 µs；
- Est：6 次 netlink，`req_deq → rsp_written` 约 0.9 ms；
- Mod：3 次 netlink，约 0.58 ms。

---

## 8. 不覆盖的部分

1. **gtp5g 内部。** 内核段（`send_start → send_end`）里 gtp5g 处理和内核 netlink 通道各占多少，Go 代码看不到。要拆的话，在节点上用 bpftrace 或 ftrace 记录 gtp5g 处理函数（`gtp5g_genl_add_far/add_qer/add_pdr/get_far`）的入口和返回、`netlink_ack` 的返回，用 `nl_seq` 和本 log 逐次对上。不改 gtp5g 模块。
   - 函数名取自本地 gtp5g v0.10.2，节点上是 v0.8.10，要先 `grep gtp5g_genl /proc/kallsyms` 核对；
   - Update 也走 add 函数，带 `NLM_F_REPLACE`。
2. **交接内部的拆分（可选）。** 在 `nlLogConn` 里改写 `Read`，记 Serve G `recvfrom` 返回的时刻，就能把交接拆成"等 Serve G 读到"和"交给 main G 后等 P"两段。Serve G 写入、main G 从 channel 收到之后再读，有 happens-before 关系，不需要锁。本计划不包括。
3. **ACK 是否在 `send_end` 时已就绪（可选）。** 在 `send_end` 之后用 `recvfrom(MSG_PEEK|MSG_DONTWAIT)` 看一次，多 1 次系统调用，约 1 µs。本计划不包括。
4. **Deletion** 的 netlink 调用会被记录，但没有 `rule_setup`（第 4 节）。

---

## 9. 开销

main G 上：
- 每次 netlink 多 3 次 `time.Now()`（send_start、send_end、ack_got），每条规则多 1 次（rule_setup），每次约 25–50 ns；
- Est 每个请求合计约 0.5 µs，占约 0.9 ms 处理时间的 0.06%；
- 每个请求在 `NlTake` 多一次分配：Est 6 项 × 48 B ≈ 0.3 KB。作为对比，现有每次 netlink 已经分配 64 KiB，每个 run 的 UPF 总分配约 637 MB。

队列预分配多约 260 KB。1124 时 UPF 的堆目标约 15 MB，这会让 GC 间隔略微拉长（约 2%）。

writer goroutine 上：Est 行从约 0.5 KB 变成约 2 KB，每个 run 的 PFCP_log 多约 2–3 MB。格式化在 writer G 上做，不占 main G。

---

## 10. 实施后的检查

**本机编译：**
- `GOOS=linux GOARCH=amd64 CGO_ENABLED=0` 编译 `NFs/upf/cmd`；
- `go vet` 改动的包，`gofmt`（注意 CRLF 误报）；
- UPF 镜像用 go1.21.8 编译，新代码只用 1.21 就有的语法和标准库。

**跑完第一组后检查数据**（只查正确性）：
- 每个 Est 的 `rx` 行 `nl_n == 6`，每个 Mod 的 `nl_n == 3`，没有 `nl_over`；
- 每项四个时间都非空，且 `rule_setup ≤ send_start ≤ send_end ≤ ack_got`；
- `c[0].rule_setup ≥ req_deq`，`c[n-1].ack_got ≤ rsp_start`；
- `err` 全为 false，一个请求内的 `nl_seq` 连续递增；
- Mod 的第一项 `op` 是 GetFAR，并且和下一项（UpdateFAR）的 `rule_idx` 相同。
