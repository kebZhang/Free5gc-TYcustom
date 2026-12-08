# UPF：一个 PFCP 请求的所有规则合成一次 netlink 下发 —— 代码修改计划（1207）

> **状态：已实施（2026-12-07），未提交，镜像未出。** 基于 HEAD `a5c9c03`（含 `dd98368` 的 NLlog 打点）。
> - **改动**：
>   - 新增 `forwarder/nlbatch.go`；
>   - 修改 `forwarder/driver.go`、`forwarder/empty.go`、`forwarder/gtp5g.go`（9 个方法进批、8 处先 flush、`applyAction` 拆出 `applyActionDone`）、`pfcp/session.go`、`pfcp/node.go`、`pfcp/pfcp.go`、`pfcplog/nl.go`；
>   - 分析脚本 `UPF_analysis.py` 的 `check()` 改成按 `n_msg` 计数；
>   - go.mod、go.sum 没动（go-genl 已是直接依赖）。
> - **和计划的差别**（以代码为准）：
>   - `NlAckGotN` 在执行回调**之前**调用。原因：GetFAR 的回调在 BUFF 分支里会再做同步 netlink 调用，要先把这一批的记录关掉；
>   - `PushHandlerFunc` 返回错误时不等待，整批记成这个错误；
>   - `pfcplog.go` 不用改，`n_msg`/`n_err` 在 `nl.go` 的 `appendNl` 里输出；
>   - 4.6 节"rule_setup = 这次 sendmsg 第一条规则"用 `pendRule/pendIdx/pendAt` 实现。
> - **本机验证**（go1.21.8 和 go1.26.0，linux/amd64，`CGO_ENABLED=0`）：
>   - `NFs/upf/cmd` 编译通过，三个包 `go vet` 通过、`gofmt` 无差异。
>   - 临时单测在 WSL 里跑，全部通过，跑完已删除：
>     - forwarder 4 个：用 AF_UNIX socketpair 模拟内核回复，真 go-nl Mux。检查的内容：
>       - Est 6 条拼成 1 次 sendmsg，seq 连续，只有最后一条带 ACK，每条 4 字节对齐；
>       - 每条消息的字节和 go-gtp5gnl 生成的完全一致（seq 和 ACK 位除外）；
>       - 中间某条失败、最后一条失败时，`EndBatch` 都返回 EEXIST；
>       - Mod 的 GetFAR 排在 UpdateFAR 前、不带 ACK，回复能解码交给回调；
>       - 遇到 RemoveFAR 时先发出已排队的规则，顺序不变。
>     - pfcplog 1 个：批量记录的 rule/rule_idx/rule_setup/n_msg/n_err 正确；旧路径 Mod 的 3 条记录和改动前一致；JSON 能解析。
>   - `internal/pfcp` 原有测试通过。
> - **未验证**：真实 gtp5g 上的多消息 sendmsg、旧 FAR 含 BUFF 的分支、`-race`（本机没有 cgo）。第一次跑完按第 7 节检查。
> 对照数据：`cloudlab/Ty_log/Free5gc/PDUSessionEst/R6525_NF1HTTP_alllogson_UPFcache_upfgtp5gdebug_1207`（分析脚本 `UPF_analysis.py`）。
> 只改 UPF 的 Go 代码（`internal/forwarder`、`internal/pfcp`、`internal/pfcplog`）和上面那个分析脚本。go-nl、go-gtp5gnl、gtp5g 内核模块、go.mod、Dockerfile 都不动。
> 代码统一标 `[NLbatch 1207]`；改掉的原行以注释保留。

---

## 0. TL;DR

| # | 项 | 内容 |
|---|---|---|
| 1 | 目的 | Session Establishment（Est）的 6 次 netlink 调用合成 **1 次**；Session Modification（Mod）的 3 次（GetFAR + UpdateFAR + UpdatePDR）合成 **1 次** |
| 2 | 依据 | Linux 内核本来就支持一次 sendmsg 里放多条 netlink 消息：按顺序逐条交给 gtp5g 处理，**只有带 `NLM_F_ACK` 的消息和出错的消息才回 ACK**（第 2 节，已读源码确认） |
| 3 | 做法 | forwarder 加"批量模式"：handler 开始时 `BeginBatch()`，规则调用只排队不发送；handler 末尾 `EndBatch()` 把队列里所有消息拼成**一次 sendmsg**，只在最后一条上设 `NLM_F_ACK`，main G 只等一次回复 |
| 4 | 结果不变 | 规则下发顺序、每条规则的属性、出错后继续处理后续规则、PFCP 响应内容和发送时机（规则都装好后才回 SMF）都和现在一样 |
| 5 | 改动文件 | 新增 `forwarder/nlbatch.go`；改 `forwarder/driver.go`、`forwarder/empty.go`、`forwarder/gtp5g.go`、`pfcp/session.go`、`pfcp/node.go`、`pfcplog/nl.go`、`pfcplog/pfcplog.go`；分析脚本 `UPF_analysis.py` |
| 6 | 开关 | `forwarder.nlBatchEnabled`（总开关，false = 回到现在的一条规则一次 netlink）；`forwarder.nlBatchGetFAR`（Mod 的 GetFAR 是否也进同一批，第 3.5 节） |
| 7 | 预期 | 估算：Est 每个请求 ~890 → ~420 µs，Mod ~536 → ~320 µs；main G 每秒能处理的会话数约翻倍（第 6 节，未验证） |
| 8 | 不做 | Session Deletion；main G 绕开 go-nl 的 Serve goroutine 直接 recvfrom；改 gtp5g（第 8 节） |

---

## 1. 现状（1207 数据）

main G 处理一个 PFCP 请求时，每条规则都要做一次完整的 netlink 往返（`pfcp/session.go:52-85` → `Sess.CreateXxx`（`pfcp/node.go`）→ `Gtp5g.CreateXxx`（`forwarder/gtp5g.go`）→ `gtp5gnl.CreateXxxOID` → go-nl `Client.Do`）：

```
构建规则 1 → sendmsg（内核 + gtp5g 处理规则 1）→ 等 ACK 交回 main G
构建规则 2 → sendmsg（内核 + gtp5g 处理规则 2）→ 等 ACK 交回 main G
……共 6 次（Est）/ 3 次（Mod：GetFAR、UpdateFAR、UpdatePDR）
```

1207 数据（RQ1600，每个请求的平均值，只用 PFCP_log 时间戳）：

| | 总计 | PFCP 业务逻辑 | netlink + gtp5g（sendmsg 之和） | main G 处理 netlink ACK（send_end→ack_got 之和） |
|---|---|---|---|---|
| Est | 890 µs | 238 | 101（6 次，每次 ~17） | **551（6 次，每次 ~92）** |
| Mod | 536 µs | 154 | 65（3 次） | **316（3 次，每次 ~105）** |

"处理 ACK"每次约 90–110 µs，是固定开销。时间不在解码 ACK 本身，而在 go-nl 每次调用的这几步：
- 新分配并清零一个 64 KiB 缓冲区，`epoll_ctl ADD/DEL`；
- 由 Mux.Serve goroutine 读出 ACK 再交给 main G；
- main G 等调度器让它运行。

这份开销是**按 netlink 调用次数**付的，所以合并调用次数就能直接省掉。

---

## 2. 为什么可以合并：内核行为（已读源码）

源码版本：Linux v5.15（节点是 Ubuntu `5.15.0-203-generic`，读的是上游 v5.15，没有逐行核对 Ubuntu 补丁）；gtp5g v0.8.10（节点 `/local/gtp5g-v0.8.10`）。

1. **一次 sendmsg 可以带多条消息，内核按顺序逐条处理。**
   - `netlink_sendmsg`（af_netlink.c:1935）把整个 buffer 作为一个 skb 交给 `netlink_unicast` → `netlink_unicast_kernel` → `genl_rcv`（genetlink.c:800-803）→ `netlink_rcv_skb`；
   - `netlink_rcv_skb`（af_netlink.c:2484 起）`while` 循环逐条取消息：每条调一次 `genl_rcv_msg` → gtp5g 的 doit（例如 `gtp5g_genl_add_far`），然后 `skb_pull` 到下一条；
   - 每条消息的 flags 各自独立：gtp5g 看的是 `info->nlhdr->nlmsg_flags`（`NLM_F_EXCL`/`NLM_F_REPLACE`），所以每条消息的语义和单独发送时一样。
2. **只有两种消息会回 ACK。** af_netlink.c:2515-2516：`if (nlh->nlmsg_flags & NLM_F_ACK || err) netlink_ack(...)`。
   - 带 `NLM_F_ACK` 的消息，成功也回 ACK（error=0）；
   - 处理出错的消息，**不管有没有 `NLM_F_ACK` 都回**错误 ACK（error≠0）。
   - 所以只在最后一条上设 `NLM_F_ACK`：全部成功时只回 1 个 ACK；第 k 条失败时多回 1 个 seq=k 的错误 ACK。
3. **某条出错后，后面的照样处理。** 出错后只是回错误 ACK，然后 `skb_pull` 继续循环，不会中断。这和现在 handler 的做法一样：handler 遇到错误只打日志，继续下发后续规则。
4. **GET 消息照样回数据。** gtp5g 的 get_far 等 doit 总是用 `genlmsg_unicast` 回一条数据消息（genl_far.c:276 一类），和有没有 `NLM_F_ACK` 无关。
5. **所有回复都在 sendmsg 返回前放进 UPF 的 socket**（之前已核对的同步路径），回复的排列顺序和消息顺序一致。

另外几点：
- 消息拼接要求每条消息长度按 4 字节对齐（`netlink_rcv_skb` 用 `NLMSG_ALIGN` 跳到下一条）。go-nl 的 `Attr.Len()` 本身已按 4 字节对齐，genl 头 4 字节，nlmsghdr 16 字节，所以每条请求的长度已经是 4 的倍数。实现时加断言。
- sendmsg 大小上限是 `sk_sndbuf - 32`（默认约 208 KB），6 条规则不到 2 KB。
- `buffnetlink` 用的是自己的组播 socket（`buffnetlink/server.go:37`），只在启动时借 `c.Client` 查过一次 family。`g.conn` 之后只有 main G 在用，所以批量模式不和别的 goroutine 抢这个 socket。

---

## 3. 设计

### 3.1 哪些操作进批

| 操作 | 进批 | 原因 |
|---|---|---|
| CreateFAR / CreateQER / CreatePDR / CreateURR / CreateBAR | 是 | `Sess` 的记账在调用 driver **之前**就做完了；driver 的结果只用来打日志 |
| UpdateFAR / UpdateQER / UpdateBAR | 是 | `Sess` 直接返回 driver 的结果，只用来打日志 |
| UpdatePDR | **有条件** | 成功后要对旧的关联 URR 做 `diassociateURR`（可能查 URR 用量）。只在这个 PDR **没有关联 URR** 时进批；有关联 URR 时先结束批量、同步执行（3.6） |
| UpdateFAR 内部的 GetFAR（`applyAction`） | 是（可关） | 见 3.5 |
| Remove* / UpdateURR / RemoveURR / QueryURR / GetReport / Get* 的其他用法 | 否 | 结果要马上用（删记账、取用量报告）。遇到时先把队列发出去（3.7），再按现在的方式同步执行 |

本次压测的 Est = CreateFAR×2 + CreateQER×2 + CreatePDR×2，全部进批；Mod = UpdateFAR（含 GetFAR）+ UpdatePDR（无 URR），全部进批。

### 3.2 一次批量下发的流程

```
handler:  BeginBatch()
          sess.CreateFAR(...)  → Gtp5g.CreateFAR 照旧构建属性，然后把请求放进队列，返回 nil
          sess.CreateFAR(...)  → 同上
          ……
          EndBatch()           → flush：
              1. 每条请求 TakeSeq + Commit（seq 连续）
              2. 除最后一条外清掉 NLM_F_ACK；最后一条保留
              3. 把所有请求的 iovec 拼成一个数组，Writev 一次（一次 sendmsg）
              4. mux.PushHandler(g.nlc, h)，等 h 收到"最后一条 seq 的 NLMSG_ERROR"
              5. mux.PopHandler(g.nlc)
              6. 按队列顺序处理每条的结果：有错误就打日志 / 调回调（GetFAR 的后半段、出错日志）
          组 PFCP 响应、发送（和现在一样，在规则都装好之后）
```

第 4 步和 go-nl `Client.Do` 的做法一样：sendmsg 之后才 `PushHandler`。回复已经在 socket 里，epoll 是水平触发，ADD 之后马上就能读到。

### 3.3 回复的处理规则（第 4 步的 handler）

一批的 seq 范围是 `[first, last]`。handler 对每条消息：

1. `Header.Pid == 0` 或 seq 不在范围内 → 返回 false（不是这批的，交给别的 handler；和 go-nl `Client.Handler` 的检查一致）。
2. `NLMSG_ERROR`：用 `nl.DecodeMsgError` 解出错误码。error≠0 就记到这条 seq 上。如果 seq == last，这批结束，关 channel。
3. 类型 == gtp5g family ID，并且这条 seq 是 GET：存下这条数据消息（GetFAR 的回复）。
4. 其他 → 返回 false。

结束条件只有一个："最后一条的 NLMSG_ERROR 到了"。理由是最后一条一定带 `NLM_F_ACK`，并且内核按顺序处理，它的 ACK 一定排在所有回复的最后。

### 3.4 错误语义

- **和现在一样：** 某条规则失败不影响后续规则下发；PFCP 响应不变（现在 Est/Mod 不管规则成不成功都回 `CauseRequestAccepted`，代码里是 `// TODO: error response`）。
- **日志位置变了：**
  - 现在：handler 打 `"Est CreateFAR error: ..."`；
  - 批量后：内核返回的错误在 flush 时由 forwarder 打 `"netlink batch: CreateFAR oid=[seid id]: <errno>"`；`EndBatch` 返回汇总错误，handler 打 `"Est netlink batch error: ..."`；
  - 构建属性阶段的错误（IE 解析失败）照旧当场返回，日志不变。
- **sendmsg 本身失败（整批没发出去）：** 每条都记同一个错误，和现在"每条都失败"的日志效果一样。

### 3.5 Mod 的 GetFAR（`applyAction`）

现在 `UpdateFAR` 在构建 Apply Action 属性时同步调 `applyAction`（`gtp5g.go:747` → `:1676`）：
1. `GetFAROID` 读回旧 FAR；
2. 旧动作不含 BUFF → 直接返回（本次压测每次都是这种情况，所以 Mod 正好 3 次 netlink）；
3. 旧动作含 BUFF：新动作 DROP 就丢掉缓存的包；新动作 FORW 就逐个 `GetPDROID`/`GetQEROID`，再 `WritePacket` 把缓存的包发出去。

批量方案（`nlBatchGetFAR = true`，默认）把它拆成两半：
- **前半：** 构建 UpdateFAR 时，把一条 GET_FAR 请求排进队列（排在这条 UpdateFAR **之前**；不设 `NLM_F_ACK`，gtp5g 照样回数据），并挂一个回调。
- **后半：** flush 结束后，回调用 `gtp5gnl.DecodeFAR(msg.Body[genl.SizeofHeader:])` 解出旧 FAR，执行原来的第 2、3 步（DROP/FORW 分支里的 `GetPDROID`/`GetQEROID` 这时队列已经清空，按现在的方式同步调用）。

内核按顺序处理，GET_FAR 在 UpdateFAR 之前，所以读到的仍然是**更新前**的 FAR，判断条件和现在一样。

**行为差异（只在旧 FAR 含 BUFF 时出现，本次压测不会触发）：**
- 现在：先把缓存的包发出去，再把 FAR 改成 FORW。缓存发完到 FAR 更新之间新到的下行包，会继续进缓存，留在里面。
- 批量后：先改 FAR，再发缓存的包。不会再有包留在缓存里，但新到的包可能比缓存的旧包先发出去（乱序）。
- 另外 FORW 分支里读到的 PDR/QER 是本次 Mod 更新**之后**的（现在读的是更新前的）。

如果不能接受这些差异，就把 `nlBatchGetFAR` 设成 false：GetFAR 保持现在的同步调用（会先把队列 flush，再同步 GET），Mod 变成 2 次 netlink（GetFAR 1 次 + UpdateFAR/UpdatePDR 1 批），行为和现在完全一致。

### 3.6 UpdatePDR

`Sess.UpdatePDR`（`pfcp/node.go:167-218`）在 driver 成功后，会对"旧的关联 URR 里、新的 PDR 不再关联的"做 `diassociateURR`（可能调 `QueryURR` 取用量报告，报告要放进 Mod 响应）。

- 这个 PDR 没有关联 URR（`len(pdrInfo.RelatedURRIDs) == 0`）：后处理什么都不做，直接进批。
- 有关联 URR：调用 driver 之前先 `s.rnode.driver.EndBatch()`（发出已排队的规则，并退出批量模式），然后按现在的方式同步执行。这个请求里后面的规则也都同步发送。这种情况少见，优先保证正确。

### 3.7 遇到不能进批的操作

forwarder 里所有不进批的方法（Remove*、URR 的更新/删除/查询、Get*），开头都先调 `g.flushQueued()`：把已排队的规则发出去并等结果，但**不退出**批量模式。然后按现在的方式同步执行。

这样保证：
- 内核收到的消息顺序 = handler 调用顺序（和现在一样）；
- 需要马上拿结果的操作拿到的是真实结果。

---

## 4. 代码改动

### 4.1 `forwarder/driver.go`：接口加 2 个方法

```go
type Driver interface {
	...
	// [NLbatch 1207] Batching of rule changes into one netlink sendmsg.
	// BeginBatch: later batchable rule calls are queued and return nil at once.
	// EndBatch: sends the queue in one sendmsg, waits for the reply, logs per-rule
	// errors, and leaves batch mode. Returns the joined per-rule errors. No-op when
	// not batching.
	BeginBatch()
	EndBatch() error
}
```

`forwarder/empty.go`：`Empty` 加两个空实现（测试用的 `forwarder.Empty{}` 要能编译）。

### 4.2 新增 `forwarder/nlbatch.go`（示意，以实现为准）

```go
package forwarder

// [NLbatch 1207] One netlink sendmsg for all the rules of a PFCP request.
// Only main G calls these (the same goroutine that owns g.client today).

const (
	nlBatchEnabled = true // [NLbatch 1207] false = one netlink call per rule (old path)
	nlBatchGetFAR  = true // [NLbatch 1207] false = applyAction's GetFAR stays synchronous
)

type nlBatchItem struct {
	req   *nl.Request
	op    pfcplog.NlOp                  // for logs / NLlog
	oid   gtp5gnl.OID
	isGet bool                          // GET_FAR: expects a data reply
	done  func(rsp *nl.Msg, err error)  // optional; runs after the batch, in queue order
	err   error                         // filled by the reply handler
	rsp   *nl.Msg
}

type nlBatch struct{ items []nlBatchItem }

func (g *Gtp5g) BeginBatch() {
	if nlBatchEnabled {
		g.batch = &nlBatch{}
	}
}

func (g *Gtp5g) EndBatch() error {
	if g.batch == nil {
		return nil
	}
	err := g.flushQueued()
	g.batch = nil
	return err
}

// queue: called by a batchable method instead of gtp5gnl.XxxOID.
func (g *Gtp5g) queue(op pfcplog.NlOp, oid gtp5gnl.OID, req *nl.Request, isGet bool,
	done func(*nl.Msg, error)) {
	g.batch.items = append(g.batch.items, nlBatchItem{req: req, op: op, oid: oid, isGet: isGet, done: done})
}

// flushQueued: steps 1-6 of plan section 3.2. Keeps batch mode on.
func (g *Gtp5g) flushQueued() error {
	if g.batch == nil || len(g.batch.items) == 0 {
		return nil
	}
	items := g.batch.items
	g.batch.items = nil
	var iovs []syscall.Iovec
	for i := range items {
		r := items[i].req
		r.Commit(g.nlc.TakeSeq())
		if i < len(items)-1 {
			r.Header.Flags &^= syscall.NLM_F_ACK
		} else {
			r.Header.Flags |= syscall.NLM_F_ACK
		}
		// assert r.Header.Len%4 == 0 (attrs are aligned already)
		iovs = append(iovs, r.Iovs...)
	}
	first, last := items[0].req.Header.Seq, items[len(items)-1].req.Header.Seq
	_, werr := g.nlc.Writev(iovs) // one sendmsg; nlLogConn stamps send_start/send_end
	runtime.KeepAlive(items)      // iovecs point into the requests
	if werr == nil {
		ch := make(chan struct{})
		g.mux.PushHandlerFunc(g.nlc, g.batchHandler(items, first, last, ch)) // section 3.3
		<-ch
		g.mux.PopHandler(g.nlc)
	}
	// per-item results, in queue order: werr for all if the sendmsg failed
	var errs []error
	for i := range items {
		it := &items[i]
		if werr != nil {
			it.err = werr
		}
		if it.done != nil {
			it.done(it.rsp, it.err)
		} else if it.err != nil {
			g.log.Errorf("netlink batch: %v oid=%v: %+v", it.op, it.oid, it.err)
		}
		if it.err != nil {
			errs = append(errs, it.err)
		}
	}
	// NLlog: one entry for this sendmsg, n_msg=len(items), n_err=len(errs)
	if pfcplog.NlEnabled {
		pfcplog.NlAckGotN(pfcplog.OpBatch, errors.Join(errs...), len(items), len(errs))
	}
	return errors.Join(errs...) // go1.20+, the UPF builds with go1.21.8
}
```

`batchHandler` 按 3.3 节实现：seq 在 `[first, last]` 之间才处理；`NLMSG_ERROR` 记错误码，seq==last 时 `close(ch)`；GET 的数据消息存进 `rsp`。

**请求构建器（同一文件）：** 照 go-gtp5gnl v1.4.6 的 `CreateFAROID` 等函数原样构建，只是不调 `c.Do`：

```go
// ruleReq builds what gtp5gnl.{Create,Update}{FAR,QER,PDR}OID would send.
// cmd: CMD_ADD_FAR / CMD_ADD_QER / CMD_ADD_PDR (update = same cmd + NLM_F_REPLACE)
// flags: NLM_F_EXCL (create) or NLM_F_REPLACE (update); NLM_F_ACK is set in flushQueued.
// id: {FAR_ID,AttrU32} / {QER_ID,AttrU32} / {PDR_ID,AttrU16}; seidType: FAR_SEID / QER_SEID / PDR_SEID
func (g *Gtp5g) ruleReq(cmd uint8, flags int, id nl.Attr, seidType uint16, oid gtp5gnl.OID,
	attrs []nl.Attr) (*nl.Request, error) {
	req := nl.NewRequest(g.client.ID, flags)
	if err := req.Append(genl.Header{Cmd: cmd}); err != nil {
		return nil, err
	}
	if err := req.Append(nl.AttrList{{Type: gtp5gnl.LINK, Value: nl.AttrU32(g.link.link.Index)}, id}); err != nil {
		return nil, err
	}
	if seid, ok := oid.SEID(); ok {
		if err := req.Append(&nl.Attr{Type: seidType, Value: nl.AttrU64(seid)}); err != nil {
			return nil, err
		}
	}
	return req, req.Append(nl.AttrList(attrs))
}
```

GET_FAR 同理：`CMD_GET_FAR`，flags = 0，属性 LINK + FAR_ID + FAR_SEID。属性顺序和类型已对照 go-gtp5gnl 源码（`far.go:27-68`、`pdr.go`、`qer.go`）。

import 说明：
- 新文件要 import `github.com/khirono/go-genl`。它已经是 `NFs/upf/go.mod` 第 11 行的直接依赖，go.mod 不用改。
- forwarder 包里的 `errors` 是 `github.com/pkg/errors`，它没有 `Join`。所以 `nlbatch.go` 用 `stderrors "errors"` 引标准库，调用写成 `stderrors.Join`；上面示意代码里的 `errors.Join` 实现时改成这个。

### 4.3 `forwarder/gtp5g.go`

1. **`Gtp5g` 结构体加两个字段：**
   - `nlc nl.Conner`：批量路径用的 Conner。`NlEnabled` 时是 `&nlLogConn{Conn: conn}`，否则是 `conn`，在 `OpenGtp5g` 第 115 行附近赋值，和 `c.Client` 用的是同一个对象；
   - `batch *nlBatch`。
2. **可进批的方法**（CreateFAR/QER/PDR/URR/BAR、UpdateFAR/QER/BAR、UpdatePDR）：属性构建完全不变；把最后的 `gtp5gnl.XxxOID(...)` 改成：

   ```go
   oid := gtp5gnl.OID{lSeid, farid}
   if g.batch != nil { // [NLbatch 1207]
       req, err := g.ruleReq(gtp5gnl.CMD_ADD_FAR, syscall.NLM_F_EXCL,
           nl.Attr{Type: gtp5gnl.FAR_ID, Value: nl.AttrU32(farid)}, gtp5gnl.FAR_SEID, oid, attrs)
       if err != nil {
           return err
       }
       g.queue(pfcplog.OpCreateFAR, oid, req, false, nil)
       return nil
   }
   nlErr := gtp5gnl.CreateFAROID(g.client, g.link.link, oid, attrs) // unchanged old path
   ...
   ```

3. **`UpdateFAR` 的 Apply Action 分支：** `g.applyAction(...)` 改成：
   - 批量中且 `nlBatchGetFAR`：调 `g.applyActionQueue(lSeid, int(farid), act)`，排一条 GET_FAR，并挂回调 `g.applyActionDone`；
   - 否则：先 `g.flushQueued()`，再按原来的方式调 `g.applyAction(...)`。

   `applyAction` 拆成 `applyActionQueue`（排 GET_FAR）和 `applyActionDone(lSeid, farid, act, far, err)`（原来函数里 `GetFAROID` 之后的部分，原样搬过去）。不在批量中时，`applyAction` = 同步 `GetFAROID` + `applyActionDone`，行为不变。
4. **不进批的方法**（Remove*、UpdateURR、RemoveURR、`checkVersion` 以外所有直接用 `g.client` 的地方）开头加 `g.flushQueued()`。
   - `queryURR` / `queryMultiURR` 只在 `ps == false`（main G 的路径）时加。
   - `ps == true` 的调用跑在 perio goroutine 上，用的是 `g.psClient`，**不能碰 `g.batch`**：批量状态没有锁，只许 main G 访问。
5. **`UpdatePDR` 不需要在 forwarder 里判断 URR**，由 `Sess` 决定是否先 `EndBatch()`（4.5）。

### 4.4 `pfcp/session.go`

- **Est：** `sess := rnode.NewSess(fseid.SEID)` 之后 `s.driver.BeginBatch()`；CreatePDR 循环之后、`dnscache.Lookup` 之前：

  ```go
  if err = s.driver.EndBatch(); err != nil { // [NLbatch 1207] per-rule errors already logged by the forwarder
      s.log.Errorf("Est netlink batch error: %+v", err)
  }
  ```

- **Mod：** NodeID 那段之后、CreateFAR 循环之前 `BeginBatch()`；UpdatePDR 循环之后、QueryURR 循环之前 `EndBatch()`。
- **两个 handler 在 Begin 和 End 之间都没有提前 return。** 保险起见，`pfcp.go` 主循环里 `reqDispacher` 返回之后再调一次 `s.driver.EndBatch()`（正常情况下是空操作）。这样即使以后有人在中间加了 return，队列也不会留到下一个请求。
- **Deletion 不改**（不在本计划内）。

### 4.5 `pfcp/node.go`：`Sess.UpdatePDR`

在 `s.rnode.driver.UpdatePDR(...)` 之前加：

```go
if len(pdrInfo.RelatedURRIDs) > 0 { // [NLbatch 1207] post-processing needs the real result (section 3.6)
	if err := s.rnode.driver.EndBatch(); err != nil {
		s.log.Errorf("UpdatePDR netlink batch error: %+v", err)
	}
}
```

其他 `Sess` 方法不改。

### 4.6 `pfcplog`：NLlog 记录批量调用

现在每个 `nl` 数组元素对应一次 netlink 调用。批量后，一批对应一个元素，元素数（`nl_n`）变成 1。改动：

- `nl.go`：
  - 加 `OpBatch`；
  - `NlCall` 加 `NMsg, NErr uint8`；
  - 加 `NlAckGotN(op, err, nMsg, nErr)`，原来的 `NlAckGot(op, err)` 改成调 `NlAckGotN(op, err, 1, 0 或 1)`。
- **`rule_setup` 的定义改成"这次 sendmsg 里第一条规则开始构建的时间"：**
  - `cur` 加 `pendAt`：`NlRule` 在 `pendAt == 0` 时设成当前时间，`NlSendStart` 用完后清零；`pendAt` 为 0 时退回 `ruleAt`；
  - 对一条规则一次调用的旧路径，结果和现在一样；
  - Mod 的 UpdateFAR 那次调用 `pendAt` 为 0，退回 `ruleAt`，也和现在一样。
- 批量路径的 `TakeSeq` 会调多次 `NlSeq`，`nl_seq` 记的是这批最后一条的 seq。
- `pfcplog.go` 的 `appendNl`：每个元素加 `"n_msg":N,"n_err":M`。

批量后一行的例子（Est）：

```json
"nl_n":1,"nl":[{"rule":"CreateFAR","rule_idx":0,"op":"Batch","nl_seq":45009,"n_msg":6,"n_err":0,
  "rule_setup":"...","send_start":"...","send_end":"...","ack_got":"...","err":false}]
```

`rule`、`rule_idx` 是这批第一条规则的。

### 4.7 分析脚本 `UPF_analysis.py`

- **`check()`：** 现在要求 `nl_n` 等于 6（Est）或 3（Mod）。改成要求所有元素的 `n_msg` 之和等于 6 或 3；没有 `n_msg` 字段的旧数据按每个元素 1 条算。这样新旧数据都能读。
- **三段划分的公式不变：**
  - netlink + gtp5g = 各元素 send_start → send_end 之和；
  - 处理 ACK = 各元素 send_end → ack_got 之和；
  - 业务逻辑 = 其余。

  批量后元素只有 1 个，sendmsg 里包含了 6 条规则的处理。

---

## 5. 行为变化汇总

| 项 | 现在 | 批量后 |
|---|---|---|
| 内核收到的消息和顺序 | 每条规则一次 sendmsg | 同样的消息、同样的顺序，合在一次 sendmsg 里 |
| 每条消息的 flags | `NLM_F_EXCL`/`NLM_F_REPLACE` + `NLM_F_ACK` | 前者不变；`NLM_F_ACK` 只留在最后一条 |
| 失败的规则 | 打日志，继续 | 打日志（位置和文字变了，3.4），继续 |
| PFCP 响应 | 规则都装好后才发 | 不变 |
| 旧 FAR 含 BUFF 的 Mod | 先发缓存包再更新 FAR | 先更新 FAR 再发缓存包（3.5）；`nlBatchGetFAR=false` 可恢复原样 |
| 有关联 URR 的 UpdatePDR | 同步 | 同步（先结束批量） |
| Remove* / URR 查询 | 同步 | 同步（先发出已排队的规则） |
| NLlog | Est `nl_n=6`、Mod `nl_n=3` | 都是 `nl_n=1`，新增 `n_msg`、`n_err` |

---

## 6. 开销与预期收益（估算，未验证）

按 1207 数据（RQ1600，每个请求的平均值）估算：

| | 业务逻辑 | netlink + gtp5g | 处理 ACK | 合计 |
|---|---|---|---|---|
| Est 现在 | 238 | 101（6 次 sendmsg） | 551（6 次） | 890 |
| Est 批量后 | ~238 | ~70–100（1 次 sendmsg，gtp5g 仍逐条处理 6 条） | ~90–110（1 次） | **~400–450** |
| Mod 现在 | 154 | 65 | 316（3 次） | 536 |
| Mod 批量后 | ~154 | ~50–65 | ~105–120（1 次，多读一条 GetFAR 回复） | **~310–340** |

- **netlink + gtp5g 段：** gtp5g 的工作量不变，省下的是 5 次系统调用进出和 genl 分发的固定部分，具体省多少要实测。
- **处理 ACK 段：** go-nl 每次调用的固定开销（64 KiB 分配、epoll ADD/DEL、两次 goroutine 交接）从每条规则一次变成每个请求一次。
- **main G 容量：** 每个会话（Est + Mod）的处理时间从 ~1.43 ms 降到 ~0.75 ms，main G 每秒能处理的会话数从 ~700 升到 ~1300。
- **GC：** 每个会话的 64 KiB 分配从 9 次降到 2 次，UPF 的 GC 次数应该明显下降（1207 数据里压测期间约 70 次）。
- **新增开销：** 每批多一个 `[]syscall.Iovec`（约 30 个元素）和每条规则一个队列元素，都是 main G 上的小分配。

---

## 7. 验证

**本机（不需要 gtp5g）：**
1. 用 go1.21.8 交叉编译 `NFs/upf/cmd`（linux/amd64，`CGO_ENABLED=0`），`go vet`、`gofmt`；`internal/pfcp` 原有测试通过（`Empty` driver 已加新方法）。
2. 临时单测：
   - **拼包：** 用假的 Conner 截下 `Writev` 收到的 iovec，拼成字节，用 `nl.DecodeMsg` 循环解析。检查：
     - 有 6 条消息，seq 连续；
     - 只有最后一条带 `NLM_F_ACK`；
     - 每条长度是 4 的倍数；
     - 每条的 cmd、flags、属性和用 go-gtp5gnl 构建的完全一致：先用同一个假 Conner 截下 `gtp5gnl.CreateFAROID` 的 Writev 字节，在 goroutine 里跑，截到后丢弃，不等它返回。
   - **回复处理：** 往 handler 喂合成消息，检查三种情况：
     - 只有最后一条的 ACK（成功）；
     - seq=k 的错误 ACK + 最后一条的 ACK（第 k 条失败）；
     - GET_FAR 的数据消息 + 最后一条的 ACK。

     确认每种情况下各元素的 `err`/`rsp` 正确、channel 只关一次。
   - 测完删除，不留在仓库（同 NLlog 那次）。

**集群（第一次跑完检查）：**
1. **PFCP_log UPF rx 行：**
   - Est 全部 `nl_n=1, n_msg=6, n_err=0, err=false`；
   - Mod 全部 `nl_n=1, n_msg=3, n_err=0`；
   - 每个元素 `rule_setup ≤ send_start ≤ send_end ≤ ack_got`。
2. **规则确实都装上了：** `n_err=0`，说明除最后一条外没有任何错误 ACK；最后一条的 ACK 是 error=0（`err=false`）。依据是 3.3 节：任何一条失败都会回错误 ACK，所以这两条合起来就说明 6 条都成功了。另外 UPF 日志里不应出现 `netlink batch` 错误。
3. **端到端：** PacketRusher 的 PDU 会话建立成功数和 1207 一样（1000/1000）。
4. **时间：** 用改过的 `UPF_analysis.py` 画三段图，和 1207 对比（第 6 节的估算）。

---

## 8. 不在本计划内

- **Session Deletion：** 也是逐条 Remove，但 Remove 的结果要马上用（3.1），要改的话需要另做回调设计。
- **main G 直接 recvfrom，绕开 go-nl 的 Serve goroutine 和 64 KiB 分配：**
  - `g.conn` 只有 main G 在用，而且 `PopHandler` 之后不在 epoll 里，技术上可行；
  - 能再省掉每批那一次约 50 µs 的交接和等调度，以及约 30 µs 的分配和 epoll 开销；
  - 它和本计划互相独立，可以以后单独做。
- **改 gtp5g（例如加一个"一条消息带多条规则"的命令）：** 本计划不需要。内核本来就支持一次 sendmsg 带多条消息，gtp5g 照旧逐条处理。

---

## 9. 风险

1. **没在真实 gtp5g 上验证过多消息 sendmsg。** 内核路径是读源码确认的（第 2 节），gtp5g 的 doit 对每条消息独立处理。第一次跑按第 7 节检查。
2. **错误日志不再出现在 handler 里**（3.4）。如果有脚本按 `"Est CreateFAR error"` 统计，要改。
3. **Go 内存：** iovec 指向请求的 Go 内存，`Writev` 返回前要保证请求对象存活（`runtime.KeepAlive`）。go-nl 单条请求时也是同样的写法。
4. **队列遗留：** 某个 handler 在 Begin 和 End 之间提前 return，队列会遗留。主循环里的兜底 `EndBatch()` 会把它发出去，但那时 PFCP 响应可能已经发了。正常路径不会触发；实现时搜一遍 Begin 和 End 之间的 return。
