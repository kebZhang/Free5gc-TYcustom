# UPF：main G 直接读取 netlink 回复（批量路径不再经过 go-nl Mux）—— 代码修改计划（1207v2）

> **状态：已实施（2026-12-09），未提交，镜像未出。实施记录见第 10 节。** 基于 HEAD `3a146d3`（已含 NLbatch：一个 PFCP 请求的所有规则一次 sendmsg，见 `UPF_allruleonenetlink_plan_1207.md`）。
> 对照数据：`cloudlab/Ty_log/Free5gc/PDUSessionEst/R6525_NF1HTTP_alllogson_UPFcache_upfgtp5gdebug_allrule1netlink_1207v1`（`UPF_analysis.py`；trace 分段脚本见第 1 节）。
> 只改 UPF 的 `internal/forwarder`（`nlbatch.go`、`gtp5g.go`）。go-nl、go-gtp5gnl、gtp5g 内核模块、go.mod、Dockerfile、PFCP_log 格式都不动。
> 代码统一标 `[NLdirect 1207v2]`；改掉的原行以注释保留，旧写法用开关保留。

---

## 0. TL;DR

| # | 项 | 内容 |
|---|---|---|
| 1 | 目的 | 批量下发（`flushQueued`）之后，由 **main G 自己 recvfrom** 读这一批的回复，不再走 go-nl 的 PushHandler → Serve G 读取 → channel 交接 → PopHandler |
| 2 | 依据 | gtp5g 的 generic netlink 处理在 sendmsg 内同步完成，sendmsg 返回时这一批的所有回复已经在 socket 接收队列里（第 2 节，已读源码确认），main G 直接读不会等 |
| 3 | 做法 | 给 main G 单独开一个 genl socket（**不注册进 Mux**），批量请求从它发出、回复从它读；读缓冲区只分配一次；socket 设 1 s 接收超时兜底 |
| 4 | Serve G | **保留**。它仍负责 gtp5g 组播（BUFFER 包、URR 用量报告）、周期上报 goroutine 的查询、不进批的操作（Remove*、URR 相关），以及启动时的 rtnetlink |
| 5 | 改动文件 | `forwarder/nlbatch.go`（`flushQueued` 改一段，新增 `recvBatch`，2 个常量）、`forwarder/gtp5g.go`（结构体 3 个字段、`OpenGtp5g` 开 socket、`Close` 关 socket） |
| 6 | 开关 | `forwarder.nlDirectAck`（false = 回到 1207 的 Mux 写法）；`forwarder.nlDirectTimeout`（接收超时，默认 1 s） |
| 7 | 预期 | 估算：ACK 段 Est ~102 → ~10 µs、Mod ~106 → ~15 µs；每个请求 Est ~317 → ~225 µs、Mod ~248 → ~155 µs；UPF 每秒能处理的会话 ~1730 → ~2600；UPF 的内存分配少约 77%，GC 次数大幅下降（第 6 节，未验证） |
| 8 | 不做 | 不进批的操作改走直接读；PFCP 响应移出 main G；关测量；改 go-nl / gtp5g（第 8 节） |

---

## 1. 现状（1207v1 数据）

现在 `flushQueued`（`forwarder/nlbatch.go:125-182`）发完一批后这样等回复：

```
main G: Writev（一次 sendmsg）
        → mux.PushHandlerFunc(g.nlc, h)   # 新分配 64 KiB 缓冲区 + epoll_ctl ADD
        → <-ch                            # main G 阻塞
Serve G: epoll_wait 返回 → recvfrom → 解码 → h(msg) → close(ch)  # 唤醒 main G
main G: 等到 P 才继续运行 → mux.PopHandler  # epoll_ctl DEL
```

RQ1600 的 trace 分段（PFCP_log 时间点 × main G 状态，用每个请求唯一的那次 sendmsg 对齐，误差 1.5 µs；脚本 `split2.py`，在会话 scratchpad 里）。ACK 段 = send_end → ack_got，单位 µs：

| | ACK 段合计 | main G 运行 | 阻塞等 Serve G 读取并交接 | 被唤醒后等 P | 被抢占 |
|---|---|---|---|---|---|
| Est | 102 | 40（其中 64 KiB + epoll ADD 约 26） | 25 | 35 | 2 |
| Mod | 106 | 42 | 28 | 33 | 2 |

ACK 段占 Est 每个请求（317 µs）的 32%、Mod（248 µs）的 43%。RQ1800、RQ2000 的结果相同。

**内存和 GC：**
- RQ1600 那轮 UPF 一共分配 148 MB，其中 114 MB（77%）是 `Mux.PushHandler` 每次新分配的 64 KiB 缓冲区（`go-nl@v1.0.5/mux.go:46`）；
- 压测期间每轮约 20 次 GC，UPF 进程 38% 的 CPU 在 GC 上（128 个 P）；
- main G 每次阻塞在 channel 上，还会触发一次 block profile 采样（`cmd/main.go:46` `SetBlockProfileRate(10000)`），每个请求约 6 µs。

---

## 2. 为什么可以直接读，Serve G 为什么还要留

### 2.1 回复在 sendmsg 返回前已经排进 socket

`UPF_allruleonenetlink_plan_1207.md` 第 2 节读过 Linux v5.15 源码：
- `netlink_sendmsg` → `netlink_unicast_kernel` → `genl_rcv` → `netlink_rcv_skb`，在 sendmsg 这次系统调用里逐条把消息交给 gtp5g 的 doit；
- 每条的 ACK（`netlink_ack`）和 GET 的数据回复（`genlmsg_unicast`）都在这次调用里通过 `__netlink_sendskb` 放进发送方 socket 的接收队列，顺序和消息顺序一致，最后一条的 ACK 排在最后。

所以 sendmsg 返回后，main G 第一次 recvfrom 就能读到数据，不需要 epoll，也不需要另一个 goroutine 代读。

即使这一点以后不成立（例如 gtp5g 改成异步处理），直接读也只是 recvfrom 阻塞等待，结果仍然正确。

### 2.2 Serve G 的其他工作（都不受影响）

`Mux.Serve`（`go-nl@v1.0.5/mux.go:73-106`）是所有注册进 Mux 的 netlink socket 共用的读取 goroutine：

| 注册在 Mux 上的 socket | 用途 | 本计划之后 |
|---|---|---|
| buffnetlink 的组播 socket（`buffnetlink/server.go:37`，`:42` 常驻 handler） | gtp5g 主动上报的 `BUFFER`（缓存的下行包）和 `REPORT`（URR 用量报告），随时可能到 | 不变 |
| `g.conn`（`g.client`） | 不进批的操作：Remove*、UpdateURR、RemoveURR、QueryURR、Get*；启动时的 `checkVersion` | 不变 |
| `g.psConn`（`g.psClient`） | 周期上报 goroutine 的查询 | 不变 |
| rtnetlink socket（`OpenGtp5gLink`） | 启动时建 gtp5g 网卡 | 不变 |
| **新的专用 socket** | **批量下发** | **不注册进 Mux，由 main G 自己读** |

go-nl 没有文档说明为什么请求回复也交给 Serve G。推断是：组播消息本来就需要一个常驻读取者，作者复用了同一套机制；另外作为通用库，它不能假设回复是同步的，集中到一个 goroutine 等待也能少占系统线程。这些理由对"gtp5g 同步回复"的批量路径都不成立。

---

## 3. 设计

### 3.1 用专用 socket，不复用 `g.conn`

`UPF_allruleonenetlink_plan_1207.md` 第 8 节提过直接在 `g.conn` 上读。本计划改为**单独开一个 socket**，原因：
- 不进批的操作还在用 `g.conn` 走 Mux（PushHandler/PopHandler 每次加入和移出 epoll）。如果某次 PopHandler 之后 socket 里还留着数据，Serve G 可能已经从 epoll_wait 返回、正要读它，这时 main G 直接读就会和 Serve G 抢同一个 socket。
- 专用 socket 从不进 epoll，也不订阅组播组，内核只会往上面发批量请求的回复，只有 main G 读它。
- 代价只是多一个 fd。

### 3.2 一次批量下发的新流程

```
flushQueued:
  1. conn = g.dc（专用 socket；nlDirectAck=false 时 g.dc 为 nil，用 g.nlc，即 1207 的写法）
  2. 每条请求 conn.TakeSeq() + Commit；除最后一条外清 NLM_F_ACK；4 字节对齐       ← 同 1207
  3. conn.Writev(iovs)：一次 sendmsg                                              ← 同 1207
  4. h := g.batchHandler(items, first, last, ch)                                  ← batchHandler 不改
  5. recvBatch(h, ch)：main G 循环 recvfrom → 解码 → h(msg)，直到 ch 被关（最后一条的 ACK 到了）
  6. 按队列顺序处理每条的结果、调回调、NlAckGotN                                   ← 同 1207
```

和 1207 相比，只把第 5 步从"PushHandler → `<-ch` → PopHandler"换成 `recvBatch`。`batchHandler` 的过滤规则（seq 范围、`Pid != 0`、`NLMSG_ERROR` 记错误、GET 存回复、最后一条的 ACK 关 channel）原样复用。

### 3.3 `recvBatch` 的读取规则

1. `g.dc.Read(g.dbuf)` 读一个数据报。缓冲区 64 KiB，在 `OpenGtp5g` 里只分配一次。
2. `EINTR` → 重读。设了 `SO_RCVTIMEO` 后，recvfrom 被信号打断（CPU profile 的 SIGPROF、Go 的抢占信号 SIGURG）会返回 EINTR，不会自动重启（man 7 signal）。
3. 其他错误 → 返回这个错误。`EAGAIN` 表示 `nlDirectTimeout` 内没等到回复，见 3.4。
4. `n == len(g.dbuf)` → 当作错误（数据报可能被截断）。实际的回复只有几十到几百字节。
5. 把这个数据报拷到一个新的 `[]byte` 再解码。GET 回复的 `Body` 指向它，回调在 `recvBatch` 返回后才执行，不能指向会被覆盖的 `g.dbuf`。
6. 一个数据报里逐条解码，步进方式同 go-nl `muxEntry.Serve`（`off += Header.Len`）。先用 `nl.DecodeHeader` 检查 `Len`：`Len < 16` 或超出数据报时丢弃这个数据报的剩余部分，避免 `nl.DecodeMsg` 越界 panic 或死循环。
7. 每条交给 `h`；处理完一个数据报后检查 `ch` 是否已关，关了就返回 nil，否则继续读。

内核每个回复是一个单独的 skb，所以一般是一次 recvfrom 读一条：
- Est 全部成功：读 1 次（最后一条的 ACK）；
- Mod：读 2 次（GET_FAR 的数据回复 + 最后一条的 ACK）；
- 第 k 条失败：多读 1 次（seq=k 的错误 ACK）。

### 3.4 超时和异常

- **接收超时：** 专用 socket 设 `SO_RCVTIMEO = nlDirectTimeout`（1 s）。
  - 按 2.1 节，sendmsg 返回时回复已经到了，正常情况下这个超时不会触发；它只在"内核没回复"这种异常下起作用。
  - 现在的 Mux 写法遇到这种情况，main G 会永远卡在 `<-ch`，整个 UPF 不再处理 PFCP。改后是这一批记成超时错误、打日志，main G 继续处理后面的请求。
- **超时后迟到的回复：** 留在专用 socket 里，下一批读到时，`batchHandler` 按 seq 范围过滤掉（专用 socket 的 seq 单调递增，新旧批不会重叠）。
- **整批记错：** recvfrom 出错时，和 1207 里 PushHandler 出错一样，整批每条都记成这个错误（`flushQueued` 里现有的 `if werr != nil { items[i].err = werr }`），回调和日志照常执行。

### 3.5 和不进批操作之间的顺序

批量请求走专用 socket，不进批的操作走 `g.conn`，两个 socket 之间不需要额外同步：
- 两者都只在 main G 上按调用顺序执行；
- 每次 sendmsg 返回时内核已经处理完这条（这一批）消息（2.1 节）。

所以内核看到的顺序 = handler 调用顺序，和 1207 一样。`flushQueued` 在不进批操作之前被调用的规则（1207 计划 3.7 节）也不变。

### 3.6 NLlog

专用 socket 和 `g.conn` 一样用 `nlLogConn` 包一层（`NlEnabled` 时）：
- `TakeSeq` 记 `nl_seq`，`Writev` 前后记 `send_start`/`send_end`；
- `ack_got` 仍在 `flushQueued` 里读完回复后由 `NlAckGotN` 记。

PFCP_log 的字段和含义都不变，`UPF_analysis.py` 不用改。唯一区别：批量记录的 `nl_seq` 来自专用 socket 的计数器（从 1 开始），不再和 `g.conn` 上不进批调用的 seq 连续。

### 3.7 开关

```go
nlDirectAck     = true        // [NLdirect 1207v2] false = batch replies via the go-nl Mux (1207 path)
nlDirectTimeout = time.Second // [NLdirect 1207v2] SO_RCVTIMEO of main G's own netlink socket
```

`nlDirectAck = false` 时不开专用 socket（`g.dc == nil`），`flushQueued` 走 1207 的 Mux 写法，行为和 `3a146d3` 完全一样。`nlBatchEnabled = false` 时专用 socket 照样会开，只是不用。

---

## 4. 代码改动

### 4.1 `forwarder/gtp5g.go`

**结构体**（`gtp5g.go:33-46`）加 3 个字段：

```go
	dconn *nl.Conn  // [NLdirect 1207v2] main G's own genl socket for the batch path; never registered with the Mux
	dc    nl.Conner // [NLdirect 1207v2] dconn, wrapped in nlLogConn when NLlog is on; nil = batch replies via the Mux
	dbuf  []byte    // [NLdirect 1207v2] receive buffer of dc, allocated once
```

**`OpenGtp5g`**：放在设置 `g.nlc` 的那段（`gtp5g.go:115-124`）之后、`perio.OpenServer` 之前。

```go
	// [NLdirect 1207v2] main G's own generic netlink socket for the batch path
	// (modify_plan/UPF_mainGdirectACK_plan_1207v2.md). It is not registered with the
	// Mux: flushQueued sends the batch on it and reads the replies on main G.
	if nlDirectAck {
		dconn, err1 := nl.Open(syscall.NETLINK_GENERIC)
		if err1 != nil {
			g.Close()
			return nil, errors.Wrap(err1, "open direct netlink")
		}
		g.dconn = dconn
		tv := syscall.NsecToTimeval(int64(nlDirectTimeout))
		err1 = syscall.SetsockoptTimeval(dconn.Fd(), syscall.SOL_SOCKET, syscall.SO_RCVTIMEO, &tv)
		if err1 != nil {
			g.Close()
			return nil, errors.Wrap(err1, "direct netlink SO_RCVTIMEO")
		}
		g.dc = dconn
		if pfcplog.NlEnabled {
			g.dc = &nlLogConn{Conn: dconn}
		}
		g.dbuf = make([]byte, 64*1024)
	}
```

用 `err1` 而不用 `err`，因为 `err` 被上面启动 `mux.Serve()` 的 goroutine 闭包捕获并写入（`gtp5g.go:58-64`，上游原有写法），这里不再碰它。

**`Close`**：加 `if g.dconn != nil { g.dconn.Close() }`。

### 4.2 `forwarder/nlbatch.go`

1. **常量**：加 3.7 节的两个常量；import 加 `time`。
2. **包注释**：补一段，说明批量回复由 main G 从专用 socket 直接读，以及原因（回复在 sendmsg 返回前已入队）。
3. **`flushQueued`**（`nlbatch.go:125-182`）只改发送 socket 和等回复的那段：

```go
	conn := g.nlc // [NLdirect 1207v2] 1207 path: g.client's socket, replies via the Mux
	if g.dc != nil {
		conn = g.dc // main G's own socket, replies read by recvBatch
	}

	var iovs []syscall.Iovec
	for i := range items {
		r := items[i].req
		// r.Commit(g.nlc.TakeSeq()) // [NLdirect 1207v2] original
		r.Commit(conn.TakeSeq())
		...（NLM_F_ACK、对齐不变）
	}
	first, last := ...

	// _, werr := g.nlc.Writev(iovs) // [NLdirect 1207v2] original
	_, werr := conn.Writev(iovs) // the one sendmsg; nlLogConn stamps send_start/send_end
	runtime.KeepAlive(items)
	if werr == nil {
		ch := make(chan struct{})
		h := g.batchHandler(items, first, last, ch)
		if g.dc != nil {
			werr = g.recvBatch(h, ch) // [NLdirect 1207v2]
		} else { // 1207 path
			werr = g.mux.PushHandlerFunc(g.nlc, h)
			if werr == nil {
				<-ch
			}
			g.mux.PopHandler(g.nlc)
		}
	}
	...（之后不变）
```

4. **新增 `recvBatch`**（示意，以实现为准）：

```go
// [NLdirect 1207v2] recvBatch reads one batch's replies from g.dc on the calling
// (PFCP main) goroutine and hands each message to h, until h has seen the ACK
// of the last message and closed ch. gtp5g handles generic netlink inside
// sendmsg, so the replies are already queued when this runs and the first
// recvfrom returns at once. g.dc has SO_RCVTIMEO = nlDirectTimeout: a reply
// that never comes ends the batch with EAGAIN instead of blocking main G.
func (g *Gtp5g) recvBatch(h func(*nl.Msg) bool, ch chan struct{}) error {
	for {
		n, err := g.dc.Read(g.dbuf)
		if err == syscall.EINTR { // with SO_RCVTIMEO set, a signal is not restarted
			continue
		}
		if err != nil {
			return fmt.Errorf("netlink batch recv: %w", err)
		}
		if n >= len(g.dbuf) {
			return fmt.Errorf("netlink batch recv: reply fills the %d-byte buffer", len(g.dbuf))
		}
		b := make([]byte, n) // a GET reply's Body points into b after recvBatch returns
		copy(b, g.dbuf[:n])
		for off := 0; off+syscall.NLMSG_HDRLEN <= len(b); {
			hdr, _, err := nl.DecodeHeader(b[off:])
			if err != nil {
				break
			}
			l := int(hdr.Len)
			if l < syscall.NLMSG_HDRLEN || off+l > len(b) {
				break // malformed: drop the rest of this datagram
			}
			msg, _, err := nl.DecodeMsg(b[off : off+l])
			if err != nil {
				break
			}
			h(msg)
			off += l // same stepping as go-nl's muxEntry.Serve
		}
		select {
		case <-ch:
			return nil
		default:
		}
	}
}
```

### 4.3 不改的地方

- `batchHandler`、`BeginBatch`/`EndBatch`、`queueRule`、`applyActionQueue`/`applyActionDone`、各规则方法：不改。
- 不进批的方法仍通过 `g.client` 走 Mux；开头的 `flushQueued()` 不变。
- `nllog_conn.go`、`pfcplog`、`pfcp` 包、`driver.go`/`empty.go`：不改。

---

## 5. 行为变化汇总

| 项 | 1207（`3a146d3`） | 本计划 |
|---|---|---|
| 批量请求发在哪个 socket | `g.conn` | 专用 socket `g.dconn` |
| 谁读批量回复 | Serve G 读，经 channel 交给 main G | main G 自己 recvfrom |
| 每批的分配 | 64 KiB 缓冲区 + channel + 每条消息一个 `Msg` | 每个数据报一个小 `[]byte`（几十到几百字节）+ channel + `Msg` |
| epoll_ctl | 每批 ADD + DEL | 无 |
| 等不到回复 | main G 永远阻塞 | 1 s 后整批记超时错误，main G 继续 |
| `nl_seq` | `g.conn` 的计数器 | 专用 socket 的计数器 |
| Serve G 的其他工作、不进批的操作、PFCP 响应内容和时机 | — | 不变 |
| fd | — | 多 1 个 |

---

## 6. 预期收益（估算，未验证）

按 1207v1 RQ1600 的 trace 分段估算，单位 µs：

| | ACK 段 | 每个请求合计 |
|---|---|---|
| Est 现在 | 102 | 317 |
| Est 改后 | ~8–12（1 次 recvfrom + 解码 + 回调） | **~225** |
| Mod 现在 | 106 | 248 |
| Mod 改后 | ~12–18（2 次 recvfrom） | **~155** |

- **省掉的：** 64 KiB 分配和 epoll ADD/DEL（约 26 + 数 µs）、等 Serve G 交接（约 25 µs）、被唤醒后等 P（约 35 µs）。
- **main G 容量：** 每个会话（Est + Mod）占 main G 的时间约 565 → ~380 µs，main G 每秒能处理的会话约 1730 → ~2600。到达速率 3441–3647 req/s（RQ1600–2000）时，ρ 约从 1 降到 0.65–0.7，rcvCh 排队应基本消失。
- **GC：** 批量路径不再分配 64 KiB 缓冲区（约占 UPF 分配量的 77%），每轮 GC 次数应从约 20 降到个位数。
- **block profile：** main G 不再阻塞在 channel 上，这部分采样开销（约 6 µs/请求）一起消失。

---

## 7. 验证

**本机（不需要 gtp5g）：**
1. 用 go1.21.8 和 go1.26.0 交叉编译 `NFs/upf/cmd`（linux/amd64，`CGO_ENABLED=0`），`go vet ./...`、`gofmt`；`internal/pfcp` 原有测试通过。
2. 临时单测，在 WSL 里跑，跑完删除（同 1207）：
   - **测试环境：**
     - 用 AF_UNIX `SOCK_SEQPACKET` socketpair（保留数据报边界）模拟内核；
     - `g.dc` 设成包装其中一端的假 Conner，`Read` 用 `syscall.Read`；
     - 对端由一个"假内核" goroutine 读请求、按规则回复，每条回复一个数据报。
   - **成功：** Est 6 条 → 只回最后一条的 ACK，`EndBatch` 返回 nil，只读了 1 次。
   - **失败：** 第 3 条和最后一条分别失败 → 返回 EEXIST，错误记在对应条目上。
   - **Mod：** GET_FAR 数据回复 + 最后一条的 ACK 分两个数据报 → 回调拿到的 FAR 解码正确。
   - **一个数据报里多条消息：** 假内核把错误 ACK 和最后一条 ACK 拼进同一个数据报 → 两条都被处理。
   - **超时：** 假内核不回复，测试里把 `SO_RCVTIMEO` 设成 100 ms → 整批返回 EAGAIN，main G 不卡住。
   - **迟到回复：** 超时那一批的回复在下一批之前到达 → 下一批按 seq 过滤掉，结果只取自己这批的。
   - **畸形数据：** `Len` 超出数据报、`Len < 16` → 不 panic、不死循环。
   - **不进批操作：** 批量之后紧接一个不进批操作（走真 go-nl Mux + `g.conn` 的假 Conner）→ 顺序和结果正确。
   - **开关：** `nlDirectAck = false` 时走 1207 路径，1207 的测试用例照样通过。

**集群（第一次跑完检查，数据放新的 `..._1207v2` 文件夹）：**
1. **PFCP_log UPF rx 行：** 和 1207v1 同样的检查。
   - Est 全部 `nl_n=1, n_msg=6, n_err=0`，Mod 全部 `nl_n=1, n_msg=3, n_err=0`；
   - 1000/1000 会话 accept；
   - UPF 日志里没有 `netlink batch` 错误和超时。
2. **ACK 段：** `UPF_analysis.py` 第 3 张图的 ACK 部分，Est 应约 10 µs、Mod 约 15 µs。
3. **trace：** 用 `split2.py` 分段，P3（send_end→ack_got）里不应再有 `waiting [chan receive]` 和 `runnable after ACK wake`，只剩运行（含 recvfrom）。
4. **内存：** RQ1600 的 allocs 差分里，`Mux.PushHandler` 应基本消失；压测窗口内 gctrace 的 GC 次数明显少于 1207v1 的 19–20 次。
5. **排队和端到端：** RQ1600–2000 的 rcvCh 排队、UPF local、PDU 端到端时延对比 1207v1（13.9/31.3/39.6 ms 和 39.8/55.7/65.2 ms）。

---

## 8. 不在本计划内

- **不进批的操作也改成直接读：** Remove*、UpdateURR/RemoveURR/QueryURR、Session Deletion 仍通过 go-gtp5gnl 的函数走 Mux。它们拿的是 `*gtp5gnl.Client`，而 `Client.Do` 一定经过 Mux，要改就得在 forwarder 里重写这些请求的构建和回复解析。PDU 会话建立的 Est/Mod 用不到它们，以后需要时另做。
- **PFCP 响应的 UDP 发送移出 main G**（每个请求约少占 main G 30–35 µs）：和本计划互相独立。
- **关 trace / profiling / NLlog**（每个请求约 12–15 µs）：做最终性能测量时统一关。
- **改 go-nl 或 gtp5g：** 不需要。

---

## 9. 风险

1. **"回复在 sendmsg 返回前已入队"这一点没在真实 gtp5g 上直接测过。** 依据是读源码（2.1 节）。如果不成立，只是 recvfrom 会阻塞等待：Go 的 sysmon 会把 P 交给别的 M，结果仍然正确，只是收益变小。集群上看第 7 节第 2 项的 ACK 段时间就能知道。
2. **EINTR：** 设了 `SO_RCVTIMEO` 后，信号会让 recvfrom 返回 EINTR，必须重读（3.3 第 2 条）。CPU profile 开着时这种情况会出现，单测不好构造，靠代码审查确认。
3. **超时误判：** 按 2.1 节，正常情况下超时不会触发。如果触发，这一批记成错误，但规则可能已经装上了（只是回复丢了），会出现"日志报错但规则生效"。这只会在内核行为和预期不符时发生，日志里能看到。
4. **main G 在 recvfrom 里阻塞时占住一个系统线程：** 正常情况下 recvfrom 立即返回；异常时最多阻塞 1 s。不会死锁。
5. **本机无法测：** 真实 gtp5g、`-race`（本机没有 cgo）、旧 FAR 含 BUFF 的分支（回调逻辑不变，1207 也没覆盖）。

---

## 10. 实施记录（2026-12-09）

**改动：** `forwarder/gtp5g.go`（结构体 3 个字段、`OpenGtp5g` 开专用 socket、`Close` 关它）、`forwarder/nlbatch.go`（包注释、2 个开关、`flushQueued` 的发送 socket 和等回复那段、新增 `recvBatch`）。全部标 `[NLdirect 1207v2]`，原行以注释保留。

**和第 4 节示意代码的差别：**
- 一个数据报里多条消息时，按 `NLMSG_ALIGN(Len)` 步进（内核 `netlink_rcv_skb` 的步进方式），不是 go-nl 的 `off += Len`。gtp5g 的回复长度本来就 4 字节对齐，两者结果一样。
- `EAGAIN` 单独报成 `netlink batch recv: no reply within 1s: ...`，日志里能直接认出是超时。

**本机验证：**
- go1.21.8、go1.26.0 交叉编译 `./cmd` 通过；`go vet ./internal/forwarder/` 通过；gofmt 无差异；`internal/pfcp` 原有测试通过。
- 临时单测（WSL 跑，跑完已删）9 项全部通过，两个 Go 版本结果相同：Est 6 条成功只读 1 次；第 3 条和最后一条失败记 EEXIST；Mod 的 GET_FAR 回复解码正确，下一批覆盖 `g.dbuf` 后仍正确；一个数据报两条消息；超时 100 ms 返回 EAGAIN 且下一批过滤掉迟到回复；畸形数据（Len 超界、Len < 16、Len = 0、尾部残片）不 panic 不卡；批量后接 RemoveFAR（真 go-nl Mux）顺序为 批量 → Remove → 批量；`g.dc = nil` 时 1207 路径照常；**EINTR：** 用 tgkill 给阻塞在 recvfrom 的线程发 3 次 SIGUSR1，3 次 EINTR 都被重读，批量正常完成（第 9 节风险 2 已覆盖）。
- **没测：** 真 netlink（本机 WSL 是 WSL1，不支持 `NETLINK_GENERIC`，用 nlctrl 测"sendmsg 返回时回复已入队"的用例被跳过）、真 gtp5g、`-race`。第 9 节风险 1 仍要靠集群上第 7 节第 2 项确认。
