package pfcplog

// [NLlog 1207] UPF only (the SMF copy of this package has no such file).
//
// Per-netlink-call stamps of one PFCP request, attached to that request's "rx"
// line as "nl_n" and "nl". One entry per gtp5gnl call made on the forwarder's
// main client (g.client):
//
//	rule_setup  the Sess rule method (one PFCP rule IE, e.g. Create FAR) started,
//	            before its IEs are read; all calls of one rule share it (the Mod's
//	            UpdateFAR makes a GetFAR call and then the UpdateFAR call)
//	send_start  just before the sendmsg that carries the netlink request
//	send_end    that sendmsg returned: the kernel has run gtp5g's handler and
//	            queued the ACK on the socket; the main loop has NOT read it yet
//	ack_got     the gtp5gnl function returned to the forwarder: the ACK was read
//	            by go-nl's Mux goroutine, handed to the main loop, which ran again
//
// [NLbatch 1207] With the forwarder's batch mode (forwarder/nlbatch.go) one
// sendmsg carries several netlink messages (all the rules of the request). Such
// a call is one entry with op "Batch": n_msg = messages in the sendmsg, n_err =
// those that failed, nl_seq = the last message's seq, and rule / rule_idx /
// rule_setup = the first rule built since the previous sendmsg. Calls of the
// old one-rule-per-call path have n_msg 1, and the same rule_setup as before.
//
// Everything here runs on the UPF's PFCP main goroutine only (NlBegin/NlTake in
// the main loop, NlRule in the Sess methods the handlers call, NlSeq and
// NlSendStart/NlSendEnd inside go-nl's Client.Do on g.client, NlAckGot in the
// forwarder methods), which is the same single-goroutine assumption go-upf's
// internal/pfcp already makes. So the state below has no lock. Calling any of
// these from another goroutine (e.g. the perio goroutine's psClient) is a race.

import "strconv"

// NlEnabled switches the netlink fields. They ride on the rx line, so they need
// Enabled; call sites test it so they take no clock readings when it is false.
const NlEnabled = Enabled && true // [NLlog 1207] change true to false to turn the netlink fields off

// RuleKind is the Sess method (one PFCP rule IE) that issued the call.
type RuleKind uint8

const (
	RuleNone RuleKind = iota // no Sess rule method before the call (e.g. Sess.Close)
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

// NlOp is the gtp5gnl function that made the netlink call.
type NlOp uint8

const (
	OpNone NlOp = iota // the call returned without ack_got (uninstrumented call site)
	OpCreatePDR
	OpUpdatePDR
	OpRemovePDR
	OpCreateFAR
	OpUpdateFAR
	OpRemoveFAR
	OpCreateQER
	OpUpdateQER
	OpRemoveQER
	OpCreateURR
	OpUpdateURR
	OpRemoveURR
	OpCreateBAR
	OpUpdateBAR
	OpRemoveBAR
	OpGetFAR
	OpGetPDR
	OpGetQER
	OpGetReport
	OpGetMultiReports
	OpBatch // [NLbatch 1207] one sendmsg carrying several rules (forwarder batch mode)
)

// NlCall is one netlink call. Times are UnixNano, 0 = not reached.
type NlCall struct {
	Rule    RuleKind
	Op      NlOp
	Err     bool // the gtp5gnl function returned an error
	RuleIdx int8 // index of the rule within the request, -1 = none
	NlSeq   uint32
	NMsg    uint8 // [NLbatch 1207] netlink messages in this sendmsg (1 on the old path)
	NErr    uint8 // [NLbatch 1207] of those, how many failed

	RuleSetup, SendStart, SendEnd, AckGot int64
}

// nlMax bounds the calls kept per request (Establishment 6, Modification 3).
const nlMax = 32

var cur struct {
	active  bool // between NlBegin and NlTake (one request's handler)
	open    bool // calls[n] is past send_start and has no ack_got yet
	n       int
	over    int
	rule    RuleKind
	ruleIdx int
	ruleAt  int64
	seq     uint32
	// [NLbatch 1207] first rule built since the previous sendmsg (pendAt 0 = none)
	pendRule RuleKind
	pendIdx  int
	pendAt   int64
	calls    [nlMax]NlCall
}

// NlBegin starts collecting for one request; called right before reqDispacher.
func NlBegin() {
	cur.active, cur.open, cur.n, cur.over = true, false, 0, 0
	cur.rule, cur.ruleIdx, cur.ruleAt, cur.seq = RuleNone, -1, 0, 0
	cur.pendAt = 0 // [NLbatch 1207]
}

// NlRule marks the start of building one rule; first line of a Sess rule method.
func NlRule(k RuleKind) {
	if !cur.active {
		return
	}
	cur.rule, cur.ruleIdx, cur.ruleAt = k, cur.ruleIdx+1, Now()
	if cur.pendAt == 0 { // [NLbatch 1207]
		cur.pendRule, cur.pendIdx, cur.pendAt = cur.rule, cur.ruleIdx, cur.ruleAt
	}
}

// NlSeq records the netlink sequence number go-nl's Client.Do took (just
// before its Writev).
func NlSeq(seq int) {
	if cur.active {
		cur.seq = uint32(seq)
	}
}

// NlSendStart is called just before the sendmsg.
func NlSendStart() {
	if !cur.active {
		return
	}
	if cur.open { // the previous call got no ack_got: keep it, with ack_got ""
		cur.n++
		cur.open = false
	}
	if cur.n >= nlMax {
		cur.over++
		return
	}
	c := &cur.calls[cur.n]
	// *c = NlCall{Rule: cur.rule, RuleIdx: int8(cur.ruleIdx), NlSeq: cur.seq, RuleSetup: cur.ruleAt} // [NLbatch 1207] original
	// [NLbatch 1207] the first rule built since the last sendmsg; when none was
	// (Mod's UpdateFAR call after its GetFAR call), the current rule as before
	rule, idx, at := cur.rule, cur.ruleIdx, cur.ruleAt
	if cur.pendAt != 0 {
		rule, idx, at = cur.pendRule, cur.pendIdx, cur.pendAt
		cur.pendAt = 0
	}
	*c = NlCall{Rule: rule, RuleIdx: int8(idx), NlSeq: cur.seq, RuleSetup: at}
	cur.open = true
	c.SendStart = Now() // last, so it is as close to the sendmsg as possible
}

// NlSendEnd is called right after the sendmsg returned.
func NlSendEnd() {
	t := Now()
	if cur.active && cur.open {
		cur.calls[cur.n].SendEnd = t
	}
}

// NlAckGot is called right after a gtp5gnl function on the main client returned.
func NlAckGot(op NlOp, err error) {
	// [NLbatch 1207] one message per call on this path
	nErr := 0
	if err != nil {
		nErr = 1
	}
	NlAckGotN(op, err, 1, nErr)
}

// NlAckGotN [NLbatch 1207] is NlAckGot for a sendmsg that carried nMsg netlink
// messages, nErr of which failed (the forwarder's batch path).
func NlAckGotN(op NlOp, err error, nMsg, nErr int) {
	t := Now()
	if !cur.active || !cur.open {
		return
	}
	c := &cur.calls[cur.n]
	c.AckGot, c.Op, c.Err = t, op, err != nil
	c.NMsg, c.NErr = clampU8(nMsg), clampU8(nErr)
	cur.n++
	cur.open = false
}

func clampU8(v int) uint8 {
	if v > 255 {
		return 255
	}
	if v < 0 {
		return 0
	}
	return uint8(v)
}

// NlTake ends collecting for the request and returns a copy of its calls (one
// small allocation) and how many calls did not fit; called from logRx.
func NlTake() ([]NlCall, int) {
	if !cur.active {
		return nil, 0
	}
	cur.active = false
	if cur.open { // ended without ack_got
		cur.n++
		cur.open = false
	}
	var calls []NlCall
	if cur.n > 0 {
		calls = make([]NlCall, cur.n)
		copy(calls, cur.calls[:cur.n])
	}
	return calls, cur.over
}

// appendNl writes ,"nl_n":N[,"nl_over":M],"nl":[{...},...] for an rx line.
func appendNl(b []byte, r *Record) []byte {
	b = append(b, `,"nl_n":`...)
	b = strconv.AppendInt(b, int64(len(r.Nl)), 10)
	if r.NlOver > 0 {
		b = append(b, `,"nl_over":`...)
		b = strconv.AppendInt(b, int64(r.NlOver), 10)
	}
	b = append(b, `,"nl":[`...)
	for i := range r.Nl {
		c := &r.Nl[i]
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, `{"rule":"`...)
		b = append(b, ruleName(c.Rule)...)
		b = append(b, `","rule_idx":`...)
		b = strconv.AppendInt(b, int64(c.RuleIdx), 10)
		b = append(b, `,"op":"`...)
		b = append(b, opName(c.Op)...)
		b = append(b, `","nl_seq":`...)
		b = strconv.AppendUint(b, uint64(c.NlSeq), 10)
		b = append(b, `,"n_msg":`...) // [NLbatch 1207]
		b = strconv.AppendUint(b, uint64(c.NMsg), 10)
		b = append(b, `,"n_err":`...)
		b = strconv.AppendUint(b, uint64(c.NErr), 10)
		b = appendTime(b, "rule_setup", c.RuleSetup)
		b = appendTime(b, "send_start", c.SendStart)
		b = appendTime(b, "send_end", c.SendEnd)
		b = appendTime(b, "ack_got", c.AckGot)
		b = append(b, `,"err":`...)
		b = strconv.AppendBool(b, c.Err)
		b = append(b, '}')
	}
	return append(b, ']')
}

func ruleName(k RuleKind) string {
	switch k {
	case RuleCreatePDR:
		return "CreatePDR"
	case RuleUpdatePDR:
		return "UpdatePDR"
	case RuleRemovePDR:
		return "RemovePDR"
	case RuleCreateFAR:
		return "CreateFAR"
	case RuleUpdateFAR:
		return "UpdateFAR"
	case RuleRemoveFAR:
		return "RemoveFAR"
	case RuleCreateQER:
		return "CreateQER"
	case RuleUpdateQER:
		return "UpdateQER"
	case RuleRemoveQER:
		return "RemoveQER"
	case RuleCreateURR:
		return "CreateURR"
	case RuleUpdateURR:
		return "UpdateURR"
	case RuleRemoveURR:
		return "RemoveURR"
	case RuleQueryURR:
		return "QueryURR"
	case RuleCreateBAR:
		return "CreateBAR"
	case RuleUpdateBAR:
		return "UpdateBAR"
	case RuleRemoveBAR:
		return "RemoveBAR"
	}
	return ""
}

func opName(o NlOp) string {
	switch o {
	case OpCreatePDR:
		return "CreatePDR"
	case OpUpdatePDR:
		return "UpdatePDR"
	case OpRemovePDR:
		return "RemovePDR"
	case OpCreateFAR:
		return "CreateFAR"
	case OpUpdateFAR:
		return "UpdateFAR"
	case OpRemoveFAR:
		return "RemoveFAR"
	case OpCreateQER:
		return "CreateQER"
	case OpUpdateQER:
		return "UpdateQER"
	case OpRemoveQER:
		return "RemoveQER"
	case OpCreateURR:
		return "CreateURR"
	case OpUpdateURR:
		return "UpdateURR"
	case OpRemoveURR:
		return "RemoveURR"
	case OpCreateBAR:
		return "CreateBAR"
	case OpUpdateBAR:
		return "UpdateBAR"
	case OpRemoveBAR:
		return "RemoveBAR"
	case OpGetFAR:
		return "GetFAR"
	case OpGetPDR:
		return "GetPDR"
	case OpGetQER:
		return "GetQER"
	case OpGetReport:
		return "GetReport"
	case OpGetMultiReports:
		return "GetMultiReports"
	case OpBatch: // [NLbatch 1207]
		return "Batch"
	}
	return ""
}
