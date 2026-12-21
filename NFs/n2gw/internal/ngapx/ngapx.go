// Package ngapx reads the few fields of an NGAP PDU the N2 gateway routes by,
// straight from the APER bytes ([LB 1219], modify_plan/LB_plan_1219.md 5.6 P1).
//
// A full ngap.Decoder pass builds the whole message tree and allocates per IE;
// with one gNB the gateway has a single uplink reader goroutine, so that would
// become the new bottleneck. ParseLight instead walks the ProtocolIE container
// and decodes only AMF-UE-NGAP-ID, RAN-UE-NGAP-ID and FiveG-S-TMSI, skipping
// every other IE by its open-type length. It allocates nothing. Whatever it
// cannot read (a fragmented length of 16 KiB or more, an extension alternative,
// a malformed message) goes to the full decoder (Parse reports full=true, the
// gateway counts it as full_decode in N2GW_log).
//
// The layout walked (X.691 ALIGNED, as free5gc/aper encodes NGAP):
//
//	NGAP-PDU         byte 0: extension bit, 2-bit CHOICE index (PDU type), padding
//	procedureCode    byte 1: INTEGER (0..255), one aligned octet
//	criticality      byte 2: 2 bits + padding (the open type's length is aligned)
//	value            open type: length determinant, then the message:
//	  message        1 byte: extension bit + padding (no OPTIONAL components)
//	  IE count       2 bytes: SEQUENCE (SIZE (0..65535)) OF, two aligned octets
//	  each IE        id (2 bytes), criticality (1 byte incl. padding),
//	                 open type: length determinant, then the IE value
//
// The tests encode real messages with free5gc/ngap and check that this walk
// and the full decode agree.
package ngapx

import (
	"reflect"

	"github.com/free5gc/ngap"
	"github.com/free5gc/ngap/ngapType"
)

// PDU types: the index of the NGAP-PDU CHOICE.
const (
	Initiating   uint8 = 0
	Successful   uint8 = 1
	Unsuccessful uint8 = 2
)

// Procedure codes the gateway looks at (ngapType.ProcedureCode*; checked by a test).
const (
	ProcAMFConfigurationUpdate uint8 = 0
	ProcAMFStatusIndication    uint8 = 1
	ProcErrorIndication        uint8 = 9
	ProcInitialUEMessage       uint8 = 15
	ProcNGReset                uint8 = 20
	ProcNGSetup                uint8 = 21
	ProcOverloadStart          uint8 = 22
	ProcOverloadStop           uint8 = 23
	ProcRANConfigurationUpdate uint8 = 35
)

// ProtocolIE-IDs read by the parser (ngapType.ProtocolIEID*; checked by a test).
const (
	ieAMFUENGAPID       = 10
	ieFiveGSTMSI        = 26
	ieRANUENGAPID       = 85
	ieSourceAMFUENGAPID = 100 // PathSwitchRequest: the UE's AMF UE NGAP ID at its AMF
)

// Info is what the gateway routes an uplink message by.
type Info struct {
	PDU        uint8 // Initiating, Successful, Unsuccessful
	Proc       uint8
	HasAMFUeID bool
	HasRANUeID bool
	HasTMSI    bool
	AMFUeID    uint64 // AMF-UE-NGAP-ID (Source-AMF-UE-NGAP-ID in a PathSwitchRequest)
	RANUeID    uint32
	TMSI       uint32 // the 5G-TMSI of FiveG-S-TMSI, big endian as on the wire
}

// Head returns the PDU type and procedure code from the first two bytes. The
// downlink path looks at nothing else (plan 5.4).
func Head(b []byte) (pdu, proc uint8, ok bool) {
	if len(b) < 2 || b[0]&0x80 != 0 {
		return 0, 0, false
	}
	pdu = (b[0] >> 5) & 0x3
	if pdu > Unsuccessful {
		return 0, 0, false
	}
	return pdu, b[1], true
}

// Parse reads b with ParseLight and, when that fails, with the full decoder.
// full: the full decoder was needed. ok: false when neither could read b.
func Parse(b []byte) (info Info, full, ok bool) {
	if info, ok = ParseLight(b); ok {
		return info, false, true
	}
	info, ok = ParseFull(b)
	return info, true, ok
}

// ParseLight is the allocation-free walk described in the package comment.
// false: b is not something it can read; nothing about b is known then.
func ParseLight(b []byte) (Info, bool) {
	var info Info
	pdu, proc, ok := Head(b)
	if !ok || len(b) < 4 {
		return info, false
	}
	info.PDU, info.Proc = pdu, proc
	n, off, ok := openLen(b, 3)
	if !ok || off+n > len(b) {
		return info, false
	}
	c := b[off : off+n]
	if len(c) < 3 {
		return info, false
	}
	count := int(c[1])<<8 | int(c[2])
	p := 3
	for i := 0; i < count; i++ {
		if p+3 > len(c) {
			return info, false
		}
		id := int(c[p])<<8 | int(c[p+1])
		vl, vo, ok := openLen(c, p+3)
		if !ok || vo+vl > len(c) {
			return info, false
		}
		v := c[vo : vo+vl]
		switch id {
		case ieAMFUENGAPID, ieSourceAMFUENGAPID:
			// INTEGER (0..2^40-1): 3-bit octet count - 1, then the aligned octets.
			x, ok := lengthPrefixedUint(v, 3, 5)
			if !ok {
				return info, false
			}
			info.AMFUeID, info.HasAMFUeID = x, true
		case ieRANUENGAPID:
			// INTEGER (0..2^32-1): 2-bit octet count - 1, then the aligned octets.
			x, ok := lengthPrefixedUint(v, 2, 4)
			if !ok {
				return info, false
			}
			info.RANUeID, info.HasRANUeID = uint32(x), true
		case ieFiveGSTMSI:
			// Extensible SEQUENCE: extension bit, 1 OPTIONAL bit (iE-Extensions),
			// AMFSetID BIT STRING (SIZE(10)), AMFPointer BIT STRING (SIZE(6)) =
			// 18 bits, then FiveG-TMSI OCTET STRING (SIZE(4)) aligned at byte 3.
			if len(v) < 7 || v[0]&0x80 != 0 {
				return info, false
			}
			info.TMSI = uint32(v[3])<<24 | uint32(v[4])<<16 | uint32(v[5])<<8 | uint32(v[6])
			info.HasTMSI = true
		}
		p = vo + vl
	}
	return info, true
}

// openLen reads an aligned length determinant at b[off]: n bytes follow at next.
// Fragmented lengths (16 KiB and more) are refused; the full decoder takes them.
func openLen(b []byte, off int) (n, next int, ok bool) {
	if off >= len(b) {
		return 0, 0, false
	}
	x := b[off]
	switch {
	case x&0x80 == 0:
		return int(x), off + 1, true
	case x&0xC0 == 0x80:
		if off+1 >= len(b) {
			return 0, 0, false
		}
		return int(x&0x3F)<<8 | int(b[off+1]), off + 2, true
	}
	return 0, 0, false
}

// lengthPrefixedUint decodes a constrained INTEGER whose range needs more than
// two octets: the octet count minus one in the top bits bits of v[0], then that
// many aligned octets, big endian.
func lengthPrefixedUint(v []byte, bits uint, maxOctets int) (uint64, bool) {
	if len(v) < 2 {
		return 0, false
	}
	k := int(v[0]>>(8-bits)) + 1
	if k > maxOctets || 1+k > len(v) {
		return 0, false
	}
	var x uint64
	for _, o := range v[1 : 1+k] {
		x = x<<8 | uint64(o)
	}
	return x, true
}

// ParseFull decodes b with ngap.Decoder and pulls the same fields out of the
// tree. It allocates; it only runs when ParseLight failed (and in the tests).
func ParseFull(b []byte) (Info, bool) {
	pdu, err := ngap.Decoder(b)
	if err != nil || pdu == nil {
		return Info{}, false
	}
	return FromPDU(pdu)
}

// FromPDU extracts Info from a decoded PDU.
//
// Every free5gc ngapType CHOICE is a struct whose field 0 is Present and whose
// field number Present holds the chosen alternative, and every message is a
// struct with ProtocolIEs.List of {Id, Criticality, Value CHOICE}; the walk
// relies only on that, so one function covers all procedures.
func FromPDU(p *ngapType.NGAPPDU) (Info, bool) {
	var info Info
	var val reflect.Value
	switch p.Present {
	case ngapType.NGAPPDUPresentInitiatingMessage:
		if p.InitiatingMessage == nil {
			return info, false
		}
		info.PDU, info.Proc = Initiating, uint8(p.InitiatingMessage.ProcedureCode.Value)
		val = reflect.ValueOf(&p.InitiatingMessage.Value).Elem()
	case ngapType.NGAPPDUPresentSuccessfulOutcome:
		if p.SuccessfulOutcome == nil {
			return info, false
		}
		info.PDU, info.Proc = Successful, uint8(p.SuccessfulOutcome.ProcedureCode.Value)
		val = reflect.ValueOf(&p.SuccessfulOutcome.Value).Elem()
	case ngapType.NGAPPDUPresentUnsuccessfulOutcome:
		if p.UnsuccessfulOutcome == nil {
			return info, false
		}
		info.PDU, info.Proc = Unsuccessful, uint8(p.UnsuccessfulOutcome.ProcedureCode.Value)
		val = reflect.ValueOf(&p.UnsuccessfulOutcome.Value).Elem()
	default:
		return info, false
	}
	msg, ok := chosen(val)
	if !ok {
		return info, true // a procedure ngapType has no body for: no IDs
	}
	list := msg.FieldByName("ProtocolIEs")
	if !list.IsValid() {
		return info, true
	}
	if list = list.FieldByName("List"); !list.IsValid() || list.Kind() != reflect.Slice {
		return info, true
	}
	for i := 0; i < list.Len(); i++ {
		ie := list.Index(i)
		idv := ie.FieldByName("Id")
		v := ie.FieldByName("Value")
		if !idv.IsValid() || !v.IsValid() {
			continue
		}
		e, ok := chosen(v)
		if !ok {
			continue
		}
		switch idv.FieldByName("Value").Int() {
		case ieAMFUENGAPID, ieSourceAMFUENGAPID:
			if x := e.FieldByName("Value"); x.IsValid() && x.Kind() == reflect.Int64 {
				info.AMFUeID, info.HasAMFUeID = uint64(x.Int()), true
			}
		case ieRANUENGAPID:
			if x := e.FieldByName("Value"); x.IsValid() && x.Kind() == reflect.Int64 {
				info.RANUeID, info.HasRANUeID = uint32(x.Int()), true
			}
		case ieFiveGSTMSI:
			if t, ok := e.Interface().(ngapType.FiveGSTMSI); ok && len(t.FiveGTMSI.Value) == 4 {
				v := t.FiveGTMSI.Value
				info.TMSI = uint32(v[0])<<24 | uint32(v[1])<<16 | uint32(v[2])<<8 | uint32(v[3])
				info.HasTMSI = true
			}
		}
	}
	return info, true
}

// chosen returns the struct a free5gc CHOICE value points at.
func chosen(choice reflect.Value) (reflect.Value, bool) {
	if choice.Kind() != reflect.Struct || choice.NumField() < 2 || choice.Field(0).Kind() != reflect.Int {
		return reflect.Value{}, false
	}
	i := int(choice.Field(0).Int())
	if i <= 0 || i >= choice.NumField() {
		return reflect.Value{}, false
	}
	f := choice.Field(i)
	if f.Kind() != reflect.Ptr || f.IsNil() {
		return reflect.Value{}, false
	}
	return f.Elem(), true
}
