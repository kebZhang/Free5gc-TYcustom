package lb

import "encoding/binary"

// The SCTP messages between the N2 gateway and an AMF carry a 21-byte header in
// front of the NGAP PDU (plan 5.2). Both sides use this file, so the layout
// exists only once (plan section 17 C5).
//
//	byte  0     type: FrameNGAP, FrameGNBDown, FrameHello, FrameHelloAck
//	bytes 1-4   gNB number (uint32, big endian); 0 for HELLO / HELLO_ACK
//	bytes 5-12  UE key (uint64, big endian). Uplink: set by the gateway, the AMF
//	            hashes it to a worker without decoding NGAP. Downlink: the
//	            AMF UE NGAP ID, 0 for non-UE messages.
//	bytes 13-20 sequence number (uint64, big endian). Uplink: the gateway's,
//	            downlink: the AMF's. Only for joining the latency logs.
//	bytes 21-   NGAP PDU; HELLO: suggested AMF number (uint32); HELLO_ACK: the
//	            number the AMF uses (uint32); GNB_DOWN: empty.
const FrameHdrLen = 21

// Frame types.
const (
	FrameNGAP     uint8 = 1
	FrameGNBDown  uint8 = 2
	FrameHello    uint8 = 3
	FrameHelloAck uint8 = 4
)

// SCTP payload protocol identifiers, in the byte order free5gc uses.
//
// free5gc/ngap defines PPID = 0x3c000000 and free5gc/sctp hands the value to the
// kernel unchanged, so on a little-endian host the wire carries 0x0000003c = 60.
// PPIDGateway is written the same way: it is 0x54590001 on the wire. Every
// sender and receiver of the gateway frames must use these constants, never a
// plain 60 (plan section 17 C4).
const (
	PPIDNGAP    uint32 = 0x3c000000 // == ngap.PPID, NGAP (60)
	PPIDGateway uint32 = 0x01005954 // 0x54590001 on the wire
)

// FrameHdr is the decoded header.
type FrameHdr struct {
	Type  uint8
	GnbID uint32
	UEKey uint64
	Seq   uint64
}

// PutFrameHdr writes h into b[:FrameHdrLen].
func PutFrameHdr(b []byte, h FrameHdr) {
	_ = b[FrameHdrLen-1]
	b[0] = h.Type
	binary.BigEndian.PutUint32(b[1:5], h.GnbID)
	binary.BigEndian.PutUint64(b[5:13], h.UEKey)
	binary.BigEndian.PutUint64(b[13:21], h.Seq)
}

// ParseFrameHdr reads the header at the start of msg and returns the rest.
func ParseFrameHdr(msg []byte) (FrameHdr, []byte, bool) {
	if len(msg) < FrameHdrLen {
		return FrameHdr{}, nil, false
	}
	return FrameHdr{
		Type:  msg[0],
		GnbID: binary.BigEndian.Uint32(msg[1:5]),
		UEKey: binary.BigEndian.Uint64(msg[5:13]),
		Seq:   binary.BigEndian.Uint64(msg[13:21]),
	}, msg[FrameHdrLen:], true
}

// UE keys (plan 5.3). The AMF only hashes them to a worker; they never decide
// which UE context a message belongs to.

// UEKeyAMF is the key of a message that carries an AMF UE NGAP ID (< 2^40).
func UEKeyAMF(amfUeNgapID int64) uint64 { return uint64(amfUeNgapID) }

// UEKeyRAN is the key of a message that carries only a RAN UE NGAP ID
// (InitialUEMessage): the same RAN id on two gNBs gives two keys.
func UEKeyRAN(gnbID, ranUeNgapID uint32) uint64 {
	return 1<<63 | uint64(gnbID)<<32 | uint64(ranUeNgapID)
}

// UEKeyGNB is the key of a message that belongs to no UE.
func UEKeyGNB(gnbID uint32) uint64 { return uint64(gnbID) }

// AMFRange returns the first and last ID an AMF with number idx hands out for
// AMF UE NGAP IDs and 5G-TMSIs: idx*100000+1 .. idx*100000+99999 (plan D4).
// The gateway finds the AMF again with id / 100000.
const IDsPerAMF = 100000

func AMFRange(idx int) (first, last int64) {
	base := int64(idx) * IDsPerAMF
	return base + 1, base + IDsPerAMF - 1
}

// AMFOf returns the AMF number an AMF UE NGAP ID or a 5G-TMSI belongs to.
func AMFOf(id uint64) int { return int(id / IDsPerAMF) }
