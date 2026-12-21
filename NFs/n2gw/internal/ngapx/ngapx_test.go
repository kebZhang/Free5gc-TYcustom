package ngapx

import (
	"testing"

	"github.com/free5gc/ngap/ngapType"

	"tycustom.local/n2gw/internal/ngaptest"
)

func encode(t *testing.T, p ngapType.NGAPPDU) []byte {
	t.Helper()
	return ngaptest.Encode(p)
}

// ---- tests -------------------------------------------------------------------

func TestConstantsMatchNgapType(t *testing.T) {
	for _, c := range []struct {
		ours uint8
		want int64
	}{
		{ProcAMFConfigurationUpdate, ngapType.ProcedureCodeAMFConfigurationUpdate},
		{ProcAMFStatusIndication, ngapType.ProcedureCodeAMFStatusIndication},
		{ProcErrorIndication, ngapType.ProcedureCodeErrorIndication},
		{ProcInitialUEMessage, ngapType.ProcedureCodeInitialUEMessage},
		{ProcNGReset, ngapType.ProcedureCodeNGReset},
		{ProcNGSetup, ngapType.ProcedureCodeNGSetup},
		{ProcOverloadStart, ngapType.ProcedureCodeOverloadStart},
		{ProcOverloadStop, ngapType.ProcedureCodeOverloadStop},
		{ProcRANConfigurationUpdate, ngapType.ProcedureCodeRANConfigurationUpdate},
	} {
		if int64(c.ours) != c.want {
			t.Errorf("procedure code %d, ngapType says %d", c.ours, c.want)
		}
	}
	for _, c := range []struct{ ours, want int64 }{
		{ieAMFUENGAPID, ngapType.ProtocolIEIDAMFUENGAPID},
		{ieRANUENGAPID, ngapType.ProtocolIEIDRANUENGAPID},
		{ieFiveGSTMSI, ngapType.ProtocolIEIDFiveGSTMSI},
		{ieSourceAMFUENGAPID, ngapType.ProtocolIEIDSourceAMFUENGAPID},
	} {
		if c.ours != c.want {
			t.Errorf("IE id %d, ngapType says %d", c.ours, c.want)
		}
	}
}

func TestLightEqualsFull(t *testing.T) {
	tmsi := []byte{0x00, 0x03, 0x0d, 0x45} // 200005: AMF number 2
	cases := []struct {
		name string
		pdu  ngapType.NGAPPDU
		want Info
	}{
		{"InitialUEMessage", ngaptest.InitialUEMessage(7, 50, nil),
			Info{PDU: Initiating, Proc: 15, HasRANUeID: true, RANUeID: 7}},
		{"InitialUEMessage+5G-S-TMSI", ngaptest.InitialUEMessage(1<<20, 300, tmsi),
			Info{PDU: Initiating, Proc: 15, HasRANUeID: true, RANUeID: 1 << 20, HasTMSI: true, TMSI: 200005}},
		{"UplinkNASTransport", ngaptest.UplinkNASTransport(100001, 1),
			Info{PDU: Initiating, Proc: 46, HasAMFUeID: true, AMFUeID: 100001, HasRANUeID: true, RANUeID: 1}},
		{"InitialContextSetupResponse", ngaptest.InitialContextSetupResponse(1<<40-1, 1<<32-1),
			Info{PDU: Successful, Proc: 14, HasAMFUeID: true, AMFUeID: 1<<40 - 1, HasRANUeID: true, RANUeID: 1<<32 - 1}},
		{"UEContextReleaseRequest", ngaptest.UEContextReleaseRequest(0, 256),
			Info{PDU: Initiating, Proc: 42, HasAMFUeID: true, AMFUeID: 0, HasRANUeID: true, RANUeID: 256}},
		{"UEContextReleaseComplete", ngaptest.UEContextReleaseComplete(300000, 3),
			Info{PDU: Successful, Proc: 41, HasAMFUeID: true, AMFUeID: 300000, HasRANUeID: true, RANUeID: 3}},
		{"PDUSessionResourceSetupResponse", ngaptest.PDUSessionResourceSetupResponse(100002, 5),
			Info{PDU: Successful, Proc: 29, HasAMFUeID: true, AMFUeID: 100002, HasRANUeID: true, RANUeID: 5}},
		{"NGSetupRequest", ngaptest.NGSetupRequest(),
			Info{PDU: Initiating, Proc: 21}},
		{"ErrorIndication+ids", ngaptest.ErrorIndication(200003, 9),
			Info{PDU: Initiating, Proc: 9, HasAMFUeID: true, AMFUeID: 200003, HasRANUeID: true, RANUeID: 9}},
		{"ErrorIndication", ngaptest.ErrorIndication(-1, -1),
			Info{PDU: Initiating, Proc: 9}},
	}
	for _, c := range cases {
		b := encode(t, c.pdu)
		light, ok := ParseLight(b)
		if !ok {
			t.Errorf("%s: light parse failed on % x", c.name, b)
			continue
		}
		full, ok := ParseFull(b)
		if !ok {
			t.Errorf("%s: full decode failed", c.name)
			continue
		}
		if light != full || light != c.want {
			t.Errorf("%s:\n light %+v\n full  %+v\n want  %+v", c.name, light, full, c.want)
		}
		if info, usedFull, ok := Parse(b); !ok || usedFull || info != c.want {
			t.Errorf("%s: Parse = %+v full=%v ok=%v", c.name, info, usedFull, ok)
		}
		pdu, proc, ok := Head(b)
		if !ok || pdu != c.want.PDU || proc != c.want.Proc {
			t.Errorf("%s: Head = %d %d %v", c.name, pdu, proc, ok)
		}
		if n := testing.AllocsPerRun(100, func() { ParseLight(b) }); n != 0 {
			t.Errorf("%s: ParseLight allocates %.0f times", c.name, n)
		}
	}
}

// A NAS PDU of 20000 bytes needs a fragmented length determinant, which the
// light parser refuses: Parse must fall back to the full decoder and still get
// the IDs right.
func TestFallbackToFullDecode(t *testing.T) {
	b := encode(t, ngaptest.InitialUEMessage(42, 20000, []byte{0, 1, 0x86, 0xa1}))
	if _, ok := ParseLight(b); ok {
		t.Fatal("light parser accepted a fragmented length")
	}
	info, full, ok := Parse(b)
	want := Info{PDU: Initiating, Proc: 15, HasRANUeID: true, RANUeID: 42, HasTMSI: true, TMSI: 100001}
	if !ok || !full || info != want {
		t.Fatalf("Parse = %+v full=%v ok=%v", info, full, ok)
	}
}

func TestGarbage(t *testing.T) {
	good := encode(t, ngaptest.UplinkNASTransport(100001, 1))
	for i := 0; i < len(good); i++ {
		// Every truncation must be refused or parsed, never panic.
		ParseLight(good[:i])
	}
	if _, _, ok := Parse([]byte{0xff, 0xff, 0xff}); ok {
		t.Fatal("garbage accepted")
	}
}

func TestHeadDownlink(t *testing.T) {
	if pdu, proc, ok := Head(ngaptest.Encode(ngaptest.NGSetupResponse())); !ok || pdu != Successful || proc != ProcNGSetup {
		t.Fatalf("NGSetupResponse head %d %d %v", pdu, proc, ok)
	}
	if pdu, proc, ok := Head(ngaptest.Encode(ngaptest.NGSetupFailure())); !ok || pdu != Unsuccessful || proc != ProcNGSetup {
		t.Fatalf("NGSetupFailure head %d %d %v", pdu, proc, ok)
	}
	if pdu, proc, ok := Head(ngaptest.Encode(ngaptest.AMFStatusIndication())); !ok || pdu != Initiating || proc != ProcAMFStatusIndication {
		t.Fatalf("AMFStatusIndication head %d %d %v", pdu, proc, ok)
	}
}
