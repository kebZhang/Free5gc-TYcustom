// Package ngaptest builds NGAP messages with free5gc/ngap for the gateway's
// tests ([LB 1219]). Only _test.go files import it.
package ngaptest

import (
	"bytes"

	"github.com/free5gc/aper"
	"github.com/free5gc/ngap"
	"github.com/free5gc/ngap/ngapType"
)

// Encode is ngap.Encoder that panics on error (test input only).
func Encode(p ngapType.NGAPPDU) []byte {
	b, err := ngap.Encoder(p)
	if err != nil {
		panic(err)
	}
	return b
}

// ULI is an NR user location.
func ULI() *ngapType.UserLocationInformation {
	u := &ngapType.UserLocationInformation{Present: ngapType.UserLocationInformationPresentUserLocationInformationNR}
	u.UserLocationInformationNR = new(ngapType.UserLocationInformationNR)
	nr := u.UserLocationInformationNR
	nr.NRCGI.PLMNIdentity.Value = aper.OctetString("\x02\xf8\x39")
	nr.NRCGI.NRCellIdentity.Value = aper.BitString{Bytes: []byte{0, 0, 0, 0, 0x10}, BitLength: 36}
	nr.TAI.PLMNIdentity.Value = aper.OctetString("\x02\xf8\x39")
	nr.TAI.TAC.Value = aper.OctetString("\x00\x00\x01")
	return u
}

func AMFID(v int64) *ngapType.AMFUENGAPID { return &ngapType.AMFUENGAPID{Value: v} }
func RANID(v int64) *ngapType.RANUENGAPID { return &ngapType.RANUENGAPID{Value: v} }
func NAS(n int) *ngapType.NASPDU {
	return &ngapType.NASPDU{Value: aper.OctetString(bytes.Repeat([]byte{0x7e}, n))}
}

func Cause() *ngapType.Cause {
	return &ngapType.Cause{Present: ngapType.CausePresentRadioNetwork,
		RadioNetwork: &ngapType.CauseRadioNetwork{Value: ngapType.CauseRadioNetworkPresentUserInactivity}}
}

func Initiating(proc int64, present int) ngapType.NGAPPDU {
	p := ngapType.NGAPPDU{Present: ngapType.NGAPPDUPresentInitiatingMessage, InitiatingMessage: new(ngapType.InitiatingMessage)}
	p.InitiatingMessage.ProcedureCode.Value = proc
	p.InitiatingMessage.Criticality.Value = ngapType.CriticalityPresentIgnore
	p.InitiatingMessage.Value.Present = present
	return p
}

func Successful(proc int64, present int) ngapType.NGAPPDU {
	p := ngapType.NGAPPDU{Present: ngapType.NGAPPDUPresentSuccessfulOutcome, SuccessfulOutcome: new(ngapType.SuccessfulOutcome)}
	p.SuccessfulOutcome.ProcedureCode.Value = proc
	p.SuccessfulOutcome.Criticality.Value = ngapType.CriticalityPresentReject
	p.SuccessfulOutcome.Value.Present = present
	return p
}

func InitialUEMessage(ran int64, nasLen int, tmsi []byte) ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeInitialUEMessage, ngapType.InitiatingMessagePresentInitialUEMessage)
	m := new(ngapType.InitialUEMessage)
	p.InitiatingMessage.Value.InitialUEMessage = m
	add := func(id int64, v ngapType.InitialUEMessageIEsValue) {
		ie := ngapType.InitialUEMessageIEs{Value: v}
		ie.Id.Value = id
		ie.Criticality.Value = ngapType.CriticalityPresentReject
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.InitialUEMessageIEsValue{Present: ngapType.InitialUEMessageIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	add(ngapType.ProtocolIEIDNASPDU, ngapType.InitialUEMessageIEsValue{Present: ngapType.InitialUEMessageIEsPresentNASPDU, NASPDU: NAS(nasLen)})
	add(ngapType.ProtocolIEIDUserLocationInformation, ngapType.InitialUEMessageIEsValue{Present: ngapType.InitialUEMessageIEsPresentUserLocationInformation, UserLocationInformation: ULI()})
	add(ngapType.ProtocolIEIDRRCEstablishmentCause, ngapType.InitialUEMessageIEsValue{Present: ngapType.InitialUEMessageIEsPresentRRCEstablishmentCause,
		RRCEstablishmentCause: &ngapType.RRCEstablishmentCause{Value: ngapType.RRCEstablishmentCausePresentMoSignalling}})
	if tmsi != nil {
		t := &ngapType.FiveGSTMSI{}
		t.AMFSetID.Value = aper.BitString{Bytes: []byte{0x01, 0x40}, BitLength: 10}
		t.AMFPointer.Value = aper.BitString{Bytes: []byte{0x04}, BitLength: 6}
		t.FiveGTMSI.Value = tmsi
		add(ngapType.ProtocolIEIDFiveGSTMSI, ngapType.InitialUEMessageIEsValue{Present: ngapType.InitialUEMessageIEsPresentFiveGSTMSI, FiveGSTMSI: t})
	}
	add(ngapType.ProtocolIEIDUEContextRequest, ngapType.InitialUEMessageIEsValue{Present: ngapType.InitialUEMessageIEsPresentUEContextRequest,
		UEContextRequest: &ngapType.UEContextRequest{Value: ngapType.UEContextRequestPresentRequested}})
	return p
}

func UplinkNASTransport(amf, ran int64) ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeUplinkNASTransport, ngapType.InitiatingMessagePresentUplinkNASTransport)
	m := new(ngapType.UplinkNASTransport)
	p.InitiatingMessage.Value.UplinkNASTransport = m
	add := func(id int64, v ngapType.UplinkNASTransportIEsValue) {
		ie := ngapType.UplinkNASTransportIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	add(ngapType.ProtocolIEIDAMFUENGAPID, ngapType.UplinkNASTransportIEsValue{Present: ngapType.UplinkNASTransportIEsPresentAMFUENGAPID, AMFUENGAPID: AMFID(amf)})
	add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.UplinkNASTransportIEsValue{Present: ngapType.UplinkNASTransportIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	add(ngapType.ProtocolIEIDNASPDU, ngapType.UplinkNASTransportIEsValue{Present: ngapType.UplinkNASTransportIEsPresentNASPDU, NASPDU: NAS(80)})
	add(ngapType.ProtocolIEIDUserLocationInformation, ngapType.UplinkNASTransportIEsValue{Present: ngapType.UplinkNASTransportIEsPresentUserLocationInformation, UserLocationInformation: ULI()})
	return p
}

func InitialContextSetupResponse(amf, ran int64) ngapType.NGAPPDU {
	p := Successful(ngapType.ProcedureCodeInitialContextSetup, ngapType.SuccessfulOutcomePresentInitialContextSetupResponse)
	m := new(ngapType.InitialContextSetupResponse)
	p.SuccessfulOutcome.Value.InitialContextSetupResponse = m
	add := func(id int64, v ngapType.InitialContextSetupResponseIEsValue) {
		ie := ngapType.InitialContextSetupResponseIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	add(ngapType.ProtocolIEIDAMFUENGAPID, ngapType.InitialContextSetupResponseIEsValue{Present: ngapType.InitialContextSetupResponseIEsPresentAMFUENGAPID, AMFUENGAPID: AMFID(amf)})
	add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.InitialContextSetupResponseIEsValue{Present: ngapType.InitialContextSetupResponseIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	list := &ngapType.PDUSessionResourceSetupListCxtRes{}
	list.List = append(list.List, ngapType.PDUSessionResourceSetupItemCxtRes{PDUSessionID: ngapType.PDUSessionID{Value: 1},
		PDUSessionResourceSetupResponseTransfer: bytes.Repeat([]byte{0x11}, 200)})
	add(ngapType.ProtocolIEIDPDUSessionResourceSetupListCxtRes, ngapType.InitialContextSetupResponseIEsValue{
		Present: ngapType.InitialContextSetupResponseIEsPresentPDUSessionResourceSetupListCxtRes, PDUSessionResourceSetupListCxtRes: list})
	return p
}

func UEContextReleaseRequest(amf, ran int64) ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeUEContextReleaseRequest, ngapType.InitiatingMessagePresentUEContextReleaseRequest)
	m := new(ngapType.UEContextReleaseRequest)
	p.InitiatingMessage.Value.UEContextReleaseRequest = m
	add := func(id int64, v ngapType.UEContextReleaseRequestIEsValue) {
		ie := ngapType.UEContextReleaseRequestIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	add(ngapType.ProtocolIEIDAMFUENGAPID, ngapType.UEContextReleaseRequestIEsValue{Present: ngapType.UEContextReleaseRequestIEsPresentAMFUENGAPID, AMFUENGAPID: AMFID(amf)})
	add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.UEContextReleaseRequestIEsValue{Present: ngapType.UEContextReleaseRequestIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	add(ngapType.ProtocolIEIDCause, ngapType.UEContextReleaseRequestIEsValue{Present: ngapType.UEContextReleaseRequestIEsPresentCause, Cause: Cause()})
	return p
}

func UEContextReleaseComplete(amf, ran int64) ngapType.NGAPPDU {
	p := Successful(ngapType.ProcedureCodeUEContextRelease, ngapType.SuccessfulOutcomePresentUEContextReleaseComplete)
	m := new(ngapType.UEContextReleaseComplete)
	p.SuccessfulOutcome.Value.UEContextReleaseComplete = m
	add := func(id int64, v ngapType.UEContextReleaseCompleteIEsValue) {
		ie := ngapType.UEContextReleaseCompleteIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	add(ngapType.ProtocolIEIDAMFUENGAPID, ngapType.UEContextReleaseCompleteIEsValue{Present: ngapType.UEContextReleaseCompleteIEsPresentAMFUENGAPID, AMFUENGAPID: AMFID(amf)})
	add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.UEContextReleaseCompleteIEsValue{Present: ngapType.UEContextReleaseCompleteIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	add(ngapType.ProtocolIEIDUserLocationInformation, ngapType.UEContextReleaseCompleteIEsValue{Present: ngapType.UEContextReleaseCompleteIEsPresentUserLocationInformation, UserLocationInformation: ULI()})
	return p
}

func PDUSessionResourceSetupResponse(amf, ran int64) ngapType.NGAPPDU {
	p := Successful(ngapType.ProcedureCodePDUSessionResourceSetup, ngapType.SuccessfulOutcomePresentPDUSessionResourceSetupResponse)
	m := new(ngapType.PDUSessionResourceSetupResponse)
	p.SuccessfulOutcome.Value.PDUSessionResourceSetupResponse = m
	add := func(id int64, v ngapType.PDUSessionResourceSetupResponseIEsValue) {
		ie := ngapType.PDUSessionResourceSetupResponseIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	add(ngapType.ProtocolIEIDAMFUENGAPID, ngapType.PDUSessionResourceSetupResponseIEsValue{Present: ngapType.PDUSessionResourceSetupResponseIEsPresentAMFUENGAPID, AMFUENGAPID: AMFID(amf)})
	add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.PDUSessionResourceSetupResponseIEsValue{Present: ngapType.PDUSessionResourceSetupResponseIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	list := &ngapType.PDUSessionResourceSetupListSURes{}
	for i := int64(1); i <= 3; i++ {
		list.List = append(list.List, ngapType.PDUSessionResourceSetupItemSURes{PDUSessionID: ngapType.PDUSessionID{Value: i},
			PDUSessionResourceSetupResponseTransfer: bytes.Repeat([]byte{0x22}, 40)})
	}
	add(ngapType.ProtocolIEIDPDUSessionResourceSetupListSURes, ngapType.PDUSessionResourceSetupResponseIEsValue{
		Present: ngapType.PDUSessionResourceSetupResponseIEsPresentPDUSessionResourceSetupListSURes, PDUSessionResourceSetupListSURes: list})
	return p
}

func NGSetupRequest() ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeNGSetup, ngapType.InitiatingMessagePresentNGSetupRequest)
	m := new(ngapType.NGSetupRequest)
	p.InitiatingMessage.Value.NGSetupRequest = m
	add := func(id int64, v ngapType.NGSetupRequestIEsValue) {
		ie := ngapType.NGSetupRequestIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	g := &ngapType.GlobalRANNodeID{Present: ngapType.GlobalRANNodeIDPresentGlobalGNBID, GlobalGNBID: new(ngapType.GlobalGNBID)}
	g.GlobalGNBID.PLMNIdentity.Value = aper.OctetString("\x02\xf8\x39")
	g.GlobalGNBID.GNBID.Present = ngapType.GNBIDPresentGNBID
	g.GlobalGNBID.GNBID.GNBID = &aper.BitString{Bytes: []byte{0x45, 0x46, 0x47}, BitLength: 24}
	add(ngapType.ProtocolIEIDGlobalRANNodeID, ngapType.NGSetupRequestIEsValue{Present: ngapType.NGSetupRequestIEsPresentGlobalRANNodeID, GlobalRANNodeID: g})
	add(ngapType.ProtocolIEIDRANNodeName, ngapType.NGSetupRequestIEsValue{Present: ngapType.NGSetupRequestIEsPresentRANNodeName, RANNodeName: &ngapType.RANNodeName{Value: "PacketRusher"}})
	ta := &ngapType.SupportedTAList{}
	item := ngapType.SupportedTAItem{}
	item.TAC.Value = aper.OctetString("\x00\x00\x01")
	pl := ngapType.BroadcastPLMNItem{}
	pl.PLMNIdentity.Value = aper.OctetString("\x02\xf8\x39")
	pl.TAISliceSupportList.List = append(pl.TAISliceSupportList.List, ngapType.SliceSupportItem{SNSSAI: ngapType.SNSSAI{SST: ngapType.SST{Value: aper.OctetString("\x01")}}})
	item.BroadcastPLMNList.List = append(item.BroadcastPLMNList.List, pl)
	ta.List = append(ta.List, item)
	add(ngapType.ProtocolIEIDSupportedTAList, ngapType.NGSetupRequestIEsValue{Present: ngapType.NGSetupRequestIEsPresentSupportedTAList, SupportedTAList: ta})
	add(ngapType.ProtocolIEIDDefaultPagingDRX, ngapType.NGSetupRequestIEsValue{Present: ngapType.NGSetupRequestIEsPresentDefaultPagingDRX, DefaultPagingDRX: &ngapType.PagingDRX{Value: ngapType.PagingDRXPresentV128}})
	return p
}

func ErrorIndication(amf, ran int64) ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeErrorIndication, ngapType.InitiatingMessagePresentErrorIndication)
	m := new(ngapType.ErrorIndication)
	p.InitiatingMessage.Value.ErrorIndication = m
	add := func(id int64, v ngapType.ErrorIndicationIEsValue) {
		ie := ngapType.ErrorIndicationIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	if amf >= 0 {
		add(ngapType.ProtocolIEIDAMFUENGAPID, ngapType.ErrorIndicationIEsValue{Present: ngapType.ErrorIndicationIEsPresentAMFUENGAPID, AMFUENGAPID: AMFID(amf)})
	}
	if ran >= 0 {
		add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.ErrorIndicationIEsValue{Present: ngapType.ErrorIndicationIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	}
	add(ngapType.ProtocolIEIDCause, ngapType.ErrorIndicationIEsValue{Present: ngapType.ErrorIndicationIEsPresentCause, Cause: Cause()})
	return p
}

// Unsuccessful builds an unsuccessfulOutcome PDU without a body.
func Unsuccessful(proc int64, present int) ngapType.NGAPPDU {
	p := ngapType.NGAPPDU{Present: ngapType.NGAPPDUPresentUnsuccessfulOutcome, UnsuccessfulOutcome: new(ngapType.UnsuccessfulOutcome)}
	p.UnsuccessfulOutcome.ProcedureCode.Value = proc
	p.UnsuccessfulOutcome.Criticality.Value = ngapType.CriticalityPresentReject
	p.UnsuccessfulOutcome.Value.Present = present
	return p
}

// NGSetupResponse is the AMF's answer to NGSetupRequest (AMF name only).
func NGSetupResponse() ngapType.NGAPPDU {
	p := Successful(ngapType.ProcedureCodeNGSetup, ngapType.SuccessfulOutcomePresentNGSetupResponse)
	p.SuccessfulOutcome.Value.NGSetupResponse = new(ngapType.NGSetupResponse)
	ie := ngapType.NGSetupResponseIEs{Value: ngapType.NGSetupResponseIEsValue{Present: ngapType.NGSetupResponseIEsPresentAMFName,
		AMFName: &ngapType.AMFName{Value: "AMF"}}}
	ie.Id.Value = ngapType.ProtocolIEIDAMFName
	p.SuccessfulOutcome.Value.NGSetupResponse.ProtocolIEs.List = append(p.SuccessfulOutcome.Value.NGSetupResponse.ProtocolIEs.List, ie)
	return p
}

// NGSetupFailure carries only a cause.
func NGSetupFailure() ngapType.NGAPPDU {
	p := Unsuccessful(ngapType.ProcedureCodeNGSetup, ngapType.UnsuccessfulOutcomePresentNGSetupFailure)
	p.UnsuccessfulOutcome.Value.NGSetupFailure = new(ngapType.NGSetupFailure)
	ie := ngapType.NGSetupFailureIEs{Value: ngapType.NGSetupFailureIEsValue{Present: ngapType.NGSetupFailureIEsPresentCause, Cause: Cause()}}
	ie.Id.Value = ngapType.ProtocolIEIDCause
	p.UnsuccessfulOutcome.Value.NGSetupFailure.ProtocolIEs.List = append(p.UnsuccessfulOutcome.Value.NGSetupFailure.ProtocolIEs.List, ie)
	return p
}

// DownlinkNASTransport carries the two UE ids and a NAS PDU.
func DownlinkNASTransport(amf, ran int64) ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeDownlinkNASTransport, ngapType.InitiatingMessagePresentDownlinkNASTransport)
	m := new(ngapType.DownlinkNASTransport)
	p.InitiatingMessage.Value.DownlinkNASTransport = m
	add := func(id int64, v ngapType.DownlinkNASTransportIEsValue) {
		ie := ngapType.DownlinkNASTransportIEs{Value: v}
		ie.Id.Value = id
		m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	}
	add(ngapType.ProtocolIEIDAMFUENGAPID, ngapType.DownlinkNASTransportIEsValue{Present: ngapType.DownlinkNASTransportIEsPresentAMFUENGAPID, AMFUENGAPID: AMFID(amf)})
	add(ngapType.ProtocolIEIDRANUENGAPID, ngapType.DownlinkNASTransportIEsValue{Present: ngapType.DownlinkNASTransportIEsPresentRANUENGAPID, RANUENGAPID: RANID(ran)})
	add(ngapType.ProtocolIEIDNASPDU, ngapType.DownlinkNASTransportIEsValue{Present: ngapType.DownlinkNASTransportIEsPresentNASPDU, NASPDU: NAS(60)})
	return p
}

// AMFStatusIndication is what an exiting free5gc AMF sends to every RAN; the
// body is left empty, the gateway only reads the first two bytes.
func AMFStatusIndication() ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeAMFStatusIndication, ngapType.InitiatingMessagePresentAMFStatusIndication)
	p.InitiatingMessage.Value.AMFStatusIndication = new(ngapType.AMFStatusIndication)
	return p
}

// OverloadStart without IEs.
func OverloadStart() ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeOverloadStart, ngapType.InitiatingMessagePresentOverloadStart)
	p.InitiatingMessage.Value.OverloadStart = new(ngapType.OverloadStart)
	return p
}

// NGReset (either side may start it) with a cause and reset-all.
func NGReset() ngapType.NGAPPDU {
	p := Initiating(ngapType.ProcedureCodeNGReset, ngapType.InitiatingMessagePresentNGReset)
	m := new(ngapType.NGReset)
	p.InitiatingMessage.Value.NGReset = m
	ie := ngapType.NGResetIEs{Value: ngapType.NGResetIEsValue{Present: ngapType.NGResetIEsPresentCause, Cause: Cause()}}
	ie.Id.Value = ngapType.ProtocolIEIDCause
	m.ProtocolIEs.List = append(m.ProtocolIEs.List, ie)
	return p
}

// NGResetAcknowledge without IEs: a non-UE reply.
func NGResetAcknowledge() ngapType.NGAPPDU {
	p := Successful(ngapType.ProcedureCodeNGReset, ngapType.SuccessfulOutcomePresentNGResetAcknowledge)
	p.SuccessfulOutcome.Value.NGResetAcknowledge = new(ngapType.NGResetAcknowledge)
	return p
}
