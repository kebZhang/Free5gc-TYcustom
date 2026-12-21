package ngap

import (
	"net"
	"time"

	"github.com/free5gc/amf/internal/context"
	"github.com/free5gc/amf/internal/logger"
	"github.com/free5gc/ngap"
	"github.com/free5gc/ngap/ngapType"
	"github.com/free5gc/sctp"
)

// Dispatch handles one NGAP message. recvTime is the SCTP read time of this
// message, threaded explicitly (not via a goroutine-local map) so the NAS layer
// can record it in AMF_log without any global-lock contention.
// [LB 1219] gnbID: the N2 gateway's number of the gNB the message came from, 0
// for a directly connected gNB; the RAN context is (conn, gnbID).
func Dispatch(conn net.Conn, gnbID uint32, msg []byte, recvTime time.Time) {
	amfSelf := context.GetSelf()

	if len(msg) == 0 {
		ran, ok := amfSelf.AmfRanFind(conn, gnbID)
		if !ok {
			logger.NgapLog.Warnf("Connection closed before NGSetup: %v", conn.RemoteAddr())
			return
		}
		ran.Log.Infof("RAN close the connection.")
		ran.Remove()
		return
	}

	pdu, err := ngap.Decoder(msg)
	if err != nil {
		logger.NgapLog.Errorf("NGAP decode error: %+v", err)
		return
	}
	if pdu == nil {
		logger.NgapLog.Error("NGAP Message is nil")
		return
	}

	ran, ok := amfSelf.AmfRanFind(conn, gnbID)
	if !ok {
		isNGSetup := pdu.Present == ngapType.NGAPPDUPresentInitiatingMessage &&
			pdu.InitiatingMessage.ProcedureCode.Value == ngapType.ProcedureCodeNGSetup
		if isNGSetup {
			addr := conn.RemoteAddr()
			if addr == nil {
				logger.NgapLog.Warn("Addr of new NG connection is nil")
				return
			}
			logger.NgapLog.Infof("Create a new NG connection for: %s", addr.String())
			ran = amfSelf.NewAmfRan(conn, gnbID)
		} else {
			logger.NgapLog.Warn("Received non-NGSetup on new connection")
			return
		}
	}

	dispatchMain(ran, pdu, recvTime)
}

func HandleSCTPNotification(conn net.Conn, notification sctp.Notification) {
	amfSelf := context.GetSelf()

	logger.NgapLog.Infof("Handle SCTP Notification[addr: %+v]", conn.RemoteAddr())

	// [LB 1219] Every RAN on this association: one for a direct gNB, all gNBs
	// behind the N2 gateway for its association.
	rans := amfSelf.RansOfConn(conn)
	if len(rans) == 0 {
		logger.NgapLog.Warnf("RAN context has been removed[addr: %+v]", conn.RemoteAddr())
		return
	}
	for _, ran := range rans {
		handleSCTPNotificationOfRan(ran, notification)
	}
}

func handleSCTPNotificationOfRan(ran *context.AmfRan, notification sctp.Notification) {
	switch notification.Type() {
	case sctp.SCTP_ASSOC_CHANGE:
		ran.Log.Infof("SCTP_ASSOC_CHANGE notification")
		event := notification.(*sctp.SCTPAssocChangeEvent)
		switch event.State() {
		case sctp.SCTP_COMM_LOST:
			ran.Log.Infof("SCTP state is SCTP_COMM_LOST, close the connection")
			ran.Remove()
		case sctp.SCTP_SHUTDOWN_COMP:
			ran.Log.Infof("SCTP state is SCTP_SHUTDOWN_COMP, close the connection")
			ran.Remove()
		default:
			ran.Log.Warnf("SCTP state[%+v] is not handled", event.State())
		}
	case sctp.SCTP_SHUTDOWN_EVENT:
		ran.Log.Infof("SCTP_SHUTDOWN_EVENT notification, close the connection")
		ran.Remove()
	default:
		ran.Log.Warnf("Non handled notification type: 0x%x", notification.Type())
	}
}

func HandleSCTPConnError(conn net.Conn) {
	amfSelf := context.GetSelf()

	logger.NgapLog.Infof("Handle SCTP Connection Error[addr: %+v] - remove RAN", conn.RemoteAddr())

	// [LB 1219] every RAN on this association (all gNBs behind the gateway).
	rans := amfSelf.RansOfConn(conn)
	if len(rans) == 0 {
		logger.NgapLog.Warnf("RAN context has been removed[addr: %+v]", conn.RemoteAddr())
		return
	}
	for _, ran := range rans {
		ran.Remove()
	}
}

// HandleGNBDown removes the RAN the N2 gateway reports gone (GNB_DOWN frame).
// [LB 1219] plan 5.4
func HandleGNBDown(conn net.Conn, gnbID uint32) {
	if ran, ok := context.GetSelf().AmfRanFind(conn, gnbID); ok {
		ran.Log.Infof("N2 gateway reports the gNB gone: remove the RAN context")
		ran.Remove()
	}
}
