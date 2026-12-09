package forwarder

import (
	"fmt"
	"net"
	"sync"
	"syscall"
	"time"
	"unsafe"

	"github.com/hashicorp/go-version"
	"github.com/khirono/go-nl"
	"github.com/pkg/errors"
	"github.com/sirupsen/logrus"
	"github.com/wmnsk/go-pfcp/ie"

	"github.com/free5gc/go-gtp5gnl"
	"github.com/free5gc/go-upf/internal/forwarder/buffnetlink"
	"github.com/free5gc/go-upf/internal/forwarder/perio"
	"github.com/free5gc/go-upf/internal/gtpv1"
	"github.com/free5gc/go-upf/internal/logger"
	"github.com/free5gc/go-upf/internal/pfcplog" // [NLlog 1207]
	"github.com/free5gc/go-upf/internal/report"
	"github.com/free5gc/go-upf/pkg/factory"
	logger_util "github.com/free5gc/util/logger"
)

const (
	expectedMinGtp5gVersion string = "0.8.6"
	expectedMaxGtp5gVersion string = "0.9.0"
)

type Gtp5g struct {
	mux      *nl.Mux
	link     *Gtp5gLink
	conn     *nl.Conn
	psConn   *nl.Conn
	client   *gtp5gnl.Client
	psClient *gtp5gnl.Client
	bsnl     *buffnetlink.Server
	ps       *perio.Server
	log      *logrus.Entry

	nlc   nl.Conner // [NLbatch 1207] the Conner of g.client (nlLogConn when NLlog is on); the batch path sends on it
	batch *nlBatch  // [NLbatch 1207] non-nil between BeginBatch and EndBatch (main goroutine only)

	dconn *nl.Conn  // [NLdirect 1207v2] main G's own genl socket for the batch path; never registered with the Mux
	dc    nl.Conner // [NLdirect 1207v2] dconn, wrapped in nlLogConn when NLlog is on; nil = batch replies via the Mux
	dbuf  []byte    // [NLdirect 1207v2] receive buffer of dc, allocated once
}

func OpenGtp5g(wg *sync.WaitGroup, addr string, mtu uint32) (*Gtp5g, error) {
	g := &Gtp5g{
		log: logger.FwderLog.WithField(logger_util.FieldCategory, "Gtp5g"),
	}

	mux, err := nl.NewMux()
	if err != nil {
		return nil, errors.Wrap(err, "new Mux")
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		err = mux.Serve()
		if err != nil {
			g.log.Warnf("mux Serve err: %+v", err)
		}
	}()
	g.mux = mux

	link, err := OpenGtp5gLink(mux, addr, mtu, g.log)
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "open link")
	}
	g.link = link

	conn, err := nl.Open(syscall.NETLINK_GENERIC)
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "open netlink")
	}
	g.conn = conn

	c, err := gtp5gnl.NewClient(conn, mux)
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "new client")
	}
	g.client = c

	psConn, err := nl.Open(syscall.NETLINK_GENERIC)
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "open ps netlink")
	}
	g.psConn = psConn

	psc, err := gtp5gnl.NewClient(psConn, mux)
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "new ps client")
	}
	g.psClient = psc

	err = g.checkVersion()
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "version mismatch")
	}

	bsnl, err := buffnetlink.OpenServer(wg, c.Client, mux)
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "open buff(netlink) server")
	}
	g.bsnl = bsnl

	// [NLlog 1207] from here on, calls on g.client go through nlLogConn, which
	// stamps send_start/send_end of every netlink call for the PFCP_log rx line.
	// checkVersion already ran; bsnl keeps the plain *nl.Client it was given above.
	g.nlc = conn // [NLbatch 1207]
	if pfcplog.NlEnabled {
		// c.Client = nl.NewClient(&nlLogConn{Conn: conn}, mux) // [NLbatch 1207] original; the wrapper is now kept in g.nlc
		lc := &nlLogConn{Conn: conn}
		c.Client = nl.NewClient(lc, mux)
		g.nlc = lc
	}

	// [NLdirect 1207v2] main G's own generic netlink socket for the batch path
	// (modify_plan/UPF_mainGdirectACK_plan_1207v2.md). It is not registered with the
	// Mux: flushQueued sends the batch on it and reads the replies on main G.
	// err1, not err: err is written by the mux.Serve goroutine above.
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

	ps, err := perio.OpenServer(wg)
	if err != nil {
		g.Close()
		return nil, errors.Wrap(err, "open perio server")
	}
	g.ps = ps

	g.log.Infof("Forwarder started")
	return g, nil
}

func (g *Gtp5g) Close() {
	if g.conn != nil {
		g.conn.Close()
	}
	if g.psConn != nil {
		g.psConn.Close()
	}
	if g.dconn != nil { // [NLdirect 1207v2]
		g.dconn.Close()
	}
	if g.link != nil {
		g.link.Close()
	}
	if g.mux != nil {
		g.mux.Close()
	}
	if g.bsnl != nil {
		g.bsnl.Close()
	}
	if g.ps != nil {
		g.ps.Close()
	}
}

func (g *Gtp5g) checkVersion() error {
	// get gtp5g version
	gtp5gVer, err := gtp5gnl.GetVersion(g.client)
	if err != nil {
		return err
	}

	// compare version
	expMinVer, err := version.NewVersion(expectedMinGtp5gVersion)
	if err != nil {
		return errors.Wrapf(err, "parse expectedMinGtp5gVersion err")
	}
	expMaxVer, err := version.NewVersion(expectedMaxGtp5gVersion)
	if err != nil {
		return errors.Wrapf(err, "parse expectedMaxGtp5gVersion err")
	}
	nowVer, err := version.NewVersion(gtp5gVer)
	if err != nil {
		return errors.Wrapf(err, "Unable to parse gtp5g version(%s)", gtp5gVer)
	}
	if nowVer.LessThan(expMinVer) || nowVer.GreaterThanOrEqual(expMaxVer) {
		return errors.Errorf(
			"gtp5g version(%v) should be %s <= verion < %s , please update it",
			nowVer, expectedMinGtp5gVersion, expectedMaxGtp5gVersion)
	}

	return nil
}

func (g *Gtp5g) Link() *Gtp5gLink {
	return g.link
}

func (g *Gtp5g) newFlowDesc(s string, swapSrcDst bool) (nl.AttrList, error) {
	var attrs nl.AttrList
	fd, err := ParseFlowDesc(s)
	if err != nil {
		return nil, err
	}
	if swapSrcDst {
		fd.Src, fd.Dst = fd.Dst, fd.Src
		fd.SrcPorts, fd.DstPorts = fd.DstPorts, fd.SrcPorts
	}
	switch fd.Action {
	case "permit":
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.FLOW_DESCRIPTION_ACTION,
			Value: nl.AttrU8(gtp5gnl.SDF_FILTER_PERMIT),
		})
	default:
		return nil, fmt.Errorf("not support action %v", fd.Action)
	}
	switch fd.Dir {
	case "in":
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.FLOW_DESCRIPTION_DIRECTION,
			Value: nl.AttrU8(gtp5gnl.SDF_FILTER_IN),
		})
	case "out":
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.FLOW_DESCRIPTION_DIRECTION,
			Value: nl.AttrU8(gtp5gnl.SDF_FILTER_OUT),
		})
	default:
		return nil, fmt.Errorf("not support dir %v", fd.Dir)
	}
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.FLOW_DESCRIPTION_PROTOCOL,
		Value: nl.AttrU8(fd.Proto),
	})
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.FLOW_DESCRIPTION_SRC_IPV4,
		Value: nl.AttrBytes(fd.Src.IP),
	})
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.FLOW_DESCRIPTION_SRC_MASK,
		Value: nl.AttrBytes(fd.Src.Mask),
	})
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.FLOW_DESCRIPTION_DEST_IPV4,
		Value: nl.AttrBytes(fd.Dst.IP),
	})
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.FLOW_DESCRIPTION_DEST_MASK,
		Value: nl.AttrBytes(fd.Dst.Mask),
	})
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.FLOW_DESCRIPTION_SRC_PORT,
		Value: nl.AttrBytes(convertSlice(fd.SrcPorts)),
	})
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.FLOW_DESCRIPTION_DEST_PORT,
		Value: nl.AttrBytes(convertSlice(fd.DstPorts)),
	})
	return attrs, nil
}

func convertSlice(ports [][]uint16) []byte {
	b := make([]byte, len(ports)*4)
	off := 0
	for _, p := range ports {
		x := (*uint32)(unsafe.Pointer(&b[off]))
		switch len(p) {
		case 1:
			*x = uint32(p[0])<<16 | uint32(p[0])
		case 2:
			*x = uint32(p[0])<<16 | uint32(p[1])
		}
		off += 4
	}
	return b
}

func (g *Gtp5g) newSdfFilter(i *ie.IE, srcIf uint8) (nl.AttrList, error) {
	var attrs nl.AttrList

	v, err := i.SDFFilter()
	if err != nil {
		return nil, err
	}

	if v.HasFD() {
		swapSrcDst := (srcIf == ie.SrcInterfaceAccess)
		fd, err := g.newFlowDesc(v.FlowDescription, swapSrcDst)
		if err != nil {
			return nil, err
		}
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.SDF_FILTER_FLOW_DESCRIPTION,
			Value: fd,
		})
	}
	if v.HasTTC() {
		// TODO:
		// v.ToSTrafficClass string
		x := uint16(29)
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.SDF_FILTER_TOS_TRAFFIC_CLASS,
			Value: nl.AttrU16(x),
		})
	}
	if v.HasSPI() {
		// TODO:
		// v.SecurityParameterIndex string
		x := uint32(30)
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.SDF_FILTER_SECURITY_PARAMETER_INDEX,
			Value: nl.AttrU32(x),
		})
	}
	if v.HasFL() {
		// TODO:
		// v.FlowLabel string
		x := uint32(31)
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.SDF_FILTER_FLOW_LABEL,
			Value: nl.AttrU32(x),
		})
	}
	if v.HasBID() {
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.SDF_FILTER_SDF_FILTER_ID,
			Value: nl.AttrU32(v.SDFFilterID),
		})
	}

	return attrs, nil
}

func (g *Gtp5g) newPdi(i *ie.IE) (nl.AttrList, error) {
	var attrs nl.AttrList

	ies, err := i.PDI()
	if err != nil {
		return nil, err
	}

	var srcIf uint8
	var sdfIEs []*ie.IE
	for _, x := range ies {
		switch x.Type {
		case ie.SourceInterface:
			v, err := x.SourceInterface()
			if err != nil {
				break
			}
			srcIf = v
		case ie.FTEID:
			v, err := x.FTEID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type: gtp5gnl.PDI_F_TEID,
				Value: nl.AttrList{
					{
						Type:  gtp5gnl.F_TEID_I_TEID,
						Value: nl.AttrU32(v.TEID),
					},
					{
						Type:  gtp5gnl.F_TEID_GTPU_ADDR_IPV4,
						Value: nl.AttrBytes(v.IPv4Address),
					},
				},
			})
		case ie.NetworkInstance:
		case ie.UEIPAddress:
			v, err := x.UEIPAddress()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDI_UE_ADDR_IPV4,
				Value: nl.AttrBytes(v.IPv4Address),
			})
		case ie.SDFFilter:
			sdfIEs = append(sdfIEs, x)
		case ie.ApplicationID:
		}
	}

	for _, x := range sdfIEs {
		v, err := g.newSdfFilter(x, srcIf)
		if err == nil {
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDI_SDF_FILTER,
				Value: v,
			})
		}
	}

	return attrs, nil
}

func (g *Gtp5g) CreatePDR(lSeid uint64, req *ie.IE) error {
	var pdrid uint64
	var attrs []nl.Attr

	ies, err := req.CreatePDR()
	if err != nil {
		return err
	}

	for _, i := range ies {
		switch i.Type {
		case ie.PDRID:
			v, err := i.PDRID()
			if err != nil {
				break
			}
			pdrid = uint64(v)
		case ie.Precedence:
			v, err := i.Precedence()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_PRECEDENCE,
				Value: nl.AttrU32(v),
			})
		case ie.PDI:
			v, err := g.newPdi(i)
			if err != nil {
				break
			}
			if v != nil {
				attrs = append(attrs, nl.Attr{
					Type:  gtp5gnl.PDR_PDI,
					Value: v,
				})
			}
		case ie.OuterHeaderRemoval:
			v, err := i.OuterHeaderRemovalDescription()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_OUTER_HEADER_REMOVAL,
				Value: nl.AttrU8(v),
			})
			// ignore GTPUExternsionHeaderDeletion
		case ie.FARID:
			v, err := i.FARID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_FAR_ID,
				Value: nl.AttrU32(v),
			})
		case ie.QERID:
			v, err := i.QERID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_QER_ID,
				Value: nl.AttrU32(v),
			})
		case ie.URRID:
			v, err := i.URRID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_URR_ID,
				Value: nl.AttrU32(v),
			})
		}
	}

	// TODO:
	// Not in 3GPP spec, just used for routing
	// var roleAddrIpv4 net.IP
	// roleAddrIpv4 = net.IPv4(34, 35, 36, 37)
	// pdr.RoleAddrIpv4 = &roleAddrIpv4

	// TODO:
	// Not in 3GPP spec, just used for buffering
	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.PDR_UNIX_SOCKET_PATH,
		Value: nl.AttrString(gtp5gnl.PdrAddrForNetlink),
	})

	oid := gtp5gnl.OID{lSeid, pdrid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpCreatePDR, gtp5gnl.CMD_ADD_PDR, syscall.NLM_F_EXCL,
			nl.Attr{Type: gtp5gnl.PDR_ID, Value: nl.AttrU16(pdrid)}, gtp5gnl.PDR_SEID, oid, attrs)
	}
	// return gtp5gnl.CreatePDROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.CreatePDROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpCreatePDR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) UpdatePDR(lSeid uint64, req *ie.IE) error {
	var pdrid uint64
	var attrs []nl.Attr

	ies, err := req.UpdatePDR()
	if err != nil {
		return err
	}

	for _, i := range ies {
		switch i.Type {
		case ie.PDRID:
			v, err := i.PDRID()
			if err != nil {
				break
			}
			pdrid = uint64(v)
		case ie.Precedence:
			v, err := i.Precedence()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_PRECEDENCE,
				Value: nl.AttrU32(v),
			})
		case ie.PDI:
			v, err := g.newPdi(i)
			if err != nil {
				break
			}
			if v != nil {
				attrs = append(attrs, nl.Attr{
					Type:  gtp5gnl.PDR_PDI,
					Value: v,
				})
			}
		case ie.OuterHeaderRemoval:
			v, err := i.OuterHeaderRemovalDescription()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_OUTER_HEADER_REMOVAL,
				Value: nl.AttrU8(v),
			})
			// ignore GTPUExternsionHeaderDeletion
		case ie.FARID:
			v, err := i.FARID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_FAR_ID,
				Value: nl.AttrU32(v),
			})
		case ie.QERID:
			v, err := i.QERID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_QER_ID,
				Value: nl.AttrU32(v),
			})
		case ie.URRID:
			v, err := i.URRID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.PDR_URR_ID,
				Value: nl.AttrU32(v),
			})
		}
	}

	oid := gtp5gnl.OID{lSeid, pdrid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpUpdatePDR, gtp5gnl.CMD_ADD_PDR, syscall.NLM_F_REPLACE,
			nl.Attr{Type: gtp5gnl.PDR_ID, Value: nl.AttrU16(pdrid)}, gtp5gnl.PDR_SEID, oid, attrs)
	}
	// return gtp5gnl.UpdatePDROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.UpdatePDROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpUpdatePDR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) RemovePDR(lSeid uint64, req *ie.IE) error {
	_ = g.flushQueued() // [NLbatch 1207] queued rules reach the kernel first, in call order
	v, err := req.PDRID()
	if err != nil {
		return errors.New("not found PDRID")
	}
	oid := gtp5gnl.OID{lSeid, uint64(v)}
	// return gtp5gnl.RemovePDROID(g.client, g.link.link, oid) // [NLlog 1207] original
	nlErr := gtp5gnl.RemovePDROID(g.client, g.link.link, oid)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpRemovePDR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) newForwardingParameter(ies []*ie.IE) (nl.AttrList, error) {
	var attrs nl.AttrList

	for _, x := range ies {
		switch x.Type {
		case ie.DestinationInterface:
		case ie.NetworkInstance:
		case ie.OuterHeaderCreation:
			v, err := x.OuterHeaderCreation()
			if err != nil {
				break
			}
			var hc nl.AttrList
			hc = append(hc, nl.Attr{
				Type:  gtp5gnl.OUTER_HEADER_CREATION_DESCRIPTION,
				Value: nl.AttrU16(v.OuterHeaderCreationDescription),
			})
			if x.HasTEID() {
				hc = append(hc, nl.Attr{
					Type:  gtp5gnl.OUTER_HEADER_CREATION_O_TEID,
					Value: nl.AttrU32(v.TEID),
				})
				// GTPv1-U port
				hc = append(hc, nl.Attr{
					Type:  gtp5gnl.OUTER_HEADER_CREATION_PORT,
					Value: nl.AttrU16(factory.UpfGtpDefaultPort),
				})
			} else {
				hc = append(hc, nl.Attr{
					Type:  gtp5gnl.OUTER_HEADER_CREATION_PORT,
					Value: nl.AttrU16(v.PortNumber),
				})
			}
			if x.HasIPv4() {
				hc = append(hc, nl.Attr{
					Type:  gtp5gnl.OUTER_HEADER_CREATION_PEER_ADDR_IPV4,
					Value: nl.AttrBytes(v.IPv4Address),
				})
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.FORWARDING_PARAMETER_OUTER_HEADER_CREATION,
				Value: hc,
			})
		case ie.ForwardingPolicy:
			v, err := x.ForwardingPolicyIdentifier()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.FORWARDING_PARAMETER_FORWARDING_POLICY,
				Value: nl.AttrString(v),
			})
		case ie.PFCPSMReqFlags:
			v, err := x.PFCPSMReqFlags()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.FORWARDING_PARAMETER_PFCPSM_REQ_FLAGS,
				Value: nl.AttrU8(v),
			})
		}
	}

	return attrs, nil
}

func (g *Gtp5g) CreateFAR(lSeid uint64, req *ie.IE) error {
	var farid uint64
	var attrs []nl.Attr

	ies, err := req.CreateFAR()
	if err != nil {
		return err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.FARID:
			v, err := i.FARID()
			if err != nil {
				return err
			}
			farid = uint64(v)
		case ie.ApplyAction:
			b, err := i.ApplyAction()
			if err != nil {
				return err
			}
			var act report.ApplyAction
			err = act.Unmarshal(b)
			if err != nil {
				return err
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.FAR_APPLY_ACTION,
				Value: nl.AttrU16(act.Flags),
			})
		case ie.ForwardingParameters:
			xs, err := i.ForwardingParameters()
			if err != nil {
				return err
			}
			v, err := g.newForwardingParameter(xs)
			if err != nil {
				break
			}
			if v != nil {
				attrs = append(attrs, nl.Attr{
					Type:  gtp5gnl.FAR_FORWARDING_PARAMETER,
					Value: v,
				})
			}
		case ie.BARID:
			v, err := i.BARID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.FAR_BAR_ID,
				Value: nl.AttrU8(v),
			})
		}
	}

	oid := gtp5gnl.OID{lSeid, farid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpCreateFAR, gtp5gnl.CMD_ADD_FAR, syscall.NLM_F_EXCL,
			nl.Attr{Type: gtp5gnl.FAR_ID, Value: nl.AttrU32(farid)}, gtp5gnl.FAR_SEID, oid, attrs)
	}
	// return gtp5gnl.CreateFAROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.CreateFAROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpCreateFAR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) UpdateFAR(lSeid uint64, req *ie.IE) error {
	var farid uint64
	var attrs []nl.Attr

	ies, err := req.UpdateFAR()
	if err != nil {
		return err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.FARID:
			v, err := i.FARID()
			if err != nil {
				return err
			}
			farid = uint64(v)
		case ie.ApplyAction:
			b, err := i.ApplyAction()
			if err != nil {
				return err
			}
			var act report.ApplyAction
			err = act.Unmarshal(b)
			if err != nil {
				return err
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.FAR_APPLY_ACTION,
				Value: nl.AttrU16(act.Flags),
			})
			// g.applyAction(lSeid, int(farid), act) // [NLbatch 1207] original
			if g.batch != nil && nlBatchGetFAR { // [NLbatch 1207] GetFAR queued ahead of this UpdateFAR
				g.applyActionQueue(lSeid, int(farid), act)
			} else {
				_ = g.flushQueued() // no-op unless batching with nlBatchGetFAR off
				g.applyAction(lSeid, int(farid), act)
			}
		case ie.UpdateForwardingParameters:
			xs, err := i.UpdateForwardingParameters()
			if err != nil {
				return err
			}
			v, err := g.newForwardingParameter(xs)
			if err != nil {
				break
			}
			if v != nil {
				attrs = append(attrs, nl.Attr{
					Type:  gtp5gnl.FAR_FORWARDING_PARAMETER,
					Value: v,
				})
			}
		case ie.BARID:
			v, err := i.BARID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.FAR_BAR_ID,
				Value: nl.AttrU8(v),
			})
		}
	}

	oid := gtp5gnl.OID{lSeid, farid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpUpdateFAR, gtp5gnl.CMD_ADD_FAR, syscall.NLM_F_REPLACE,
			nl.Attr{Type: gtp5gnl.FAR_ID, Value: nl.AttrU32(farid)}, gtp5gnl.FAR_SEID, oid, attrs)
	}
	// return gtp5gnl.UpdateFAROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.UpdateFAROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpUpdateFAR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) RemoveFAR(lSeid uint64, req *ie.IE) error {
	_ = g.flushQueued() // [NLbatch 1207] queued rules reach the kernel first, in call order
	v, err := req.FARID()
	if err != nil {
		return errors.New("not found FARID")
	}
	oid := gtp5gnl.OID{lSeid, uint64(v)}
	// return gtp5gnl.RemoveFAROID(g.client, g.link.link, oid) // [NLlog 1207] original
	nlErr := gtp5gnl.RemoveFAROID(g.client, g.link.link, oid)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpRemoveFAR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) CreateQER(lSeid uint64, req *ie.IE) error {
	var qerid uint64
	var attrs []nl.Attr

	ies, err := req.CreateQER()
	if err != nil {
		return err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.QERID:
			// M
			v, err := i.QERID()
			if err != nil {
				break
			}
			qerid = uint64(v)
		case ie.QERCorrelationID:
			// C
			v, err := i.QERCorrelationID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_CORR_ID,
				Value: nl.AttrU32(v),
			})
		case ie.GateStatus:
			// M
			v, err := i.GateStatus()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_GATE,
				Value: nl.AttrU8(v),
			})
		case ie.MBR:
			// C
			ul, err := i.MBRUL()
			if err != nil {
				break
			}
			dl, err := i.MBRDL()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type: gtp5gnl.QER_MBR,
				Value: nl.AttrList{
					{
						Type:  gtp5gnl.QER_MBR_UL_HIGH32,
						Value: nl.AttrU32(ul >> 8),
					},
					{
						Type:  gtp5gnl.QER_MBR_UL_LOW8,
						Value: nl.AttrU8(ul),
					},
					{
						Type:  gtp5gnl.QER_MBR_DL_HIGH32,
						Value: nl.AttrU32(dl >> 8),
					},
					{
						Type:  gtp5gnl.QER_MBR_DL_LOW8,
						Value: nl.AttrU8(dl),
					},
				},
			})
		case ie.GBR:
			// C
			ul, err := i.GBRUL()
			if err != nil {
				break
			}
			dl, err := i.GBRDL()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type: gtp5gnl.QER_GBR,
				Value: nl.AttrList{
					{
						Type:  gtp5gnl.QER_GBR_UL_HIGH32,
						Value: nl.AttrU32(ul >> 8),
					},
					{
						Type:  gtp5gnl.QER_GBR_UL_LOW8,
						Value: nl.AttrU8(ul),
					},
					{
						Type:  gtp5gnl.QER_GBR_DL_HIGH32,
						Value: nl.AttrU32(dl >> 8),
					},
					{
						Type:  gtp5gnl.QER_GBR_DL_LOW8,
						Value: nl.AttrU8(dl),
					},
				},
			})
		case ie.QFI:
			// C
			v, err := i.QFI()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_QFI,
				Value: nl.AttrU8(v),
			})
		case ie.RQI:
			// C
			v, err := i.RQI()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_RQI,
				Value: nl.AttrU8(v),
			})
		case ie.PagingPolicyIndicator:
			// C
			v, err := i.PagingPolicyIndicator()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_PPI,
				Value: nl.AttrU8(v),
			})
		}
	}

	oid := gtp5gnl.OID{lSeid, qerid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpCreateQER, gtp5gnl.CMD_ADD_QER, syscall.NLM_F_EXCL,
			nl.Attr{Type: gtp5gnl.QER_ID, Value: nl.AttrU32(qerid)}, gtp5gnl.QER_SEID, oid, attrs)
	}
	// return gtp5gnl.CreateQEROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.CreateQEROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpCreateQER, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) UpdateQER(lSeid uint64, req *ie.IE) error {
	var qerid uint64
	var attrs []nl.Attr

	ies, err := req.UpdateQER()
	if err != nil {
		return err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.QERID:
			// M
			v, err := i.QERID()
			if err != nil {
				break
			}
			qerid = uint64(v)
		case ie.QERCorrelationID:
			// C
			v, err := i.QERCorrelationID()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_CORR_ID,
				Value: nl.AttrU32(v),
			})
		case ie.GateStatus:
			// M
			v, err := i.GateStatus()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_GATE,
				Value: nl.AttrU8(v),
			})
		case ie.MBR:
			// C
			ul, err := i.MBRUL()
			if err != nil {
				break
			}
			dl, err := i.MBRDL()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type: gtp5gnl.QER_MBR,
				Value: nl.AttrList{
					{
						Type:  gtp5gnl.QER_MBR_UL_HIGH32,
						Value: nl.AttrU32(ul >> 8),
					},
					{
						Type:  gtp5gnl.QER_MBR_UL_LOW8,
						Value: nl.AttrU8(ul),
					},
					{
						Type:  gtp5gnl.QER_MBR_DL_HIGH32,
						Value: nl.AttrU32(dl >> 8),
					},
					{
						Type:  gtp5gnl.QER_MBR_DL_LOW8,
						Value: nl.AttrU8(dl),
					},
				},
			})
		case ie.GBR:
			// C
			ul, err := i.GBRUL()
			if err != nil {
				break
			}
			dl, err := i.GBRDL()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type: gtp5gnl.QER_GBR,
				Value: nl.AttrList{
					{
						Type:  gtp5gnl.QER_GBR_UL_HIGH32,
						Value: nl.AttrU32(ul >> 8),
					},
					{
						Type:  gtp5gnl.QER_GBR_UL_LOW8,
						Value: nl.AttrU8(ul),
					},
					{
						Type:  gtp5gnl.QER_GBR_DL_HIGH32,
						Value: nl.AttrU32(dl >> 8),
					},
					{
						Type:  gtp5gnl.QER_GBR_DL_LOW8,
						Value: nl.AttrU8(dl),
					},
				},
			})
		case ie.QFI:
			// C
			v, err := i.QFI()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_QFI,
				Value: nl.AttrU8(v),
			})
		case ie.RQI:
			// C
			v, err := i.RQI()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_RQI,
				Value: nl.AttrU8(v),
			})
		case ie.PagingPolicyIndicator:
			// C
			v, err := i.PagingPolicyIndicator()
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.QER_PPI,
				Value: nl.AttrU8(v),
			})
		}
	}

	oid := gtp5gnl.OID{lSeid, qerid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpUpdateQER, gtp5gnl.CMD_ADD_QER, syscall.NLM_F_REPLACE,
			nl.Attr{Type: gtp5gnl.QER_ID, Value: nl.AttrU32(qerid)}, gtp5gnl.QER_SEID, oid, attrs)
	}
	// return gtp5gnl.UpdateQEROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.UpdateQEROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpUpdateQER, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) RemoveQER(lSeid uint64, req *ie.IE) error {
	_ = g.flushQueued() // [NLbatch 1207] queued rules reach the kernel first, in call order
	v, err := req.QERID()
	if err != nil {
		return errors.New("not found QERID")
	}
	oid := gtp5gnl.OID{lSeid, uint64(v)}
	// return gtp5gnl.RemoveQEROID(g.client, g.link.link, oid) // [NLlog 1207] original
	nlErr := gtp5gnl.RemoveQEROID(g.client, g.link.link, oid)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpRemoveQER, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) newVolumeThreshold(i *ie.IE) (nl.AttrList, error) {
	var attrs nl.AttrList

	v, err := i.VolumeThreshold()
	if err != nil {
		return nil, err
	}

	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.URR_VOLUME_THRESHOLD_FLAG,
		Value: nl.AttrU8(v.Flags),
	})
	if v.HasTOVOL() {
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.URR_VOLUME_THRESHOLD_TOVOL,
			Value: nl.AttrU64(v.TotalVolume),
		})
	}
	if v.HasULVOL() {
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.URR_VOLUME_THRESHOLD_UVOL,
			Value: nl.AttrU64(v.UplinkVolume),
		})
	}
	if v.HasDLVOL() {
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.URR_VOLUME_THRESHOLD_DVOL,
			Value: nl.AttrU64(v.DownlinkVolume),
		})
	}

	return attrs, nil
}

func (g *Gtp5g) newVolumeQuota(i *ie.IE) (nl.AttrList, error) {
	var attrs nl.AttrList

	v, err := i.VolumeQuota()
	if err != nil {
		return nil, err
	}

	attrs = append(attrs, nl.Attr{
		Type:  gtp5gnl.URR_VOLUME_QUOTA_FLAG,
		Value: nl.AttrU8(v.Flags),
	})
	if v.HasTOVOL() {
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.URR_VOLUME_QUOTA_TOVOL,
			Value: nl.AttrU64(v.TotalVolume),
		})
	}
	if v.HasULVOL() {
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.URR_VOLUME_QUOTA_UVOL,
			Value: nl.AttrU64(v.UplinkVolume),
		})
	}
	if v.HasDLVOL() {
		attrs = append(attrs, nl.Attr{
			Type:  gtp5gnl.URR_VOLUME_QUOTA_DVOL,
			Value: nl.AttrU64(v.DownlinkVolume),
		})
	}

	return attrs, nil
}

func (g *Gtp5g) CreateURR(lSeid uint64, req *ie.IE) error {
	var urrid uint32
	var measureMethod uint8
	var rptTrig report.ReportingTrigger
	var measurePeriod time.Duration
	var attrs []nl.Attr

	ies, err := req.CreateURR()
	if err != nil {
		return err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.URRID:
			urrid, err = i.URRID()
			if err != nil {
				return err
			}
		case ie.MeasurementMethod:
			measureMethod, err = i.MeasurementMethod()
			if err != nil {
				return err
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_MEASUREMENT_METHOD,
				Value: nl.AttrU8(measureMethod),
			})
		case ie.ReportingTriggers:
			var v []byte
			v, err = i.ReportingTriggers()
			if err != nil {
				return err
			}
			err = rptTrig.Unmarshal(v)
			if err != nil {
				return err
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_REPORTING_TRIGGER,
				Value: nl.AttrU32(rptTrig.Flags),
			})
		case ie.MeasurementPeriod:
			measurePeriod, err = i.MeasurementPeriod()
			if err != nil {
				return err
			}
			if measurePeriod <= 0 {
				return errors.New("invalid measurement period")
			}
			// TODO: convert time.Duration -> ?
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_MEASUREMENT_PERIOD,
				Value: nl.AttrU32(measurePeriod),
			})
		case ie.MeasurementInformation:
			v, err := i.MeasurementInformation()
			if err != nil {
				return err
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_MEASUREMENT_INFO,
				Value: nl.AttrU64(v),
			})
		case ie.VolumeThreshold:
			v, err := g.newVolumeThreshold(i)
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_VOLUME_THRESHOLD,
				Value: v,
			})
		case ie.VolumeQuota:
			v, err := g.newVolumeQuota(i)
			if err != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_VOLUME_QUOTA,
				Value: v,
			})
		}
	}

	if rptTrig.PERIO() {
		if measurePeriod <= 0 {
			return errors.New("invalid measurement period")
		}
		g.ps.AddPeriodReportTimer(lSeid, urrid, measurePeriod)
	}

	oid := gtp5gnl.OID{lSeid, uint64(urrid)}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpCreateURR, gtp5gnl.CMD_ADD_URR, syscall.NLM_F_EXCL,
			nl.Attr{Type: gtp5gnl.URR_ID, Value: nl.AttrU32(urrid)}, gtp5gnl.URR_SEID, oid, attrs)
	}
	// return gtp5gnl.CreateURROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.CreateURROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpCreateURR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) UpdateURR(lSeid uint64, req *ie.IE) ([]report.USAReport, error) {
	_ = g.flushQueued() // [NLbatch 1207] queued rules reach the kernel first, in call order
	var urrid uint64
	var attrs []nl.Attr
	var usars []report.USAReport

	ies, err := req.UpdateURR()
	if err != nil {
		return nil, err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.URRID:
			v, err1 := i.URRID()
			if err1 != nil {
				return nil, err1
			}
			urrid = uint64(v)
		case ie.MeasurementMethod:
			v, err1 := i.MeasurementMethod()
			if err1 != nil {
				return nil, err1
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_MEASUREMENT_METHOD,
				Value: nl.AttrU8(v),
			})
		case ie.ReportingTriggers:
			v, err1 := i.ReportingTriggers()
			if err1 != nil {
				return nil, err1
			}
			var rptTrig report.ReportingTrigger
			err1 = rptTrig.Unmarshal(v)
			if err1 != nil {
				return nil, err1
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_REPORTING_TRIGGER,
				Value: nl.AttrU32(rptTrig.Flags),
			})
		case ie.MeasurementPeriod:
			v, err1 := i.MeasurementPeriod()
			if err1 != nil {
				return nil, err1
			}
			// TODO: convert time.Duration -> ?
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_MEASUREMENT_PERIOD,
				Value: nl.AttrU32(v),
			})
		case ie.MeasurementInformation:
			v, err1 := i.MeasurementInformation()
			if err1 != nil {
				return nil, err1
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_MEASUREMENT_INFO,
				Value: nl.AttrU64(v),
			})
		case ie.VolumeThreshold:
			v, err1 := g.newVolumeThreshold(i)
			if err1 != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_VOLUME_THRESHOLD,
				Value: v,
			})
		case ie.VolumeQuota:
			v, err1 := g.newVolumeQuota(i)
			if err1 != nil {
				break
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.URR_VOLUME_QUOTA,
				Value: v,
			})
		}

		// TODO: should apply PERIO updateURR and receive final report from old URR
	}

	oid := gtp5gnl.OID{lSeid, urrid}
	rs, err := gtp5gnl.UpdateURROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpUpdateURR, err)
	}
	if err != nil {
		return nil, err
	}

	if rs == nil {
		return nil, nil
	}

	for _, r := range rs {
		usar := report.USAReport{
			URRID:       r.URRID,
			QueryUrrRef: r.QueryUrrRef,
			StartTime:   r.StartTime,
			EndTime:     r.EndTime,
		}

		usar.USARTrigger.Flags = r.USARTrigger
		usar.VolumMeasure = report.VolumeMeasure{
			TotalVolume:    r.VolMeasurement.TotalVolume,
			UplinkVolume:   r.VolMeasurement.UplinkVolume,
			DownlinkVolume: r.VolMeasurement.DownlinkVolume,
			TotalPktNum:    r.VolMeasurement.TotalPktNum,
			UplinkPktNum:   r.VolMeasurement.UplinkPktNum,
			DownlinkPktNum: r.VolMeasurement.DownlinkPktNum,
		}

		usars = append(usars, usar)
	}

	return usars, err
}

func (g *Gtp5g) RemoveURR(lSeid uint64, req *ie.IE) ([]report.USAReport, error) {
	_ = g.flushQueued() // [NLbatch 1207] queued rules reach the kernel first, in call order
	var usars []report.USAReport

	v, err := req.URRID()
	if err != nil {
		return nil, errors.New("not found URRID")
	}

	g.ps.DelPeriodReportTimer(lSeid, v)

	oid := gtp5gnl.OID{lSeid, uint64(v)}
	rs, err := gtp5gnl.RemoveURROID(g.client, g.link.link, oid)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpRemoveURR, err)
	}
	if err != nil {
		return nil, err
	}

	if rs == nil {
		return nil, nil
	}

	for _, r := range rs {
		usar := report.USAReport{
			URRID:       r.URRID,
			QueryUrrRef: r.QueryUrrRef,
			StartTime:   r.StartTime,
			EndTime:     r.EndTime,
		}

		usar.USARTrigger.Flags = r.USARTrigger
		usar.VolumMeasure = report.VolumeMeasure{
			TotalVolume:    r.VolMeasurement.TotalVolume,
			UplinkVolume:   r.VolMeasurement.UplinkVolume,
			DownlinkVolume: r.VolMeasurement.DownlinkVolume,
			TotalPktNum:    r.VolMeasurement.TotalPktNum,
			UplinkPktNum:   r.VolMeasurement.UplinkPktNum,
			DownlinkPktNum: r.VolMeasurement.DownlinkPktNum,
		}

		usars = append(usars, usar)
	}

	return usars, err
}

func (g *Gtp5g) CreateBAR(lSeid uint64, req *ie.IE) error {
	var barid uint64
	var attrs []nl.Attr

	ies, err := req.CreateBAR()
	if err != nil {
		return err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.BARID:
			v, err := i.BARID()
			if err != nil {
				return err
			}
			barid = uint64(v)
		case ie.DownlinkDataNotificationDelay:
			v, err := i.DownlinkDataNotificationDelay()
			if err != nil {
				return err
			}
			// TODO: convert time.Duration -> ?
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.BAR_DOWNLINK_DATA_NOTIFICATION_DELAY,
				Value: nl.AttrU8(v),
			})
		case ie.SuggestedBufferingPacketsCount:
			v, err := i.SuggestedBufferingPacketsCount()
			if err != nil {
				return err
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.BAR_BUFFERING_PACKETS_COUNT,
				Value: nl.AttrU16(v),
			})
		}
	}

	oid := gtp5gnl.OID{lSeid, barid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpCreateBAR, gtp5gnl.CMD_ADD_BAR, syscall.NLM_F_EXCL,
			nl.Attr{Type: gtp5gnl.BAR_ID, Value: nl.AttrU8(barid)}, gtp5gnl.BAR_SEID, oid, attrs)
	}
	// return gtp5gnl.CreateBAROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.CreateBAROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpCreateBAR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) UpdateBAR(lSeid uint64, req *ie.IE) error {
	var barid uint64
	var attrs []nl.Attr

	ies, err := req.UpdateBAR()
	if err != nil {
		return err
	}
	for _, i := range ies {
		switch i.Type {
		case ie.BARID:
			v, err := i.BARID()
			if err != nil {
				return err
			}
			barid = uint64(v)
		case ie.DownlinkDataNotificationDelay:
			v, err := i.DownlinkDataNotificationDelay()
			if err != nil {
				return err
			}
			// TODO: convert time.Duration -> ?
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.BAR_DOWNLINK_DATA_NOTIFICATION_DELAY,
				Value: nl.AttrU8(v),
			})
		case ie.SuggestedBufferingPacketsCount:
			v, err := i.SuggestedBufferingPacketsCount()
			if err != nil {
				return err
			}
			attrs = append(attrs, nl.Attr{
				Type:  gtp5gnl.BAR_BUFFERING_PACKETS_COUNT,
				Value: nl.AttrU16(v),
			})
		}
	}

	oid := gtp5gnl.OID{lSeid, barid}
	if g.batch != nil { // [NLbatch 1207] queued; sent with the request's other rules as one sendmsg
		return g.queueRule(pfcplog.OpUpdateBAR, gtp5gnl.CMD_ADD_BAR, syscall.NLM_F_REPLACE,
			nl.Attr{Type: gtp5gnl.BAR_ID, Value: nl.AttrU8(barid)}, gtp5gnl.BAR_SEID, oid, attrs)
	}
	// return gtp5gnl.UpdateBAROID(g.client, g.link.link, oid, attrs) // [NLlog 1207] original
	nlErr := gtp5gnl.UpdateBAROID(g.client, g.link.link, oid, attrs)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpUpdateBAR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) RemoveBAR(lSeid uint64, req *ie.IE) error {
	_ = g.flushQueued() // [NLbatch 1207] queued rules reach the kernel first, in call order
	v, err := req.BARID()
	if err != nil {
		return errors.New("not found BARID")
	}
	oid := gtp5gnl.OID{lSeid, uint64(v)}
	// return gtp5gnl.RemoveBAROID(g.client, g.link.link, oid) // [NLlog 1207] original
	nlErr := gtp5gnl.RemoveBAROID(g.client, g.link.link, oid)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpRemoveBAR, nlErr)
	}
	return nlErr
}

func (g *Gtp5g) QueryURR(lSeid uint64, urrid uint32) ([]report.USAReport, error) {
	return g.queryURR(lSeid, urrid, false)
}

func (g *Gtp5g) psQueryURR(lSeidUrridsMap map[uint64][]uint32) (map[uint64][]report.USAReport, error) {
	return g.queryMultiURR(lSeidUrridsMap, true)
}

func (g *Gtp5g) queryURR(lSeid uint64, urrid uint32, ps bool) ([]report.USAReport, error) {
	if !ps { // [NLbatch 1207] main goroutine only: queued rules reach the kernel first
		_ = g.flushQueued()
	}
	var usars []report.USAReport

	oid := gtp5gnl.OID{lSeid, uint64(urrid)}
	c := g.client
	if ps {
		c = g.psClient
	}
	rs, err := gtp5gnl.GetReportOID(c, g.link.link, oid)
	if pfcplog.NlEnabled && !ps { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpGetReport, err)
	}
	if err != nil {
		return nil, errors.Wrapf(err, "queryURR[%#x:%#x]", lSeid, urrid)
	}

	if rs == nil {
		return nil, nil
	}

	for _, r := range rs {
		usar := report.USAReport{
			URRID:       r.URRID,
			QueryUrrRef: r.QueryUrrRef,
			StartTime:   r.StartTime,
			EndTime:     r.EndTime,
		}

		usar.VolumMeasure = report.VolumeMeasure{
			TotalVolume:    r.VolMeasurement.TotalVolume,
			UplinkVolume:   r.VolMeasurement.UplinkVolume,
			DownlinkVolume: r.VolMeasurement.DownlinkVolume,
			TotalPktNum:    r.VolMeasurement.TotalPktNum,
			UplinkPktNum:   r.VolMeasurement.UplinkPktNum,
			DownlinkPktNum: r.VolMeasurement.DownlinkPktNum,
		}

		usars = append(usars, usar)
	}

	g.log.Tracef("queryURR: %+v", usars)

	return usars, nil
}

func (g *Gtp5g) QueryMultiURR(lSeidUrridsMap map[uint64][]uint32) (map[uint64][]report.USAReport, error) {
	return g.queryMultiURR(lSeidUrridsMap, false)
}

func (g *Gtp5g) queryMultiURR(lSeidUrridsMap map[uint64][]uint32, ps bool) (map[uint64][]report.USAReport, error) {
	if !ps { // [NLbatch 1207] main goroutine only: queued rules reach the kernel first
		_ = g.flushQueued()
	}
	var oids []gtp5gnl.OID
	var reports []gtp5gnl.USAReport

	c := g.client
	if ps {
		c = g.psClient
	}

	// Note: the max size of netlink msg is 16k,
	//       the number of reports from gtp5g is limited
	//       depending on the size of report
	queryNum := 0
	queryNumOnce := gtp5gnl.MaxNetlinkUsageReportNum()
	for seid, urrIds := range lSeidUrridsMap {
		for _, urrId := range urrIds {
			oids = append(oids, gtp5gnl.OID{seid, uint64(urrId)})
			queryNum++

			if queryNum >= queryNumOnce {
				rs, err := gtp5gnl.GetMultiReportsOID(c, g.link.link, oids)
				if pfcplog.NlEnabled && !ps { // [NLlog 1207]
					pfcplog.NlAckGot(pfcplog.OpGetMultiReports, err)
				}
				if err != nil {
					return nil, errors.Wrapf(err, "queryMultiURR[%+v]", lSeidUrridsMap)
				}

				g.log.Tracef("Reports number in one netlink request: %+v", len(rs))
				reports = append(reports, rs...)
				oids = oids[:0]
				queryNum = 0
			}
		}
	}

	if len(oids) > 0 {
		rs, err := gtp5gnl.GetMultiReportsOID(c, g.link.link, oids)
		if pfcplog.NlEnabled && !ps { // [NLlog 1207]
			pfcplog.NlAckGot(pfcplog.OpGetMultiReports, err)
		}
		if err != nil {
			return nil, errors.Wrapf(err, "queryMultiURR[%+v]", lSeidUrridsMap)
		}

		g.log.Tracef("Reports number in one netlink request: %+v", len(rs))
		reports = append(reports, rs...)
	}

	if reports == nil {
		return nil, nil
	}

	usars := make(map[uint64][]report.USAReport)
	for _, r := range reports {
		usar := report.USAReport{
			URRID:       r.URRID,
			QueryUrrRef: r.QueryUrrRef,
			StartTime:   r.StartTime,
			EndTime:     r.EndTime,
		}

		usar.VolumMeasure = report.VolumeMeasure{
			TotalVolume:    r.VolMeasurement.TotalVolume,
			UplinkVolume:   r.VolMeasurement.UplinkVolume,
			DownlinkVolume: r.VolMeasurement.DownlinkVolume,
			TotalPktNum:    r.VolMeasurement.TotalPktNum,
			UplinkPktNum:   r.VolMeasurement.UplinkPktNum,
			DownlinkPktNum: r.VolMeasurement.DownlinkPktNum,
		}
		usars[r.SEID] = append(usars[r.SEID], usar)
	}

	g.log.Tracef("queryMultiURR: %+v", usars)

	return usars, nil
}

func (g *Gtp5g) HandleReport(handler report.Handler) {
	g.bsnl.Handle(handler)
	g.ps.Handle(handler, g.psQueryURR)
}

func (g *Gtp5g) applyAction(lSeid uint64, farid int, action report.ApplyAction) {
	oid := gtp5gnl.OID{lSeid, uint64(farid)}
	far, err := gtp5gnl.GetFAROID(g.client, g.link.link, oid)
	if pfcplog.NlEnabled { // [NLlog 1207]
		pfcplog.NlAckGot(pfcplog.OpGetFAR, err)
	}
	g.applyActionDone(lSeid, action, far, err)
}

// applyActionDone [NLbatch 1207] is the rest of applyAction, given the FAR read
// back: by applyAction itself, or from the batch reply (applyActionQueue).
func (g *Gtp5g) applyActionDone(lSeid uint64, action report.ApplyAction, far *gtp5gnl.FAR, err error) {
	if err != nil {
		g.log.Errorf("applyAction err: %+v", err)
		return
	}
	if far.Action&report.APPLY_ACT_BUFF == 0 {
		return
	}
	switch {
	case action.DROP():
		// BUFF -> DROP
		for _, pdrid := range far.PDRIDs {
			for {
				_, ok := g.bsnl.Pop(lSeid, pdrid)
				if !ok {
					break
				}
			}
		}
	case action.FORW():
		// BUFF -> FORW
		for _, pdrid := range far.PDRIDs {
			oid := gtp5gnl.OID{lSeid, uint64(pdrid)}
			pdr, err := gtp5gnl.GetPDROID(g.client, g.link.link, oid)
			if pfcplog.NlEnabled { // [NLlog 1207]
				pfcplog.NlAckGot(pfcplog.OpGetPDR, err)
			}
			if err != nil {
				g.log.Warnf("applyAction GetPDROID err: %+v", err)
				continue
			}
			var qer *gtp5gnl.QER
			for _, qerId := range pdr.QERID {
				oid := gtp5gnl.OID{lSeid, uint64(qerId)}
				q, err := gtp5gnl.GetQEROID(g.client, g.link.link, oid)
				if pfcplog.NlEnabled { // [NLlog 1207]
					pfcplog.NlAckGot(pfcplog.OpGetQER, err)
				}
				if err != nil {
					g.log.Warnf("applyAction GetQEROID err: %+v", err)
					continue
				}
				if q.QFI != 0 {
					qer = q
					break
				}
			}
			for {
				pkt, ok := g.bsnl.Pop(lSeid, pdrid)
				if !ok {
					break
				}
				err := g.WritePacket(far, qer, pkt)
				if err != nil {
					g.log.Warnf("applyAction WritePacket err: %+v", err)
					continue
				}
			}
		}
	}
}

func (g *Gtp5g) WritePacket(far *gtp5gnl.FAR, qer *gtp5gnl.QER, pkt []byte) error {
	if far.Param == nil || far.Param.Creation == nil {
		return errors.New("far param not found")
	}
	hc := far.Param.Creation
	addr := &net.UDPAddr{
		IP:   hc.PeerAddr,
		Port: int(hc.Port),
	}
	msg := gtpv1.Message{
		Flags:   0x34,
		Type:    gtpv1.MsgTypeTPDU,
		TEID:    hc.TEID,
		Payload: pkt,
	}
	if qer != nil {
		msg.Exts = []gtpv1.Encoder{
			gtpv1.PDUSessionContainer{
				PDUType:   0,
				QoSFlowID: qer.QFI,
			},
		}
	}
	n := msg.Len()
	b := make([]byte, n)
	_, err := msg.Encode(b)
	if err != nil {
		return err
	}
	_, err = g.link.WriteTo(b, addr)
	return err
}
