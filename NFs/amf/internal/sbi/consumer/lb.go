package consumer

import (
	"fmt"
	"net"
	"net/url"
	"strings"

	amf_context "github.com/free5gc/amf/internal/context"
	"github.com/free5gc/amf/internal/util"
	"github.com/free5gc/openapi/models"
	Nnrf_NFDiscovery "github.com/free5gc/openapi/nrf/NFDiscovery"
	"tycustom.local/autoscaler/agent/lb"
)

// SelectLBChain completes the UE's registration chain before the first SBI
// request. When an entry is missing from the LB table, the AMF discovers it
// through the NRF and stores the result, so every downstream caller receives
// the same binding. If CHF is unavailable during registration, resolve it
// before the first PDU session rather than rejecting a registration for an
// unused charging service.
func (s *nnrfService) SelectLBChain(ue *amf_context.AmfUe) error {
	if !ue.LBOn || (ue.LBAusf != "" && ue.LBUdm != "" && ue.LBUdr != "" && ue.LBPcf != "" && ue.LBChf != "") {
		return nil
	}
	ue.LBPickChain()
	if ue.LBAusf != "" && ue.LBUdm != "" && ue.LBUdr != "" && ue.LBPcf != "" && ue.LBChf != "" {
		return nil
	}

	param := Nnrf_NFDiscovery.SearchNFInstancesRequest{}
	if strings.HasPrefix(ue.Supi, "imsi-") {
		param.Supi = &ue.Supi
	}
	for _, target := range []struct {
		nf       models.NrfNfManagementNfType
		addr     *string
		id       *string
		services []models.ServiceName
	}{
		{models.NrfNfManagementNfType_AUSF, &ue.LBAusf, &ue.AusfId, []models.ServiceName{models.ServiceName_NAUSF_AUTH}},
		{models.NrfNfManagementNfType_UDM, &ue.LBUdm, &ue.UdmId, []models.ServiceName{models.ServiceName_NUDM_UEAU, models.ServiceName_NUDM_UECM, models.ServiceName_NUDM_SDM}},
		{models.NrfNfManagementNfType_UDR, &ue.LBUdr, nil, []models.ServiceName{models.ServiceName_NUDR_DR}},
		{models.NrfNfManagementNfType_PCF, &ue.LBPcf, &ue.PcfId, []models.ServiceName{models.ServiceName_NPCF_AM_POLICY_CONTROL, models.ServiceName_NPCF_SMPOLICYCONTROL}},
		{models.NrfNfManagementNfType_CHF, &ue.LBChf, nil, []models.ServiceName{models.ServiceName_NCHF_CONVERGEDCHARGING}},
	} {
		if *target.addr != "" {
			continue
		}
		query := param
		if target.nf == models.NrfNfManagementNfType_PCF && amf_context.GetSelf().Locality != "" {
			query.PreferredLocality = &amf_context.GetSelf().Locality
		}
		addr, id, err := s.discoverLBInstance(amf_context.GetSelf().NrfUri, target.nf, query, target.services...)
		if err != nil {
			if target.nf == models.NrfNfManagementNfType_CHF {
				continue
			}
			return err
		}
		*target.addr = addr
		if target.id != nil {
			*target.id = id
		}
	}
	return nil
}

// discoverLBInstance uses a fresh NRF result only for an unbound NF. Every
// required service must be on the same HTTP pod endpoint, which is the address
// that will be carried in the UE's x-ty-* headers. A retiring/down instance
// cannot enter a new chain through the fallback, and an SMF must be ready.
func (s *nnrfService) discoverLBInstance(nrfURI string, nf models.NrfNfManagementNfType,
	param Nnrf_NFDiscovery.SearchNFInstancesRequest, services ...models.ServiceName,
) (addr, id string, err error) {
	requester := models.NrfNfManagementNfType_AMF
	param.RequesterNfType = &requester
	param.TargetNfType = &nf
	param.ServiceNames = services
	result, err := s.searchNFInstances(nrfURI, &param)
	if err != nil {
		return "", "", fmt.Errorf("LB NRF discovery of %s: %w", nf, err)
	}
	if result != nil {
		for i := range result.NfInstances {
			profile := &result.NfInstances[i]
			if profile.NfStatus != models.NrfNfManagementNfStatus_REGISTERED {
				continue
			}
			addr := lbProfileAddr(profile, services)
			if addr != "" && lb.NRFFallbackAllowed(string(nf), addr) {
				return addr, profile.NfInstanceId, nil
			}
		}
	}
	return "", "", fmt.Errorf("LB NRF discovery: no usable %s instance", nf)
}

func lbProfileAddr(profile *models.NrfNfDiscoveryNfProfile, services []models.ServiceName) string {
	var addr string
	for _, service := range services {
		uri := util.SearchNFServiceUri(profile, service, models.NfServiceStatus_REGISTERED)
		root, err := url.Parse(uri)
		if err != nil || root.Scheme != "http" || net.ParseIP(root.Hostname()) == nil ||
			(root.Path != "" && root.Path != "/") || root.User != nil || root.RawQuery != "" || root.Fragment != "" {
			return ""
		}
		port := root.Port()
		if port == "" {
			port = "80"
		}
		endpoint := net.JoinHostPort(root.Hostname(), port)
		if addr != "" && addr != endpoint {
			return ""
		}
		addr = endpoint
	}
	return addr
}
