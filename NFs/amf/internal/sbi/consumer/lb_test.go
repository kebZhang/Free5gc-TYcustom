package consumer

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	amf_context "github.com/free5gc/amf/internal/context"
	"github.com/free5gc/openapi/models"
	Nnrf_NFDiscovery "github.com/free5gc/openapi/nrf/NFDiscovery"
	"tycustom.local/autoscaler/agent/lb"
)

type lbDiscoveryTransport func(*http.Request) (*http.Response, error)

func (f lbDiscoveryTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	return f(req)
}

func TestLBDiscoveryKeepsUEBindings(t *testing.T) {
	amf := amf_context.GetSelf()
	oldNRF, oldGUAMIs := amf.NrfUri, amf.ServedGuamiList
	amf.NrfUri = "http://nrf:8000"
	amf.ServedGuamiList = []models.Guami{{PlmnId: &models.PlmnIdNid{Mcc: "001", Mnc: "01"}, AmfId: "cafe00"}}
	lb.SetView(lb.View{Enabled: true})
	t.Cleanup(func() {
		amf.NrfUri, amf.ServedGuamiList = oldNRF, oldGUAMIs
		lb.SetView(lb.View{})
	})

	addresses := map[string]string{
		"AUSF": "10.0.0.1:8000", "UDM": "10.0.0.2:8000", "UDR": "10.0.0.3:8000",
		"PCF": "10.0.0.4:8000", "CHF": "10.0.0.5:8000", "SMF": "10.0.0.6:8000",
	}
	queries := 0
	smfReady := false
	conf := Nnrf_NFDiscovery.NewConfiguration()
	conf.SetBasePath(amf.NrfUri)
	conf.SetHTTPClient(&http.Client{Transport: lbDiscoveryTransport(func(req *http.Request) (*http.Response, error) {
		queries++
		nf := req.URL.Query().Get("target-nf-type")
		if nf == "SMF" && smfReady {
			// The controller's next table can arrive during NRF discovery.
			lb.SetView(lb.View{Enabled: true, Instances: []lb.Instance{{NF: "SMF", Addr: addresses[nf], Ready: true, Index: 1}}})
		}
		profile := models.NrfNfDiscoveryNfProfile{
			NfInstanceId: nf + "-instance", NfType: models.NrfNfManagementNfType(nf),
			NfStatus: models.NrfNfManagementNfStatus_REGISTERED,
		}
		for _, name := range strings.Split(req.URL.Query().Get("service-names"), ",") {
			profile.NfServices = append(profile.NfServices, models.NrfNfDiscoveryNfService{
				ServiceName: models.ServiceName(name), NfServiceStatus: models.NfServiceStatus_REGISTERED,
				ApiPrefix: "http://" + addresses[nf],
			})
		}
		body, err := json.Marshal(models.SearchResult{NfInstances: []models.NrfNfDiscoveryNfProfile{profile}})
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{"Content-Type": {"application/json"}}, Body: io.NopCloser(bytes.NewReader(body)), Request: req}, err
	})})
	c := &Consumer{}
	c.nnrfService = &nnrfService{consumer: c, nfDiscClients: map[string]*Nnrf_NFDiscovery.APIClient{amf.NrfUri: Nnrf_NFDiscovery.NewAPIClient(conf)}}
	c.nsmfService = &nsmfService{consumer: c}
	ue := amf.NewAmfUe("")
	t.Cleanup(func() { amf.FreeTmsi(int64(ue.Tmsi)) })
	if err := c.SelectLBChain(ue); err != nil {
		t.Fatal(err)
	}
	wantPath := lb.Path{UDM: addresses["UDM"], UDR: addresses["UDR"], PCF: addresses["PCF"], CHF: addresses["CHF"]}
	if ue.LBAusf != addresses["AUSF"] || ue.LBPath() != wantPath || queries != 5 {
		t.Fatalf("fallback was not stored: AUSF=%s path=%+v queries=%d", ue.LBAusf, ue.LBPath(), queries)
	}
	if err := c.SelectLBChain(ue); err != nil || queries != 5 {
		t.Fatalf("bound UE repeated discovery: %v, queries=%d", err, queries)
	}

	access := models.AccessType__3_GPP_ACCESS
	snssai := models.Snssai{Sst: 1}
	ue.AllowedNssai[access] = []models.AllowedSnssai{{AllowedSnssai: &snssai, NsiInformationList: []models.NsiInformation{{NrfId: amf.NrfUri}}}}
	if _, _, err := c.SelectSmf(ue, access, 1, snssai, "internet"); err == nil || ue.LBSmf != "" {
		t.Fatal("NRF registered SMF was selected before it was ready")
	}
	smfReady = true
	first, _, err := c.SelectSmf(ue, access, 1, snssai, "internet")
	if err != nil || ue.LBSmf != addresses["SMF"] || first.SmfUri() != lb.APIRoot(addresses["SMF"]) {
		t.Fatalf("SMF fallback was not bound: %v, %s", err, ue.LBSmf)
	}
	before := queries
	lb.SetView(lb.View{Enabled: true, Instances: []lb.Instance{{NF: "SMF", Addr: "10.0.0.7:8000", Ready: true, Index: 2}}})
	second, _, err := c.SelectSmf(ue, access, 2, snssai, "internet")
	if err != nil || second.SmfUri() != first.SmfUri() || queries != before {
		t.Fatalf("second PDU session did not keep the first SMF: %v", err)
	}
}
