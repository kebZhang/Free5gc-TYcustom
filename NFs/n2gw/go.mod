module tycustom.local/n2gw

go 1.25.5

require (
	// [LB 1219] the same versions as NFs/amf/go.mod. ngap/aper are only used for
	// the full-decode fallback of the light NGAP parser and by the tests (plan 5.6 P1).
	github.com/free5gc/aper v1.1.0
	github.com/free5gc/ngap v1.1.2
	// The gateway's own SCTP socket layer (plan 5.6 P3); same version as AMF's go.sum.
	golang.org/x/sys v0.38.0
)

// [LB 1219] in-process autoscaler agent (:7070, receives the instance table) and
// the shared lb package (frame header, PPIDs, instance table, ring buffer).
require tycustom.local/autoscaler/agent v0.0.0

require (
	github.com/sirupsen/logrus v1.9.3 // indirect
	github.com/tim-ywliu/nested-logrus-formatter v1.3.2 // indirect
)

replace tycustom.local/autoscaler/agent => ../../autoscaler/agent
