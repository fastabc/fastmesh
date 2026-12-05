package model

import "strings"

const (
	ServiceKind = "mesh.Service"

	ProtocolTCP  = "tcp"
	ProtocolHTTP = "http"
	ProtocolGRPC = "grpc"
)

type ServicePort struct {
	Name string `json:"name"`
	// Number is optional logical port metadata for operators and host UIs;
	// actual bind and dial addresses are carried by registered Endpoint records.
	Number     uint16 `json:"number,omitempty"`
	Protocol   string `json:"protocol"`
	RequiresL7 bool   `json:"requires_l7,omitempty"`
}

type Service struct {
	Tenant     string        `json:"tenant"`
	Name       string        `json:"name"`
	Ports      []ServicePort `json:"ports"`
	RequiresL7 bool          `json:"requires_l7,omitempty"`
	// ExportToTenants lists external tenants allowed to consume this service
	// ("*" exports to all tenants; empty restricts visibility to Tenant only).
	ExportToTenants []string `json:"export_to_tenants,omitempty"`
}

func ExactName(s string) bool {
	return s != "" && !strings.ContainsAny(s, "*? /\\\t\r\n")
}

// IsExportedTo reports whether this service is visible to consumerTenant.
// Same-tenant consumption is always allowed; cross-tenant consumption requires
// consumerTenant (or "*") to appear in ExportToTenants.
func (s Service) IsExportedTo(consumerTenant string) bool {
	if consumerTenant == "" || consumerTenant == s.Tenant {
		return true
	}
	for _, target := range s.ExportToTenants {
		if target == "*" || target == consumerTenant {
			return true
		}
	}
	return false
}

func (s Service) Validate() error {
	if !ExactName(s.Tenant) || !ExactName(s.Name) || len(s.Ports) == 0 {
		return ErrInvalid
	}
	seen := map[string]bool{}
	for _, p := range s.Ports {
		if !ExactName(p.Name) || seen[p.Name] || (p.Protocol != ProtocolTCP && p.Protocol != ProtocolHTTP && p.Protocol != ProtocolGRPC) || ((s.RequiresL7 || p.RequiresL7) && p.Protocol != ProtocolHTTP && p.Protocol != ProtocolGRPC) {
			return ErrInvalid
		}
		seen[p.Name] = true
	}
	seenExports := map[string]bool{}
	for _, target := range s.ExportToTenants {
		if target != "*" && !ExactName(target) {
			return ErrInvalid
		}
		if seenExports[target] {
			return ErrInvalid
		}
		seenExports[target] = true
	}
	return nil
}

func (s Service) Port(name string) (ServicePort, bool) {
	for _, p := range s.Ports {
		if p.Name == name {
			return p, true
		}
	}
	return ServicePort{}, false
}
