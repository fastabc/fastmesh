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
}

func ExactName(s string) bool {
	return s != "" && !strings.ContainsAny(s, "*? /\\\t\r\n")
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
