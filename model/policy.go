package model

import (
	"errors"
	"strings"
)

const (
	BindPolicyKind          = "mesh.BindPolicy"
	AuthorizationPolicyKind = "mesh.AuthorizationPolicy"
)

var ErrInvalid = errors.New("mesh: invalid object")

// PolicyAction controls how an AuthorizationPolicy affects evaluation.
// Empty defaults to ActionAllow.
type PolicyAction string

const (
	ActionAllow PolicyAction = "ALLOW"
	ActionAudit PolicyAction = "AUDIT"
	ActionDeny  PolicyAction = "DENY"
)

// Effective returns the effective PolicyAction, defaulting "" to ActionAllow.
func (a PolicyAction) Effective() PolicyAction {
	if a == "" {
		return ActionAllow
	}
	return a
}

// Valid reports whether a is empty or a supported PolicyAction.
func (a PolicyAction) Valid() bool {
	return a == "" || a == ActionAllow || a == ActionAudit || a == ActionDeny
}

type HTTPMatch struct {
	Method     string   `json:"method,omitempty"`
	Methods    []string `json:"methods,omitempty"`
	Path       string   `json:"path,omitempty"`
	PathPrefix string   `json:"path_prefix,omitempty"`
}

// GRPCMatch matches an exact gRPC service and/or RPC method name on a gRPC
// enforcement point. Method and Methods are mutually exclusive.
type GRPCMatch struct {
	Service string   `json:"service,omitempty"`
	Method  string   `json:"method,omitempty"`
	Methods []string `json:"methods,omitempty"`
}

// BindPolicy authorizes a Principal to publish/bind endpoints for a Service.
type BindPolicy struct {
	Tenant    string    `json:"tenant"`
	Name      string    `json:"name,omitempty"`
	Service   string    `json:"service"`
	Principal Principal `json:"principal"`
}

// AuthorizationPolicy is one exact authorization rule. Empty Port covers all
// service ports; empty Action defaults to ALLOW; L7 and GRPC are mutually
// exclusive matchers at HTTP/gRPC enforcement points.
type AuthorizationPolicy struct {
	Tenant  string       `json:"tenant"`
	Name    string       `json:"name,omitempty"`
	Source  Principal    `json:"source"`
	Service string       `json:"service"`
	Port    string       `json:"port,omitempty"`
	Action  PolicyAction `json:"action,omitempty"`
	L7      *HTTPMatch   `json:"l7,omitempty"`
	GRPC    *GRPCMatch   `json:"grpc,omitempty"`
}

func (p BindPolicy) Validate() error {
	if !ExactName(p.Tenant) || !ExactName(p.Service) || !p.Principal.Valid() {
		return ErrInvalid
	}
	return nil
}

func (p AuthorizationPolicy) Validate() error {
	if !ExactName(p.Tenant) || !ExactName(p.Service) || !p.Source.Valid() || (p.Port != "" && !ExactName(p.Port)) {
		return ErrInvalid
	}
	if !p.Action.Valid() {
		return ErrInvalid
	}
	if p.L7 != nil && p.GRPC != nil {
		return ErrInvalid
	}
	if p.L7 != nil && !p.L7.Valid() {
		return ErrInvalid
	}
	if p.GRPC != nil && !p.GRPC.Valid() {
		return ErrInvalid
	}
	return nil
}

func (m GRPCMatch) Valid() bool {
	if m.Method != "" && len(m.Methods) > 0 {
		return false
	}
	if m.Service != "" {
		if strings.ContainsAny(m.Service, "*?/\\ \t\r\n") ||
			strings.HasPrefix(m.Service, ".") ||
			strings.HasSuffix(m.Service, ".") ||
			strings.Contains(m.Service, "..") {
			return false
		}
	}
	if m.Method != "" && strings.ContainsAny(m.Method, "*?/\\ \t\r\n") {
		return false
	}
	for _, method := range m.Methods {
		if method == "" || strings.ContainsAny(method, "*?/\\ \t\r\n") {
			return false
		}
	}
	return true
}

func (m GRPCMatch) Matches(fullMethod string) bool {
	if !m.Valid() {
		return false
	}
	return m.MatchesValidated(fullMethod)
}

// MatchesValidated evaluates an already-validated GRPCMatch against a gRPC
// fullMethod ("/<service>/<method>") without heap allocations.
func (m GRPCMatch) MatchesValidated(fullMethod string) bool {
	if len(fullMethod) < 4 || fullMethod[0] != '/' {
		return false
	}
	if strings.ContainsAny(fullMethod, " \t\r\n") || strings.Contains(fullMethod, "..") {
		return false
	}
	rest := fullMethod[1:]
	slash := strings.IndexByte(rest, '/')
	if slash <= 0 || slash == len(rest)-1 {
		return false
	}
	svc := rest[:slash]
	meth := rest[slash+1:]
	if strings.IndexByte(meth, '/') >= 0 || svc[0] == '.' || svc[len(svc)-1] == '.' {
		return false
	}
	if m.Service != "" && m.Service != svc {
		return false
	}
	if m.Method != "" {
		return m.Method == meth
	}
	if len(m.Methods) > 0 {
		for _, v := range m.Methods {
			if v == meth {
				return true
			}
		}
		return false
	}
	return true
}

func (m HTTPMatch) Valid() bool {
	if m.Method != "" && len(m.Methods) > 0 || m.Path != "" && m.PathPrefix != "" {
		return false
	}
	if m.Method != "" && strings.ContainsAny(m.Method, "*? \t\r\n") {
		return false
	}
	for _, method := range m.Methods {
		if method == "" || strings.ContainsAny(method, "*? \t\r\n") {
			return false
		}
	}
	for _, path := range []string{m.Path, m.PathPrefix} {
		if path != "" && (!CanonicalRequestPath(path, "") || strings.ContainsAny(path, "*?\r\n")) {
			return false
		}
	}
	return true
}

func (m HTTPMatch) Matches(method, path string) bool {
	if !m.Valid() {
		return false
	}
	return m.MatchesValidated(method, path)
}

// MatchesValidated evaluates an already-validated HTTPMatch without heap allocations.
func (m HTTPMatch) MatchesValidated(method, path string) bool {
	if m.Method != "" {
		if m.Method != method {
			return false
		}
	} else if len(m.Methods) > 0 {
		allowed := false
		for _, v := range m.Methods {
			if v == method {
				allowed = true
				break
			}
		}
		if !allowed {
			return false
		}
	}
	if m.Path != "" && m.Path != path {
		return false
	}
	if prefix := m.PathPrefix; prefix != "" {
		if strings.HasSuffix(prefix, "/") {
			return strings.HasPrefix(path, prefix)
		}
		if !strings.HasPrefix(path, prefix) {
			return false
		}
		return len(path) == len(prefix) || path[len(prefix)] == '/'
	}
	return true
}
