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

type HTTPMatch struct {
	Method     string   `json:"method,omitempty"`
	Methods    []string `json:"methods,omitempty"`
	Path       string   `json:"path,omitempty"`
	PathPrefix string   `json:"path_prefix,omitempty"`
}

// BindPolicy authorizes a Principal to publish/bind endpoints for a Service.
type BindPolicy struct {
	Tenant    string    `json:"tenant"`
	Name      string    `json:"name,omitempty"`
	Service   string    `json:"service"`
	Principal Principal `json:"principal"`
}

// AuthorizationPolicy is one exact allow rule. Empty Port covers all service ports;
// empty HTTP match fields cover every method or path at an HTTP enforcement point.
type AuthorizationPolicy struct {
	Tenant  string     `json:"tenant"`
	Name    string     `json:"name,omitempty"`
	Source  Principal  `json:"source"`
	Service string     `json:"service"`
	Port    string     `json:"port,omitempty"`
	L7      *HTTPMatch `json:"l7,omitempty"`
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
	if p.L7 != nil && !p.L7.Valid() {
		return ErrInvalid
	}
	return nil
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
