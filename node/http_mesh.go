package node

import (
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
	"sync"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
)

const meshHostSuffix = ".mesh"

// MeshHTTPClient returns a single mesh-wide *http.Client that routes requests
// to any authorized outbound service by hostname:
//
//   - http://<service>.mesh/...        (unique HTTP/gRPC port of <service>)
//   - http://<port>.<service>.mesh/... (explicit named port)
//   - http://<service>.mesh:<number>/... (explicit logical ServicePort.Number)
//
// Non-.mesh hosts fail closed with ErrServiceUnavailable. The caller owns
// closing idle connections via client.CloseIdleConnections().
func (n *Node) MeshHTTPClient(opts ...HTTPClientOption) *http.Client {
	return &http.Client{Transport: n.MeshRoundTripper(opts...)}
}

// MeshRoundTripper returns a mesh-wide http.RoundTripper suitable for embedding
// in custom *http.Client instances or httputil.ReverseProxy. The returned value
// also implements CloseIdleConnections().
func (n *Node) MeshRoundTripper(opts ...HTTPClientOption) http.RoundTripper {
	var cfg httpClientConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.version != HTTPAuto && cfg.version != HTTP1 && cfg.version != HTTP2 {
		return errRoundTripper{err: ErrProtocolMismatch}
	}
	return &meshRoundTripper{
		node:       n,
		ver:        cfg.version,
		transports: make(map[ServiceRef]*autoTransport),
	}
}

type meshRoundTripper struct {
	node       *Node
	ver        HTTPVersion
	mu         sync.RWMutex
	transports map[ServiceRef]*autoTransport
}

func (m *meshRoundTripper) RoundTrip(req *http.Request) (*http.Response, error) {
	if req == nil || req.URL == nil {
		return nil, ErrServiceUnavailable
	}
	p := m.node.runtime.CurrentPlan()
	if !dataplane.Fresh(p) {
		return nil, ErrPlanUnavailable
	}
	host := req.URL.Host
	if host == "" {
		host = req.Host
	}
	ref, err := resolveMeshHost(p, host)
	if err != nil {
		return nil, err
	}
	return m.transportFor(ref).RoundTrip(req)
}

func (m *meshRoundTripper) transportFor(ref ServiceRef) *autoTransport {
	m.mu.RLock()
	tr := m.transports[ref]
	m.mu.RUnlock()
	if tr != nil {
		return tr
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if tr = m.transports[ref]; tr != nil {
		return tr
	}
	tr = &autoTransport{
		node: m.node,
		ref:  ref,
		ver:  m.ver,
	}
	if m.ver != HTTP2 {
		tr.h1 = m.node.httpTransport(ref, model.ProtocolHTTP)
	}
	if m.ver != HTTP1 {
		tr.h2 = m.node.httpTransport(ref, model.ProtocolGRPC)
	}
	m.transports[ref] = tr
	return tr
}

func (m *meshRoundTripper) CloseIdleConnections() {
	m.mu.RLock()
	list := make([]*autoTransport, 0, len(m.transports))
	for _, tr := range m.transports {
		list = append(list, tr)
	}
	m.mu.RUnlock()
	for _, tr := range list {
		tr.CloseIdleConnections()
	}
}

func isLocalOutbound(out *model.OutboundService, localTenant string) bool {
	return out.Tenant == "" || out.Tenant == localTenant
}

func resolveMeshHost(p *model.Plan, rawHost string) (ServiceRef, error) {
	if p == nil || strings.TrimSpace(rawHost) == "" {
		return ServiceRef{}, ErrServiceUnavailable
	}
	hostname := rawHost
	var portNum uint16
	var hasPortNum bool
	if h, portStr, err := net.SplitHostPort(rawHost); err == nil {
		hostname = h
		n, parseErr := strconv.Atoi(portStr)
		if parseErr != nil || n <= 0 || n > 65535 {
			return ServiceRef{}, fmt.Errorf("node: invalid mesh port %q: %w", portStr, ErrServiceUnavailable)
		}
		portNum = uint16(n)
		hasPortNum = true
	}
	hostname = strings.ToLower(strings.TrimSuffix(strings.TrimSpace(hostname), "."))
	if !strings.HasSuffix(hostname, meshHostSuffix) {
		return ServiceRef{}, fmt.Errorf("node: non-mesh host %q: %w", rawHost, ErrServiceUnavailable)
	}
	stem := strings.TrimSuffix(hostname, meshHostSuffix)
	if stem == "" {
		return ServiceRef{}, ErrServiceUnavailable
	}
	parts := strings.Split(stem, ".")
	switch len(parts) {
	case 1:
		svc := parts[0]
		if !model.ExactName(svc) {
			return ServiceRef{}, ErrServiceUnavailable
		}
		if hasPortNum {
			var matches []ServiceRef
			for i := range p.Outbound {
				out := &p.Outbound[i]
				if isLocalOutbound(out, p.Tenant) && out.Service == svc && out.Port.Number == portNum {
					matches = append(matches, ServiceRef{Service: out.Service, Port: out.Port.Name})
				}
			}
			if len(matches) == 1 {
				return matches[0], nil
			}
			if len(matches) > 1 {
				return ServiceRef{}, fmt.Errorf("node: ambiguous port number %d for service %q: %w", portNum, svc, ErrServiceUnavailable)
			}
			return ServiceRef{}, ErrServiceUnavailable
		}
		var matches []ServiceRef
		for i := range p.Outbound {
			out := &p.Outbound[i]
			if isLocalOutbound(out, p.Tenant) && out.Service == svc && (out.Port.Protocol == model.ProtocolHTTP || out.Port.Protocol == model.ProtocolGRPC) {
				matches = append(matches, ServiceRef{Service: out.Service, Port: out.Port.Name})
			}
		}
		if len(matches) == 1 {
			return matches[0], nil
		}
		if len(matches) > 1 {
			return ServiceRef{}, fmt.Errorf("node: ambiguous port for service %q; specify <port>.%s.mesh: %w", svc, svc, ErrServiceUnavailable)
		}
		return ServiceRef{}, ErrServiceUnavailable
	case 2:
		first, second := parts[0], parts[1]
		if !model.ExactName(first) || !model.ExactName(second) {
			return ServiceRef{}, ErrServiceUnavailable
		}
		if hasPortNum {
			// <service>.<tenant>.mesh:<num>
			var matches []ServiceRef
			for i := range p.Outbound {
				out := &p.Outbound[i]
				if out.Tenant == second && out.Service == first && out.Port.Number == portNum {
					matches = append(matches, ServiceRef{Tenant: out.Tenant, Service: out.Service, Port: out.Port.Name})
				}
			}
			if len(matches) == 1 {
				return matches[0], nil
			}
			if len(matches) > 1 {
				return ServiceRef{}, fmt.Errorf("node: ambiguous port number %d for service %q.%q: %w", portNum, first, second, ErrServiceUnavailable)
			}
			return ServiceRef{}, fmt.Errorf("node: cannot combine named port and numeric port in %q: %w", rawHost, ErrServiceUnavailable)
		}
		// Prefer local <port>.<service>.mesh when present in outbound plan.
		for i := range p.Outbound {
			out := &p.Outbound[i]
			if isLocalOutbound(out, p.Tenant) && out.Service == second && out.Port.Name == first {
				return ServiceRef{Service: second, Port: first}, nil
			}
		}
		// Otherwise match cross-tenant <service>.<tenant>.mesh.
		var crossMatches []ServiceRef
		for i := range p.Outbound {
			out := &p.Outbound[i]
			if out.Tenant == second && out.Service == first && (out.Port.Protocol == model.ProtocolHTTP || out.Port.Protocol == model.ProtocolGRPC) {
				crossMatches = append(crossMatches, ServiceRef{Tenant: out.Tenant, Service: out.Service, Port: out.Port.Name})
			}
		}
		if len(crossMatches) == 1 {
			return crossMatches[0], nil
		}
		if len(crossMatches) > 1 {
			return ServiceRef{}, fmt.Errorf("node: ambiguous port for cross-tenant service %q.%q; specify <port>.%s.%s.mesh: %w", first, second, first, second, ErrServiceUnavailable)
		}
		return ServiceRef{Service: second, Port: first}, nil
	case 3:
		if hasPortNum {
			return ServiceRef{}, fmt.Errorf("node: cannot combine named port and numeric port in %q: %w", rawHost, ErrServiceUnavailable)
		}
		port, svc, tenant := parts[0], parts[1], parts[2]
		if !model.ExactName(port) || !model.ExactName(svc) || !model.ExactName(tenant) {
			return ServiceRef{}, ErrServiceUnavailable
		}
		return ServiceRef{Tenant: tenant, Service: svc, Port: port}, nil
	default:
		return ServiceRef{}, fmt.Errorf("node: unsupported mesh host %q: %w", rawHost, ErrServiceUnavailable)
	}
}
