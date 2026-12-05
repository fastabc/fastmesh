package dataplane

import (
	"context"
	"net"
	"net/http"
	"time"

	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
)

type peerContextKey struct{}
type callerContextKey struct{}

// CallerInfo describes the verified peer identity and service metadata for an
// inbound HTTP or gRPC request.
type CallerInfo struct {
	WorkloadID  spiffeid.ID
	TrustDomain spiffeid.TrustDomain
	Service     model.ServiceRef
	RemoteAddr  net.Addr
}

func PeerContext(ctx context.Context, c net.Conn) context.Context {
	id, ok := PeerID(c)
	if !ok {
		return ctx
	}
	ctx = context.WithValue(ctx, peerContextKey{}, id)
	if mc, ok := c.(*Conn); ok {
		ctx = context.WithValue(ctx, callerContextKey{}, CallerInfo{
			WorkloadID:  id,
			TrustDomain: id.TrustDomain(),
			Service:     mc.Service(),
			RemoteAddr:  mc.RemoteAddr(),
		})
	}
	return ctx
}

func (r *Runtime) HTTPHandler(ref model.ServiceRef, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		id, ok := PeerFromContext(req.Context())
		state := r.state()
		observer := r.Observer()
		ci := state.inboundEntry(ref)
		if ci != nil && ci.hasL7 && !model.CanonicalRequestPath(req.URL.Path, req.URL.RawPath) {
			if observer != nil {
				observer.ConnDenied(model.DirectionInbound, ref, id, "mesh: non-canonical request path")
			}
			http.Error(w, "service access denied", http.StatusForbidden)
			return
		}
		if !ok || !state.fresh(time.Now()) {
			if observer != nil {
				observer.ConnDenied(model.DirectionInbound, ref, id, model.ErrDenied.Error())
			}
			http.Error(w, "service access denied", http.StatusForbidden)
			return
		}
		mode := authzModeHTTP
		if ci != nil && ci.service != nil && ci.service.Port.Protocol == model.ProtocolGRPC && req.Method == http.MethodPost {
			mode = authzModeGRPC
		}
		dec := evaluateCompiledInbound(ci, id, true, mode, req.Method, req.URL.Path)
		if dec.Audited {
			r.RecordAudit(model.DirectionInbound, ref, id, dec.Allowed, req.Method+" "+req.URL.Path)
		}
		if !dec.Allowed {
			if observer != nil {
				observer.ConnDenied(model.DirectionInbound, ref, id, model.ErrDenied.Error())
			}
			http.Error(w, "service access denied", http.StatusForbidden)
			return
		}
		next.ServeHTTP(w, req)
	})
}

// PeerFromContext returns the caller identity verified by the mesh handshake.
// PeerContext attaches it to HTTP connections; gRPC supplies verified AuthInfo.
func PeerFromContext(ctx context.Context) (spiffeid.ID, bool) {
	id, ok := ctx.Value(peerContextKey{}).(spiffeid.ID)
	if ok && !id.IsZero() {
		return id, true
	}
	if p, ok := peer.FromContext(ctx); ok {
		if info, ok := p.AuthInfo.(AuthInfo); ok {
			return info.ID, !info.ID.IsZero()
		}
	}
	return spiffeid.ID{}, false
}

// CallerFromContext returns the verified peer identity, trust domain, target
// service, and remote address for an inbound HTTP or gRPC request.
func CallerFromContext(ctx context.Context) (CallerInfo, bool) {
	if info, ok := ctx.Value(callerContextKey{}).(CallerInfo); ok && !info.WorkloadID.IsZero() {
		return info, true
	}
	if p, ok := peer.FromContext(ctx); ok {
		if info, ok := p.AuthInfo.(AuthInfo); ok && !info.ID.IsZero() {
			return CallerInfo{
				WorkloadID:  info.ID,
				TrustDomain: info.ID.TrustDomain(),
				Service:     info.Service,
				RemoteAddr:  p.Addr,
			}, true
		}
	}
	return CallerInfo{}, false
}

type AuthInfo struct {
	credentials.CommonAuthInfo
	ID       spiffeid.ID
	Service  model.ServiceRef
	Endpoint model.Endpoint
	ViaRelay bool
}

func (AuthInfo) AuthType() string { return "fastmesh" }
