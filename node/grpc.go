package node

import (
	"context"
	"errors"
	"io"
	"net"
	"net/netip"
	"strings"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/status"
)

// GRPCListen binds a gRPC service. Serve with GRPCServerCredentials and both
// GRPCAuthorizer interceptors to enforce per-method L7 permissions.
func (n *Node) GRPCListen(ctx context.Context, service ServiceRef) (*Listener, error) {
	in := n.runtime.Inbound(n.runtime.CurrentPlan(), service)
	if in == nil || in.Port.Protocol != model.ProtocolGRPC {
		return nil, ErrDenied
	}
	return n.listen(ctx, service, true)
}

// NewGRPCServer binds a service and installs authenticated mesh credentials and
// both method authorizers. Register services before calling Serve(listener).
// The caller owns server shutdown and must close the returned listener. Hosts
// needing additional gRPC options may use the lower-level construction seams.
func (n *Node) NewGRPCServer(ctx context.Context, service ServiceRef) (*grpc.Server, *Listener, error) {
	listener, err := n.GRPCListen(ctx, service)
	if err != nil {
		return nil, nil, err
	}
	unary, stream := n.GRPCAuthorizer(service)
	server := grpc.NewServer(
		grpc.Creds(n.GRPCServerCredentials()),
		grpc.ChainUnaryInterceptor(unary),
		grpc.ChainStreamInterceptor(stream),
		grpc.MaxConcurrentStreams(128),
	)
	return server, listener, nil
}

// GRPCDialOptions uses the mesh's authenticated connection as gRPC transport,
// registers a per-Node native fastmesh:/// endpoint resolver with round-robin
// SubConn balancing, and installs unary and streaming traffic governance.
func (n *Node) GRPCDialOptions(service ServiceRef) []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithResolvers(n.grpcResolverBuilder(service)),
		grpc.WithDefaultServiceConfig(defaultGRPCServiceConfig),
		grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
			if instanceID, ok := strings.CutPrefix(addr, grpcInstancePrefix); ok && instanceID != "" {
				return n.dialInstance(ctx, service, instanceID)
			}
			if ap, err := netip.ParseAddrPort(addr); err == nil && ap.IsValid() {
				return n.dialEndpoint(ctx, service, ap)
			}
			return n.Dial(ctx, service)
		}),
		grpc.WithTransportCredentials(meshCredentials{service: service}),
		grpc.WithAuthority(grpcAuthority(service)),
		grpc.WithChainUnaryInterceptor(n.grpcUnaryClientInterceptor(service)),
		grpc.WithChainStreamInterceptor(n.grpcStreamClientInterceptor(service)),
	}
}

func grpcAuthority(service ServiceRef) string {
	if service.Tenant != "" {
		return service.Service + "." + service.Tenant + ".mesh"
	}
	return service.Service + ".mesh"
}

func (n *Node) recordGRPCEndpointOutcome(service ServiceRef, parentCtx context.Context, pr *peer.Peer, err error) {
	if pr == nil {
		return
	}
	info, ok := pr.AuthInfo.(dataplane.AuthInfo)
	if !ok || info.Endpoint.InstanceID == "" {
		return
	}
	if err == nil || errors.Is(err, io.EOF) {
		n.runtime.RecordEndpointResult(service, info.Endpoint, true)
		return
	}
	if parentCtx.Err() != nil {
		return
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.ResourceExhausted, codes.Internal, codes.DeadlineExceeded:
		n.runtime.RecordEndpointResult(service, info.Endpoint, false)
	default:
		n.runtime.RecordEndpointResult(service, info.Endpoint, true)
	}
}

func grpcFaultStatus(abortCode int) error {
	if abortCode > 0 && abortCode <= int(codes.Unauthenticated) {
		return status.Error(codes.Code(abortCode), "fault injected by fastmesh")
	}
	return status.Error(codes.Unavailable, "fault injected by fastmesh")
}

func (n *Node) grpcStreamClientInterceptor(service ServiceRef) grpc.StreamClientInterceptor {
	return func(ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string, streamer grpc.Streamer, opts ...grpc.CallOption) (grpc.ClientStream, error) {
		started := time.Now()
		p := n.runtime.CurrentPlan()
		out := n.runtime.Outbound(p, service)
		if out != nil && out.Traffic != nil && out.Traffic.RateLimit != nil && !n.runtime.AllowRequest(service, out.Traffic.RateLimit) {
			err := status.Error(codes.ResourceExhausted, ErrRateLimited.Error())
			n.runtime.RecordTraffic(ctx, TrafficEvent{
				Direction:   Outbound,
				Protocol:    model.ProtocolGRPC,
				Service:     service,
				Attempts:    0,
				Duration:    time.Since(started),
				Err:         err,
				RateLimited: true,
			})
			return nil, err
		}
		if out != nil && out.Traffic != nil && out.Traffic.Fault != nil {
			aborted, abortCode, faultErr := dataplane.EvaluateFault(ctx, out.Traffic.Fault)
			if faultErr != nil {
				n.runtime.RecordTraffic(ctx, TrafficEvent{
					Direction:     Outbound,
					Protocol:      model.ProtocolGRPC,
					Service:       service,
					Attempts:      0,
					Duration:      time.Since(started),
					Err:           faultErr,
					FaultInjected: true,
				})
				return nil, faultErr
			}
			if aborted {
				err := grpcFaultStatus(abortCode)
				n.runtime.RecordTraffic(ctx, TrafficEvent{
					Direction:     Outbound,
					Protocol:      model.ProtocolGRPC,
					Service:       service,
					Attempts:      0,
					Duration:      time.Since(started),
					Err:           err,
					FaultInjected: true,
				})
				return nil, err
			}
		}
		var reqTimeout time.Duration
		if out != nil && out.Traffic != nil && out.Traffic.Timeout != nil {
			reqTimeout = out.Traffic.Timeout.Request
		}
		streamCtx := ctx
		var cancel context.CancelFunc
		if reqTimeout > 0 {
			streamCtx, cancel = context.WithTimeout(ctx, reqTimeout)
		}
		var pr peer.Peer
		callOpts := make([]grpc.CallOption, len(opts)+1)
		copy(callOpts, opts)
		callOpts[len(opts)] = grpc.Peer(&pr)
		cs, err := streamer(streamCtx, desc, cc, method, callOpts...)
		if err != nil {
			if cancel != nil {
				cancel()
			}
			n.recordGRPCEndpointOutcome(service, ctx, &pr, err)
			var epID string
			var viaRelay bool
			if info, ok := pr.AuthInfo.(dataplane.AuthInfo); ok {
				epID = info.Endpoint.InstanceID
				viaRelay = info.ViaRelay
			}
			n.runtime.RecordTraffic(ctx, TrafficEvent{
				Direction:  Outbound,
				Protocol:   model.ProtocolGRPC,
				Service:    service,
				EndpointID: epID,
				Attempts:   1,
				Duration:   time.Since(started),
				Err:        err,
				ViaRelay:   viaRelay,
			})
			return nil, err
		}
		return &governedClientStream{
			ClientStream: cs,
			node:         n,
			service:      service,
			parentCtx:    ctx,
			peer:         &pr,
			cancel:       cancel,
			started:      started,
		}, nil
	}
}

type governedClientStream struct {
	grpc.ClientStream
	node      *Node
	service   ServiceRef
	parentCtx context.Context
	peer      *peer.Peer
	cancel    context.CancelFunc
	started   time.Time
	once      sync.Once
}

func (s *governedClientStream) finish(err error) {
	s.once.Do(func() {
		if s.cancel != nil {
			s.cancel()
		}
		s.node.recordGRPCEndpointOutcome(s.service, s.parentCtx, s.peer, err)
		var epID string
		var viaRelay bool
		if s.peer != nil {
			if info, ok := s.peer.AuthInfo.(dataplane.AuthInfo); ok {
				epID = info.Endpoint.InstanceID
				viaRelay = info.ViaRelay
			}
		}
		recordErr := err
		if errors.Is(recordErr, io.EOF) {
			recordErr = nil
		}
		s.node.runtime.RecordTraffic(s.parentCtx, TrafficEvent{
			Direction:  Outbound,
			Protocol:   model.ProtocolGRPC,
			Service:    s.service,
			EndpointID: epID,
			Attempts:   1,
			Duration:   time.Since(s.started),
			Err:        recordErr,
			ViaRelay:   viaRelay,
		})
	})
}

func (s *governedClientStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil {
		s.finish(err)
	}
	return err
}

func (s *governedClientStream) SendMsg(m any) error {
	err := s.ClientStream.SendMsg(m)
	if err != nil && !errors.Is(err, io.EOF) {
		s.finish(err)
	}
	return err
}

func (n *Node) grpcUnaryClientInterceptor(service ServiceRef) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		started := time.Now()
		p := n.runtime.CurrentPlan()
		out := n.runtime.Outbound(p, service)
		var traffic *model.TrafficConfig
		if out != nil {
			traffic = out.Traffic
		}
		if traffic != nil && traffic.RateLimit != nil && !n.runtime.AllowRequest(service, traffic.RateLimit) {
			err := status.Error(codes.ResourceExhausted, ErrRateLimited.Error())
			n.runtime.RecordTraffic(ctx, TrafficEvent{
				Direction:   Outbound,
				Protocol:    model.ProtocolGRPC,
				Service:     service,
				Attempts:    0,
				Duration:    time.Since(started),
				Err:         err,
				RateLimited: true,
			})
			return err
		}
		if traffic != nil && traffic.Fault != nil {
			aborted, abortCode, faultErr := dataplane.EvaluateFault(ctx, traffic.Fault)
			if faultErr != nil {
				n.runtime.RecordTraffic(ctx, TrafficEvent{
					Direction:     Outbound,
					Protocol:      model.ProtocolGRPC,
					Service:       service,
					Attempts:      0,
					Duration:      time.Since(started),
					Err:           faultErr,
					FaultInjected: true,
				})
				return faultErr
			}
			if aborted {
				err := grpcFaultStatus(abortCode)
				n.runtime.RecordTraffic(ctx, TrafficEvent{
					Direction:     Outbound,
					Protocol:      model.ProtocolGRPC,
					Service:       service,
					Attempts:      0,
					Duration:      time.Since(started),
					Err:           err,
					FaultInjected: true,
				})
				return err
			}
		}
		var reqTimeout, perTryTimeout time.Duration
		if traffic != nil && traffic.Timeout != nil {
			reqTimeout = traffic.Timeout.Request
			perTryTimeout = traffic.Timeout.PerTry
		}
		maxAttempts := 1
		var retryPolicy *model.RetryPolicy
		if traffic != nil && traffic.Retry != nil && traffic.Retry.MaxAttempts > 1 {
			retryPolicy = traffic.Retry
			maxAttempts = retryPolicy.MaxAttempts
		}

		baseCtx := ctx
		if reqTimeout > 0 {
			var cancelReq context.CancelFunc
			baseCtx, cancelReq = context.WithTimeout(ctx, reqTimeout)
			defer cancelReq()
		}

		var lastErr error
		var lastEPID string
		var lastViaRelay bool
		for attempt := 1; attempt <= maxAttempts; attempt++ {
			tryCtx := baseCtx
			var cancelTry context.CancelFunc
			if perTryTimeout > 0 {
				tryCtx, cancelTry = context.WithTimeout(baseCtx, perTryTimeout)
			}

			var pr peer.Peer
			callOpts := make([]grpc.CallOption, len(opts)+1)
			copy(callOpts, opts)
			callOpts[len(opts)] = grpc.Peer(&pr)

			err := invoker(tryCtx, method, req, reply, cc, callOpts...)
			if cancelTry != nil {
				cancelTry()
			}

			if info, ok := pr.AuthInfo.(dataplane.AuthInfo); ok && info.Endpoint.InstanceID != "" {
				lastEPID = info.Endpoint.InstanceID
				lastViaRelay = info.ViaRelay
				if err == nil {
					n.runtime.RecordEndpointResult(service, info.Endpoint, true)
				} else if ctx.Err() == nil {
					switch status.Code(err) {
					case codes.Unavailable, codes.ResourceExhausted, codes.Internal, codes.DeadlineExceeded:
						n.runtime.RecordEndpointResult(service, info.Endpoint, false)
					default:
						n.runtime.RecordEndpointResult(service, info.Endpoint, true)
					}
				}
			}

			if err == nil {
				n.runtime.RecordTraffic(ctx, TrafficEvent{
					Direction:  Outbound,
					Protocol:   model.ProtocolGRPC,
					Service:    service,
					EndpointID: lastEPID,
					Attempts:   attempt,
					Duration:   time.Since(started),
					ViaRelay:   lastViaRelay,
				})
				return nil
			}
			lastErr = err
			if attempt < maxAttempts && baseCtx.Err() == nil && shouldRetryGRPC(retryPolicy, err) {
				if waitErr := waitRetryBackoff(baseCtx, retryPolicy, attempt); waitErr != nil {
					n.runtime.RecordTraffic(ctx, TrafficEvent{
						Direction:  Outbound,
						Protocol:   model.ProtocolGRPC,
						Service:    service,
						EndpointID: lastEPID,
						Attempts:   attempt,
						Duration:   time.Since(started),
						Err:        lastErr,
						ViaRelay:   lastViaRelay,
					})
					return lastErr
				}
				continue
			}
			n.runtime.RecordTraffic(ctx, TrafficEvent{
				Direction:  Outbound,
				Protocol:   model.ProtocolGRPC,
				Service:    service,
				EndpointID: lastEPID,
				Attempts:   attempt,
				Duration:   time.Since(started),
				Err:        lastErr,
				ViaRelay:   lastViaRelay,
			})
			return lastErr
		}
		return lastErr
	}
}

func shouldRetryGRPC(rp *model.RetryPolicy, err error) bool {
	if rp == nil || err == nil {
		return false
	}
	code := status.Code(err)
	if len(rp.RetryOn) == 0 {
		return code == codes.Unavailable
	}
	for _, cond := range rp.RetryOn {
		switch cond {
		case "unavailable", "connect-failure":
			if code == codes.Unavailable {
				return true
			}
		case "resource-exhausted":
			if code == codes.ResourceExhausted {
				return true
			}
		case "deadline-exceeded":
			if code == codes.DeadlineExceeded || errors.Is(err, context.DeadlineExceeded) {
				return true
			}
		}
	}
	return false
}
func (n *Node) GRPCServerCredentials() credentials.TransportCredentials {
	return meshCredentials{server: true}
}

type meshCredentials struct {
	service ServiceRef
	server  bool
}

func (c meshCredentials) authenticate(conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	m, ok := conn.(*dataplane.Conn)
	id, verified := dataplane.PeerID(conn)
	if !ok || !verified || m.Outbound() == c.server || (!c.server && m.Service() != c.service) {
		return nil, nil, ErrDenied
	}
	return conn, dataplane.AuthInfo{CommonAuthInfo: credentials.CommonAuthInfo{SecurityLevel: credentials.PrivacyAndIntegrity}, ID: id, Service: m.Service(), Endpoint: m.Endpoint(), ViaRelay: m.ViaRelay()}, nil
}
func (c meshCredentials) ClientHandshake(_ context.Context, _ string, conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.authenticate(conn)
}
func (c meshCredentials) ServerHandshake(conn net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return c.authenticate(conn)
}
func (meshCredentials) Info() credentials.ProtocolInfo {
	return credentials.ProtocolInfo{SecurityProtocol: "fastmesh", SecurityVersion: "1"}
}
func (c meshCredentials) Clone() credentials.TransportCredentials { return c }
func (meshCredentials) OverrideServerName(string) error           { return nil }

// GRPCAuthorizer treats each method as POST /package.Service/Method. Both
// unary and streaming RPCs obtain identity from the verified mesh connection.
func (n *Node) GRPCAuthorizer(service ServiceRef) (grpc.UnaryServerInterceptor, grpc.StreamServerInterceptor) {
	authorize := func(ctx context.Context, method string) error {
		p, ok := peer.FromContext(ctx)
		if !ok {
			return status.Error(codes.Unauthenticated, "missing mesh peer")
		}
		info, ok := p.AuthInfo.(dataplane.AuthInfo)
		if !ok || info.Service != service {
			return status.Error(codes.Unauthenticated, "wrong mesh service")
		}
		plan := n.runtime.CurrentPlan()
		if !dataplane.Fresh(plan) {
			return status.Error(codes.PermissionDenied, "service access denied")
		}
		dec := n.runtime.AuthorizeGRPC(plan, service, info.ID, method)
		if dec.Audited {
			n.runtime.RecordAudit(model.DirectionInbound, service, info.ID, dec.Allowed, method)
		}
		if !dec.Allowed {
			return status.Error(codes.PermissionDenied, "service access denied")
		}
		return nil
	}
	unary := func(ctx context.Context, req any, info *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
		if err := authorize(ctx, info.FullMethod); err != nil {
			return nil, err
		}
		return handler(ctx, req)
	}
	stream := func(srv any, ss grpc.ServerStream, info *grpc.StreamServerInfo, handler grpc.StreamHandler) error {
		check := func() error { return authorize(ss.Context(), info.FullMethod) }
		if err := check(); err != nil {
			return err
		}
		return handler(srv, &authorizedStream{ServerStream: ss, check: check})
	}
	return unary, stream
}

type authorizedStream struct {
	grpc.ServerStream
	check func() error
}

func (s *authorizedStream) RecvMsg(m any) error {
	if err := s.check(); err != nil {
		return err
	}
	if err := s.ServerStream.RecvMsg(m); err != nil {
		return err
	}
	// Policy can change while RecvMsg blocks waiting for a peer message.
	return s.check()
}
func (s *authorizedStream) SendMsg(m any) error {
	if err := s.check(); err != nil {
		return err
	}
	return s.ServerStream.SendMsg(m)
}
