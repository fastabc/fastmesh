package node

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net"
	"net/http"
	"net/http/httptrace"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/internal/node/dataplane"
	"github.com/fastabc/fastmesh/model"
)

// HTTPVersion selects the HTTP wire protocol carried over mesh mTLS.
type HTTPVersion uint8

const (
	// HTTPAuto selects HTTP/1.1 or unencrypted HTTP/2 from the active plan.
	HTTPAuto HTTPVersion = iota
	// HTTP1 pins the client to HTTP/1.1 for "http" service ports.
	HTTP1
	// HTTP2 pins the client to h2c over mesh mTLS for "grpc" service ports.
	HTTP2
)

// HTTPClientOption configures a mesh-scoped HTTP client.
type HTTPClientOption func(*httpClientConfig)

type httpClientConfig struct {
	version HTTPVersion
}

// WithHTTPVersion pins the client transport independently of plan timing and
// enforces port protocol compatibility on every RoundTrip.
func WithHTTPVersion(v HTTPVersion) HTTPClientOption {
	return func(c *httpClientConfig) { c.version = v }
}

// ServeHTTP binds an HTTP-only listener and serves handler after per-request
// authorization. Close the returned listener to unpublish the endpoint.
func (n *Node) ServeHTTP(ctx context.Context, service ServiceRef, handler http.Handler) (*Listener, error) {
	if handler == nil {
		return nil, errors.New("node: HTTP handler required")
	}
	l, err := n.listen(ctx, service, true)
	if err != nil {
		return nil, err
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(true)
	protocols.SetUnencryptedHTTP2(true)
	server := &http.Server{Protocols: protocols, Handler: n.runtime.HTTPHandler(service, handler), ConnContext: dataplane.PeerContext, ReadHeaderTimeout: n.cfg.ConnectTimeout}
	n.mu.Lock()
	if n.closed {
		n.mu.Unlock()
		_ = l.Close()
		return nil, net.ErrClosed
	}
	l.httpServer = server
	n.mu.Unlock()
	go func() { _ = server.Serve(l.listener) }()
	return l, nil
}

// HTTPClient is scoped to service; both HTTP and HTTPS URLs use authenticated
// mesh connections. HTTPAuto dynamically selects HTTP/1.1 or h2c from the
// active plan on each request and rejects non-HTTP/gRPC ports. Pass
// WithHTTPVersion to pin HTTP/1.1 or h2c explicitly.
// The caller owns the standard transport's idle lifecycle.
func (n *Node) HTTPClient(service ServiceRef, opts ...HTTPClientOption) *http.Client {
	var cfg httpClientConfig
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	if cfg.version != HTTPAuto && cfg.version != HTTP1 && cfg.version != HTTP2 {
		return &http.Client{Transport: errRoundTripper{err: ErrProtocolMismatch}}
	}
	tr := &autoTransport{
		node: n,
		ref:  service,
		ver:  cfg.version,
	}
	if cfg.version != HTTP2 {
		tr.h1 = n.httpTransport(service, model.ProtocolHTTP)
	}
	if cfg.version != HTTP1 {
		tr.h2 = n.httpTransport(service, model.ProtocolGRPC)
	}
	return &http.Client{Transport: tr}
}

type errRoundTripper struct{ err error }

func (e errRoundTripper) RoundTrip(*http.Request) (*http.Response, error) { return nil, e.err }

type autoTransport struct {
	node      *Node
	ref       ServiceRef
	ver       HTTPVersion
	h1        *http.Transport
	h2        *http.Transport
	routeMu   sync.RWMutex
	routePool map[string]*http.Transport
}

func (t *autoTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	started := time.Now()
	p := t.node.runtime.CurrentPlan()
	if !dataplane.Fresh(p) {
		return nil, ErrPlanUnavailable
	}
	out := t.node.runtime.Outbound(p, t.ref)
	if out == nil {
		return nil, ErrServiceUnavailable
	}
	traffic := out.Traffic
	protocol := out.Port.Protocol
	if traffic != nil && traffic.RateLimit != nil && !t.node.runtime.AllowRequest(t.ref, traffic.RateLimit) {
		t.node.runtime.RecordTraffic(req.Context(), TrafficEvent{
			Direction:   Outbound,
			Protocol:    protocol,
			Service:     t.ref,
			Attempts:    0,
			Duration:    time.Since(started),
			Err:         ErrRateLimited,
			RateLimited: true,
		})
		return nil, ErrRateLimited
	}
	if traffic != nil && traffic.Fault != nil {
		aborted, abortCode, faultErr := dataplane.EvaluateFault(req.Context(), traffic.Fault)
		if faultErr != nil {
			t.node.runtime.RecordTraffic(req.Context(), TrafficEvent{
				Direction:     Outbound,
				Protocol:      protocol,
				Service:       t.ref,
				Attempts:      0,
				Duration:      time.Since(started),
				Err:           faultErr,
				FaultInjected: true,
			})
			return nil, faultErr
		}
		if aborted {
			t.node.runtime.RecordTraffic(req.Context(), TrafficEvent{
				Direction:     Outbound,
				Protocol:      protocol,
				Service:       t.ref,
				Attempts:      0,
				Duration:      time.Since(started),
				FaultInjected: true,
			})
			return &http.Response{
				StatusCode: abortCode,
				Status:     fmt.Sprintf("%d %s", abortCode, http.StatusText(abortCode)),
				Header:     http.Header{"X-Fastmesh-Fault": []string{"injected"}},
				Body:       io.NopCloser(strings.NewReader("fault injected by fastmesh")),
				Request:    req,
			}, nil
		}
	}
	if traffic != nil && traffic.Mirror != nil {
		t.maybeMirrorHTTP(req, traffic.Mirror)
	}
	var tr *http.Transport
	switch protocol {
	case model.ProtocolHTTP:
		if t.ver == HTTP2 {
			return nil, ErrProtocolMismatch
		}
		tr = t.h1
	case model.ProtocolGRPC:
		if t.ver == HTTP1 {
			return nil, ErrProtocolMismatch
		}
		tr = t.h2
	default:
		return nil, ErrProtocolMismatch
	}
	headerRouteName := ""
	if traffic != nil && len(traffic.HeaderRoutes) > 0 {
		if route, ok := matchHeaderRoute(req.Header, traffic.HeaderRoutes); ok {
			headerRouteName = route.Header
			tr = t.transportForHeaderRoute(protocol, route)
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
		canRetry := (!retryPolicy.IsIdempotentOnly() || isIdempotentHTTPMethod(req.Method)) &&
			(req.Body == nil || req.Body == http.NoBody || req.GetBody != nil)
		if canRetry {
			maxAttempts = retryPolicy.MaxAttempts
		}
	}

	parentCtx := req.Context()
	baseCtx := parentCtx
	var cancelReq context.CancelFunc
	if reqTimeout > 0 {
		baseCtx, cancelReq = context.WithTimeout(parentCtx, reqTimeout)
	}

	var lastEPID string
	var lastViaRelay bool
	for attempt := 1; attempt <= maxAttempts; attempt++ {
		tryCtx := baseCtx
		var cancelTry context.CancelFunc
		if perTryTimeout > 0 {
			tryCtx, cancelTry = context.WithTimeout(baseCtx, perTryTimeout)
		}

		attemptReq := req.Clone(tryCtx)
		if attempt > 1 && req.Body != nil && req.Body != http.NoBody {
			body, err := req.GetBody()
			if err != nil {
				if cancelTry != nil {
					cancelTry()
				}
				if cancelReq != nil {
					cancelReq()
				}
				t.node.runtime.RecordTraffic(parentCtx, TrafficEvent{
					Direction:   Outbound,
					Protocol:    protocol,
					Service:     t.ref,
					EndpointID:  lastEPID,
					HeaderRoute: headerRouteName,
					Attempts:    attempt,
					Duration:    time.Since(started),
					Err:         err,
					ViaRelay:    lastViaRelay,
				})
				return nil, err
			}
			attemptReq.Body = body
		}

		var epMu sync.Mutex
		var usedEP model.Endpoint
		var usedRelay bool
		var hasEP atomic.Bool
		trace := &httptrace.ClientTrace{
			GotConn: func(info httptrace.GotConnInfo) {
				if mc, ok := info.Conn.(*dataplane.Conn); ok {
					epMu.Lock()
					usedEP = mc.Endpoint()
					usedRelay = mc.ViaRelay()
					epMu.Unlock()
					hasEP.Store(true)
				}
			},
		}
		attemptReq = attemptReq.WithContext(httptrace.WithClientTrace(attemptReq.Context(), trace))

		resp, err := tr.RoundTrip(attemptReq)
		if hasEP.Load() {
			epMu.Lock()
			ep := usedEP
			lastViaRelay = usedRelay
			epMu.Unlock()
			lastEPID = ep.InstanceID
			if err != nil || resp.StatusCode >= http.StatusInternalServerError {
				if parentCtx.Err() == nil {
					t.node.runtime.RecordEndpointResult(t.ref, ep, false)
				}
			} else {
				t.node.runtime.RecordEndpointResult(t.ref, ep, true)
			}
		}

		if attempt < maxAttempts && baseCtx.Err() == nil && shouldRetryHTTP(retryPolicy, resp, err) {
			if cancelTry != nil {
				cancelTry()
			}
			if resp != nil && resp.Body != nil {
				_ = resp.Body.Close()
			}
			if waitErr := waitRetryBackoff(baseCtx, retryPolicy, attempt); waitErr != nil {
				if cancelReq != nil {
					cancelReq()
				}
				t.node.runtime.RecordTraffic(parentCtx, TrafficEvent{
					Direction:   Outbound,
					Protocol:    protocol,
					Service:     t.ref,
					EndpointID:  lastEPID,
					HeaderRoute: headerRouteName,
					Attempts:    attempt,
					Duration:    time.Since(started),
					Err:         waitErr,
					ViaRelay:    lastViaRelay,
				})
				return nil, waitErr
			}
			continue
		}

		if err != nil {
			if cancelTry != nil {
				cancelTry()
			}
			if cancelReq != nil {
				cancelReq()
			}
			t.node.runtime.RecordTraffic(parentCtx, TrafficEvent{
				Direction:   Outbound,
				Protocol:    protocol,
				Service:     t.ref,
				EndpointID:  lastEPID,
				HeaderRoute: headerRouteName,
				Attempts:    attempt,
				Duration:    time.Since(started),
				Err:         err,
				ViaRelay:    lastViaRelay,
			})
			return nil, err
		}
		t.node.runtime.RecordTraffic(parentCtx, TrafficEvent{
			Direction:   Outbound,
			Protocol:    protocol,
			Service:     t.ref,
			EndpointID:  lastEPID,
			HeaderRoute: headerRouteName,
			Attempts:    attempt,
			Duration:    time.Since(started),
			ViaRelay:    lastViaRelay,
		})
		if resp != nil && (cancelTry != nil || cancelReq != nil) {
			resp.Body = &cancelOnCloseReadCloser{
				ReadCloser: resp.Body,
				cancelTry:  cancelTry,
				cancelReq:  cancelReq,
			}
		}
		return resp, nil
	}
	if cancelReq != nil {
		cancelReq()
	}
	t.node.runtime.RecordTraffic(parentCtx, TrafficEvent{
		Direction:   Outbound,
		Protocol:    protocol,
		Service:     t.ref,
		EndpointID:  lastEPID,
		HeaderRoute: headerRouteName,
		Attempts:    maxAttempts,
		Duration:    time.Since(started),
		Err:         baseCtx.Err(),
		ViaRelay:    lastViaRelay,
	})
	return nil, baseCtx.Err()
}

func (t *autoTransport) maybeMirrorHTTP(req *http.Request, mirror *model.MirrorPolicy) {
	if mirror == nil || mirror.Percentage <= 0 {
		return
	}
	if req.Header.Get("X-Fastmesh-Shadow") == "true" {
		return
	}
	if mirror.Percentage < 100 && rand.Float64()*100 >= mirror.Percentage {
		return
	}
	if t.node.mirrorSem == nil {
		return
	}
	select {
	case t.node.mirrorSem <- struct{}{}: 
	default:
		return
	}
	timeout := mirror.Timeout
	if timeout <= 0 {
		timeout = 2 * time.Second
	}
	var bodyBytes []byte
	if req.Body != nil && req.Body != http.NoBody && req.GetBody != nil {
		if rc, err := req.GetBody(); err == nil {
			bodyBytes, _ = io.ReadAll(io.LimitReader(rc, 64<<10))
			_ = rc.Close()
		}
	}
	shadowTarget := mirror.Service
	go func() {
		defer func() { <-t.node.mirrorSem }()
		mctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		shadowReq := req.Clone(mctx)
		shadowReq.RequestURI = ""
		shadowReq.Header.Set("X-Fastmesh-Shadow", "true")
		if len(bodyBytes) > 0 {
			shadowReq.Body = io.NopCloser(bytes.NewReader(bodyBytes))
			shadowReq.ContentLength = int64(len(bodyBytes))
		} else {
			shadowReq.Body = http.NoBody
			shadowReq.ContentLength = 0
		}
		resp, err := t.node.HTTPClient(shadowTarget).Do(shadowReq)
		if err == nil && resp != nil && resp.Body != nil {
			_, _ = io.Copy(io.Discard, resp.Body)
			_ = resp.Body.Close()
		}
	}()
}

type cancelOnCloseReadCloser struct {
	io.ReadCloser
	once      sync.Once
	cancelTry context.CancelFunc
	cancelReq context.CancelFunc
}

func (c *cancelOnCloseReadCloser) Close() error {
	err := c.ReadCloser.Close()
	c.once.Do(func() {
		if c.cancelTry != nil {
			c.cancelTry()
		}
		if c.cancelReq != nil {
			c.cancelReq()
		}
	})
	return err
}

func isIdempotentHTTPMethod(method string) bool {
	switch method {
	case "", http.MethodGet, http.MethodHead, http.MethodOptions, http.MethodPut, http.MethodDelete:
		return true
	default:
		return false
	}
}

func shouldRetryHTTP(rp *model.RetryPolicy, resp *http.Response, err error) bool {
	if rp == nil {
		return false
	}
	if len(rp.RetryOn) == 0 {
		return err != nil || (resp != nil && resp.StatusCode >= http.StatusInternalServerError && resp.StatusCode <= 599)
	}
	for _, cond := range rp.RetryOn {
		switch cond {
		case "connect-failure":
			if err != nil && !errors.Is(err, context.Canceled) && !errors.Is(err, context.DeadlineExceeded) {
				return true
			}
		case "deadline-exceeded":
			if errors.Is(err, context.DeadlineExceeded) {
				return true
			}
		case "5xx":
			if resp != nil && resp.StatusCode >= http.StatusInternalServerError && resp.StatusCode <= 599 {
				return true
			}
		case "502":
			if resp != nil && resp.StatusCode == http.StatusBadGateway {
				return true
			}
		case "503":
			if resp != nil && resp.StatusCode == http.StatusServiceUnavailable {
				return true
			}
		case "504":
			if resp != nil && resp.StatusCode == http.StatusGatewayTimeout {
				return true
			}
		}
	}
	return false
}

func waitRetryBackoff(ctx context.Context, rp *model.RetryPolicy, attempt int) error {
	base := 25 * time.Millisecond
	maxBackoff := 250 * time.Millisecond
	if rp != nil {
		if rp.Backoff > 0 {
			base = rp.Backoff
		}
		if rp.MaxBackoff > 0 {
			maxBackoff = rp.MaxBackoff
		} else if base > maxBackoff {
			maxBackoff = base
		}
	}
	delay := base
	for i := 1; i < attempt; i++ {
		if delay >= maxBackoff/2 {
			delay = maxBackoff
			break
		}
		delay *= 2
	}
	if delay > maxBackoff {
		delay = maxBackoff
	}
	if delay > 1 {
		half := delay / 2
		delay = half + time.Duration(rand.Int64N(int64(delay-half)+1))
	}
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (t *autoTransport) transportForHeaderRoute(protocol string, route model.HeaderRoute) *http.Transport {
	key := headerRoutePoolKey(protocol, route)
	t.routeMu.RLock()
	tr := t.routePool[key]
	t.routeMu.RUnlock()
	if tr != nil {
		return tr
	}
	t.routeMu.Lock()
	defer t.routeMu.Unlock()
	if t.routePool == nil {
		t.routePool = make(map[string]*http.Transport)
	}
	if tr = t.routePool[key]; tr != nil {
		return tr
	}
	protocols := new(http.Protocols)
	protocols.SetHTTP1(protocol == model.ProtocolHTTP)
	protocols.SetUnencryptedHTTP2(protocol == model.ProtocolGRPC)
	matchFn := func(ep model.Endpoint) bool { return endpointMatchesHeaderRoute(ep, route) }
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) {
		ctx, cancel := context.WithTimeout(ctx, t.node.dialTimeout())
		defer cancel()
		return t.node.runtime.DialFiltered(ctx, t.ref, matchFn)
	}
	tr = &http.Transport{Protocols: protocols, DialContext: dial, DialTLSContext: dial}
	t.routePool[key] = tr
	return tr
}

func matchHeaderRoute(h http.Header, routes []model.HeaderRoute) (model.HeaderRoute, bool) {
	if len(h) == 0 {
		return model.HeaderRoute{}, false
	}
	for _, r := range routes {
		values := h.Values(r.Header)
		for _, v := range values {
			if r.Exact != "" && v == r.Exact {
				return r, true
			}
			if r.Prefix != "" && strings.HasPrefix(v, r.Prefix) {
				return r, true
			}
		}
	}
	return model.HeaderRoute{}, false
}

func endpointMatchesHeaderRoute(ep model.Endpoint, r model.HeaderRoute) bool {
	if !r.Owner.IsZero() && ep.Owner != r.Owner {
		return false
	}
	for k, v := range r.MatchLabels {
		if ep.Labels[k] != v {
			return false
		}
	}
	return true
}

func headerRoutePoolKey(protocol string, r model.HeaderRoute) string {
	var b strings.Builder
	b.WriteString(protocol)
	b.WriteByte('|')
	b.WriteString(r.Owner.String())
	if len(r.MatchLabels) > 0 {
		keys := make([]string, 0, len(r.MatchLabels))
		for k := range r.MatchLabels {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		for _, k := range keys {
			b.WriteByte('|')
			b.WriteString(k)
			b.WriteByte('=')
			b.WriteString(r.MatchLabels[k])
		}
	}
	return b.String()
}

func (t *autoTransport) CloseIdleConnections() {
	if t.h1 != nil {
		t.h1.CloseIdleConnections()
	}
	if t.h2 != nil {
		t.h2.CloseIdleConnections()
	}
	t.routeMu.RLock()
	list := make([]*http.Transport, 0, len(t.routePool))
	for _, tr := range t.routePool {
		list = append(list, tr)
	}
	t.routeMu.RUnlock()
	for _, tr := range list {
		tr.CloseIdleConnections()
	}
}

func (n *Node) httpTransport(ref ServiceRef, protocol string) *http.Transport {
	protocols := new(http.Protocols)
	protocols.SetHTTP1(protocol == model.ProtocolHTTP)
	protocols.SetUnencryptedHTTP2(protocol == model.ProtocolGRPC)
	dial := func(ctx context.Context, _, _ string) (net.Conn, error) { return n.Dial(ctx, ref) }
	return &http.Transport{Protocols: protocols, DialContext: dial, DialTLSContext: dial}
}
