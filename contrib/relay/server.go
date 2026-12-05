package relay

import (
	"context"
	"crypto/rand"
	"crypto/tls"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fastabc/fastmesh/identity/spiffe"
	"github.com/fastabc/fastmesh/model"
	"github.com/spiffe/go-spiffe/v2/bundle/x509bundle"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"golang.org/x/net/http2"
)

const (
	defaultMaxSlotsPerPrincipal   = 64
	defaultMaxStreamsPerPrincipal = 1024
	defaultMaxPendingPerSlot      = 128
	defaultAcceptTimeout          = 5 * time.Second
	defaultIdleTimeout            = 5 * time.Minute
	defaultDrainTimeout           = 15 * time.Second
	defaultKeepaliveInterval      = 25 * time.Second
)

// StreamAuthorizer allows embedding hosts (such as FastGate) to enforce
// pre-stream admission and quota checks before a /listen or /dial is accepted.
type StreamAuthorizer interface {
	AuthorizeListen(ctx context.Context, provider spiffeid.ID, slot string) error
	AuthorizeDial(ctx context.Context, consumer, targetOwner spiffeid.ID, slot string) error
}

// ByteQuotaHook allows embedding hosts (such as FastGate UsageQuota) to meter
// and enforce byte-level quotas during live blind forwarding. Returning a
// non-nil error immediately terminates the relayed stream.
type ByteQuotaHook interface {
	ConsumeBytes(ctx context.Context, consumer, provider spiffeid.ID, bytes int64) error
}

// ServerObserver receives optional lifecycle callbacks from a relay Server.
// Implementations must be concurrency safe and non-blocking.
type ServerObserver interface {
	OnSlotRegistered(provider spiffeid.ID, slot string)
	OnSlotUnregistered(provider spiffeid.ID, slot string)
	OnStreamPaired(consumer, provider spiffeid.ID, slot string)
	OnStreamClosed(consumer, provider spiffeid.ID, slot string, bytesUp, bytesDown int64, err error)
	OnStreamRejected(peer spiffeid.ID, path, reason string)
}

// ServerConfig configures a stateless HTTP/2 blind relay Server.
type ServerConfig struct {
	Identity         spiffe.Source
	TrustDomain      string
	FederatedBundles *x509bundle.Set

	MaxSlotsPerPrincipal   int
	MaxStreamsPerPrincipal int
	MaxPendingPerSlot      int
	AcceptTimeout          time.Duration
	IdleTimeout            time.Duration
	DrainTimeout           time.Duration
	KeepaliveInterval      time.Duration

	Authorizer StreamAuthorizer
	QuotaHook  ByteQuotaHook
	Observer   ServerObserver
}

type slotKey struct {
	owner string
	slot  string
}

type slotListener struct {
	owner    spiffeid.ID
	slot     string
	notifyCh chan controlMessage
	done     chan struct{}
}

type pendingSession struct {
	id         string
	owner      spiffeid.ID
	consumer   spiffeid.ID
	slot       string
	dialReq    *http.Request
	dialWriter http.ResponseWriter
	dialFlush  http.Flusher
	closed     atomic.Bool
	pairedCh   chan acceptSide
	doneCh     chan struct{}
}

type acceptSide struct {
	req    *http.Request
	writer http.ResponseWriter
	flush  http.Flusher
	doneCh chan struct{}
}

// Server is a stateless HTTP/2 full-duplex blind relay. It can be run
// standalone via Serve or embedded into an existing HTTPS/H2 server via Handler.
type Server struct {
	cfg ServerConfig

	mu             sync.Mutex
	draining       bool
	slots          map[slotKey]*slotListener
	slotsPerPeer   map[string]int
	streamsPerPeer map[string]int
	pendingPerSlot map[slotKey]int
	pending        map[string]*pendingSession

	httpServerMu sync.Mutex
	httpServer   *http.Server
}

// NewServer creates a stateless relay Server with safe default guardrails.
func NewServer(cfg ServerConfig) (*Server, error) {
	if cfg.Identity == nil {
		return nil, errors.New("relay: identity source required")
	}
	if cfg.TrustDomain == "" {
		return nil, errors.New("relay: trust domain required")
	}
	if cfg.MaxSlotsPerPrincipal <= 0 {
		cfg.MaxSlotsPerPrincipal = defaultMaxSlotsPerPrincipal
	}
	if cfg.MaxStreamsPerPrincipal <= 0 {
		cfg.MaxStreamsPerPrincipal = defaultMaxStreamsPerPrincipal
	}
	if cfg.MaxPendingPerSlot <= 0 {
		cfg.MaxPendingPerSlot = defaultMaxPendingPerSlot
	}
	if cfg.AcceptTimeout <= 0 {
		cfg.AcceptTimeout = defaultAcceptTimeout
	}
	if cfg.IdleTimeout <= 0 {
		cfg.IdleTimeout = defaultIdleTimeout
	}
	if cfg.DrainTimeout <= 0 {
		cfg.DrainTimeout = defaultDrainTimeout
	}
	if cfg.KeepaliveInterval <= 0 {
		cfg.KeepaliveInterval = defaultKeepaliveInterval
	}
	return &Server{
		cfg:            cfg,
		slots:          make(map[slotKey]*slotListener),
		slotsPerPeer:   make(map[string]int),
		streamsPerPeer: make(map[string]int),
		pendingPerSlot: make(map[slotKey]int),
		pending:        make(map[string]*pendingSession),
	}, nil
}

// Handler returns an http.Handler serving /fastmesh.relay.v1/{listen,dial,accept}.
// Embedding hosts can mount it directly on an existing SPIFFE mTLS HTTPS/H2 mux.
func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc(PathListen, s.handleListen)
	mux.HandleFunc(PathDial, s.handleDial)
	mux.HandleFunc(PathAccept, s.handleAccept)
	return mux
}

// Serve runs the standalone HTTP/2 SPIFFE mTLS relay server on ln until ctx is
// canceled, then initiates a graceful drain via Shutdown.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	if ln == nil {
		return errors.New("relay: listener required")
	}
	x509Src := spiffe.NewX509Source(ctx, s.cfg.Identity)
	if s.cfg.FederatedBundles != nil {
		fed := make(map[spiffeid.TrustDomain][][]byte)
		for _, b := range s.cfg.FederatedBundles.Bundles() {
			auths := b.X509Authorities()
			ders := make([][]byte, 0, len(auths))
			for _, cert := range auths {
				ders = append(ders, cert.Raw)
			}
			if len(ders) > 0 {
				fed[b.TrustDomain()] = ders
			}
		}
		x509Src.SetFederatedBundles(fed)
	}
	tlsCfg, err := spiffe.ServerTLSConfigFromX509Source(x509Src, s.cfg.TrustDomain, false)
	if err != nil {
		return err
	}
	tlsCfg.NextProtos = []string{"h2"}
	srv := &http.Server{
		Handler:     s.Handler(),
		IdleTimeout: s.cfg.IdleTimeout,
		TLSConfig:   tlsCfg,
	}
	if err := http2.ConfigureServer(srv, &http2.Server{}); err != nil {
		return err
	}
	s.httpServerMu.Lock()
	s.httpServer = srv
	s.httpServerMu.Unlock()

	errCh := make(chan error, 1)
	go func() {
		errCh <- srv.Serve(tls.NewListener(ln, tlsCfg))
	}()

	select {
	case err := <-errCh:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	case <-ctx.Done():
		drainCtx, cancel := context.WithTimeout(context.Background(), s.cfg.DrainTimeout)
		defer cancel()
		_ = s.Shutdown(drainCtx)
		err := <-errCh
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}

// Shutdown marks the relay as draining (rejecting new requests with 503),
// notifies all connected /listen control streams with {"type":"drain"}, and
// gracefully shuts down the underlying HTTP/2 server (sending GOAWAY).
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	s.draining = true
	listeners := make([]*slotListener, 0, len(s.slots))
	for _, l := range s.slots {
		listeners = append(listeners, l)
	}
	s.mu.Unlock()

	for _, l := range listeners {
		select {
		case l.notifyCh <- controlMessage{Type: "drain"}:
		default:
		}
	}

	s.httpServerMu.Lock()
	srv := s.httpServer
	s.httpServerMu.Unlock()
	if srv != nil {
		return srv.Shutdown(ctx)
	}
	return nil
}

func (s *Server) authenticateRequest(r *http.Request) (spiffeid.ID, error) {
	if r.TLS == nil {
		return spiffeid.ID{}, errors.New("missing mTLS connection")
	}
	id, _, err := spiffe.PeerIDFromTLS(*r.TLS)
	if err != nil {
		return spiffeid.ID{}, err
	}
	if id.TrustDomain().String() != s.cfg.TrustDomain {
		if s.cfg.FederatedBundles == nil {
			return spiffeid.ID{}, errors.New("untrusted peer trust domain")
		}
		if _, err := s.cfg.FederatedBundles.GetX509BundleForTrustDomain(id.TrustDomain()); err != nil {
			return spiffeid.ID{}, errors.New("untrusted peer trust domain")
		}
	}
	return id, nil
}

func (s *Server) reject(w http.ResponseWriter, peer spiffeid.ID, path string, code int, reason string) {
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnStreamRejected(peer, path, reason)
	}
	w.Header().Set(HeaderRelayReason, reason)
	http.Error(w, reason, code)
}

func (s *Server) handleListen(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	peerID, err := s.authenticateRequest(r)
	if err != nil {
		s.reject(w, spiffeid.ID{}, PathListen, http.StatusUnauthorized, "unauthenticated")
		return
	}
	slot := r.Header.Get(HeaderSlot)
	if !model.ValidRelaySlot(slot) {
		s.reject(w, peerID, PathListen, http.StatusBadRequest, "invalid_slot")
		return
	}
	if s.cfg.Authorizer != nil {
		if err := s.cfg.Authorizer.AuthorizeListen(r.Context(), peerID, slot); err != nil {
			s.reject(w, peerID, PathListen, http.StatusForbidden, "authorizer_denied")
			return
		}
	}

	key := slotKey{owner: peerID.String(), slot: slot}
	ln := &slotListener{
		owner:    peerID,
		slot:     slot,
		notifyCh: make(chan controlMessage, s.cfg.MaxPendingPerSlot+4),
		done:     make(chan struct{}),
	}

	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		s.reject(w, peerID, PathListen, http.StatusServiceUnavailable, "draining")
		return
	}
	if _, exists := s.slots[key]; !exists && s.slotsPerPeer[key.owner] >= s.cfg.MaxSlotsPerPrincipal {
		s.mu.Unlock()
		s.reject(w, peerID, PathListen, http.StatusTooManyRequests, "slot_limit_exceeded")
		return
	}
	if prev, exists := s.slots[key]; exists {
		close(prev.done)
	} else {
		s.slotsPerPeer[key.owner]++
	}
	s.slots[key] = ln
	s.mu.Unlock()

	if s.cfg.Observer != nil {
		s.cfg.Observer.OnSlotRegistered(peerID, slot)
	}
	defer func() {
		s.mu.Lock()
		if s.slots[key] == ln {
			delete(s.slots, key)
			s.slotsPerPeer[key.owner]--
			if s.slotsPerPeer[key.owner] <= 0 {
				delete(s.slotsPerPeer, key.owner)
			}
		}
		s.mu.Unlock()
		if s.cfg.Observer != nil {
			s.cfg.Observer.OnSlotUnregistered(peerID, slot)
		}
	}()

	rc := http.NewResponseController(w)
	_ = rc.EnableFullDuplex()
	w.Header().Set("Content-Type", "application/x-ndjson")
	w.WriteHeader(http.StatusOK)
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	enc := json.NewEncoder(w)
	keepalive := time.NewTicker(s.cfg.KeepaliveInterval)
	defer keepalive.Stop()

	for {
		select {
		case <-r.Context().Done():
			return
		case <-ln.done:
			return
		case msg := <-ln.notifyCh:
			if err := enc.Encode(msg); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
			if msg.Type == "drain" {
				return
			}
		case <-keepalive.C:
			if err := enc.Encode(controlMessage{Type: "ping"}); err != nil {
				return
			}
			if flusher != nil {
				flusher.Flush()
			}
		}
	}
}

func (s *Server) handleDial(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	consumerID, err := s.authenticateRequest(r)
	if err != nil {
		s.reject(w, spiffeid.ID{}, PathDial, http.StatusUnauthorized, "unauthenticated")
		return
	}
	ownerStr := r.Header.Get(HeaderOwner)
	targetOwner, err := spiffeid.FromString(ownerStr)
	if err != nil {
		s.reject(w, consumerID, PathDial, http.StatusBadRequest, "invalid_owner")
		return
	}
	slot := r.Header.Get(HeaderSlot)
	if !model.ValidRelaySlot(slot) {
		s.reject(w, consumerID, PathDial, http.StatusBadRequest, "invalid_slot")
		return
	}
	if s.cfg.Authorizer != nil {
		if err := s.cfg.Authorizer.AuthorizeDial(r.Context(), consumerID, targetOwner, slot); err != nil {
			s.reject(w, consumerID, PathDial, http.StatusForbidden, "authorizer_denied")
			return
		}
	}

	key := slotKey{owner: targetOwner.String(), slot: slot}
	sessID := newSessionID()
	rc := http.NewResponseController(w)
	_ = rc.EnableFullDuplex()
	flusher, _ := w.(http.Flusher)

	sess := &pendingSession{
		id:         sessID,
		owner:      targetOwner,
		consumer:   consumerID,
		slot:       slot,
		dialReq:    r,
		dialWriter: w,
		dialFlush:  flusher,
		pairedCh:   make(chan acceptSide, 1),
		doneCh:     make(chan struct{}),
	}

	s.mu.Lock()
	if s.draining {
		s.mu.Unlock()
		s.reject(w, consumerID, PathDial, http.StatusServiceUnavailable, "draining")
		return
	}
	ln, ok := s.slots[key]
	if !ok {
		s.mu.Unlock()
		s.reject(w, consumerID, PathDial, http.StatusNotFound, "slot_not_found")
		return
	}
	if s.streamsPerPeer[consumerID.String()] >= s.cfg.MaxStreamsPerPrincipal {
		s.mu.Unlock()
		s.reject(w, consumerID, PathDial, http.StatusTooManyRequests, "stream_limit_exceeded")
		return
	}
	if s.pendingPerSlot[key] >= s.cfg.MaxPendingPerSlot {
		s.mu.Unlock()
		s.reject(w, consumerID, PathDial, http.StatusTooManyRequests, "pending_limit_exceeded")
		return
	}
	s.streamsPerPeer[consumerID.String()]++
	s.pendingPerSlot[key]++
	s.pending[sessID] = sess
	s.mu.Unlock()

	cleanupPending := func() {
		s.mu.Lock()
		if _, stillPending := s.pending[sessID]; stillPending {
			delete(s.pending, sessID)
			s.pendingPerSlot[key]--
			if s.pendingPerSlot[key] <= 0 {
				delete(s.pendingPerSlot, key)
			}
		}
		s.mu.Unlock()
	}
	defer func() {
		cleanupPending()
		s.mu.Lock()
		s.streamsPerPeer[consumerID.String()]--
		if s.streamsPerPeer[consumerID.String()] <= 0 {
			delete(s.streamsPerPeer, consumerID.String())
		}
		s.mu.Unlock()
	}()

	select {
	case ln.notifyCh <- controlMessage{Type: "accept", SessionID: sessID, PeerID: consumerID.String()}:
	default:
		s.reject(w, consumerID, PathDial, http.StatusTooManyRequests, "slot_queue_full")
		return
	}

	timer := time.NewTimer(s.cfg.AcceptTimeout)
	defer timer.Stop()

	var accepted acceptSide
	select {
	case accepted = <-sess.pairedCh:
	case <-timer.C:
		if sess.closed.Swap(true) {
			// handleAccept already claimed pairing; release it cleanly so it never leaks.
			accepted = <-sess.pairedCh
			close(accepted.doneCh)
		}
		s.reject(w, consumerID, PathDial, http.StatusGatewayTimeout, "accept_timeout")
		return
	case <-r.Context().Done():
		if sess.closed.Swap(true) {
			accepted = <-sess.pairedCh
			close(accepted.doneCh)
		}
		return
	}

	// Paired! Immediately flush 200 OK headers on both sides so inner TLS ClientHello flows immediately.
	w.WriteHeader(http.StatusOK)
	if flusher != nil {
		flusher.Flush()
	}
	accepted.writer.WriteHeader(http.StatusOK)
	if accepted.flush != nil {
		accepted.flush.Flush()
	}
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnStreamPaired(consumerID, targetOwner, slot)
	}

	var abortOnce sync.Once
	abortBoth := func() {
		abortOnce.Do(func() {
			_ = http.NewResponseController(w).SetReadDeadline(time.Now())
			_ = http.NewResponseController(accepted.writer).SetReadDeadline(time.Now())
			_ = r.Body.Close()
			_ = accepted.req.Body.Close()
		})
	}

	var bytesUp, bytesDown atomic.Int64
	var wg sync.WaitGroup
	wg.Add(2)
	var upErr, downErr error

	// Consumer -> Provider
	go func() {
		defer wg.Done()
		var n int64
		n, upErr = copyHalfDuplex(r.Context(), accepted.writer, accepted.flush, r.Body, consumerID, targetOwner, s.cfg.QuotaHook)
		bytesUp.Store(n)
		if upErr != nil {
			abortBoth()
		}
	}()

	// Provider -> Consumer
	go func() {
		defer wg.Done()
		var n int64
		n, downErr = copyHalfDuplex(accepted.req.Context(), w, flusher, accepted.req.Body, consumerID, targetOwner, s.cfg.QuotaHook)
		bytesDown.Store(n)
		if downErr != nil {
			abortBoth()
		}
	}()

	wg.Wait()
	close(accepted.doneCh)
	if s.cfg.Observer != nil {
		s.cfg.Observer.OnStreamClosed(consumerID, targetOwner, slot, bytesUp.Load(), bytesDown.Load(), errors.Join(upErr, downErr))
	}
}

func (s *Server) handleAccept(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	providerID, err := s.authenticateRequest(r)
	if err != nil {
		s.reject(w, spiffeid.ID{}, PathAccept, http.StatusUnauthorized, "unauthenticated")
		return
	}
	sessID := r.Header.Get(HeaderSession)
	if sessID == "" {
		s.reject(w, providerID, PathAccept, http.StatusBadRequest, "missing_session")
		return
	}

	s.mu.Lock()
	sess, ok := s.pending[sessID]
	if !ok {
		s.mu.Unlock()
		s.reject(w, providerID, PathAccept, http.StatusNotFound, "session_not_found")
		return
	}
	// Strictly verify outer mTLS peer owns the target slot!
	if sess.owner != providerID {
		s.mu.Unlock()
		s.reject(w, providerID, PathAccept, http.StatusForbidden, "owner_mismatch")
		return
	}
	delete(s.pending, sessID)
	key := slotKey{owner: sess.owner.String(), slot: sess.slot}
	s.pendingPerSlot[key]--
	if s.pendingPerSlot[key] <= 0 {
		delete(s.pendingPerSlot, key)
	}
	s.mu.Unlock()

	if sess.closed.Swap(true) {
		s.reject(w, providerID, PathAccept, http.StatusGone, "session_expired")
		return
	}

	rc := http.NewResponseController(w)
	_ = rc.EnableFullDuplex()
	flusher, _ := w.(http.Flusher)

	doneCh := make(chan struct{})
	sess.pairedCh <- acceptSide{
		req:    r,
		writer: w,
		flush:  flusher,
		doneCh: doneCh,
	}

	select {
	case <-doneCh:
	case <-r.Context().Done():
	}
}

// copyHalfDuplex blinds-copies one direction over HTTP/2, flushing after every
// Write so inner SPIFFE mTLS handshake frames are never buffered, and enforcing
// ByteQuotaHook in real time when configured.
func copyHalfDuplex(
	ctx context.Context,
	dst io.Writer,
	flusher http.Flusher,
	src io.Reader,
	consumer, provider spiffeid.ID,
	quota ByteQuotaHook,
) (int64, error) {
	buf := make([]byte, 32*1024)
	var total int64
	for {
		nr, rerr := src.Read(buf)
		if nr > 0 {
			if quota != nil {
				if err := quota.ConsumeBytes(ctx, consumer, provider, int64(nr)); err != nil {
					return total, err
				}
			}
			nw, werr := dst.Write(buf[:nr])
			if flusher != nil {
				flusher.Flush()
			}
			total += int64(nw)
			if werr != nil {
				return total, werr
			}
			if nw != nr {
				return total, io.ErrShortWrite
			}
		}
		if rerr != nil {
			if errors.Is(rerr, io.EOF) {
				return total, nil
			}
			return total, rerr
		}
	}
}

func newSessionID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return hex.EncodeToString(b[:])
}
