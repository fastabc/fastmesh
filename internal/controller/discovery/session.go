package discovery

import (
	"errors"
	"io"
	"time"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/model"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type pendingPush struct {
	nonce         string
	revision      string
	inputRevision int64
	sentAt        time.Time
}

type sessionState struct {
	lastSent, acked, nacked string
	pending                 pendingPush
	dirty, forcePush        bool
}

func (s *Server) runFullSession(stream grpc.BidiStreamingServer[discoveryv1.DiscoveryRequest, discoveryv1.DiscoveryResponse]) (streamErr error) {
	const mode = "full"
	ctx, started := stream.Context(), time.Now()
	defer func() {
		if s.observer != nil {
			s.observer.RecordDiscoveryStreamEnd(streamEndReason(streamErr), time.Since(started))
		}
	}()
	release, err := s.reserveStream()
	if err != nil {
		return err
	}
	defer release()
	defer s.streamOpened()()
	first, err := firstRequest(ctx, stream.Recv, s.cfg.FirstRequestTimeout)
	if err != nil {
		return err
	}
	node := first.GetNode()
	typeURL := first.GetTypeUrl()
	if typeURL == "" {
		typeURL = s.cfg.DefaultTypeURL
	}
	initial, err := s.authorize(ctx, node.GetId(), "", typeURL)
	if err != nil {
		return err
	}
	releaseNode, err := s.reserveNode(initial.Identity)
	if err != nil {
		return err
	}
	defer releaseNode()
	s.recordStreamConnect(initial.Identity)
	defer s.recordStreamDisconnect(initial.Identity)
	tenant := initial.Identity.Tenant
	requests, recvErr := make(chan *discoveryv1.DiscoveryRequest, 8), make(chan error, 1)
	go recvLoop(stream, requests, recvErr)
	changes, err := s.cfg.Watch(ctx, initial, typeURL)
	if err != nil {
		return err
	}
	var state sessionState
	ackTimer := time.NewTimer(s.cfg.AckTimeout)
	ackTimer.Stop()
	defer ackTimer.Stop()
	push := func(force bool) (pushErr error) {
		if state.pending.nonce != "" {
			state.dirty = true
			return nil
		}
		started := time.Now()
		defer func() { s.recordPush(mode, pushErr, started) }()
		session, err := s.authorize(ctx, node.GetId(), tenant, typeURL)
		if err != nil {
			return err
		}
		built, err := s.cfg.Builder.Build(ctx, BuildRequest{Session: session, TypeURL: typeURL})
		if err != nil {
			return err
		}
		version := built.Revision + ":" + nodeVersion(session.Node)
		if !force && (version == state.lastSent || version == state.nacked) {
			if s.observer != nil {
				s.observer.RecordDiscoveryPushSkipped(mode)
			}
			return nil
		}
		if err := built.sign(ctx); err != nil {
			return err
		}
		pushNonce := newNonce()
		response := &discoveryv1.DiscoveryResponse{
			VersionInfo:       built.Revision,
			Resources:         built.Resources,
			Nonce:             pushNonce,
			TypeUrl:           typeURL,
			SnapshotSignature: built.Signature,
			Node:              session.Node,
		}
		if typeURL == model.PlanTypeURL && proto.Size(response) > model.MaxPlanEnvelopeBytes {
			return status.Error(codes.ResourceExhausted, model.ErrPlanTooLarge.Error())
		}
		if _, ok := model.ParseHostConfigTypeURL(typeURL); ok && proto.Size(response) > model.MaxHostConfigEnvelopeBytes {
			return status.Error(codes.ResourceExhausted, model.ErrHostConfigTooLarge.Error())
		}
		if err := sendResponse(ctx, func() error { return stream.Send(response) }, s.cfg.AckTimeout); err != nil {
			return err
		}
		sentAt := time.Now()
		state.lastSent = version
		state.pending = pendingPush{
			nonce:         pushNonce,
			revision:      built.Revision,
			inputRevision: built.InputRevision,
			sentAt:        sentAt,
		}
		s.recordStreamPush(initial.Identity, built.Revision, sentAt)
		ackTimer.Reset(s.cfg.AckTimeout)
		return nil
	}
	if err := push(false); err != nil {
		return err
	}
	heartbeat := time.NewTicker(s.cfg.HeartbeatInterval)
	defer heartbeat.Stop()
	coalesce := newCoalescer(s.cfg.CoalesceWindow)
	defer coalesce.stop()
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ackTimer.C:
			s.recordAckWait("timeout", state.pending.sentAt)
			return status.Error(codes.DeadlineExceeded, "discovery: acknowledgement timeout")
		case err := <-recvErr:
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		case request := <-requests:
			nonce := request.GetResponseNonce()
			version := request.GetVersionInfo()
			nack := request.GetErrorDetail() != nil
			if state.pending.nonce == "" || nonce != state.pending.nonce || (!nack && version != state.pending.revision) {
				continue
			}
			ackTimer.Stop()
			result := "ack"
			if nack {
				result = "nack"
			}
			s.recordAckWait(result, state.pending.sentAt)
			s.recordAck(!nack)
			if nack {
				state.nacked = state.lastSent
				state.forcePush = false
				s.recordStreamNack(initial.Identity, state.pending.revision, request.GetErrorDetail().GetMessage(), time.Now().UTC())
			} else {
				s.recordApplied(node.GetId(), state.pending.inputRevision)
				s.recordStreamAck(initial.Identity, state.pending.revision, time.Now().UTC())
				state.acked = state.lastSent
			}
			state.pending = pendingPush{}
			if state.dirty || state.forcePush {
				force := state.forcePush
				state.dirty, state.forcePush = false, false
				if err := push(force); err != nil {
					return err
				}
			}
		case _, ok := <-changes:
			if !ok {
				return nil
			}
			coalesce.schedule()
		case <-coalesce.ch:
			coalesce.fired()
			if err := push(false); err != nil {
				return err
			}
		case <-heartbeat.C:
			// Reauthorize even while an unacknowledged or NACKed response blocks
			// pushes, without double-authorizing on the normal idle heartbeat path.
			if state.pending.nonce != "" || (state.nacked != "" && state.lastSent == state.nacked) {
				if _, err := s.authorize(ctx, node.GetId(), tenant, typeURL); err != nil {
					return err
				}
				if state.pending.nonce != "" {
					state.forcePush = true
				}
				continue
			}
			if err := push(true); err != nil {
				return err
			}
		}
	}
}

func recvLoop(stream grpc.BidiStreamingServer[discoveryv1.DiscoveryRequest, discoveryv1.DiscoveryResponse], out chan<- *discoveryv1.DiscoveryRequest, errc chan<- error) {
	for {
		r, err := stream.Recv()
		if err != nil {
			errc <- err
			return
		}
		select {
		case out <- r:
		case <-stream.Context().Done():
			return
		}
	}
}
