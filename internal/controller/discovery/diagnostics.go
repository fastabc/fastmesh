package discovery

import (
	"time"

	"github.com/fastabc/fastmesh/model"
)

const maxRecentNACKs = 32

// StreamNACKRecord captures one NACK received on this controller replica.
type StreamNACKRecord struct {
	Tenant  string
	NodeID  string
	Version string
	Message string
	At      time.Time
}

// LocalStreamSummary summarizes active discovery streams on the local replica.
type LocalStreamSummary struct {
	ConnectedNodes int
	RecentNACKs    []StreamNACKRecord
	MaxPlanLag     time.Duration
}

// NodeStreamDiagnostic describes one node's stream state on the local replica.
type NodeStreamDiagnostic struct {
	Connected       bool
	LastSentVersion string
	LastAckVersion  string
	LastNACKMessage string
	LastAckAt       time.Time
}

type nodeDiagEntry struct {
	tenant          string
	activeStreams   int
	lastSentVersion string
	lastSentAt      time.Time
	lastAckVersion  string
	lastAckAt       time.Time
	lastNACKMessage string
}

func (s *Server) recordStreamConnect(id model.NodeIdentity) {
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	if s.nodeDiag == nil {
		s.nodeDiag = make(map[string]*nodeDiagEntry)
	}
	e := s.nodeDiag[id.NodeID]
	if e == nil {
		e = &nodeDiagEntry{}
		s.nodeDiag[id.NodeID] = e
	}
	e.tenant = id.Tenant
	e.activeStreams++
}

func (s *Server) recordStreamDisconnect(id model.NodeIdentity) {
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	if e := s.nodeDiag[id.NodeID]; e != nil && e.activeStreams > 0 {
		e.activeStreams--
	}
}

func (s *Server) recordStreamPush(id model.NodeIdentity, version string, sentAt time.Time) {
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	if s.nodeDiag == nil {
		s.nodeDiag = make(map[string]*nodeDiagEntry)
	}
	e := s.nodeDiag[id.NodeID]
	if e == nil {
		e = &nodeDiagEntry{tenant: id.Tenant}
		s.nodeDiag[id.NodeID] = e
	}
	e.tenant = id.Tenant
	e.lastSentVersion = version
	e.lastSentAt = sentAt
}

func (s *Server) recordStreamAck(id model.NodeIdentity, version string, ackAt time.Time) {
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	if s.nodeDiag == nil {
		s.nodeDiag = make(map[string]*nodeDiagEntry)
	}
	e := s.nodeDiag[id.NodeID]
	if e == nil {
		e = &nodeDiagEntry{tenant: id.Tenant}
		s.nodeDiag[id.NodeID] = e
	}
	e.tenant = id.Tenant
	e.lastAckVersion = version
	e.lastAckAt = ackAt
	e.lastNACKMessage = ""
}

func (s *Server) recordStreamNack(id model.NodeIdentity, version, msg string, at time.Time) {
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	if s.nodeDiag == nil {
		s.nodeDiag = make(map[string]*nodeDiagEntry)
	}
	e := s.nodeDiag[id.NodeID]
	if e == nil {
		e = &nodeDiagEntry{tenant: id.Tenant}
		s.nodeDiag[id.NodeID] = e
	}
	e.tenant = id.Tenant
	e.lastNACKMessage = msg
	s.recentNACKs = append(s.recentNACKs, StreamNACKRecord{
		Tenant:  id.Tenant,
		NodeID:  id.NodeID,
		Version: version,
		Message: msg,
		At:      at,
	})
	if len(s.recentNACKs) > maxRecentNACKs {
		s.recentNACKs = append([]StreamNACKRecord(nil), s.recentNACKs[len(s.recentNACKs)-maxRecentNACKs:]...)
	}
}

// LocalSummary returns process-local discovery stream diagnostics for tenant
// (or all tenants when tenant is empty).
func (s *Server) LocalSummary(tenant string) LocalStreamSummary {
	if s == nil {
		return LocalStreamSummary{}
	}
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	now := time.Now()
	var out LocalStreamSummary
	for _, e := range s.nodeDiag {
		if tenant != "" && e.tenant != tenant {
			continue
		}
		if e.activeStreams > 0 {
			out.ConnectedNodes++
			if e.lastSentVersion != "" && e.lastSentVersion != e.lastAckVersion && !e.lastSentAt.IsZero() {
				if lag := now.Sub(e.lastSentAt); lag > out.MaxPlanLag {
					out.MaxPlanLag = lag
				}
			}
		}
	}
	for _, rec := range s.recentNACKs {
		if tenant != "" && rec.Tenant != tenant {
			continue
		}
		out.RecentNACKs = append(out.RecentNACKs, rec)
	}
	return out
}

// NodeDiagnostic returns the process-local discovery stream state for nodeID,
// or nil if this replica has no recorded stream state for nodeID.
func (s *Server) NodeDiagnostic(nodeID string) *NodeStreamDiagnostic {
	if s == nil || nodeID == "" {
		return nil
	}
	s.diagMu.Lock()
	defer s.diagMu.Unlock()
	e, ok := s.nodeDiag[nodeID]
	if !ok {
		return nil
	}
	return &NodeStreamDiagnostic{
		Connected:       e.activeStreams > 0,
		LastSentVersion: e.lastSentVersion,
		LastAckVersion:  e.lastAckVersion,
		LastNACKMessage: e.lastNACKMessage,
		LastAckAt:       e.lastAckAt,
	}
}
