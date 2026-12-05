package model

import (
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

const (
	TrafficPolicyKind = "mesh.TrafficPolicy"

	MaxRetryAttempts     = 10
	MaxConsecutiveErrors = 1000
	MaxWeight            = 10000
)

// TimeoutPolicy bounds connection, per-attempt, and overall request durations.
type TimeoutPolicy struct {
	Connect time.Duration `json:"connect,omitempty"`
	Request time.Duration `json:"request,omitempty"`
	PerTry  time.Duration `json:"per_try,omitempty"`
}

func (t *TimeoutPolicy) Validate() error {
	if t == nil {
		return nil
	}
	if t.Connect < 0 || t.Request < 0 || t.PerTry < 0 {
		return ErrInvalid
	}
	if t.Request > 0 && t.PerTry > 0 && t.PerTry > t.Request {
		return ErrInvalid
	}
	return nil
}

// RetryPolicy configures bounded jittered retries on outbound HTTP/gRPC calls.
type RetryPolicy struct {
	MaxAttempts    int           `json:"max_attempts,omitempty"`
	Backoff        time.Duration `json:"backoff,omitempty"`
	MaxBackoff     time.Duration `json:"max_backoff,omitempty"`
	RetryOn        []string      `json:"retry_on,omitempty"`
	IdempotentOnly *bool         `json:"idempotent_only,omitempty"`
}

// IsIdempotentOnly reports whether retries are restricted to idempotent requests
// (defaults to true when IdempotentOnly is nil).
func (r *RetryPolicy) IsIdempotentOnly() bool {
	return r == nil || r.IdempotentOnly == nil || *r.IdempotentOnly
}

func validRetryOn(cond string) bool {
	switch cond {
	case "connect-failure", "5xx", "502", "503", "504", "unavailable", "resource-exhausted", "deadline-exceeded":
		return true
	default:
		return false
	}
}

func (r *RetryPolicy) Validate() error {
	if r == nil {
		return nil
	}
	if r.MaxAttempts < 0 || r.MaxAttempts > MaxRetryAttempts {
		return ErrInvalid
	}
	if r.Backoff < 0 || r.MaxBackoff < 0 {
		return ErrInvalid
	}
	if r.Backoff > 0 && r.MaxBackoff > 0 && r.MaxBackoff < r.Backoff {
		return ErrInvalid
	}
	for _, cond := range r.RetryOn {
		if !validRetryOn(cond) {
			return ErrInvalid
		}
	}
	return nil
}

// OutlierDetection parameterizes per-endpoint circuit breaking and ejection caps.
type OutlierDetection struct {
	ConsecutiveErrors  int           `json:"consecutive_errors,omitempty"`
	BaseEjectionTime   time.Duration `json:"base_ejection_time,omitempty"`
	MaxEjectionPercent int           `json:"max_ejection_percent,omitempty"`
}

func (o *OutlierDetection) Validate() error {
	if o == nil {
		return nil
	}
	if o.ConsecutiveErrors < 0 || o.ConsecutiveErrors > MaxConsecutiveErrors {
		return ErrInvalid
	}
	if o.BaseEjectionTime < 0 {
		return ErrInvalid
	}
	if o.MaxEjectionPercent < 0 || o.MaxEjectionPercent > 100 {
		return ErrInvalid
	}
	return nil
}

// CellAffinityPolicy prefers endpoints in the caller's own cell before failing
// over to remote cells.
type CellAffinityPolicy struct {
	PreferLocalCell    bool `json:"prefer_local_cell,omitempty"`
	FailoverMinHealthy int  `json:"failover_min_healthy,omitempty"`
}

func (c *CellAffinityPolicy) Validate() error {
	if c == nil {
		return nil
	}
	if c.FailoverMinHealthy < 0 {
		return ErrInvalid
	}
	return nil
}

// WeightedTarget assigns relative traffic weight to endpoints matching Owner
// and/or MatchLabels.
type WeightedTarget struct {
	Owner       spiffeid.ID       `json:"owner,omitzero"`
	MatchLabels map[string]string `json:"match_labels,omitempty"`
	Weight      uint32            `json:"weight"`
}

func (w WeightedTarget) Validate() error {
	if w.Weight < 1 || w.Weight > MaxWeight {
		return ErrInvalid
	}
	if w.Owner.IsZero() && len(w.MatchLabels) == 0 {
		return ErrInvalid
	}
	for k, v := range w.MatchLabels {
		if k == "" || strings.ContainsAny(k, " \t\r\n") || strings.ContainsAny(v, "\t\r\n") {
			return ErrInvalid
		}
	}
	return nil
}

// HeaderRoute directs HTTP requests matching a header condition to endpoints
// matching Owner and/or MatchLabels (canary/lane routing).
type HeaderRoute struct {
	Header      string            `json:"header"`
	Exact       string            `json:"exact,omitempty"`
	Prefix      string            `json:"prefix,omitempty"`
	Owner       spiffeid.ID       `json:"owner,omitzero"`
	MatchLabels map[string]string `json:"match_labels,omitempty"`
}

func (r HeaderRoute) Validate() error {
	if r.Header == "" || strings.ContainsAny(r.Header, " \t\r\n:") {
		return ErrInvalid
	}
	if (r.Exact == "" && r.Prefix == "") || (r.Exact != "" && r.Prefix != "") {
		return ErrInvalid
	}
	if r.Owner.IsZero() && len(r.MatchLabels) == 0 {
		return ErrInvalid
	}
	for k, v := range r.MatchLabels {
		if k == "" || strings.ContainsAny(k, " \t\r\n") || strings.ContainsAny(v, "\t\r\n") {
			return ErrInvalid
		}
	}
	return nil
}

// RateLimitPolicy enforces a per-node token-bucket rate limit on outbound
// HTTP/gRPC calls to the target service.
type RateLimitPolicy struct {
	RequestsPerSecond float64 `json:"requests_per_second"`
	Burst             int     `json:"burst,omitempty"`
}

func (r *RateLimitPolicy) Validate() error {
	if r == nil {
		return nil
	}
	if r.RequestsPerSecond <= 0 || r.Burst < 0 {
		return ErrInvalid
	}
	return nil
}

// SlowStartPolicy ramps up traffic weight linearly for newly serving endpoints
// over Window to protect cold-start caches/runtimes.
type SlowStartPolicy struct {
	Window           time.Duration `json:"window"`
	MinWeightPercent int           `json:"min_weight_percent"`
}

func (s *SlowStartPolicy) Validate() error {
	if s == nil {
		return nil
	}
	if s.Window <= 0 || s.MinWeightPercent < 1 || s.MinWeightPercent > 99 {
		return ErrInvalid
	}
	return nil
}

// MirrorPolicy asynchronously duplicates a percentage of outbound traffic to a
// shadow service without blocking the primary request path.
type MirrorPolicy struct {
	Service    ServiceRef    `json:"service"`
	Percentage float64       `json:"percentage"`
	Timeout    time.Duration `json:"timeout,omitempty"`
}

func (m *MirrorPolicy) Validate() error {
	if m == nil {
		return nil
	}
	if !m.Service.Valid() || m.Percentage <= 0 || m.Percentage > 100 || m.Timeout < 0 {
		return ErrInvalid
	}
	return nil
}

// FaultInjectionPolicy injects controlled client-side delay and/or abort codes
// for chaos testing.
type FaultInjectionPolicy struct {
	Delay      time.Duration `json:"delay,omitempty"`
	AbortCode  int           `json:"abort_code,omitempty"`
	Percentage float64       `json:"percentage"`
}

func (f *FaultInjectionPolicy) Validate() error {
	if f == nil {
		return nil
	}
	if f.Percentage <= 0 || f.Percentage > 100 || f.Delay < 0 || f.AbortCode < 0 || (f.Delay == 0 && f.AbortCode == 0) {
		return ErrInvalid
	}
	return nil
}

// TrafficConfig holds the orthogonal traffic governance knobs projected onto
// OutboundService entries.
type TrafficConfig struct {
	Timeout          *TimeoutPolicy        `json:"timeout,omitempty"`
	Retry            *RetryPolicy          `json:"retry,omitempty"`
	OutlierDetection *OutlierDetection     `json:"outlier_detection,omitempty"`
	CellAffinity     *CellAffinityPolicy   `json:"cell_affinity,omitempty"`
	Weights          []WeightedTarget      `json:"weights,omitempty"`
	HeaderRoutes     []HeaderRoute         `json:"header_routes,omitempty"`
	RateLimit        *RateLimitPolicy      `json:"rate_limit,omitempty"`
	SlowStart        *SlowStartPolicy      `json:"slow_start,omitempty"`
	Mirror           *MirrorPolicy         `json:"mirror,omitempty"`
	Fault            *FaultInjectionPolicy `json:"fault,omitempty"`
}

func (c *TrafficConfig) Validate() error {
	if c == nil {
		return nil
	}
	if err := c.Timeout.Validate(); err != nil {
		return err
	}
	if err := c.Retry.Validate(); err != nil {
		return err
	}
	if err := c.OutlierDetection.Validate(); err != nil {
		return err
	}
	if err := c.CellAffinity.Validate(); err != nil {
		return err
	}
	for _, w := range c.Weights {
		if err := w.Validate(); err != nil {
			return err
		}
	}
	for _, hr := range c.HeaderRoutes {
		if err := hr.Validate(); err != nil {
			return err
		}
	}
	if err := c.RateLimit.Validate(); err != nil {
		return err
	}
	if err := c.SlowStart.Validate(); err != nil {
		return err
	}
	if err := c.Mirror.Validate(); err != nil {
		return err
	}
	if err := c.Fault.Validate(); err != nil {
		return err
	}
	return nil
}

// Clone returns a deep copy of c (or nil if c is nil).
func (c *TrafficConfig) Clone() *TrafficConfig {
	if c == nil {
		return nil
	}
	out := &TrafficConfig{}
	if c.Timeout != nil {
		cp := *c.Timeout
		out.Timeout = &cp
	}
	if c.Retry != nil {
		cp := *c.Retry
		cp.RetryOn = slices.Clone(c.Retry.RetryOn)
		if c.Retry.IdempotentOnly != nil {
			v := *c.Retry.IdempotentOnly
			cp.IdempotentOnly = &v
		}
		out.Retry = &cp
	}
	if c.OutlierDetection != nil {
		cp := *c.OutlierDetection
		out.OutlierDetection = &cp
	}
	if c.CellAffinity != nil {
		cp := *c.CellAffinity
		out.CellAffinity = &cp
	}
	if len(c.Weights) > 0 {
		out.Weights = make([]WeightedTarget, len(c.Weights))
		for i, w := range c.Weights {
			out.Weights[i] = WeightedTarget{
				Owner:       w.Owner,
				MatchLabels: maps.Clone(w.MatchLabels),
				Weight:      w.Weight,
			}
		}
	}
	if len(c.HeaderRoutes) > 0 {
		out.HeaderRoutes = make([]HeaderRoute, len(c.HeaderRoutes))
		for i, hr := range c.HeaderRoutes {
			out.HeaderRoutes[i] = HeaderRoute{
				Header:      hr.Header,
				Exact:       hr.Exact,
				Prefix:      hr.Prefix,
				Owner:       hr.Owner,
				MatchLabels: maps.Clone(hr.MatchLabels),
			}
		}
	}
	if c.RateLimit != nil {
		cp := *c.RateLimit
		out.RateLimit = &cp
	}
	if c.SlowStart != nil {
		cp := *c.SlowStart
		out.SlowStart = &cp
	}
	if c.Mirror != nil {
		cp := *c.Mirror
		out.Mirror = &cp
	}
	if c.Fault != nil {
		cp := *c.Fault
		out.Fault = &cp
	}
	return out
}

// TrafficPolicy attaches orthogonal traffic governance rules to a Service (all
// ports when Port is empty, or a specific named port when Port is set).
type TrafficPolicy struct {
	Tenant  string `json:"tenant"`
	Name    string `json:"name,omitempty"`
	Service string `json:"service"`
	Port    string `json:"port,omitempty"`
	TrafficConfig
}

func (p TrafficPolicy) Validate() error {
	if !ExactName(p.Tenant) || !ExactName(p.Service) || (p.Port != "" && !ExactName(p.Port)) {
		return ErrInvalid
	}
	return p.TrafficConfig.Validate()
}
