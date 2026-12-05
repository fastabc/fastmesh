// Package otel provides OpenTelemetry metrics and tracing adapters for FastMesh
// nodes and controllers without adding OTel dependencies to the core module.
package otel

import (
	"context"
	"sync"
	"time"

	"github.com/fastabc/fastmesh/controller"
	"github.com/fastabc/fastmesh/node"
	"github.com/spiffe/go-spiffe/v2/spiffeid"
	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/metric"
	"go.opentelemetry.io/otel/trace"
)

const instrumentationName = "github.com/fastabc/fastmesh/contrib/otel"

// Config configures the OpenTelemetry MeterProvider and TracerProvider used by
// NodeObserver and ControllerObserver. Nil providers default to OTel globals.
type Config struct {
	MeterProvider  metric.MeterProvider
	TracerProvider trace.TracerProvider
}

// AuditCountKey identifies an aggregated AUDIT policy decision bucket.
type AuditCountKey struct {
	Tenant  string
	Service string
	Port    string
	Action  string
	Allowed bool
}

// NodeObserver implements node.TrafficObserver and node.AuditObserver,
// exporting data-plane metrics, traces, and aggregated AUDIT policy counts.
type NodeObserver struct {
	tracer        trace.Tracer
	requests      metric.Int64Counter
	durationMs    metric.Float64Histogram
	retries       metric.Int64Counter
	rateLimited   metric.Int64Counter
	ejections     metric.Int64Counter
	auditMatches  metric.Int64Counter
	auditMu       sync.Mutex
	auditCounters map[AuditCountKey]uint64
}

var (
	_ node.TrafficObserver = (*NodeObserver)(nil)
	_ node.AuditObserver   = (*NodeObserver)(nil)
)

// NewNodeObserver constructs a NodeObserver backed by cfg.
func NewNodeObserver(cfg Config) (*NodeObserver, error) {
	mp := cfg.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	tp := cfg.TracerProvider
	if tp == nil {
		tp = otel.GetTracerProvider()
	}
	meter := mp.Meter(instrumentationName)

	requests, err := meter.Int64Counter("fastmesh.node.traffic.requests",
		metric.WithDescription("Total data-plane requests observed"))
	if err != nil {
		return nil, err
	}
	durationMs, err := meter.Float64Histogram("fastmesh.node.traffic.duration",
		metric.WithUnit("ms"),
		metric.WithDescription("End-to-end data-plane request duration in milliseconds"))
	if err != nil {
		return nil, err
	}
	retries, err := meter.Int64Counter("fastmesh.node.traffic.retries",
		metric.WithDescription("Total data-plane retry attempts"))
	if err != nil {
		return nil, err
	}
	rateLimited, err := meter.Int64Counter("fastmesh.node.traffic.rate_limited",
		metric.WithDescription("Total requests rejected by client rate limiting"))
	if err != nil {
		return nil, err
	}
	ejections, err := meter.Int64Counter("fastmesh.node.traffic.ejections",
		metric.WithDescription("Total outlier ejection triggers observed during traffic"))
	if err != nil {
		return nil, err
	}
	auditMatches, err := meter.Int64Counter("fastmesh.node.policy.audit_matches",
		metric.WithDescription("Total AUDIT AuthorizationPolicy matches"))
	if err != nil {
		return nil, err
	}

	return &NodeObserver{
		tracer:        tp.Tracer(instrumentationName),
		requests:      requests,
		durationMs:    durationMs,
		retries:       retries,
		rateLimited:   rateLimited,
		ejections:     ejections,
		auditMatches:  auditMatches,
		auditCounters: make(map[AuditCountKey]uint64),
	}, nil
}

// ObserveTraffic records metrics and a span for one TrafficEvent.
func (o *NodeObserver) ObserveTraffic(ctx context.Context, ev node.TrafficEvent) {
	if ctx == nil {
		ctx = context.Background()
	}
	attrs := []attribute.KeyValue{
		attribute.String("fastmesh.direction", string(ev.Direction)),
		attribute.String("fastmesh.protocol", ev.Protocol),
		attribute.String("fastmesh.service", ev.Service.Service),
		attribute.String("fastmesh.port", ev.Service.Port),
		attribute.Bool("fastmesh.via_relay", ev.ViaRelay),
		attribute.Bool("fastmesh.fault_injected", ev.FaultInjected),
		attribute.Bool("fastmesh.error", ev.Err != nil),
	}
	if ev.HeaderRoute != "" {
		attrs = append(attrs, attribute.String("fastmesh.header_route", ev.HeaderRoute))
	}
	opt := metric.WithAttributes(attrs...)
	o.requests.Add(ctx, 1, opt)
	o.durationMs.Record(ctx, float64(ev.Duration)/float64(time.Millisecond), opt)
	if ev.Attempts > 1 {
		o.retries.Add(ctx, int64(ev.Attempts-1), opt)
	}
	if ev.RateLimited {
		o.rateLimited.Add(ctx, 1, opt)
	}
	if ev.Ejected {
		o.ejections.Add(ctx, 1, opt)
	}

	_, span := o.tracer.Start(ctx, "fastmesh.traffic."+ev.Protocol, trace.WithAttributes(attrs...))
	if ev.EndpointID != "" {
		span.SetAttributes(attribute.String("fastmesh.endpoint_id", ev.EndpointID))
	}
	if ev.Err != nil {
		span.RecordError(ev.Err)
		span.SetStatus(codes.Error, ev.Err.Error())
	}
	span.End()
}

// PolicyAudited records an AUDIT policy match in both OTel metrics and the
// in-memory aggregator for Audit-to-Enforce reporting.
func (o *NodeObserver) PolicyAudited(dir node.Direction, svc node.ServiceRef, peer spiffeid.ID, allowed bool, detail string) {
	ctx := context.Background()
	attrs := []attribute.KeyValue{
		attribute.String("fastmesh.direction", string(dir)),
		attribute.String("fastmesh.service", svc.Service),
		attribute.String("fastmesh.port", svc.Port),
		attribute.Bool("fastmesh.allowed", allowed),
		attribute.String("fastmesh.peer", peer.String()),
	}
	o.auditMatches.Add(ctx, 1, metric.WithAttributes(attrs...))

	key := AuditCountKey{
		Service: svc.Service,
		Port:    svc.Port,
		Action:  "AUDIT",
		Allowed: allowed,
	}
	o.auditMu.Lock()
	o.auditCounters[key]++
	o.auditMu.Unlock()
}

// AuditSnapshot returns a copy of aggregated AUDIT policy decision counts.
func (o *NodeObserver) AuditSnapshot() map[AuditCountKey]uint64 {
	o.auditMu.Lock()
	defer o.auditMu.Unlock()
	out := make(map[AuditCountKey]uint64, len(o.auditCounters))
	for k, v := range o.auditCounters {
		out[k] = v
	}
	return out
}

// ControllerObserver implements controller.Observer to export control-plane
// compilation, signing, push, and ACK/NACK metrics.
type ControllerObserver struct {
	streamsActive   metric.Int64UpDownCounter
	pushes          metric.Int64Counter
	pushDurationMs  metric.Float64Histogram
	acks            metric.Int64Counter
	compileMs       metric.Float64Histogram
	signMs          metric.Float64Histogram
	plansApplied    metric.Int64Counter
}

var _ controller.Observer = (*ControllerObserver)(nil)

// NewControllerObserver constructs a ControllerObserver backed by cfg.
func NewControllerObserver(cfg Config) (*ControllerObserver, error) {
	mp := cfg.MeterProvider
	if mp == nil {
		mp = otel.GetMeterProvider()
	}
	meter := mp.Meter(instrumentationName)

	streamsActive, err := meter.Int64UpDownCounter("fastmesh.controller.discovery.streams_active")
	if err != nil {
		return nil, err
	}
	pushes, err := meter.Int64Counter("fastmesh.controller.discovery.pushes")
	if err != nil {
		return nil, err
	}
	pushDurationMs, err := meter.Float64Histogram("fastmesh.controller.discovery.push_duration", metric.WithUnit("ms"))
	if err != nil {
		return nil, err
	}
	acks, err := meter.Int64Counter("fastmesh.controller.discovery.acks")
	if err != nil {
		return nil, err
	}
	compileMs, err := meter.Float64Histogram("fastmesh.controller.plan.compile_duration", metric.WithUnit("ms"))
	if err != nil {
		return nil, err
	}
	signMs, err := meter.Float64Histogram("fastmesh.controller.plan.sign_duration", metric.WithUnit("ms"))
	if err != nil {
		return nil, err
	}
	plansApplied, err := meter.Int64Counter("fastmesh.controller.plan.applied")
	if err != nil {
		return nil, err
	}
	return &ControllerObserver{
		streamsActive:  streamsActive,
		pushes:         pushes,
		pushDurationMs: pushDurationMs,
		acks:           acks,
		compileMs:      compileMs,
		signMs:         signMs,
		plansApplied:   plansApplied,
	}, nil
}

func (o *ControllerObserver) DiscoveryStreamOpened() func() {
	ctx := context.Background()
	o.streamsActive.Add(ctx, 1)
	var once sync.Once
	return func() {
		once.Do(func() {
			o.streamsActive.Add(ctx, -1)
		})
	}
}

func (o *ControllerObserver) RecordDiscoveryPush(mode string, err error, elapsed time.Duration) {
	ctx := context.Background()
	opt := metric.WithAttributes(
		attribute.String("fastmesh.mode", mode),
		attribute.Bool("fastmesh.error", err != nil),
	)
	o.pushes.Add(ctx, 1, opt)
	o.pushDurationMs.Record(ctx, float64(elapsed)/float64(time.Millisecond), opt)
}

func (o *ControllerObserver) RecordDiscoveryAck(ok bool) {
	o.acks.Add(context.Background(), 1, metric.WithAttributes(attribute.Bool("fastmesh.ack", ok)))
}

func (o *ControllerObserver) RecordPlanCompile(elapsed time.Duration, err error) {
	o.compileMs.Record(context.Background(), float64(elapsed)/float64(time.Millisecond),
		metric.WithAttributes(attribute.Bool("fastmesh.error", err != nil)))
}

func (o *ControllerObserver) RecordPlanSignature(elapsed time.Duration, err error) {
	o.signMs.Record(context.Background(), float64(elapsed)/float64(time.Millisecond),
		metric.WithAttributes(attribute.Bool("fastmesh.error", err != nil)))
}

func (o *ControllerObserver) RecordPlanApplied(nodeID string, inputRevision int64) {
	o.plansApplied.Add(context.Background(), 1,
		metric.WithAttributes(attribute.String("fastmesh.node_id", nodeID)))
}
