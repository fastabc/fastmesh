package model

import (
	"testing"
	"time"

	"github.com/spiffe/go-spiffe/v2/spiffeid"
)

func TestTrafficPolicyValidationAndClone(t *testing.T) {
	t.Parallel()

	owner := spiffeid.RequireFromString("spiffe://test/v2")
	falseVal := false

	valid := TrafficPolicy{
		Tenant:  "acme",
		Name:    "orders-traffic",
		Service: "orders",
		Port:    "http",
		TrafficConfig: TrafficConfig{
			Timeout: &TimeoutPolicy{
				Connect: 500 * time.Millisecond,
				Request: 3 * time.Second,
				PerTry:  time.Second,
			},
			Retry: &RetryPolicy{
				MaxAttempts:    3,
				Backoff:        20 * time.Millisecond,
				MaxBackoff:     200 * time.Millisecond,
				RetryOn:        []string{"connect-failure", "503", "5xx", "unavailable", "resource-exhausted", "deadline-exceeded"},
				IdempotentOnly: &falseVal,
			},
			OutlierDetection: &OutlierDetection{
				ConsecutiveErrors:  3,
				BaseEjectionTime:   10 * time.Second,
				MaxEjectionPercent: 50,
			},
			CellAffinity: &CellAffinityPolicy{
				PreferLocalCell:    true,
				FailoverMinHealthy: 2,
			},
			Weights: []WeightedTarget{
				{Owner: owner, MatchLabels: map[string]string{"version": "v2"}, Weight: 20},
			},
		},
	}
	if err := valid.Validate(); err != nil {
		t.Fatalf("expected valid TrafficPolicy, got %v", err)
	}
	if valid.Retry.IsIdempotentOnly() {
		t.Fatal("expected IsIdempotentOnly=false when explicitly false")
	}
	if (&RetryPolicy{}).IsIdempotentOnly() != true || (*RetryPolicy)(nil).IsIdempotentOnly() != true {
		t.Fatal("expected IsIdempotentOnly to default to true")
	}

	cloned := valid.TrafficConfig.Clone()
	cloned.Retry.RetryOn[0] = "502"
	cloned.Weights[0].MatchLabels["version"] = "v3"
	if valid.Retry.RetryOn[0] == "502" || valid.Weights[0].MatchLabels["version"] == "v3" {
		t.Fatal("Clone did not deep-copy nested slices/maps")
	}

	invalidCases := []struct {
		name string
		tp   TrafficPolicy
	}{
		{"per-try-gt-request", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Timeout: &TimeoutPolicy{Request: time.Second, PerTry: 2 * time.Second}}}},
		{"negative-timeout", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Timeout: &TimeoutPolicy{Connect: -time.Millisecond}}}},
		{"too-many-retries", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Retry: &RetryPolicy{MaxAttempts: MaxRetryAttempts + 1}}}},
		{"max-backoff-lt-backoff", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Retry: &RetryPolicy{Backoff: time.Second, MaxBackoff: 100 * time.Millisecond}}}},
		{"bad-retry-on", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Retry: &RetryPolicy{RetryOn: []string{"4xx"}}}}},
		{"bad-outlier-errors", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{OutlierDetection: &OutlierDetection{ConsecutiveErrors: MaxConsecutiveErrors + 1}}}},
		{"bad-ejection-pct", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{OutlierDetection: &OutlierDetection{MaxEjectionPercent: 101}}}},
		{"bad-cell-min", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{CellAffinity: &CellAffinityPolicy{FailoverMinHealthy: -1}}}},
		{"zero-weight", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Weights: []WeightedTarget{{Owner: owner, Weight: 0}}}}},
		{"weight-too-high", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Weights: []WeightedTarget{{Owner: owner, Weight: MaxWeight + 1}}}}},
		{"empty-target", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Weights: []WeightedTarget{{Weight: 10}}}}},
		{"whitespace-label-key", TrafficPolicy{Tenant: "acme", Service: "orders", TrafficConfig: TrafficConfig{Weights: []WeightedTarget{{MatchLabels: map[string]string{"bad key": "v1"}, Weight: 10}}}}},
	}
	for _, tc := range invalidCases {
		t.Run(tc.name, func(t *testing.T) {
			if err := tc.tp.Validate(); err == nil {
				t.Fatalf("expected %s to fail validation", tc.name)
			}
		})
	}

	out := OutboundService{
		Service: "orders",
		Port:    ServicePort{Name: "http", Protocol: ProtocolHTTP},
		Traffic: &TrafficConfig{Retry: &RetryPolicy{RetryOn: []string{"bogus"}}},
	}
	if out.ValidFor("acme") {
		t.Fatal("expected OutboundService.ValidFor to reject invalid TrafficConfig")
	}
}
