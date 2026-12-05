// Command fastmesh-tunnel bridges local TCP ports to FastMesh zero-trust
// SPIFFE mTLS services (including cross-NAT relay paths) for non-Go workloads.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"os"
	"os/signal"
	"strings"
	"syscall"

	"github.com/fastabc/fastmesh/contrib/relay"
	"github.com/fastabc/fastmesh/node"
)

type multiFlag []string

func (m *multiFlag) String() string { return strings.Join(*m, ",") }
func (m *multiFlag) Set(v string) error {
	*m = append(*m, v)
	return nil
}

func parseServiceRef(raw string) (node.ServiceRef, error) {
	parts := strings.Split(strings.TrimSpace(raw), "/")
	switch len(parts) {
	case 2:
		ref := node.ServiceRef{Service: parts[0], Port: parts[1]}
		if !ref.Valid() {
			return node.ServiceRef{}, fmt.Errorf("invalid service ref %q", raw)
		}
		return ref, nil
	case 3:
		ref := node.ServiceRef{Tenant: parts[0], Service: parts[1], Port: parts[2]}
		if !ref.Valid() {
			return node.ServiceRef{}, fmt.Errorf("invalid service ref %q", raw)
		}
		return ref, nil
	default:
		return node.ServiceRef{}, fmt.Errorf("service ref must be [tenant/]service/port: %q", raw)
	}
}

func parseMapping(raw string) (left, right string, err error) {
	left, right, ok := strings.Cut(raw, "=")
	if !ok || strings.TrimSpace(left) == "" || strings.TrimSpace(right) == "" {
		return "", "", fmt.Errorf("invalid mapping %q (expected left=right)", raw)
	}
	return strings.TrimSpace(left), strings.TrimSpace(right), nil
}

func main() {
	var (
		stateDir        = flag.String("state-dir", "", "Enrolled FastMesh state directory (required)")
		enrollURL       = flag.String("enroll-url", "", "Optional controller enrollment HTTPS URL for initial enroll/auto-renew")
		enrollToken     = flag.String("enroll-token", "", "Optional enrollment token")
		relayAddrsCSV   = flag.String("relay", "", "Comma-separated relay server addresses (host:port)")
		allowedRelayCSV = flag.String("allowed-relay-ids", "", "Comma-separated allowed relay SPIFFE IDs")
		outbounds       multiFlag
		inbounds        multiFlag
	)
	flag.Var(&outbounds, "outbound", "Expose a Mesh service locally: localAddr=[tenant/]service/port (repeatable)")
	flag.Var(&inbounds, "inbound", "Publish a local TCP target into Mesh: [tenant/]service/port=localTarget (repeatable)")
	flag.Parse()

	if *stateDir == "" {
		slog.Error("fastmesh-tunnel: --state-dir is required")
		os.Exit(2)
	}
	if len(outbounds) == 0 && len(inbounds) == 0 {
		slog.Error("fastmesh-tunnel: at least one --outbound or --inbound mapping is required")
		os.Exit(2)
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	enrollOpts := node.EnrollmentOptions{
		URL:      *enrollURL,
		Token:    *enrollToken,
		StateDir: *stateDir,
	}

	var nodeOpts []node.Option
	if *relayAddrsCSV != "" {
		var addrs []string
		for _, a := range strings.Split(*relayAddrsCSV, ",") {
			if t := strings.TrimSpace(a); t != "" {
				addrs = append(addrs, t)
			}
		}
		var allowedIDs []string
		for _, id := range strings.Split(*allowedRelayCSV, ",") {
			if t := strings.TrimSpace(id); t != "" {
				allowedIDs = append(allowedIDs, t)
			}
		}
		id, err := node.OpenEnrolledIdentity(ctx, enrollOpts, node.AutoRenewConfig{Disabled: true})
		if err != nil {
			slog.Error("fastmesh-tunnel: failed to open enrolled identity for relay", "error", err)
			os.Exit(1)
		}
		defer id.Close()

		tr, err := relay.NewTransport(relay.TransportConfig{
			Identity:        id,
			TrustDomain:     id.TrustDomain(),
			AllowedRelayIDs: allowedIDs,
			RelayAddrs:      addrs,
		})
		if err != nil {
			slog.Error("fastmesh-tunnel: failed to configure relay transport", "error", err)
			os.Exit(1)
		}
		nodeOpts = append(nodeOpts, node.WithTransport(tr), node.WithRelay(addrs...))
	}

	n, err := node.OpenEnrolled(ctx, enrollOpts, nodeOpts...)
	if err != nil {
		slog.Error("fastmesh-tunnel: failed to start node", "error", err)
		os.Exit(1)
	}
	defer n.Close()

	for _, spec := range outbounds {
		localAddr, svcRaw, err := parseMapping(spec)
		if err != nil {
			slog.Error("fastmesh-tunnel: invalid --outbound", "error", err)
			os.Exit(2)
		}
		ref, err := parseServiceRef(svcRaw)
		if err != nil {
			slog.Error("fastmesh-tunnel: invalid --outbound service", "error", err)
			os.Exit(2)
		}
		t, err := n.ForwardOutbound(ctx, localAddr, ref)
		if err != nil {
			slog.Error("fastmesh-tunnel: ForwardOutbound failed", "local", localAddr, "service", svcRaw, "error", err)
			os.Exit(1)
		}
		defer t.Close()
		slog.Info("fastmesh-tunnel: outbound active", "local", t.Addr().String(), "service", svcRaw)
	}

	for _, spec := range inbounds {
		svcRaw, localTarget, err := parseMapping(spec)
		if err != nil {
			slog.Error("fastmesh-tunnel: invalid --inbound", "error", err)
			os.Exit(2)
		}
		ref, err := parseServiceRef(svcRaw)
		if err != nil {
			slog.Error("fastmesh-tunnel: invalid --inbound service", "error", err)
			os.Exit(2)
		}
		t, err := n.ForwardInbound(ctx, ref, localTarget)
		if err != nil {
			slog.Error("fastmesh-tunnel: ForwardInbound failed", "service", svcRaw, "target", localTarget, "error", err)
			os.Exit(1)
		}
		defer t.Close()
		slog.Info("fastmesh-tunnel: inbound active", "service", svcRaw, "target", localTarget)
	}

	<-ctx.Done()
	if err := ctx.Err(); err != nil && !errors.Is(err, context.Canceled) {
		slog.Error("fastmesh-tunnel: exiting", "error", err)
	}
}
