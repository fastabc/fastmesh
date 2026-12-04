package control

import (
	"context"
	"errors"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"github.com/fastabc/fastmesh/internal/node/pipeline"
	spb "google.golang.org/genproto/googleapis/rpc/status"
	"google.golang.org/grpc"
)

func (c *Client) applyFull(ctx context.Context, r *discoveryv1.DiscoveryResponse) error {
	typeURL := r.GetTypeUrl()
	if typeURL == "" {
		typeURL = c.cfg.TypeURL
	}
	if typeURL != c.cfg.TypeURL || c.cfg.Receiver == nil {
		return errors.New("control: unexpected response type")
	}
	return c.cfg.Receiver.AcceptFull(ctx, r)
}

func (c *Client) afterApply(ctx context.Context, version string, node *discoveryv1.Node, applyErr error) error {
	if c.cfg.AfterApply != nil {
		applyErr = c.cfg.AfterApply(ctx, version, node, applyErr)
	}
	if applyErr != nil {
		return applyErr
	}
	c.contacted.Store(true)
	if c.cfg.ControlContact != nil {
		c.cfg.ControlContact(c.address, nil)
	}
	return nil
}

// HandleFull verifies and applies one pushed response, then ACK/NACKs it. The
// ACK carries the accepted revision; a NACK keeps the last-good version and
// attaches the failure detail so the controller stops re-pushing the bad one.
func (c *Client) HandleFull(ctx context.Context, stream grpc.BidiStreamingClient[discoveryv1.DiscoveryRequest, discoveryv1.DiscoveryResponse], resp *discoveryv1.DiscoveryResponse) error {
	applyErr := c.applyFull(ctx, resp)
	if errors.Is(applyErr, pipeline.ErrRecoveryRequired) {
		return applyErr
	}
	applyErr = c.afterApply(ctx, resp.GetVersionInfo(), resp.GetNode(), applyErr)

	req := &discoveryv1.DiscoveryRequest{
		Node:          c.cfg.Node(),
		TypeUrl:       c.responseType(resp.GetTypeUrl()),
		ResponseNonce: resp.GetNonce(),
	}
	if applyErr != nil {
		req.VersionInfo = c.currentTopologyHash()
		req.ErrorDetail = &spb.Status{Message: applyErr.Error()}
	} else {
		req.VersionInfo = resp.GetVersionInfo()
	}
	return stream.Send(req)
}
