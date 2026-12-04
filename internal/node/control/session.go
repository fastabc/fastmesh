package control

import (
	"context"

	discoveryv1 "github.com/fastabc/fastmesh/api/discovery/v1"
	"google.golang.org/grpc"
)

// Session runs one long-lived full signed discovery stream per connection.
func (c *Client) Session(ctx context.Context, conn grpc.ClientConnInterface) error {
	return c.fullSession(ctx, conn)
}

func (c *Client) fullSession(ctx context.Context, conn grpc.ClientConnInterface) error {
	stream, err := discoveryv1.NewDiscoveryClient(conn).StreamAggregatedResources(ctx)
	if err != nil {
		return err
	}
	if err := c.sendFullRequest(stream); err != nil {
		return err
	}
	for {
		resp, err := stream.Recv()
		if err != nil {
			return err
		}
		if err := c.HandleFull(ctx, stream, resp); err != nil {
			return err
		}
	}
}

func (c *Client) sendFullRequest(stream grpc.BidiStreamingClient[discoveryv1.DiscoveryRequest, discoveryv1.DiscoveryResponse]) error {
	return stream.Send(&discoveryv1.DiscoveryRequest{
		Node:        c.cfg.Node(),
		TypeUrl:     c.cfg.TypeURL,
		VersionInfo: c.currentTopologyHash(),
	})
}
