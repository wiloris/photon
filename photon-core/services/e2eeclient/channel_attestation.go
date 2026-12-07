package e2eeclient

import (
	"context"
	"github.com/wiloris/photon/photon-core/services/e2ee"
)

func (c *Client) CreateChannelAttestation(ctx context.Context, request string) (e2ee.ChannelAttestation, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Fetch(ctx, c.account); err != nil {
		return e2ee.ChannelAttestation{}, err
	}
	if err := c.ktRefresh(ctx, []string{c.account}); err != nil {
		return e2ee.ChannelAttestation{}, err
	}
	return c.svc.CreateChannelAttestation(ctx, request)
}
func (c *Client) VerifyChannelAttestation(ctx context.Context, conv string, a e2ee.ChannelAttestation) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.Fetch(ctx, a.Creator); err != nil {
		return err
	}
	if err := c.ktRefresh(ctx, []string{a.Creator}); err != nil {
		return err
	}
	return c.svc.VerifyChannelAttestation(ctx, conv, a)
}
