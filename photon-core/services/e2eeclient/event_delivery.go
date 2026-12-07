package e2eeclient

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"

	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/eventdelivery"
)

func (c *Client) checkDeliveryCapability(ctx context.Context, version int, realm, mode string) error {
	if version == 0 {
		if mode != eventdelivery.LegacyMode || c.durableRealm != "" || realm != "" || (c.svc != nil && c.svc.DeliveryRealm() != "") {
			return e2ee.ErrDeliveryCapability
		}
		return nil
	}
	if mode != "" || version != eventdelivery.Version || !eventdelivery.ValidRealm(realm) ||
		(c.durableRealm != "" && c.durableRealm != realm) {
		return e2ee.ErrDeliveryCapability
	}
	if err := c.svc.RequireDeliveryRealm(ctx, realm); err != nil {
		return err
	}
	c.durableRealm = realm
	return nil
}

func (c *Client) deliveryCall(ctx context.Context, req eventdelivery.Request) (eventdelivery.Reply, error) {
	var reply eventdelivery.Reply
	req.Version = eventdelivery.Version
	err := c.do(ctx, actSync, req, &reply)
	if IsCode(err, "delivery_busy") {
		// Start the retry budget after an explicit conflict. The normal
		// transport deadline still governs the first attempt.
		retryCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		defer cancel()
		delay := 20 * time.Millisecond
		for IsCode(err, "delivery_busy") {
			timer := time.NewTimer(delay/2 + rand.N(delay/2))
			select {
			case <-retryCtx.Done():
				timer.Stop()
			case <-timer.C:
			}
			if retryCtx.Err() != nil {
				break
			}
			// Reuse the exact pull position or signed ACK.
			nextErr := c.do(retryCtx, actSync, req, &reply)
			if retryCtx.Err() != nil && errors.Is(nextErr, context.DeadlineExceeded) {
				break
			}
			err = nextErr
			delay = min(2*delay, 400*time.Millisecond)
		}
	}
	if ctx.Err() != nil {
		return reply, ctx.Err()
	}
	if err != nil {
		return reply, err
	}
	if reply.Version != eventdelivery.Version || reply.Realm != req.Scope.Realm {
		return eventdelivery.Reply{}, e2ee.ErrDeliveryCapability
	}
	return reply, nil
}

func (c *Client) pullDelivery(ctx context.Context, scope eventdelivery.Scope) (map[uint64]eventdelivery.Offer, error) {
	offers := map[uint64]eventdelivery.Offer{}
	var after, generation int64
	for {
		reply, err := c.deliveryCall(ctx, eventdelivery.Request{Operation: "pull", Scope: scope, After: after})
		if err != nil {
			return nil, err
		}
		if generation != 0 && reply.Generation != generation {
			return nil, &ServerError{Action: actSync, Code: "generation_stale"}
		}
		if len(reply.Offers) == 0 {
			return offers, nil
		}
		for _, offer := range reply.Offers {
			a := offer.Assignment
			if generation == 0 {
				generation = reply.Generation
			}
			if offer.Redacted && a.Scope == scope && a.Position > after &&
				a.Generation == generation && reply.Generation == generation && len(offer.Ciphertext) == 0 {
				after = a.Position
				continue
			}
			if !a.Valid() || a.Scope != scope || a.Position <= after || a.Generation != generation ||
				reply.Generation != generation || offer.Sequence == 0 {
				return nil, e2ee.ErrDeliveryUnverified
			}
			if _, exists := offers[offer.Sequence]; exists {
				return nil, e2ee.ErrDeliveryUnverified
			}
			offers[offer.Sequence], after = offer, a.Position
		}
	}
}

func (c *Client) flushDeliveryAcks(ctx context.Context, scope eventdelivery.Scope) error {
	acks, err := c.svc.PendingDeliveryAcks(ctx, scope)
	if err != nil {
		return err
	}
	var stale error
	for _, ack := range acks {
		reply, err := c.deliveryCall(ctx, eventdelivery.Request{Operation: "ack", Scope: scope, Ack: &ack})
		if IsCode(err, "generation_stale") {
			stale = err
			continue
		}
		if err != nil {
			return err
		}
		if reply.Redacted {
			if reply.AckID != ack.ID() {
				return e2ee.ErrDeliveryUnverified
			}
			if err := c.svc.CloseRedactedDeliveryAck(ctx, ack); err != nil {
				return err
			}
			continue
		}
		if err := c.svc.ConfirmDeliveryAck(ctx, ack, reply.AckID); err != nil {
			return err
		}
	}
	return stale
}
