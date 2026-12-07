package dispatcher

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/wiloris/photon/photon-core/services/e2ee"
	"github.com/wiloris/photon/photon-core/services/session"
)

const actionChannelCreate int32 = 852
const actionChannelVerify int32 = 853

// uniqueJSON rejects duplicate keys at every level, including escaped spellings.
func uniqueJSON(d *json.Decoder, depth int) error {
	if depth > 16 {
		return fmt.Errorf("depth")
	}
	tok, err := d.Token()
	if err != nil {
		return err
	}
	delim, ok := tok.(json.Delim)
	if !ok {
		return nil
	}
	if delim != '{' && delim != '[' {
		return fmt.Errorf("delimiter")
	}
	seen := map[string]bool{}
	for d.More() {
		if delim == '{' {
			k, e := d.Token()
			if e != nil {
				return e
			}
			key, ok := k.(string)
			if !ok || seen[key] {
				return fmt.Errorf("duplicate")
			}
			seen[key] = true
		}
		if err := uniqueJSON(d, depth+1); err != nil {
			return err
		}
	}
	_, err = d.Token()
	return err
}
func strictChannelJSON(raw []byte, out any) error {
	bad := fmt.Errorf("%w: invalid channel attestation request", session.ErrInvalidPayload)
	if len(raw) > 8192 || len(raw) == 0 {
		return bad
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	if uniqueJSON(d, 0) != nil {
		return bad
	}
	if _, e := d.Token(); e != io.EOF {
		return bad
	}
	d = json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	if d.Decode(out) != nil {
		return bad
	}
	return nil
}
func (d *Dispatcher) channelAttestationAction(ctx context.Context, action int32, payload []byte) ([]byte, error) {
	var req struct {
		Request  string                   `json:"creation_request_id"`
		Conv     string                   `json:"conversation_id"`
		Document *e2ee.ChannelAttestation `json:"document"`
	}
	if action == actionChannelCreate {
		var create struct {
			Request string `json:"creation_request_id"`
		}
		if err := strictChannelJSON(payload, &create); err != nil {
			return nil, err
		}
		req.Request = create.Request
		if req.Request == "" {
			return nil, session.ErrInvalidPayload
		}
	} else {
		var verify struct {
			Conv     string                   `json:"conversation_id"`
			Document *e2ee.ChannelAttestation `json:"document"`
		}
		if err := strictChannelJSON(payload, &verify); err != nil {
			return nil, err
		}
		req.Conv, req.Document = verify.Conv, verify.Document
		if req.Conv == "" || req.Document == nil {
			return nil, session.ErrInvalidPayload
		}
	}
	if d.e2eeKey == nil {
		return nil, ErrE2EEUnavailable
	}
	d.e2eeMu.Lock()
	cl := d.e2ee
	d.e2eeMu.Unlock()
	if cl == nil {
		return envelope(session.Response{OK: false, Error: "e2ee_not_set_up"})
	}
	if action == actionChannelCreate {
		a, err := cl.CreateChannelAttestation(ctx, req.Request)
		if err != nil {
			return envelope(session.Response{OK: false, Error: "channel_attestation_unavailable"})
		}
		return okEnvelope(map[string]any{"document": a})
	}
	if err := cl.VerifyChannelAttestation(ctx, req.Conv, *req.Document); err != nil {
		return envelope(session.Response{OK: false, Error: "channel_attestation_untrusted"})
	}
	return okEnvelope(map[string]any{"verified": true, "conversation_id": req.Conv})
}
