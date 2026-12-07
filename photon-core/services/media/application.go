package media

import (
	"bytes"
	"encoding/json"
	"errors"
	"io"
	"unicode/utf8"

	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
)

const (
	ApplicationMagic      = "photon-application\x00"
	MaxApplicationBytes   = 32 << 10
	MaxLogicalAttachments = 10
	MaxRepresentations    = 3
)

var (
	ErrApplication            = errors.New("media: invalid application envelope")
	ErrUnsupportedApplication = errors.New("media: unsupported application version")
	ErrNotApplication         = errors.New("media: not an application envelope")
)

// Application contains secrets. It is encoded ONLY as MLS application plaintext,
// never in SendAction's UI response, server binding fields or localfeed.
// This codec does not itself authenticate MLS or enable sending attachments.
type Application struct {
	Major       uint32                  `json:"major"`
	Minor       uint32                  `json:"minor"`
	Text        string                  `json:"text"`
	Attachments []ApplicationAttachment `json:"attachments"`
}

func (Application) String() string     { return "media.Application{redacted}" }
func (a Application) GoString() string { return a.String() }

type ApplicationAttachment struct {
	ID              string                      `json:"id"`
	Category        string                      `json:"category"`
	Name            string                      `json:"name"`
	MIME            string                      `json:"mime"`
	Representations []ApplicationRepresentation `json:"representations"`
}

func (ApplicationAttachment) String() string     { return "media.ApplicationAttachment{redacted}" }
func (a ApplicationAttachment) GoString() string { return a.String() }

type ApplicationRepresentation struct {
	Role       string            `json:"role"`
	MediaID    string            `json:"media_id"`
	Profile    string            `json:"profile"`
	Descriptor attach.Descriptor `json:"descriptor"`
}

func (ApplicationRepresentation) String() string     { return "media.ApplicationRepresentation{redacted}" }
func (a ApplicationRepresentation) GoString() string { return a.String() }

// MediaIDs returns the exact flattened order used by atomic server binding.
// It is safe to expose these opaque IDs; the containing Application is not.
func (a Application) MediaIDs() []string {
	var ids []string
	for _, att := range a.Attachments {
		for _, r := range att.Representations {
			ids = append(ids, r.MediaID)
		}
	}
	return ids
}

func (a Application) Validate(maxCipherBytes uint64) error {
	if a.Major != 1 || a.Minor != 0 {
		return ErrUnsupportedApplication
	}
	if maxCipherBytes == 0 || len(a.Text) > MaxApplicationBytes || !utf8.ValidString(a.Text) || len(a.Attachments) > MaxLogicalAttachments || (a.Text == "" && len(a.Attachments) == 0) {
		return ErrApplication
	}
	assets, refs := map[string]bool{}, map[string]bool{}
	for _, att := range a.Attachments {
		if !token(att.ID) || assets[att.ID] || !token(att.Category) || len(att.Category) > 32 || !validMetadata(att.Name, att.MIME) || len(att.Representations) == 0 || len(att.Representations) > MaxRepresentations {
			return ErrApplication
		}
		assets[att.ID] = true
		roles := map[string]bool{}
		for _, r := range att.Representations {
			if !token(r.MediaID) || refs[r.MediaID] || roles[r.Role] || r.Profile != attach.AES256GCMProfile || r.Descriptor.ChunkSize != attach.ChunkSize || r.Descriptor.ValidateAES256GCM(maxCipherBytes) != nil {
				return ErrApplication
			}
			switch r.Role {
			case "original", "thumbnail", "poster", "playback", "waveform":
			default:
				return ErrApplication
			}
			refs[r.MediaID], roles[r.Role] = true, true
		}
		if !roles["original"] {
			return ErrApplication
		}
	}
	return nil
}

func EncodeApplication(a Application, maxCipherBytes uint64) ([]byte, error) {
	if err := a.Validate(maxCipherBytes); err != nil {
		return nil, err
	}
	b, err := json.Marshal(a)
	if err != nil {
		return nil, ErrApplication
	}
	if len(b)+len(ApplicationMagic) > MaxApplicationBytes {
		return nil, ErrApplication
	}
	return append([]byte(ApplicationMagic), b...), nil
}

func DecodeApplication(b []byte, maxCipherBytes uint64) (Application, error) {
	var a Application
	if !bytes.HasPrefix(b, []byte(ApplicationMagic)) {
		return a, ErrNotApplication
	}
	if len(b) > MaxApplicationBytes {
		return a, ErrApplication
	}
	b = b[len(ApplicationMagic):]
	if !utf8.Valid(b) || uniqueFields(b) != nil {
		return a, ErrApplication
	}
	// Read version first, so a future major remains unsupported, rather than
	// accidentally interpreted as text or a malformed current attachment.
	var version struct {
		Major uint32 `json:"major"`
		Minor uint32 `json:"minor"`
	}
	if json.Unmarshal(b, &version) != nil {
		return a, ErrApplication
	}
	if version.Major != 1 || version.Minor != 0 {
		return a, ErrUnsupportedApplication
	}
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if dec.Decode(&a) != nil {
		return Application{}, ErrApplication
	}
	if err := a.Validate(maxCipherBytes); err != nil {
		return Application{}, err
	}
	return a, nil
}

// Reject duplicate object fields at every level: different JSON consumers must
// not disagree about version, key or media_id. Bounded input and nesting keep
// this validation independent of attacker-selected allocation sizes.
func uniqueFields(b []byte) error {
	d := json.NewDecoder(bytes.NewReader(b))
	var value func(int) error
	value = func(depth int) error {
		if depth > 16 {
			return ErrApplication
		}
		t, err := d.Token()
		if err != nil {
			return err
		}
		delim, ok := t.(json.Delim)
		if !ok {
			return nil
		}
		switch delim {
		case '{':
			seen := map[string]bool{}
			for d.More() {
				k, err := d.Token()
				if err != nil {
					return err
				}
				s, ok := k.(string)
				if !ok || seen[s] {
					return ErrApplication
				}
				// encoding/json otherwise accepts case-insensitive field aliases.
				for _, c := range s {
					if !(c >= 'a' && c <= 'z' || c == '_') {
						return ErrApplication
					}
				}
				seen[s] = true
				if err = value(depth + 1); err != nil {
					return err
				}
			}
			t, err = d.Token()
			if err != nil || t != json.Delim('}') {
				return ErrApplication
			}
		case '[':
			for d.More() {
				if err = value(depth + 1); err != nil {
					return err
				}
			}
			t, err = d.Token()
			if err != nil || t != json.Delim(']') {
				return ErrApplication
			}
		default:
			return ErrApplication
		}
		return nil
	}
	if err := value(0); err != nil {
		return err
	}
	if _, err := d.Token(); err != io.EOF {
		return ErrApplication
	}
	return nil
}
