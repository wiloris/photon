package media_test

import (
	"bytes"
	"errors"
	"fmt"
	"testing"

	"github.com/wiloris/photon/photon-core/adapters/aesgcm"
	"github.com/wiloris/photon/photon-core/services/e2ee/attach"
	"github.com/wiloris/photon/photon-core/services/media"
)

func application(t *testing.T) media.Application {
	t.Helper()
	var ct bytes.Buffer
	d, err := attach.Seal(ctx, aesgcm.New(), bytes.NewBufferString("secret"), &ct, 0)
	if err != nil {
		t.Fatal(err)
	}
	return media.Application{Major: 1, Text: "private caption", Attachments: []media.ApplicationAttachment{{ID: "asset1", Category: "document", Name: "private.txt", MIME: "text/plain", Representations: []media.ApplicationRepresentation{{Role: "original", MediaID: "conv-m123", Profile: attach.AES256GCMProfile, Descriptor: d}}}}}
}
func TestApplicationCodec(t *testing.T) {
	a := application(t)
	b, err := media.EncodeApplication(a, media.DefaultMaxCipherBytes)
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := media.DecodeApplication(b, media.DefaultMaxCipherBytes)
	if err != nil {
		t.Fatal(err)
	}
	if decoded.Text != a.Text || len(decoded.MediaIDs()) != 1 || decoded.MediaIDs()[0] != "conv-m123" {
		t.Fatal("lost fields")
	}
	// Logging any containing value must not reveal private metadata or keys.
	for _, v := range []any{a, a.Attachments[0], a.Attachments[0].Representations[0]} {
		if s := fmt.Sprintf("%+v %#v", v, v); bytes.Contains([]byte(s), []byte("private")) {
			t.Fatal("metadata leak")
		}
	}
	for _, text := range []string{"hello", `{"major":1,"text":"ordinary JSON"}`} {
		if _, err = media.DecodeApplication([]byte(text), media.DefaultMaxCipherBytes); !errors.Is(err, media.ErrNotApplication) {
			t.Fatal(err)
		}
	}
	bad := bytes.Replace(b, []byte(`"major":1`), []byte(`"major":2`), 1)
	if _, err = media.DecodeApplication(bad, media.DefaultMaxCipherBytes); !errors.Is(err, media.ErrUnsupportedApplication) {
		t.Fatal(err)
	}
	for _, bad := range [][]byte{
		bytes.Replace(b, []byte(`"major":1`), []byte(`"major":1,"major":1`), 1),
		bytes.Replace(b, []byte(`"media_id":"conv-m123"`), []byte(`"media_id":"conv-m123","media_id":"other"`), 1),
		bytes.Replace(b, []byte(`"major":1`), []byte(`"major":1,"Major":1`), 1),
		append(append([]byte(nil), b...), []byte(`{}`)...),
		append([]byte(media.ApplicationMagic), bytes.Repeat([]byte("x"), media.MaxApplicationBytes)...),
	} {
		if _, err = media.DecodeApplication(bad, media.DefaultMaxCipherBytes); !errors.Is(err, media.ErrApplication) {
			t.Fatal(err)
		}
	}
	a.Attachments[0].Representations = append(a.Attachments[0].Representations, a.Attachments[0].Representations[0])
	if _, err = media.EncodeApplication(a, media.DefaultMaxCipherBytes); !errors.Is(err, media.ErrApplication) {
		t.Fatal(err)
	}
}
