package blossom

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http/httptest"
	"strconv"
	"testing"

	"fiatjaf.com/nostr"
)

func TestReadAuthorizationEncodings(t *testing.T) {
	sk := nostr.Generate()

	encodings := map[string]*base64.Encoding{
		"rawurl": base64.RawURLEncoding,
		"url":    base64.URLEncoding,
		"rawstd": base64.RawStdEncoding,
		"std":    base64.StdEncoding,
	}

	// each extra "x" tag changes the token length, so this covers all paddings
	for nx := 0; nx <= 4; nx++ {
		evt := nostr.Event{
			Kind:      24242,
			CreatedAt: nostr.Now() - 1,
			Content:   "blossom stuff",
			Tags: nostr.Tags{
				{"t", "upload"},
				{"expiration", strconv.FormatInt(int64(nostr.Now()+60), 10)},
			},
		}
		for i := 0; i < nx; i++ {
			evt.Tags = append(evt.Tags, nostr.Tag{"x", fmt.Sprintf("%064x", i)})
		}
		if err := evt.Sign(sk); err != nil {
			t.Fatal(err)
		}
		j, _ := json.Marshal(evt)

		for name, enc := range encodings {
			r := httptest.NewRequest("PUT", "/upload", nil)
			r.Header.Set("Authorization", "Nostr "+enc.EncodeToString(j))

			auth, err := readAuthorization(r)
			if err != nil {
				t.Errorf("%s with %d x tags: %s", name, nx, err)
				continue
			}
			if auth == nil || auth.ID != evt.ID {
				t.Errorf("%s with %d x tags: got wrong event", name, nx)
			}
		}
	}
}
