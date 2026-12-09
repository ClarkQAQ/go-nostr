package blossom

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/keyer"
)

var authEncodings = []struct {
	name string
	enc  *base64.Encoding
}{
	{"base64url without padding", base64.RawURLEncoding},
	{"base64url with padding", base64.URLEncoding},
	{"base64 standard without padding", base64.RawStdEncoding},
	{"base64 standard with padding", base64.StdEncoding},
}

func signAuthEvent(t *testing.T, kind nostr.Kind, tags nostr.Tags) nostr.Event {
	t.Helper()

	evt := nostr.Event{
		CreatedAt: nostr.Now(),
		Kind:      kind,
		Content:   "blossom stuff",
		Tags:      tags,
	}
	if err := keyer.NewPlainKeySigner(nostr.Generate()).SignEvent(context.Background(), &evt); err != nil {
		t.Fatal(err)
	}

	return evt
}

func authHeader(t *testing.T, evt nostr.Event, encoding *base64.Encoding) string {
	t.Helper()

	eventj, err := json.Marshal(evt)
	if err != nil {
		t.Fatal(err)
	}

	return "Nostr " + encoding.EncodeToString(eventj)
}

func expirationTag(offsetSeconds int64) nostr.Tag {
	return nostr.Tag{"expiration", strconv.FormatInt(int64(nostr.Now())+offsetSeconds, 10)}
}

func serve(t *testing.T, bs *BlossomServer, method, path, authorization string) *httptest.ResponseRecorder {
	t.Helper()

	r := httptest.NewRequest(method, path, nil)
	if authorization != "" {
		r.Header.Set("Authorization", authorization)
	}
	w := httptest.NewRecorder()
	bs.ServeHTTP(w, r)

	return w
}

func TestDecodeAuthorizationToken(t *testing.T) {
	// these sizes cover every remainder modulo 3, so each encoding has to handle
	// a different amount of padding
	for _, size := range []int{508, 509, 510} {
		payload := bytes.Repeat([]byte{0xff}, size)

		for _, encoding := range authEncodings {
			t.Run(fmt.Sprintf("%s with %d bytes", encoding.name, size), func(t *testing.T) {
				got, err := decodeAuthorizationToken(encoding.enc.EncodeToString(payload))
				if err != nil {
					t.Fatalf("decodeAuthorizationToken() error = %v", err)
				}
				if !bytes.Equal(got, payload) {
					t.Errorf("decodeAuthorizationToken() = %q, want %q", got, payload)
				}
			})
		}
	}

	if _, err := decodeAuthorizationToken("%%%not-base64%%%"); err == nil {
		t.Error("decodeAuthorizationToken() accepted an invalid token")
	}
}

func TestReadAuthorizationAcceptsBase64Variants(t *testing.T) {
	tags := nostr.Tags{{"t", "upload"}, expirationTag(60), {"x", validHashLower}}
	evt := signAuthEvent(t, 24242, tags)

	for _, encoding := range authEncodings {
		t.Run(encoding.name, func(t *testing.T) {
			r := httptest.NewRequest("PUT", "/upload", nil)
			r.Header.Set("Authorization", authHeader(t, evt, encoding.enc))

			got, err := readAuthorization(r)
			if err != nil {
				t.Fatalf("readAuthorization() error = %v", err)
			}
			if got == nil || got.ID != evt.ID {
				t.Errorf("readAuthorization() = %v, want the event with id %x", got, evt.ID)
			}
		})
	}
}

func TestReadAuthorizationRejections(t *testing.T) {
	uploadTags := func() nostr.Tags {
		return nostr.Tags{{"t", "upload"}, expirationTag(60), {"x", validHashLower}}
	}

	tests := []struct {
		name    string
		header  func(t *testing.T) string
		wantErr string
	}{
		{
			name: "wrong kind",
			header: func(t *testing.T) string {
				return authHeader(t, signAuthEvent(t, 1, uploadTags()), base64.RawURLEncoding)
			},
			wantErr: "invalid event",
		},
		{
			name: "missing expiration",
			header: func(t *testing.T) string {
				return authHeader(t, signAuthEvent(t, 24242, nostr.Tags{{"t", "upload"}}), base64.RawURLEncoding)
			},
			wantErr: `missing "expiration" tag`,
		},
		{
			name: "malformed expiration",
			header: func(t *testing.T) string {
				return authHeader(t, signAuthEvent(t, 24242, nostr.Tags{{"t", "upload"}, {"expiration", "soon"}}), base64.RawURLEncoding)
			},
			wantErr: `invalid "expiration" tag`,
		},
		{
			name: "expired",
			header: func(t *testing.T) string {
				tags := nostr.Tags{{"t", "upload"}, expirationTag(-60), {"x", validHashLower}}
				return authHeader(t, signAuthEvent(t, 24242, tags), base64.RawURLEncoding)
			},
			wantErr: "event expired",
		},
		{
			name: "invalid base64",
			header: func(t *testing.T) string {
				return "Nostr %%%not-base64%%%"
			},
			wantErr: "invalid base64 token",
		},
		{
			name: "broken event",
			header: func(t *testing.T) string {
				return "Nostr " + base64.RawURLEncoding.EncodeToString([]byte("not an event"))
			},
			wantErr: "broken event",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			r := httptest.NewRequest("PUT", "/upload", nil)
			r.Header.Set("Authorization", tt.header(t))

			if _, err := readAuthorization(r); err == nil || err.Error() != tt.wantErr {
				t.Errorf("readAuthorization() error = %v, want %q", err, tt.wantErr)
			}
		})
	}

	t.Run("no header", func(t *testing.T) {
		evt, err := readAuthorization(httptest.NewRequest("PUT", "/upload", nil))
		if err != nil || evt != nil {
			t.Errorf("readAuthorization() = %v, %v, want nil, nil", evt, err)
		}
	})
}

func TestHandleDeleteWithoutAuthorization(t *testing.T) {
	bs := New()
	bs.Store = NewMemoryBlobIndex()

	tests := []struct {
		name          string
		authorization string
	}{
		{name: "no header"},
		{name: "other scheme", authorization: "Bearer token"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			w := serve(t, bs, "DELETE", "/"+validHashLower, tt.authorization)
			if w.Code != http.StatusUnauthorized {
				t.Errorf("status = %d, want %d", w.Code, http.StatusUnauthorized)
			}
		})
	}
}

func TestHandleDelete(t *testing.T) {
	bs := New()
	bs.Store = NewMemoryBlobIndex()

	tests := []struct {
		name   string
		tags   nostr.Tags
		status int
	}{
		{
			name:   "matching x tag",
			tags:   nostr.Tags{{"t", "delete"}, expirationTag(60), {"x", validHashLower}},
			status: http.StatusOK,
		},
		{
			name:   "bare domain server tag without hash",
			tags:   nostr.Tags{{"t", "delete"}, expirationTag(60), {"server", "example.com"}},
			status: http.StatusForbidden,
		},
		{
			name:   "matching hash and full url server tag",
			tags:   nostr.Tags{{"t", "delete"}, expirationTag(60), {"server", "http://example.com"}, {"x", validHashLower}},
			status: http.StatusOK,
		},
		{
			name:   "tags for another blob and server",
			tags:   nostr.Tags{{"t", "delete"}, expirationTag(60), {"x", validHashUpper}, {"server", "cdn.example.com"}},
			status: http.StatusForbidden,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			header := authHeader(t, signAuthEvent(t, 24242, tt.tags), base64.RawURLEncoding)

			if w := serve(t, bs, "DELETE", "/"+validHashLower, header); w.Code != tt.status {
				t.Errorf("status = %d, want %d (body %q)", w.Code, tt.status, w.Body.String())
			}
		})
	}
}

func TestHandleGetBlobServerTag(t *testing.T) {
	bs := New()
	bs.Store = NewMemoryBlobIndex()

	tests := []struct {
		name       string
		serverTag  string
		wantStatus int
	}{
		{name: "bare domain", serverTag: "example.com", wantStatus: http.StatusNotFound},
		{name: "uppercase domain", serverTag: "Example.COM", wantStatus: http.StatusNotFound},
		{name: "full url with trailing slash", serverTag: "http://example.com/", wantStatus: http.StatusNotFound},
		{name: "another domain", serverTag: "cdn.example.com", wantStatus: http.StatusForbidden},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tags := nostr.Tags{{"t", "get"}, expirationTag(60), {"server", tt.serverTag}}
			header := authHeader(t, signAuthEvent(t, 24242, tags), base64.RawURLEncoding)

			if w := serve(t, bs, "GET", "/"+validHashLower, header); w.Code != tt.wantStatus {
				t.Errorf("status = %d, want %d (body %q)", w.Code, tt.wantStatus, w.Body.String())
			}
		})
	}
}
