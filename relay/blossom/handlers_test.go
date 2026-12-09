package blossom

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nipb7/blossom"
)

func TestMirrorDetectsAndServesBlobContentType(t *testing.T) {
	content := []byte("\x89PNG\r\n\x1a\n")
	sum := sha256.Sum256(content)
	hash := nostr.HexEncodeToString(sum[:])
	source := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/octet-stream")
		_, _ = w.Write(content)
	}))
	t.Cleanup(source.Close)
	previousClient := mirrorHTTPClient
	mirrorHTTPClient = source.Client()
	t.Cleanup(func() { mirrorHTTPClient = previousClient })

	bs := New()
	bs.Store = NewMemoryBlobIndex()
	var stored []byte
	bs.StoreBlob = func(_ context.Context, _, _ string, _ int64, reader io.Reader) error {
		var err error
		stored, err = io.ReadAll(reader)
		return err
	}
	bs.LoadBlob = func(_ context.Context, _, mimeType string) (io.ReadSeekCloser, *url.URL, error) {
		if mimeType != "image/png" {
			t.Errorf("LoadBlob MIME type = %q, want stored image/png", mimeType)
		}
		return blossom.NopSeekCloser(bytes.NewReader(stored)), nil, nil
	}

	requestBody, err := json.Marshal(mirrorRequest{URL: source.URL + "/blob.bin"})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPut, "/mirror", bytes.NewReader(requestBody))
	tags := nostr.Tags{{"t", "upload"}, expirationTag(60), {"x", hash}}
	request.Header.Set("Authorization", authHeader(t, signAuthEvent(t, 24242, tags), base64.RawURLEncoding))
	response := httptest.NewRecorder()
	bs.ServeHTTP(response, request)
	if response.Code != http.StatusOK {
		t.Fatalf("mirror returned %d, reason %s", response.Code, response.Header().Get("X-Reason"))
	}
	var descriptor blossom.BlobDescriptor
	if err := json.Unmarshal(response.Body.Bytes(), &descriptor); err != nil {
		t.Fatal(err)
	}
	if descriptor.Type != "image/png" || !bytes.Equal(stored, content) {
		t.Fatalf("mirrored type = %q and body = %q", descriptor.Type, stored)
	}

	for _, method := range []string{http.MethodGet, http.MethodHead} {
		response := serve(t, bs, method, "/"+hash+".tar.gz", "")
		if response.Code != http.StatusOK || response.Header().Get("Content-Type") != "image/png" {
			t.Errorf("%s returned %d, Content-Type %q", method, response.Code, response.Header().Get("Content-Type"))
		}
	}
	bs.RejectGet = func(_ context.Context, _ *nostr.Event, _, mimeType string) (bool, string, int) {
		return mimeType == "text/html; charset=utf-8", "HTML is blocked", http.StatusForbidden
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if response := serve(t, bs, method, "/"+hash+".html", ""); response.Code != http.StatusForbidden {
			t.Errorf("%s with blocked MIME type returned %d", method, response.Code)
		}
	}
}
