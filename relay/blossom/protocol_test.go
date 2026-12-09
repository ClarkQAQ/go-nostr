package blossom

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nipb7/blossom"
)

func TestEndpointCapabilities(t *testing.T) {
	bs := New()
	bs.Endpoints = &Endpoints{Read: true, Upload: true, UploadCheck: true, PathUpload: true, List: true, Delete: true}
	paths := map[string]string{
		"/" + validHashLower:          "GET, HEAD, PUT, DELETE, OPTIONS",
		"/" + validHashLower + ".txt": "GET, HEAD, DELETE, OPTIONS",
		"/upload":                     "HEAD, PUT, OPTIONS",
		"/list/" + validHashLower:     "GET, OPTIONS",
	}
	for path, allow := range paths {
		for method, status := range map[string]int{http.MethodOptions: http.StatusNoContent, http.MethodPost: http.StatusMethodNotAllowed} {
			r := serve(t, bs, method, path, "")
			if r.Code != status || r.Header().Get("Allow") != allow || r.Header().Get("Access-Control-Allow-Methods") != allow || r.Header().Get("Access-Control-Allow-Origin") != "*" {
				t.Fatalf("%s %s returned status %d and headers %v", method, path, r.Code, r.Header())
			}
			if method == http.MethodOptions && (r.Body.Len() != 0 || !strings.Contains(r.Header().Get("Access-Control-Allow-Headers"), "Authorization") || !strings.Contains(r.Header().Get("Access-Control-Expose-Headers"), "Allow")) {
				t.Fatalf("OPTIONS %s returned body %q and headers %v", path, r.Body.String(), r.Header())
			}
		}
	}
	for _, disabled := range []string{"/mirror", "/nested/" + validHashLower, "/list/nested/" + validHashLower} {
		if _, ok := bs.HandleMatcher(httptest.NewRecorder(), httptest.NewRequest(http.MethodOptions, disabled, nil)); ok {
			t.Fatalf("path %s unexpectedly matched", disabled)
		}
	}
}

func TestReadAndHeadShareAuthorizationAndMetadata(t *testing.T) {
	bs := New()
	bs.Endpoints = &Endpoints{Read: true}
	bs.PublicOrigin, _ = url.Parse("https://media.example.com:8443")
	bs.Lookup = func(context.Context, string) (*blossom.BlobDescriptor, error) {
		return &blossom.BlobDescriptor{Size: 6, Type: "text/html", Uploaded: nostr.Now()}, nil
	}
	loaded := 0
	reads := 0
	bs.LoadBlob = func(context.Context, string, string) (io.ReadSeekCloser, *url.URL, error) {
		loaded++
		return blossom.NopSeekCloser(readCounter{Reader: strings.NewReader("abcdef"), reads: &reads}), nil, nil
	}
	bs.RejectGet = func(_ context.Context, auth *nostr.Event, _, _ string) (bool, string, int) {
		return auth == nil, "authentication required", http.StatusUnauthorized
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		if w := serve(t, bs, method, "/"+validHashLower, ""); w.Code != http.StatusUnauthorized || w.Header().Get("Access-Control-Allow-Origin") != "*" || loaded != 0 {
			t.Fatalf("unauthenticated %s returned %d and headers %v", method, w.Code, w.Header())
		}
	}
	wrongDomain := signAuthEvent(t, 24242, nostr.Tags{{"t", "get"}, expirationTag(60), {"x", validHashLower}, {"server", "example.com"}})
	if r := serve(t, bs, http.MethodHead, "/"+validHashLower, authHeader(t, wrongDomain, base64.RawURLEncoding)); r.Code != http.StatusForbidden {
		t.Fatalf("a matching hash must not bypass server scope: %d", r.Code)
	}
	wrongHash := signAuthEvent(t, 24242, nostr.Tags{{"t", "get"}, expirationTag(60), {"x", strings.Repeat("a", 64)}, {"server", "media.example.com"}})
	if r := serve(t, bs, http.MethodHead, "/"+validHashLower, authHeader(t, wrongHash, base64.RawURLEncoding)); r.Code != http.StatusForbidden {
		t.Fatalf("a matching server must not bypass hash scope: %d", r.Code)
	}
	signed := signAuthEvent(t, 24242, nostr.Tags{{"t", "get"}, expirationTag(60), {"server", "media.example.com"}})
	for _, method := range []string{http.MethodHead, http.MethodGet} {
		r := httptest.NewRequest(method, "/"+validHashLower+".jpg", nil)
		r.Header.Set("Authorization", authHeader(t, signed, base64.RawURLEncoding))
		r.Header.Set("Range", "bytes=1-2")
		w := httptest.NewRecorder()
		bs.ServeHTTP(w, r)
		if w.Header().Get("Content-Type") != "text/html" || w.Header().Get("Content-Disposition") != "attachment" || w.Header().Get("Content-Security-Policy") != "sandbox" || w.Header().Get("Cache-Control") != "private, no-store" || w.Header().Get("ETag") != `"`+validHashLower+`"` {
			t.Fatalf("%s returned headers %v", method, w.Header())
		}
		if method == http.MethodHead && (w.Code != http.StatusOK || loaded != 1 || reads != 0 || w.Body.Len() != 0 || w.Header().Get("Content-Length") != "6" || w.Header().Get("Accept-Ranges") != "bytes") {
			t.Fatalf("HEAD returned %d, opened %d times and read %d times, body %q, headers %v", w.Code, loaded, reads, w.Body.String(), w.Header())
		}
		if method == http.MethodGet && (w.Code != http.StatusPartialContent || w.Body.String() != "bc" || w.Header().Get("Content-Range") != "bytes 1-2/6") {
			t.Fatalf("range GET returned %d, body %q, headers %v", w.Code, w.Body.String(), w.Header())
		}
	}
}

type readCounter struct {
	*strings.Reader
	reads *int
}

func (r readCounter) Read(p []byte) (int, error) {
	*r.reads++
	return r.Reader.Read(p)
}

func TestReadAndHeadReportMissingBackingBlob(t *testing.T) {
	bs := New()
	bs.Endpoints = &Endpoints{Read: true}
	bs.Lookup = func(context.Context, string) (*blossom.BlobDescriptor, error) {
		return &blossom.BlobDescriptor{Size: 1}, nil
	}
	bs.LoadBlob = func(context.Context, string, string) (io.ReadSeekCloser, *url.URL, error) {
		return nil, nil, &HTTPError{Status: http.StatusNotFound, Reason: "blob backing is missing"}
	}
	for _, method := range []string{http.MethodGet, http.MethodHead} {
		w := serve(t, bs, method, "/"+validHashLower, "")
		if w.Code != http.StatusNotFound || w.Body.Len() != 0 || w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s returned %d, body %q and headers %v", method, w.Code, w.Body.String(), w.Header())
		}
	}
}

type recordedMutations struct {
	put func(nostr.PubKey, blossom.BlobDescriptor, io.ReadSeeker) (blossom.BlobDescriptor, bool, error)
}

func (m recordedMutations) PutVerified(_ context.Context, owner nostr.PubKey, desc blossom.BlobDescriptor, body io.ReadSeeker) (blossom.BlobDescriptor, bool, error) {
	return m.put(owner, desc, body)
}

func (m recordedMutations) DeleteOwned(context.Context, nostr.PubKey, string) error { return nil }

func TestMemoryBlobIndexDoesNotDeleteAnotherOwnersBlob(t *testing.T) {
	index := NewMemoryBlobIndex()
	owner, other := nostr.Generate().Public(), nostr.Generate().Public()
	if err := index.Keep(t.Context(), blossom.BlobDescriptor{SHA256: validHashLower}, owner); err != nil {
		t.Fatal(err)
	}
	if err := index.Delete(t.Context(), validHashLower, other); err != nil {
		t.Fatal(err)
	}
	if desc, err := index.Get(t.Context(), validHashLower, nil); err != nil || desc == nil {
		t.Fatalf("unrelated deletion removed blob %v, %v", desc, err)
	}
}

func TestVerifiedUploadAndDynamicLimit(t *testing.T) {
	bs := New()
	bs.Endpoints = &Endpoints{Upload: true, UploadCheck: true, PathUpload: true}
	bs.PublicOrigin, _ = url.Parse("https://media.example.com")
	bs.UploadLimit = func(context.Context) int64 { return 4 }
	content := "data"
	digest := sha256.Sum256([]byte(content))
	hash := nostr.HexEncodeToString(digest[:])
	signed := signAuthEvent(t, 24242, nostr.Tags{{"t", "upload"}, expirationTag(60), {"x", hash}})
	var operations []bool
	bs.AuthorizeUpload = func(_ context.Context, _ *nostr.Event, actualHash string, _ int64, _ string, preflight bool) error {
		operations = append(operations, preflight)
		if actualHash != hash {
			t.Errorf("authorize called with hash %q, want %q", actualHash, hash)
		}
		return nil
	}
	puts := 0
	bs.Mutations = recordedMutations{put: func(owner nostr.PubKey, desc blossom.BlobDescriptor, body io.ReadSeeker) (blossom.BlobDescriptor, bool, error) {
		puts++
		data, err := io.ReadAll(body)
		if err != nil || string(data) != content || owner != signed.PubKey || desc.SHA256 != hash || desc.Size != 4 {
			t.Fatalf("PutVerified got data %q %+v, hash %q, size %d, owner %v", data, err, desc.SHA256, desc.Size, owner)
		}
		desc.Uploaded = 100
		return desc, puts == 1, nil
	}}
	for _, tc := range []struct {
		method, path, body string
		status             int
	}{
		{http.MethodHead, "/upload", "", http.StatusOK},
		{http.MethodPut, "/" + hash, "invalid", http.StatusRequestEntityTooLarge},
		{http.MethodPut, "/upload", "nope", http.StatusConflict},
		{http.MethodPut, "/upload", content, http.StatusCreated},
		{http.MethodPut, "/" + hash, content, http.StatusOK},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(tc.body))
		r.Header.Set("Authorization", authHeader(t, signed, base64.RawURLEncoding))
		if tc.method == http.MethodHead {
			r.Header.Set("X-SHA-256", hash)
			r.Header.Set("X-Content-Length", "4")
			r.Header.Set("X-Content-Type", "application/octet-stream")
		} else {
			r.ContentLength = -1
		}
		w := httptest.NewRecorder()
		bs.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("%s %s body %q returned %d, want %d, headers %v", tc.method, tc.path, tc.body, w.Code, tc.status, w.Header())
		}
		if tc.method == http.MethodHead && w.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("upload preflight is cacheable: %v", w.Header())
		}
		if tc.method == http.MethodPut && w.Code < 300 {
			var desc blossom.BlobDescriptor
			if err := json.Unmarshal(w.Body.Bytes(), &desc); err != nil || desc.Uploaded != 100 || !strings.HasPrefix(desc.URL, "https://media.example.com/"+hash+".") {
				t.Fatalf("upload descriptor = %+v, %v", desc, err)
			}
		}
	}
	if puts != 2 || len(operations) != 5 || !operations[0] {
		t.Fatalf("put count %d, authorization calls %v", puts, operations)
	}
}

func TestOnlyLegacyUploadAllowsUnscopedAuthorization(t *testing.T) {
	bs := New()
	bs.Endpoints = &Endpoints{Upload: true, UploadCheck: true, PathUpload: true}
	content := "seed"
	digest := sha256.Sum256([]byte(content))
	hash := nostr.HexEncodeToString(digest[:])
	otherHash := strings.Repeat("a", 64)
	bs.Mutations = recordedMutations{put: func(_ nostr.PubKey, desc blossom.BlobDescriptor, _ io.ReadSeeker) (blossom.BlobDescriptor, bool, error) {
		if desc.SHA256 != hash {
			t.Fatalf("PutVerified hash = %s, want %s", desc.SHA256, hash)
		}
		return desc, true, nil
	}}
	unscoped := signAuthEvent(t, 24242, nostr.Tags{{"t", "upload"}, expirationTag(60)})
	wrongScope := signAuthEvent(t, 24242, nostr.Tags{{"t", "upload"}, expirationTag(60), {"x", otherHash}})
	for _, tc := range []struct {
		method, path, headerHash string
		auth                     nostr.Event
		status                   int
	}{
		{http.MethodPut, "/upload", "", unscoped, http.StatusCreated},
		{http.MethodPut, "/upload", hash, unscoped, http.StatusCreated},
		{http.MethodPut, "/upload", otherHash, unscoped, http.StatusConflict},
		{http.MethodPut, "/upload", hash, wrongScope, http.StatusForbidden},
		{http.MethodPut, "/upload", "", wrongScope, http.StatusConflict},
		{http.MethodPut, "/" + hash, "", unscoped, http.StatusForbidden},
		{http.MethodHead, "/upload", hash, unscoped, http.StatusForbidden},
	} {
		r := httptest.NewRequest(tc.method, tc.path, strings.NewReader(content))
		r.Header.Set("Authorization", authHeader(t, tc.auth, base64.RawURLEncoding))
		r.Header.Set("X-SHA-256", tc.headerHash)
		r.Header.Set("X-Content-Length", "4")
		r.Header.Set("X-Content-Type", binaryMediaType)
		w := httptest.NewRecorder()
		bs.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("%s %s with digest header %q and authorization %v returned %d, want %d", tc.method, tc.path, tc.headerHash, tc.auth.Tags, w.Code, tc.status)
		}
	}
}
