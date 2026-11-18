package blossom_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/keyer"
	blossomclient "fiatjaf.com/nostr/nipb7/blossom"
)

type countingSigner struct {
	nostr.Signer
	count atomic.Int32
}

func (cs *countingSigner) SignEvent(ctx context.Context, evt *nostr.Event) error {
	cs.count.Add(1)
	return cs.Signer.SignEvent(ctx, evt)
}

func TestMultiClientSignsOnce(t *testing.T) {
	server1 := setupTestServer()
	defer server1.Close()
	server2 := setupTestServer()
	defer server2.Close()

	signer := &countingSigner{Signer: keyer.NewPlainKeySigner(nostr.Generate())}
	mc := blossomclient.NewMultiClient(testMediaServerURLs(t, server1.URL, server2.URL), signer)
	ctx := context.Background()

	content := []byte("same blob, many servers")
	results, err := mc.UploadBlob(ctx, bytes.NewReader(content), "text/plain")
	if err != nil {
		t.Fatalf("upload failed: %v", err)
	}
	if len(results) != 2 {
		t.Fatalf("expected 2 results, got %d", len(results))
	}
	for _, res := range results {
		if res.Err != nil {
			t.Fatalf("upload to %s failed: %v", res.Server, res.Err)
		}
		if res.Blob.Size != int64(len(content)) {
			t.Errorf("expected size %d on %s, got %d", len(content), res.Server, res.Blob.Size)
		}
	}
	if n := signer.count.Load(); n != 1 {
		t.Errorf("expected 1 signature for upload, got %d", n)
	}

	hash, err := hex.DecodeString(results[0].Blob.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	data, err := mc.Download(ctx, [32]byte(hash))
	if err != nil {
		t.Fatalf("download failed: %v", err)
	}
	if !bytes.Equal(data, content) {
		t.Errorf("downloaded content mismatch: %q", data)
	}
}

func TestMultiClientUploadBatches(t *testing.T) {
	server1 := setupTestServer()
	defer server1.Close()
	server2 := setupTestServer()
	defer server2.Close()

	signer := &countingSigner{Signer: keyer.NewPlainKeySigner(nostr.Generate())}
	urls := testMediaServerURLs(t, server1.URL, server2.URL)
	mc := blossomclient.NewMultiClient(urls, signer)
	ctx := context.Background()

	// enough blobs to need three authorization events (50 + 50 + 20)
	dir := t.TempDir()
	paths := make([]string, 120)
	for i := range paths {
		paths[i] = filepath.Join(dir, fmt.Sprintf("file%d.txt", i))
		if err := os.WriteFile(paths[i], []byte(fmt.Sprintf("blob number %d", i)), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	// and one that can't be read, which must not break the others
	paths[7] = filepath.Join(dir, "missing.txt")

	seen := 0
	for i, results := range mc.UploadFilePaths(ctx, paths) {
		if i != seen {
			t.Fatalf("expected index %d, got %d", seen, i)
		}
		seen++

		for _, res := range results {
			if i == 7 {
				if res.Err == nil {
					t.Errorf("expected error for missing file on %s", res.Server)
				}
				continue
			}
			if res.Err != nil {
				t.Fatalf("upload of %s to %s failed: %v", paths[i], res.Server, res.Err)
			}
		}
	}
	if seen != len(paths) {
		t.Fatalf("expected %d results, got %d", len(paths), seen)
	}
	if n := signer.count.Load(); n != 3 {
		t.Errorf("expected 3 signatures for 120 blobs, got %d", n)
	}

	for _, client := range mc.Clients() {
		bds, err := client.List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(bds) != len(paths)-1 {
			t.Errorf("expected %d blobs on %s, got %d", len(paths)-1, client.GetMediaServer(), len(bds))
		}
	}
}

func TestMultiClientDownloadChecksHashAndPreservesBasePath(t *testing.T) {
	content := []byte("correct blob")
	hash := sha256.Sum256(content)
	first := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("wrong blob"))
	}))
	defer first.Close()
	second := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/media/"+hex.EncodeToString(hash[:]) {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(content)
	}))
	defer second.Close()

	signer := &countingSigner{Signer: keyer.NewPlainKeySigner(nostr.Generate())}
	mc := blossomclient.NewMultiClient(testMediaServerURLs(t, first.URL, second.URL+"/media/"), signer)
	got, err := mc.Download(t.Context(), hash)
	if err != nil || !bytes.Equal(got, content) || signer.count.Load() != 1 {
		t.Fatalf("Download() = %q, %v with %d signatures", got, err, signer.count.Load())
	}
}

func testMediaServerURLs(t *testing.T, servers ...string) []*url.URL {
	t.Helper()
	urls := make([]*url.URL, len(servers))
	for i, server := range servers {
		parsed, err := url.Parse(server)
		if err != nil {
			t.Fatal(err)
		}
		urls[i] = parsed
	}
	return urls
}
