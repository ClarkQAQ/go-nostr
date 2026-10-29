package blossom_test

import (
	"bytes"
	"context"
	"fmt"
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
	server1 := setupTestServer(t, ":38083")
	defer server1.Close()
	server2 := setupTestServer(t, ":38084")
	defer server2.Close()

	signer := &countingSigner{Signer: keyer.NewPlainKeySigner(nostr.Generate())}
	mc := blossomclient.NewMultiClient([]string{server1.URL, server2.URL}, signer)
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
		if res.Blob.Size != len(content) {
			t.Errorf("expected size %d on %s, got %d", len(content), res.Server, res.Blob.Size)
		}
	}
	if n := signer.count.Load(); n != 1 {
		t.Errorf("expected 1 signature for upload, got %d", n)
	}

	hash, err := hexTo32(results[0].Blob.SHA256)
	if err != nil {
		t.Fatal(err)
	}
	data, err := mc.Download(ctx, hash)
	if err != nil {
		t.Fatalf("download failed: %v", err)
	}
	if !bytes.Equal(data, content) {
		t.Errorf("downloaded content mismatch: %q", data)
	}
}

func TestMultiClientUploadBatches(t *testing.T) {
	server1 := setupTestServer(t, ":38085")
	defer server1.Close()
	server2 := setupTestServer(t, ":38086")
	defer server2.Close()

	signer := &countingSigner{Signer: keyer.NewPlainKeySigner(nostr.Generate())}
	mc := blossomclient.NewMultiClient([]string{server1.URL, server2.URL}, signer)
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
		bds, err := blossomclient.NewClient(client.GetMediaServer(), signer.Signer).List(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(bds) != len(paths)-1 {
			t.Errorf("expected %d blobs on %s, got %d", len(paths)-1, client.GetMediaServer(), len(bds))
		}
	}
}
