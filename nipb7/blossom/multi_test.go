package blossom_test

import (
	"bytes"
	"context"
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
