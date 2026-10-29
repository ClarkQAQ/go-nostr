package blossom

import (
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"os"
	"path/filepath"
	"sync"

	"fiatjaf.com/nostr"
)

// MultiClient talks to multiple media servers at once, signing a single authorization
// event per operation and reusing it for all servers instead of signing one per server
type MultiClient struct {
	clients []*Client
	signer  nostr.Signer
}

// MultiResult is the outcome of an operation on one of the servers of a MultiClient
type MultiResult struct {
	Server string
	Blob   *BlobDescriptor
	Err    error
}

// NewMultiClient creates a client for all the given media servers
func NewMultiClient(mediaservers []string, signer nostr.Signer) *MultiClient {
	clients := make([]*Client, len(mediaservers))
	for i, mediaserver := range mediaservers {
		clients[i] = NewClient(mediaserver, signer)
	}
	return &MultiClient{clients: clients, signer: signer}
}

// Clients returns the underlying per-server clients
func (mc *MultiClient) Clients() []*Client {
	return mc.clients
}

// UploadFilePath uploads a file to all media servers, takes a filepath
func (mc *MultiClient) UploadFilePath(ctx context.Context, filePath string) ([]MultiResult, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open %s: %w", filePath, err)
	}
	defer file.Close()

	results, err := mc.UploadBlob(ctx, file, mime.TypeByExtension(filepath.Ext(filePath)))
	if err != nil {
		return results, fmt.Errorf("%w -- at path %s", err, filePath)
	}

	return results, nil
}

// UploadBlob uploads a file to all media servers, one after the other.
// it returns one result per server and only fails if no server got the blob.
func (mc *MultiClient) UploadBlob(ctx context.Context, file io.ReadSeeker, contentType string) ([]MultiResult, error) {
	hash, size, err := hashBlob(file)
	if err != nil {
		return nil, err
	}

	auth := mc.sharedAuthorization(ctx, func(evt *nostr.Event) {
		evt.Tags = append(evt.Tags, nostr.Tag{"t", "upload"})
		evt.Tags = append(evt.Tags, nostr.Tag{"x", nostr.HexEncodeToString(hash[:])})
	})

	results := make([]MultiResult, len(mc.clients))
	var errs []error
	for i, client := range mc.clients {
		results[i].Server = client.mediaserver

		if _, err := file.Seek(0, 0); err != nil {
			return results, fmt.Errorf("failed to reset file position: %w", err)
		}

		results[i].Blob, results[i].Err = client.uploadBlob(ctx, file, size, contentType, auth)
		if results[i].Err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", client.mediaserver, results[i].Err))
		}
	}

	if len(errs) == len(mc.clients) {
		return results, errors.Join(errs...)
	}
	return results, nil
}

// Download tries each media server in order until one of them returns the blob
func (mc *MultiClient) Download(ctx context.Context, hash [32]byte) ([]byte, error) {
	hhash := nostr.HexEncodeToString(hash[:])
	auth := mc.sharedAuthorization(ctx, func(evt *nostr.Event) {
		evt.Tags = append(evt.Tags, nostr.Tag{"t", "get"})
		evt.Tags = append(evt.Tags, nostr.Tag{"x", hhash})
	})

	var errs []error
	for _, client := range mc.clients {
		data, err := client.download(ctx, hash, auth())
		if err == nil {
			return data, nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", client.mediaserver, err))
	}

	if len(errs) == 0 {
		return nil, fmt.Errorf("no media servers")
	}
	return nil, errors.Join(errs...)
}

// sharedAuthorization returns a function that lazily signs an authorization event the
// first time it is called and returns the same header on later calls, signing a new one
// only when the previous is about to expire (e.g. after a long upload to a slow server)
func (mc *MultiClient) sharedAuthorization(ctx context.Context, modify func(*nostr.Event)) func() string {
	var mu sync.Mutex
	var header string
	var expiration nostr.Timestamp

	return func() string {
		mu.Lock()
		defer mu.Unlock()

		if header == "" || nostr.Now()+10 >= expiration {
			header, expiration = signAuthorization(ctx, mc.signer, modify)
		}
		return header
	}
}
