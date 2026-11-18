package blossom

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"iter"
	"mime"
	"net/url"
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
func NewMultiClient(mediaservers []*url.URL, signer nostr.Signer) *MultiClient {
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

// maxHashesPerAuthorization limits how many "x" tags go in a single authorization event,
// so the Authorization header stays below the common 8KB header size limit
const maxHashesPerAuthorization = 50

// BlobUpload is a blob to be uploaded with UploadBlobs
type BlobUpload struct {
	Body        io.ReadSeeker
	ContentType string
}

// pendingBlob is a blob that can be (re)opened for hashing and uploading
type pendingBlob struct {
	open        func() (io.ReadSeeker, func(), error)
	contentType string

	hash [32]byte
	size int64
}

// UploadFilePath uploads a file to all media servers, takes a filepath
func (mc *MultiClient) UploadFilePath(ctx context.Context, filePath string) ([]MultiResult, error) {
	for _, results := range mc.UploadFilePaths(ctx, []string{filePath}) {
		return results, allFailed(results)
	}
	return nil, nil
}

// UploadBlob uploads a file to all media servers, one after the other.
// it returns one result per server and only fails if no server got the blob.
func (mc *MultiClient) UploadBlob(ctx context.Context, file io.ReadSeeker, contentType string) ([]MultiResult, error) {
	for _, results := range mc.UploadBlobs(ctx, []BlobUpload{{Body: file, ContentType: contentType}}) {
		return results, allFailed(results)
	}
	return nil, nil
}

// UploadFilePaths uploads many files to all media servers, signing a single authorization
// event for each batch of files. it yields the index of each file along with one result per
// server as soon as that file is done, files are only kept open while they are being read.
func (mc *MultiClient) UploadFilePaths(ctx context.Context, filePaths []string) iter.Seq2[int, []MultiResult] {
	blobs := make([]*pendingBlob, len(filePaths))
	for i, filePath := range filePaths {
		blobs[i] = &pendingBlob{
			contentType: mime.TypeByExtension(filepath.Ext(filePath)),
			open: func() (io.ReadSeeker, func(), error) {
				file, err := os.Open(filePath)
				if err != nil {
					return nil, nil, fmt.Errorf("failed to open %s: %w", filePath, err)
				}
				return file, func() { file.Close() }, nil
			},
		}
	}
	return mc.uploadBlobs(ctx, blobs)
}

// UploadBlobs is like UploadFilePaths, but for blobs that are already open
func (mc *MultiClient) UploadBlobs(ctx context.Context, uploads []BlobUpload) iter.Seq2[int, []MultiResult] {
	blobs := make([]*pendingBlob, len(uploads))
	for i, upload := range uploads {
		blobs[i] = &pendingBlob{
			contentType: upload.ContentType,
			open: func() (io.ReadSeeker, func(), error) {
				if _, err := upload.Body.Seek(0, 0); err != nil {
					return nil, nil, fmt.Errorf("failed to reset file position: %w", err)
				}
				return upload.Body, func() {}, nil
			},
		}
	}
	return mc.uploadBlobs(ctx, blobs)
}

func (mc *MultiClient) uploadBlobs(ctx context.Context, blobs []*pendingBlob) iter.Seq2[int, []MultiResult] {
	return func(yield func(int, []MultiResult) bool) {
		for start := 0; start < len(blobs); start += maxHashesPerAuthorization {
			batch := blobs[start:min(start+maxHashesPerAuthorization, len(blobs))]

			// hash everything in this batch first so a single event can authorize all of it
			hashErrs := make([]error, len(batch))
			var xTags nostr.Tags
			for i, blob := range batch {
				hashErrs[i] = blob.computeHash()
				if hashErrs[i] == nil {
					xTags = append(xTags, nostr.Tag{"x", nostr.HexEncodeToString(blob.hash[:])})
				}
			}

			auth := mc.sharedAuthorization(ctx, func(evt *nostr.Event) {
				evt.Tags = append(evt.Tags, nostr.Tag{"t", "upload"})
				evt.Tags = append(evt.Tags, xTags...)
			})

			for i, blob := range batch {
				results := make([]MultiResult, len(mc.clients))
				for s, client := range mc.clients {
					results[s].Server = client.GetMediaServer()
					results[s].Err = hashErrs[i]
				}

				if hashErrs[i] == nil {
					mc.uploadToAll(ctx, blob, auth, results)
				}

				if !yield(start+i, results) {
					return
				}
			}
		}
	}
}

func (mc *MultiClient) uploadToAll(ctx context.Context, blob *pendingBlob, auth func() string, results []MultiResult) {
	file, done, err := blob.open()
	if err != nil {
		for s := range results {
			results[s].Err = err
		}
		return
	}
	defer done()

	for s, client := range mc.clients {
		if _, err := file.Seek(0, 0); err != nil {
			results[s].Err = fmt.Errorf("failed to reset file position: %w", err)
			continue
		}
		results[s].Blob, results[s].Err = client.uploadBlob(ctx, file, blob.hash, blob.size, blob.contentType, auth)
	}
}

func (blob *pendingBlob) computeHash() error {
	file, done, err := blob.open()
	if err != nil {
		return err
	}
	defer done()

	blob.hash, blob.size, err = hashBlob(file)
	return err
}

// allFailed returns the joined errors if no server got the blob, nil otherwise
func allFailed(results []MultiResult) error {
	if len(results) == 0 {
		return errNoMediaServers
	}
	errs := make([]error, 0, len(results))
	for _, res := range results {
		if res.Err == nil {
			return nil
		}
		errs = append(errs, fmt.Errorf("%s: %w", res.Server, res.Err))
	}
	return errors.Join(errs...)
}

var errNoMediaServers = errors.New("no media servers")

// Download tries each media server in order until one of them returns the blob
func (mc *MultiClient) Download(ctx context.Context, hash [32]byte) ([]byte, error) {
	if len(mc.clients) == 0 {
		return nil, errNoMediaServers
	}
	hhash := nostr.HexEncodeToString(hash[:])
	auth := mc.sharedAuthorization(ctx, func(evt *nostr.Event) {
		evt.Tags = append(evt.Tags, nostr.Tag{"t", "get"})
		evt.Tags = append(evt.Tags, nostr.Tag{"x", hhash})
	})

	var errs []error
	for _, client := range mc.clients {
		data, err := client.download(ctx, hhash, auth())
		if err == nil {
			if sha256.Sum256(data) == hash {
				return data, nil
			}
			err = errors.New("downloaded content does not match the requested SHA-256 hash")
		}
		errs = append(errs, fmt.Errorf("%s: %w", client.mediaserver, err))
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
