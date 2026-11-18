package blossom

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"mime"
	"net"
	"os"
	"path/filepath"
	"syscall"

	"fiatjaf.com/nostr"
	"github.com/valyala/fasthttp"
)

// UploadFilePath uploads a file to the media server, takes a filepath
func (c *Client) UploadFilePath(ctx context.Context, filePath string) (*BlobDescriptor, error) {
	file, err := os.Open(filePath)
	if err != nil {
		return nil, fmt.Errorf("failed to open %s: %w", filePath, err)
	}
	defer file.Close()

	bd, err := c.UploadBlob(ctx, file, mime.TypeByExtension(filepath.Ext(filePath)))
	if err != nil {
		return nil, fmt.Errorf("%w -- at path %s", err, filePath)
	}

	return bd, nil
}

// Upload uploads a file to the media server
func (c *Client) UploadBlob(ctx context.Context, file io.ReadSeeker, contentType string) (*BlobDescriptor, error) {
	hash, size, err := hashBlob(file)
	if err != nil {
		return nil, err
	}

	return c.uploadBlob(ctx, file, hash, size, contentType, func() string {
		return c.authorizationHeader(ctx, func(evt *nostr.Event) {
			evt.Tags = append(evt.Tags, nostr.Tag{"t", "upload"})
			evt.Tags = append(evt.Tags, nostr.Tag{"x", nostr.HexEncodeToString(hash[:])})
		})
	})
}

// hashBlob computes the sha256 and size of file and seeks it back to the start
func hashBlob(file io.ReadSeeker) (hash [32]byte, size int64, err error) {
	sha := sha256.New()
	size, err = io.Copy(sha, file)
	if err != nil {
		return hash, 0, fmt.Errorf("failed to read file: %w", err)
	}
	copy(hash[:], sha.Sum(nil))

	if _, err := file.Seek(0, 0); err != nil {
		return hash, 0, fmt.Errorf("failed to reset file position: %w", err)
	}

	return hash, size, nil
}

func (c *Client) uploadBlob(
	ctx context.Context,
	file io.ReadSeeker,
	hash [32]byte,
	size int64,
	contentType string,
	addAuthorization func() string,
) (*BlobDescriptor, error) {
	// fasthttp doesn't retry requests with a streamed body, so we do it ourselves:
	// a reused keep-alive connection may have been closed by the server in the meantime.
	// (and we wrap the body so fasthttp doesn't close the file, otherwise we can't seek back)
	body := io.NopCloser(file)
	hexHash := nostr.HexEncodeToString(hash[:])
	headers := map[string]string{
		"X-SHA-256":      hexHash,
		"Content-Digest": hexHash,
	}
	bd := BlobDescriptor{}
	for attempt := 1; ; attempt++ {
		err := c.httpCall(ctx, "PUT", "upload", contentType, addAuthorization, headers, body, size, &bd)
		if err == nil {
			return &bd, nil
		}
		if attempt >= 3 || ctx.Err() != nil || !isConnectionError(err) {
			return nil, fmt.Errorf("failed to upload: %w", err)
		}

		if _, serr := file.Seek(0, 0); serr != nil {
			return nil, fmt.Errorf("failed to upload: %w", err)
		}
	}
}

// isConnectionError tells whether an error happened at the transport level, so the request
// can be safely retried, as opposed to an error response returned by the server.
func isConnectionError(err error) bool {
	var netErr net.Error
	return errors.Is(err, fasthttp.ErrTimeout) ||
		errors.Is(err, fasthttp.ErrConnectionClosed) ||
		errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.As(err, &netErr)
}
