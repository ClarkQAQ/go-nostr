package blossom

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/url"
	"strings"
	"sync"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nipb7/blossom"
)

// Endpoints selects the protocols advertised and served by BlossomServer.
type Endpoints struct {
	Read, Upload, UploadCheck, PathUpload, List, Delete, Mirror, Media, Report bool
}

// Mutations publishes verified content and maintains blob ownership.
type Mutations interface {
	PutVerified(ctx context.Context, owner nostr.PubKey, desc blossom.BlobDescriptor, body io.ReadSeeker) (descOut blossom.BlobDescriptor, created bool, err error)
	DeleteOwned(ctx context.Context, owner nostr.PubKey, hash string) error
}

// HTTPError is a backend error safe to return to a Blossom client.
type HTTPError struct {
	Status int
	Reason string
}

func (e *HTTPError) Error() string { return e.Reason }

type BlossomServer struct {
	Store BlobIndex

	// Nil Endpoints keeps the original set of endpoints.
	Endpoints    *Endpoints
	PublicOrigin *url.URL
	// MaxUploadBytes defaults to 64 MiB.
	MaxUploadBytes int64
	// UploadLimit overrides MaxUploadBytes when it returns a positive value.
	UploadLimit func(ctx context.Context) int64
	Mutations   Mutations
	Lookup      func(ctx context.Context, hash string) (*blossom.BlobDescriptor, error)
	ListPage    func(ctx context.Context, owner nostr.PubKey, cursor string, limit int) ([]blossom.BlobDescriptor, error)
	// AuthorizeUpload runs before reading the upload body. An unknown size is -1.
	AuthorizeUpload func(ctx context.Context, auth *nostr.Event, hash string, size int64, mimeType string, preflight bool) error

	StoreBlob     func(ctx context.Context, sha256 string, mimeType string, size int64, reader io.Reader) error
	LoadBlob      func(ctx context.Context, sha256 string, mimeType string) (io.ReadSeekCloser, *url.URL, error)
	DeleteBlob    func(ctx context.Context, sha256 string, mimeType string) error
	ReceiveReport func(ctx context.Context, reportEvt nostr.Event) error

	RejectMirror func(ctx context.Context, auth *nostr.Event, sha256 string, url *url.URL) (bool, string, int)
	RejectUpload func(ctx context.Context, auth *nostr.Event, sha256 string, size int64, mimeType string) (bool, string, int)
	RejectGet    func(ctx context.Context, auth *nostr.Event, sha256 string, mimeType string) (bool, string, int)
	RejectList   func(ctx context.Context, auth *nostr.Event, pubkey nostr.PubKey) (bool, string, int)
	RejectDelete func(ctx context.Context, auth *nostr.Event, sha256 string, mimeType string) (bool, string, int)

	CustomBlobNotFound func(w http.ResponseWriter, r *http.Request, sha256 string, mimeType string)

	legacyMutations sync.Mutex
}

// ServerOption represents a functional option for configuring a BlossomServer
type ServerOption func(*BlossomServer)

// New creates a BlossomServer with the legacy set of endpoints.
func New() *BlossomServer {
	return &BlossomServer{}
}

type endpointMethod struct {
	enabled bool
	method  string
	handle  http.HandlerFunc
}

func (bs *BlossomServer) methods(path string) []endpointMethod {
	features := bs.Endpoints
	if features == nil {
		features = &Endpoints{Read: true, Upload: true, UploadCheck: true, List: true, Delete: true, Mirror: true, Media: true, Report: true}
	}
	switch {
	case path == "/upload":
		return []endpointMethod{
			{features.UploadCheck, http.MethodHead, bs.handleUploadCheck},
			{features.Upload, http.MethodPut, bs.handleUpload},
		}
	case path == "/media":
		return []endpointMethod{
			{features.Media, http.MethodHead, bs.handleMedia},
			{features.Media, http.MethodPut, bs.handleMedia},
		}
	case path == "/mirror":
		return []endpointMethod{{features.Mirror, http.MethodPut, bs.handleMirror}}
	case strings.HasPrefix(path, "/list/"):
		if bs.Endpoints != nil && strings.Contains(path[len("/list/"):], "/") {
			return nil
		}
		return []endpointMethod{{features.List, http.MethodGet, bs.handleList}}
	case path == "/report":
		return []endpointMethod{{features.Report, http.MethodPut, bs.handleReport}}
	case isHashPath(path):
		if bs.Endpoints != nil && (!strings.HasPrefix(path, "/") || strings.Contains(path[1:], "/")) {
			return nil
		}
		return []endpointMethod{
			{features.Read, http.MethodGet, bs.handleGetBlob},
			{features.Read, http.MethodHead, bs.handleGetBlob},
			{features.PathUpload && strings.HasPrefix(path, "/") && isValid32ByteHex(path[1:]), http.MethodPut, bs.handleUpload},
			{features.Delete, http.MethodDelete, bs.handleDelete},
		}
	}
	return nil
}

func (bs *BlossomServer) HandleMatcher(_ http.ResponseWriter, r *http.Request) (http.HandlerFunc, bool) {
	var allowed []string
	var handler http.HandlerFunc
	for _, method := range bs.methods(r.URL.Path) {
		if method.enabled {
			allowed = append(allowed, method.method)
			if method.method == r.Method {
				handler = method.handle
			}
		}
	}
	if len(allowed) == 0 {
		return nil, false
	}

	allow := strings.Join(append(allowed, http.MethodOptions), ", ")
	return func(w http.ResponseWriter, r *http.Request) {
		setCORS(w)
		w.Header().Set("Access-Control-Allow-Methods", allow)
		switch {
		case r.Method == http.MethodOptions:
			w.Header().Set("Allow", allow)
			w.Header().Set("Access-Control-Allow-Headers", "Authorization, *")
			w.WriteHeader(http.StatusNoContent)
		case handler == nil:
			w.Header().Set("Allow", allow)
			blossomError(w, "method not allowed", http.StatusMethodNotAllowed)
		default:
			handler(w, r)
		}
	}, true
}

func (bs *BlossomServer) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if handle, ok := bs.HandleMatcher(w, r); ok && handle != nil {
		handle.ServeHTTP(w, r)
		return
	}

	setCORS(w)
	http.NotFound(w, r)
}

func setCORS(w http.ResponseWriter) {
	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Expose-Headers", "Allow, X-Reason, Accept-Ranges, Content-Range, ETag")
}

func (bs *BlossomServer) origin(r *http.Request) *url.URL {
	if bs.PublicOrigin != nil {
		return bs.PublicOrigin
	}
	return nostr.HTTPHostURL(r, nostr.DefaultIPChecker)
}

func (bs *BlossomServer) lookup(r *http.Request, hash string) (*blossom.BlobDescriptor, error) {
	if bs.Lookup != nil {
		return bs.Lookup(r.Context(), hash)
	}
	if bs.Store != nil {
		return bs.Store.Get(r.Context(), hash, bs.origin(r))
	}
	return nil, &HTTPError{Status: http.StatusServiceUnavailable, Reason: "blob lookup is unavailable"}
}

func writeBackendError(w http.ResponseWriter, err error, fallback string) {
	var clientError *HTTPError
	if errors.As(err, &clientError) && clientError.Status >= 400 && clientError.Status <= 599 {
		blossomError(w, clientError.Reason, clientError.Status)
		return
	}
	blossomError(w, fallback, http.StatusInternalServerError)
}

func (bs *BlossomServer) maxUploadBytes(ctx context.Context) int64 {
	if bs.UploadLimit != nil {
		if limit := bs.UploadLimit(ctx); limit > 0 {
			return limit
		}
	}
	if bs.MaxUploadBytes > 0 {
		return bs.MaxUploadBytes
	}
	return 64 << 20
}
