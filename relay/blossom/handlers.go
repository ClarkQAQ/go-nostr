package blossom

import (
	"cmp"
	"encoding/json"
	"fmt"
	"net/http"
	"net/url"
	"path"
	"slices"
	"strconv"
	"strings"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nipb7/blossom"
)

type mirrorRequest struct {
	URL string `json:"url"`
}

func (bs *BlossomServer) handleMirror(w http.ResponseWriter, r *http.Request) {
	auth, ok := bs.authorize(w, r, "upload", true)
	if !ok {
		return
	}

	hash, ok := findTagValue(auth.Tags, "x")
	if !ok || !isValid32ByteHex(hash) {
		blossomError(w, "auth no \"x\" tag found", http.StatusBadRequest)
		return
	}

	var req mirrorRequest
	if e := json.NewDecoder(r.Body).Decode(&req); e != nil {
		blossomError(w, "invalid JSON body: "+e.Error(), http.StatusBadRequest)
		return
	}

	u, e := url.Parse(req.URL)
	if e != nil {
		blossomError(w, "invalid URL: "+e.Error(), http.StatusBadRequest)
		return
	}

	if bs.RejectMirror != nil {
		if reject, reason, code := bs.RejectMirror(r.Context(), auth, hash, u); reject {
			blossomError(w, reason, code)
			return
		}
	}

	// download the blob
	source, e := http.NewRequestWithContext(r.Context(), http.MethodGet, u.String(), nil)
	if e != nil {
		blossomError(w, "invalid source URL", http.StatusBadRequest)
		return
	}
	resp, e := mirrorHTTPClient.Do(source)
	if e != nil {
		blossomError(w, "failed to download from url: "+e.Error(), http.StatusServiceUnavailable)
		return
	}
	defer func() {
		_ = resp.Body.Close()
	}()

	if resp.StatusCode >= http.StatusBadRequest {
		blossomError(w, fmt.Sprintf("upstream server returned error: %d %s", resp.StatusCode, resp.Status), http.StatusBadGateway)
		return
	}

	size := resp.ContentLength
	contentLengthStr := resp.Header.Get("Content-Length")
	if parsedSize, _ := strconv.ParseInt(contentLengthStr, 10, 64); parsedSize > size {
		size = parsedSize
	}

	mimeType := resp.Header.Get("Content-Type")
	if mimeType == "" {
		ext := path.Ext(u.Path)
		if strings.HasSuffix(strings.ToLower(u.Path), ".tar.gz") {
			ext = ".tar.gz"
		}
		mimeType = mimeTypeByExtension(ext)
	}
	if bs.admitUpload(w, r, auth, hash, size, mimeType, false) {
		bs.storeUpload(w, r, auth, resp.Body, hash, size, mimeType, true)
	}
}

func (bs *BlossomServer) handleList(w http.ResponseWriter, r *http.Request) {
	auth, ok := bs.authorize(w, r, "list", false)
	if !ok {
		return
	}
	pubkey, err := nostr.PubKeyFromHex(r.URL.Path[6:])
	if err != nil {
		blossomError(w, "invalid public key", http.StatusBadRequest)
		return
	}
	if bs.RejectList != nil {
		if reject, reason, code := bs.RejectList(r.Context(), auth, pubkey); reject {
			blossomError(w, reason, code)
			return
		}
	}

	query := r.URL.Query()
	cursor := query.Get("cursor")
	if cursor != "" && !isValid32ByteHex(cursor) {
		blossomError(w, "invalid cursor", http.StatusBadRequest)
		return
	}
	limit := 100
	if bs.Endpoints == nil && bs.ListPage == nil {
		limit = 1000
	}
	if query.Has("limit") {
		limit, err = strconv.Atoi(query.Get("limit"))
		if err != nil || limit < 1 || limit > 1000 {
			blossomError(w, "invalid list limit", http.StatusBadRequest)
			return
		}
	}

	blobs, err := bs.listPage(r, pubkey, cursor, limit)
	if err != nil {
		writeBackendError(w, err, "failed to list blobs")
		return
	}
	if blobs == nil {
		blobs = []blossom.BlobDescriptor{}
	}
	blobs = slices.Clone(blobs)
	for index, desc := range blobs {
		blobs[index] = bs.describe(r, desc)
	}
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(blobs)
}

func (bs *BlossomServer) listPage(r *http.Request, pubkey nostr.PubKey, cursor string, limit int) ([]blossom.BlobDescriptor, error) {
	if bs.ListPage != nil {
		return bs.ListPage(r.Context(), pubkey, cursor, limit)
	}
	if bs.Store == nil {
		return nil, &HTTPError{Status: http.StatusServiceUnavailable, Reason: "blob listing is unavailable"}
	}
	blobs := slices.Collect(bs.Store.List(r.Context(), pubkey, bs.origin(r)))
	slices.SortFunc(blobs, func(a, b blossom.BlobDescriptor) int {
		if a.Uploaded == b.Uploaded {
			return strings.Compare(a.SHA256, b.SHA256)
		}
		return cmp.Compare(b.Uploaded, a.Uploaded)
	})
	if cursor != "" {
		index := slices.IndexFunc(blobs, func(desc blossom.BlobDescriptor) bool { return desc.SHA256 == cursor })
		if index == -1 {
			return nil, &HTTPError{Status: http.StatusBadRequest, Reason: "unknown cursor"}
		}
		blobs = blobs[index+1:]
	}
	return blobs[:min(len(blobs), limit)], nil
}

func (bs *BlossomServer) handleDelete(w http.ResponseWriter, r *http.Request) {
	auth, ok := bs.authorize(w, r, "delete", true)
	if !ok {
		return
	}
	hash, _, ok := parseHashPath(r.URL.Path)
	if !ok {
		blossomError(w, "invalid blob path", http.StatusBadRequest)
		return
	}
	if !allowsHash(auth.Tags, hash, true) {
		blossomError(w, "authorization does not allow this blob", http.StatusForbidden)
		return
	}
	mimeType := binaryMediaType
	if bs.RejectDelete != nil {
		desc, err := bs.lookup(r, hash)
		if desc != nil && desc.Type != "" {
			mimeType = desc.Type
		}
		if reject, reason, code := bs.RejectDelete(r.Context(), auth, hash, mimeType); reject {
			blossomError(w, reason, code)
			return
		}
		if err != nil {
			writeBackendError(w, err, "failed to look up blob")
			return
		}
	}
	if bs.Mutations != nil {
		if err := bs.Mutations.DeleteOwned(r.Context(), auth.PubKey, hash); err != nil {
			writeBackendError(w, err, "failed to delete blob")
			return
		}
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if err := bs.deleteLegacy(r, auth.PubKey, hash); err != nil {
		writeBackendError(w, err, "failed to delete blob")
		return
	}
	w.WriteHeader(http.StatusOK)
}

func (bs *BlossomServer) deleteLegacy(r *http.Request, owner nostr.PubKey, hash string) error {
	bs.legacyMutations.Lock()
	defer bs.legacyMutations.Unlock()
	if bs.Store == nil {
		return &HTTPError{Status: http.StatusServiceUnavailable, Reason: "blob storage is unavailable"}
	}
	desc, err := bs.lookup(r, hash)
	if err != nil || desc == nil {
		return err
	}
	if err := bs.Store.Delete(r.Context(), hash, owner); err != nil {
		return err
	}
	if bs.DeleteBlob != nil {
		remaining, err := bs.lookup(r, hash)
		if err != nil {
			return err
		}
		if remaining == nil {
			return bs.DeleteBlob(r.Context(), hash, desc.Type)
		}
	}
	return nil
}

// handleReport handles reporting of objectionable content.
func (bs *BlossomServer) handleReport(w http.ResponseWriter, r *http.Request) {
	var evt nostr.Event
	if e := json.NewDecoder(r.Body).Decode(&evt); e != nil {
		blossomError(w, "can't parse event", http.StatusBadRequest)
		return
	}

	if !evt.VerifySignature() || evt.Kind != nostr.KindReporting {
		blossomError(w, "invalid report event is provided", http.StatusBadRequest)
		return
	}

	if bs.ReceiveReport != nil {
		if e := bs.ReceiveReport(r.Context(), evt); e != nil {
			blossomError(w, "failed to receive report: "+e.Error(), http.StatusInternalServerError)
			return
		}
	}
}

// handleMedia redirects legacy media paths to upload.
func (bs *BlossomServer) handleMedia(w http.ResponseWriter, r *http.Request) {
	http.Redirect(w, r, "/upload", http.StatusTemporaryRedirect)
}
