package blossom

import (
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"mime"
	"net/http"
	"net/url"
	"os"
	"strconv"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nipb7/blossom"
	"github.com/gabriel-vasile/mimetype"
)

const binaryMediaType = "application/octet-stream"

func (bs *BlossomServer) handleUploadCheck(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	auth, ok := bs.authorize(w, r, "upload", true)
	if !ok {
		return
	}
	hash := r.Header.Get("X-SHA-256")
	if !isValid32ByteHex(hash) {
		blossomError(w, "missing or invalid X-SHA-256", http.StatusBadRequest)
		return
	}
	if !allowsHash(auth.Tags, hash, true) {
		blossomError(w, "authorization does not allow this blob", http.StatusForbidden)
		return
	}
	length := r.Header.Get("X-Content-Length")
	if length == "" {
		blossomError(w, "missing X-Content-Length", http.StatusLengthRequired)
		return
	}
	size, err := strconv.ParseInt(length, 10, 64)
	mimeType := r.Header.Get("X-Content-Type")
	if err != nil || size < 0 || mimeType == "" {
		blossomError(w, "invalid upload size or media type", http.StatusBadRequest)
		return
	}
	if bs.admitUpload(w, r, auth, hash, size, mimeType, true) {
		w.WriteHeader(http.StatusOK)
	}
}

func (bs *BlossomServer) handleUpload(w http.ResponseWriter, r *http.Request) {
	auth, ok := bs.authorize(w, r, "upload", true)
	if !ok {
		return
	}
	hash := r.Header.Get("X-SHA-256")
	pathUpload := r.URL.Path != "/upload"
	if pathUpload {
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || query.Has("url") || !isValid32ByteHex(r.URL.Path[1:]) {
			blossomError(w, "invalid upload path or query", http.StatusBadRequest)
			return
		}
		if hash != "" && hash != r.URL.Path[1:] {
			blossomError(w, "X-SHA-256 does not match the upload path", http.StatusConflict)
			return
		}
		hash = r.URL.Path[1:]
	}
	if hash != "" && !isValid32ByteHex(hash) {
		blossomError(w, "invalid X-SHA-256", http.StatusBadRequest)
		return
	}
	if hash == "" && auth.Tags.Has("x") {
		var hasAuthorizedHash bool
		for tag := range auth.Tags.FindAll("x") {
			if isValid32ByteHex(tag[1]) {
				if hash != "" && hash != tag[1] {
					hash = ""
					break
				}
				hash = tag[1]
				hasAuthorizedHash = true
			}
		}
		if !hasAuthorizedHash {
			blossomError(w, "authorization has no valid blob hash", http.StatusForbidden)
			return
		}
	} else if hash != "" && !allowsHash(auth.Tags, hash, pathUpload) {
		blossomError(w, "authorization does not allow this blob", http.StatusForbidden)
		return
	}

	mimeType := r.Header.Get("Content-Type")
	if bs.admitUpload(w, r, auth, hash, r.ContentLength, mimeType, false) {
		bs.storeUpload(w, r, auth, r.Body, hash, r.ContentLength, mimeType, false)
	}
}

func (bs *BlossomServer) admitUpload(w http.ResponseWriter, r *http.Request, auth *nostr.Event, hash string, size int64, mimeType string, preflight bool) bool {
	if size > bs.maxUploadBytes(r.Context()) {
		blossomError(w, "blob exceeds the upload size limit", http.StatusRequestEntityTooLarge)
		return false
	}
	if mimeType == "" {
		mimeType = binaryMediaType
	}
	if _, _, err := mime.ParseMediaType(mimeType); err != nil {
		blossomError(w, "invalid upload media type", http.StatusBadRequest)
		return false
	}
	if bs.AuthorizeUpload != nil {
		if err := bs.AuthorizeUpload(r.Context(), auth, hash, size, mimeType, preflight); err != nil {
			writeBackendError(w, err, "upload authorization failed")
			return false
		}
	}
	if bs.RejectUpload != nil && preflight {
		if reject, reason, code := bs.RejectUpload(r.Context(), auth, hash, size, mimeType); reject {
			blossomError(w, reason, code)
			return false
		}
	}
	return true
}

func (bs *BlossomServer) storeUpload(w http.ResponseWriter, r *http.Request, auth *nostr.Event, body io.ReadCloser, expectedHash string, expectedSize int64, mimeType string, sniff bool) {
	file, err := os.CreateTemp("", "blossom-upload-*")
	if err != nil {
		writeBackendError(w, err, "failed to stage upload")
		return
	}
	if err := os.Remove(file.Name()); err != nil {
		defer os.Remove(file.Name())
	}
	defer file.Close()
	if body == nil {
		body = http.NoBody
	}
	hasher := sha256.New()
	size, err := io.Copy(io.MultiWriter(file, hasher), http.MaxBytesReader(w, body, bs.maxUploadBytes(r.Context())))
	if err != nil {
		var tooLarge *http.MaxBytesError
		var diskError *os.PathError
		switch {
		case errors.As(err, &tooLarge):
			blossomError(w, "blob exceeds the upload size limit", http.StatusRequestEntityTooLarge)
		case errors.As(err, &diskError):
			writeBackendError(w, err, "failed to stage upload")
		default:
			blossomError(w, "failed to read upload body", http.StatusBadRequest)
		}
		return
	}
	if expectedSize >= 0 && size != expectedSize {
		blossomError(w, "blob length does not match the declared length", http.StatusBadRequest)
		return
	}
	hash := nostr.HexEncodeToString(hasher.Sum(nil))
	if (expectedHash != "" && expectedHash != hash) || !allowsHash(auth.Tags, hash, r.URL.Path != "/upload") {
		blossomError(w, "blob hash does not match the authorized hash", http.StatusConflict)
		return
	}
	if sniff || mimeType == "" || mimeType == binaryMediaType {
		if _, err := file.Seek(0, io.SeekStart); err != nil {
			writeBackendError(w, err, "failed to read staged upload")
			return
		}
		if detected, err := mimetype.DetectReader(file); err == nil && (mimeType == "" || !detected.Is(binaryMediaType)) {
			mimeType = detected.String()
		}
	}
	if mimeType == "" {
		mimeType = binaryMediaType
	}
	if bs.RejectUpload != nil {
		if reject, reason, code := bs.RejectUpload(r.Context(), auth, hash, size, mimeType); reject {
			blossomError(w, reason, code)
			return
		}
	}
	if _, err := file.Seek(0, io.SeekStart); err != nil {
		writeBackendError(w, err, "failed to read staged upload")
		return
	}

	desc := blossom.BlobDescriptor{SHA256: hash, Size: size, Type: mimeType, Uploaded: nostr.Now()}
	desc = bs.describe(r, desc)
	ctx := r.Context()
	var created bool
	if bs.Mutations != nil {
		desc, created, err = bs.Mutations.PutVerified(ctx, auth.PubKey, desc, file)
	} else {
		desc, created, err = bs.putLegacy(r, auth.PubKey, desc, file)
	}
	if err != nil {
		writeBackendError(w, err, "failed to save blob")
		return
	}
	w.Header().Set("Content-Type", "application/json")
	if created && r.URL.Path != "/mirror" {
		w.WriteHeader(http.StatusCreated)
	}
	_ = json.NewEncoder(w).Encode(bs.describe(r, desc))
}

func (bs *BlossomServer) putLegacy(r *http.Request, owner nostr.PubKey, desc blossom.BlobDescriptor, body io.Reader) (blossom.BlobDescriptor, bool, error) {
	bs.legacyMutations.Lock()
	defer bs.legacyMutations.Unlock()
	if bs.Store == nil || bs.StoreBlob == nil {
		return desc, false, &HTTPError{Status: http.StatusServiceUnavailable, Reason: "blob storage is unavailable"}
	}
	existing, err := bs.lookup(r, desc.SHA256)
	if err != nil {
		return desc, false, err
	}
	ctx := r.Context()
	if existing != nil {
		return *existing, false, bs.Store.Keep(ctx, *existing, owner)
	}
	if err := bs.StoreBlob(ctx, desc.SHA256, desc.Type, desc.Size, body); err != nil {
		return desc, false, err
	}
	if err := bs.Store.Keep(ctx, desc, owner); err != nil {
		if bs.DeleteBlob != nil {
			_ = bs.DeleteBlob(ctx, desc.SHA256, desc.Type)
		}
		return desc, false, err
	}
	return desc, true, nil
}

func (bs *BlossomServer) describe(r *http.Request, desc blossom.BlobDescriptor) blossom.BlobDescriptor {
	if desc.Type == "" {
		desc.Type = binaryMediaType
	}
	extension := blossom.ExtensionByMimeType(desc.Type)
	if extension == "" {
		extension = ".bin"
	}
	desc.URL = bs.origin(r).JoinPath(desc.SHA256 + extension).String()
	return desc
}
