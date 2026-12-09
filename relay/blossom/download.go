package blossom

import (
	"io"
	"mime"
	"net/http"
	"strings"
)

func (bs *BlossomServer) handleGetBlob(w http.ResponseWriter, r *http.Request) {
	hash, requestedType, ok := parseHashPath(r.URL.Path)
	if !ok {
		blossomError(w, "invalid blob path", http.StatusBadRequest)
		return
	}
	auth, ok := bs.authorize(w, r, "get", false)
	if !ok {
		return
	}
	if auth != nil && !allowsHash(auth.Tags, hash, false) {
		blossomError(w, "authorization does not allow this blob", http.StatusForbidden)
		return
	}
	desc, err := bs.lookup(r, hash)
	mimeType := binaryMediaType
	if desc != nil && desc.Type != "" {
		mimeType = desc.Type
	}
	if bs.RejectGet != nil {
		if reject, reason, code := bs.RejectGet(r.Context(), auth, hash, mimeType); reject {
			blossomError(w, reason, code)
			return
		}
		if bs.Endpoints == nil && requestedType != "" && requestedType != mimeType {
			if reject, reason, code := bs.RejectGet(r.Context(), auth, hash, requestedType); reject {
				blossomError(w, reason, code)
				return
			}
		}
	}
	if err != nil {
		writeBackendError(w, err, "failed to look up blob")
		return
	}
	if desc == nil {
		bs.blobNotFound(w, r, hash, mimeType)
		return
	}

	if r.Method == http.MethodHead && r.Header.Get("Range") != "" {
		r = r.Clone(r.Context())
		r.Header.Del("Range")
	}
	if bs.LoadBlob == nil {
		if r.Method == http.MethodHead && bs.Endpoints == nil {
			// Legacy callers may use the index without a loader. ServeContent
			// only needs a seeker that can report the size for HEAD.
			setBlobHeaders(w, hash, mimeType, auth != nil)
			http.ServeContent(w, r, hash, desc.Uploaded.Time(), io.NewSectionReader(nil, 0, desc.Size))
			return
		}
		bs.blobNotFound(w, r, hash, mimeType)
		return
	}
	reader, redirect, err := bs.LoadBlob(r.Context(), hash, mimeType)
	if err != nil {
		writeBackendError(w, err, "failed to load blob")
		return
	}
	if reader != nil {
		defer reader.Close()
		setBlobHeaders(w, hash, mimeType, auth != nil)
		http.ServeContent(w, r, hash, desc.Uploaded.Time(), reader)
		return
	}
	if redirect != nil {
		if !strings.Contains(redirect.Path, hash) {
			blossomError(w, "redirect must preserve the blob hash", http.StatusInternalServerError)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		http.Redirect(w, r, redirect.String(), http.StatusTemporaryRedirect)
		return
	}
	bs.blobNotFound(w, r, hash, mimeType)
}

func setBlobHeaders(w http.ResponseWriter, hash, mimeType string, authenticated bool) {
	header := w.Header()
	header.Set("Content-Type", mimeType)
	header.Set("ETag", `"`+hash+`"`)
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("Content-Security-Policy", "sandbox")
	header.Add("Vary", "Authorization")
	if authenticated {
		header.Set("Cache-Control", "private, no-store")
	} else {
		header.Set("Cache-Control", "no-cache")
	}
	mediaType, _, _ := mime.ParseMediaType(mimeType)
	majorType, _, _ := strings.Cut(mediaType, "/")
	switch majorType {
	case "image", "audio", "video":
		if mediaType != "image/svg+xml" {
			return
		}
	}
	header.Set("Content-Disposition", "attachment")
}

func (bs *BlossomServer) blobNotFound(w http.ResponseWriter, r *http.Request, hash, mimeType string) {
	if bs.CustomBlobNotFound != nil {
		bs.CustomBlobNotFound(w, r, hash, mimeType)
		return
	}
	blossomError(w, "blob not found", http.StatusNotFound)
}
