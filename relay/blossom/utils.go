package blossom

import (
	"mime"
	"net/http"
	"strings"

	"fiatjaf.com/nostr"
)

func blossomError(w http.ResponseWriter, msg string, code int) {
	w.Header().Set("X-Reason", msg)
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
}

func findTagValue(tags nostr.Tags, key string) (string, bool) {
	tag := tags.Find(key)
	if len(tag) > 1 {
		return tag[1], true
	}

	return "", false
}

func parseHashPath(path string) (string, string, bool) {
	hash, extension := splitHashPath(path)
	if !isValid32ByteHex(hash) {
		return hash, "", false
	}
	return hash, mimeTypeByExtension(extension), true
}

func mimeTypeByExtension(extension string) string {
	if strings.EqualFold(extension, ".tar.gz") {
		return "application/x-compressed-tar"
	}
	return mime.TypeByExtension(extension)
}

func isHashPath(path string) bool {
	hash, _ := splitHashPath(path)
	return isValid32ByteHex(hash)
}

func splitHashPath(path string) (hash, extension string) {
	name := path[strings.LastIndexByte(path, '/')+1:]
	if i := strings.IndexByte(name, '.'); i >= 0 {
		return name[:i], name[i:]
	}
	return name, ""
}

func isValid32ByteHex(s string) bool {
	if len(s) != 64 {
		return false
	}

	for i := 0; i < 64; i++ {
		c := s[i]
		// only allow digits and letters a-f
		if (c-'0' >= 10) && (c-'a' >= 6) {
			return false
		}
	}

	return true
}
