package blossom

import (
	"encoding/base64"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"

	"fiatjaf.com/nostr"
	"github.com/mailru/easyjson"
)

func readAuthorization(r *http.Request) (*nostr.Event, error) {
	token := r.Header.Get("Authorization")
	if !strings.HasPrefix(token, "Nostr ") {
		return nil, nil
	}
	if len(token) > 32<<10 {
		return nil, fmt.Errorf("authorization token is too large")
	}

	eventj, err := decodeAuthorizationToken(token[6:])
	if err != nil {
		return nil, err
	}
	var evt nostr.Event
	if err := easyjson.Unmarshal(eventj, &evt); err != nil {
		return nil, fmt.Errorf("broken event")
	}
	if evt.Kind != 24242 || !evt.CheckID() {
		return nil, fmt.Errorf("invalid event")
	}
	if !evt.VerifySignature() {
		return nil, fmt.Errorf("invalid signature")
	}

	expirationTag := evt.Tags.Find("expiration")
	if expirationTag == nil {
		return nil, fmt.Errorf("missing \"expiration\" tag")
	}
	expiration, err := strconv.ParseInt(expirationTag[1], 10, 64)
	if err != nil {
		return nil, fmt.Errorf("invalid \"expiration\" tag")
	}
	now := nostr.Now()
	if evt.CreatedAt > now {
		return nil, fmt.Errorf("event was created in the future")
	}
	if nostr.Timestamp(expiration) <= now {
		return nil, fmt.Errorf("event expired")
	}

	return &evt, nil
}

func (bs *BlossomServer) authorize(w http.ResponseWriter, r *http.Request, action string, required bool) (*nostr.Event, bool) {
	auth, err := readAuthorization(r)
	if err != nil || (auth == nil && (required || r.Header.Get("Authorization") != "")) {
		blossomError(w, "missing or invalid authorization", http.StatusUnauthorized)
		return nil, false
	}
	if auth == nil {
		return nil, true
	}
	if auth.Tags.FindWithValue("t", action) == nil || !allowsServer(auth.Tags, bs.origin(r)) {
		blossomError(w, "authorization does not allow this operation", http.StatusForbidden)
		return nil, false
	}
	return auth, true
}

func allowsServer(tags nostr.Tags, origin *url.URL) bool {
	if !tags.Has("server") {
		return true
	}
	for tag := range tags.FindAll("server") {
		value := strings.TrimSuffix(tag[1], "/")
		if strings.EqualFold(value, origin.Hostname()) || strings.EqualFold(value, origin.Host) || strings.EqualFold(value, origin.String()) {
			return true
		}
	}
	return false
}

func allowsHash(tags nostr.Tags, hash string, required bool) bool {
	if !required && !tags.Has("x") {
		return true
	}
	return tags.FindWithValue("x", hash) != nil
}

// decodeAuthorizationToken decodes the base64 payload of an authorization header.
// BUD-11 mandates base64url without padding. Older clients also use padded
// base64url or standard base64 with or without padding.
func decodeAuthorizationToken(token string) ([]byte, error) {
	for _, encoding := range []*base64.Encoding{base64.RawURLEncoding, base64.URLEncoding, base64.RawStdEncoding, base64.StdEncoding} {
		if eventj, err := encoding.DecodeString(token); err == nil {
			return eventj, nil
		}
	}

	return nil, fmt.Errorf("invalid base64 token")
}
