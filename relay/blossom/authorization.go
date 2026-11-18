package blossom

import (
	"encoding/base64"
	"fmt"
	"net/http"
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
	if nostr.Timestamp(expiration) < nostr.Now() {
		return nil, fmt.Errorf("event expired")
	}

	return &evt, nil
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
