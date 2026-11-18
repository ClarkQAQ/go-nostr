package relay

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nip86"
	"github.com/stretchr/testify/require"
)

func TestNIP86MethodPermissions(t *testing.T) {
	rl := NewRelay()
	sk := nostr.Generate()
	caller := nostr.GetPublicKey(sk)
	target := nostr.GetPublicKey(nostr.Generate())
	var assigned, unassigned bool

	rl.ManagementAPI.OnAPICall = func(context.Context, nip86.MethodParams) (bool, string) {
		return false, ""
	}
	rl.ManagementAPI.Generic = func(context.Context, nip86.Request) (nip86.Response, error) {
		return nip86.Response{}, nil
	}
	rl.ManagementAPI.AssignMethod = func(ctx context.Context, pk nostr.PubKey, method string) error {
		authed, ok := GetAuthed(ctx)
		require.True(t, ok)
		require.Equal(t, caller, authed)
		require.Equal(t, target, pk)
		require.Equal(t, "banpubkey", method)
		assigned = true
		return nil
	}
	rl.ManagementAPI.UnassignMethod = func(_ context.Context, pk nostr.PubKey, method string) error {
		require.Equal(t, target, pk)
		require.Equal(t, "banpubkey", method)
		unassigned = true
		return nil
	}
	rl.OverwriteSupportedMethods = func(ctx context.Context, methods []string) []string {
		authed, ok := GetAuthed(ctx)
		require.True(t, ok)
		require.Equal(t, caller, authed)
		require.Equal(t, []string{"assignmethod", "unassignmethod"}, methods)
		return []string{"assignmethod"}
	}

	call := func(rpc nip86.Request) nip86.Response {
		t.Helper()
		const relayURL = "https://relay.example/nostr"
		payload, err := json.Marshal(rpc)
		require.NoError(t, err)
		digest := sha256.Sum256(payload)
		auth := nostr.Event{
			CreatedAt: nostr.Now(),
			Kind:      nostr.KindHTTPAuth,
			Tags:      nostr.Tags{{"u", relayURL}, {"payload", nostr.HexEncodeToString(digest[:])}},
		}
		require.NoError(t, auth.Sign(sk))
		event, err := json.Marshal(auth)
		require.NoError(t, err)

		req := httptest.NewRequest(http.MethodPost, relayURL, bytes.NewReader(payload))
		req.Header.Set("Content-Type", "application/nostr+json+rpc")
		req.Header.Set("Authorization", "Nostr "+base64.StdEncoding.EncodeToString(event))
		rec := httptest.NewRecorder()
		rl.ServeHTTP(rec, req)
		var response nip86.Response
		require.NoError(t, json.Unmarshal(rec.Body.Bytes(), &response))
		return response
	}

	response := call(nip86.Request{Method: "supportedmethods"})
	require.Empty(t, response.Error)
	require.Equal(t, []any{"assignmethod"}, response.Result)

	pk, err := json.Marshal(target)
	require.NoError(t, err)
	params := []json.RawMessage{pk, json.RawMessage(`"banpubkey"`)}
	for _, method := range []string{"assignmethod", "unassignmethod"} {
		response = call(nip86.Request{Method: method, Params: params})
		require.Empty(t, response.Error)
		require.Equal(t, true, response.Result)
	}
	require.True(t, assigned)
	require.True(t, unassigned)

	response = call(nip86.Request{Method: "assignmethod", Params: []json.RawMessage{pk, json.RawMessage("null")}})
	require.Contains(t, response.Error, "invalid method param")
}
