package relay

import (
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"fiatjaf.com/nostr"
	"fiatjaf.com/nostr/nip77"
	"fiatjaf.com/nostr/nip77/negentropy"
	"fiatjaf.com/nostr/nip77/negentropy/storage/vector"
	"github.com/fasthttp/websocket"
	"github.com/stretchr/testify/require"
)

func TestNegentropySessionLimits(t *testing.T) {
	rl := NewRelay()
	rl.Negentropy = true
	rl.MaxNegentropySessions = 1
	rl.MaxNegentropySessionsPerIP = 1
	rl.MaxNegentropySessionsGlobal = 2
	server := httptest.NewServer(rl)
	defer server.Close()

	dial := func(forwardedIP string) *websocket.Conn {
		t.Helper()
		headers := make(http.Header)
		if forwardedIP != "" {
			headers.Set("X-Forwarded-For", forwardedIP)
		}
		conn, _, err := websocket.DefaultDialer.Dial("ws"+server.URL[4:], headers)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		return conn
	}

	vec := vector.New()
	vec.Seal()
	frame := negentropy.New(vec, 4096, false, false).Start()
	open := func(conn *websocket.Conn, id string, message string) nostr.Envelope {
		t.Helper()
		require.NoError(t, conn.WriteJSON(nip77.OpenEnvelope{
			SubscriptionID: id,
			Filter:         nostr.Filter{Kinds: []nostr.Kind{1}},
			Message:        message,
		}))
		require.NoError(t, conn.SetReadDeadline(time.Now().Add(3*time.Second)))
		_, response, err := conn.ReadMessage()
		require.NoError(t, err)
		return nip77.ParseNegMessage(string(response))
	}

	first := dial("")
	sameIP := dial("")
	secondIP := dial("192.0.2.1")
	thirdIP := dial("198.51.100.1")
	require.IsType(t, &nip77.ErrorEnvelope{}, open(first, "bad", "invalid hex"))
	require.IsType(t, &nip77.MessageEnvelope{}, open(first, "first", frame))
	require.IsType(t, &nip77.MessageEnvelope{}, open(first, "first", frame))
	require.Equal(t, &nip77.ErrorEnvelope{SubscriptionID: "over", Reason: "too many negentropy sessions on this connection"}, open(first, "over", frame))
	require.Equal(t, &nip77.ErrorEnvelope{SubscriptionID: "over", Reason: "too many negentropy sessions from this ip"}, open(sameIP, "over", frame))
	require.IsType(t, &nip77.MessageEnvelope{}, open(secondIP, "second", frame))
	require.Equal(t, &nip77.ErrorEnvelope{SubscriptionID: "over", Reason: "relay negentropy capacity reached, try again later"}, open(thirdIP, "over", frame))

	require.NoError(t, first.Close())
	require.Eventually(t, func() bool { return len(rl.negentropyGlobalSem) == 1 }, 3*time.Second, 10*time.Millisecond)
	require.IsType(t, &nip77.MessageEnvelope{}, open(sameIP, "next", frame))

	rl.DisconnectAll()
	require.Eventually(t, func() bool {
		clients, _ := rl.Stats()
		return clients == 0 && len(rl.negentropyGlobalSem) == 0
	}, 3*time.Second, 10*time.Millisecond)
}

func TestNegentropySessionReleaseStopsTimer(t *testing.T) {
	releases := 0
	session := NegentropySession{
		onTimeout: func() { t.Error("timeout called after releasing session") },
		release:   func() { releases++ },
	}
	session.postponeClose()
	require.NotNil(t, session.timer)

	session.releaseSlot()
	session.releaseSlot()
	session.postponeClose()
	require.Nil(t, session.timer)
	require.Equal(t, 1, releases)
}
