package relay

import (
	"context"
	"fmt"
	"net/http"
	"sync"

	"fiatjaf.com/nostr"
	"github.com/fasthttp/websocket"
	"github.com/puzpuzpuz/xsync/v3"
)

type WebSocket struct {
	conn  *websocket.Conn
	mutex sync.Mutex

	// original request
	Request *http.Request

	// this Context will be canceled whenever the connection is closed from the client side or server-side.
	Context context.Context
	cancel  context.CancelFunc

	// nip42
	Challenge        string
	AuthedPublicKeys []nostr.PubKey
	authLock         sync.RWMutex

	// nip77
	negentropySessions *xsync.MapOf[string, *NegentropySession]
	negentropySem      chan struct{}
}

func (ws *WebSocket) dropNegentropySession(id string) {
	if old, loaded := ws.negentropySessions.LoadAndDelete(id); loaded {
		old.releaseSlot()
	}
}

func (ws *WebSocket) finishNegentropySession(id string, session *NegentropySession) {
	ws.negentropySessions.Compute(id, func(current *NegentropySession, loaded bool) (*NegentropySession, bool) {
		return current, !loaded || current == session
	})
	session.releaseSlot()
}

func (ws *WebSocket) WriteJSON(any any) error {
	if ws == nil {
		return fmt.Errorf("connection doesn't exist")
	}
	ws.mutex.Lock()
	err := ws.conn.WriteJSON(any)
	ws.mutex.Unlock()
	return err
}

func (ws *WebSocket) WriteMessage(t int, b []byte) error {
	ws.mutex.Lock()
	err := ws.conn.WriteMessage(t, b)
	ws.mutex.Unlock()
	return err
}
