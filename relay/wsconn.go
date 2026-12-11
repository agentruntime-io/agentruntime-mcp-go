package relay

import (
	"sync"
	"time"

	"github.com/gorilla/websocket"
)

// relayWriteTimeout bounds one write, so a peer that stops reading cannot hold a session's write lock for ever.
const relayWriteTimeout = 10 * time.Second

// attachWebSocket wires c to ws. gorilla/websocket allows one writer at a time, and the forward handlers, the
// connect handler and the heartbeat all write, so every write goes through one lock. A failed write leaves the
// socket unusable, so it closes the session: its read loop ends and its cleanup runs.
func attachWebSocket(c *Conn, ws *websocket.Conn) {
	var mu sync.Mutex
	c.Send = func(b []byte) error {
		mu.Lock()
		_ = ws.SetWriteDeadline(time.Now().Add(relayWriteTimeout))
		err := ws.WriteMessage(websocket.TextMessage, b)
		mu.Unlock()
		if err != nil {
			c.Close()
		}
		return err
	}
	c.closer = ws.Close
}
