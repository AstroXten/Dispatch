package web

import (
	"context"
	"net/http"
	"time"

	"dispatch/internal/queue"
	"github.com/coder/websocket"
)

func events(q *queue.Queue) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			return
		}
		defer conn.CloseNow()
		ctx := conn.CloseRead(r.Context())
		for {
			changed := q.Changes()
			write, cancel := context.WithTimeout(ctx, 3*time.Second)
			err := conn.Write(write, websocket.MessageText, []byte(`{"type":"changed"}`))
			cancel()
			if err != nil {
				return
			}
			select {
			case <-ctx.Done():
				return
			case <-changed:
			}
		}
	}
}
