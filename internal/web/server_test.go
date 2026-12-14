package web

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"dispatch/internal/queue"
	"dispatch/internal/testdb"
	"github.com/coder/websocket"
)

func TestHTTPJobLifecycle(t *testing.T) {
	q, err := queue.Open(t.Context(), testdb.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	api := httptest.NewServer(Handler(q))
	defer api.Close()
	var healthy atomic.Bool
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !healthy.Load() {
			w.WriteHeader(http.StatusServiceUnavailable)
		}
	}))
	defer target.Close()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	socket, _, err := websocket.Dial(ctx, "ws"+strings.TrimPrefix(api.URL, "http")+"/ws", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer socket.CloseNow()

	changed := func() {
		t.Helper()
		_, msg, err := socket.Read(ctx)
		if err != nil || string(msg) != `{"type":"changed"}` {
			t.Fatalf("WebSocket event = %q, %v", msg, err)
		}
	}
	changed()
	request := func(method, path, body string, status int, dest any) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, api.URL+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := api.Client().Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != status {
			t.Fatalf("%s %s: got %d, want %d", method, path, resp.StatusCode, status)
		}
		if dest != nil {
			if err := json.NewDecoder(resp.Body).Decode(dest); err != nil {
				t.Fatal(err)
			}
		}
	}

	request("POST", "/api/jobs", `{"kind":"delay","input":"-2s"}`, 400, nil)
	request("POST", "/api/jobs", `{"kind":"http","input":"`+target.URL+`","max_attempts":2}`, 201, nil)
	changed()
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- q.Run(run, 2, time.Second) }()
	defer func() {
		stop()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	await := func(status string) queue.Job {
		t.Helper()
		for {
			changed()
			var j queue.Job
			request("GET", "/api/jobs/1", "", 200, &j)
			if j.Status == status {
				return j
			}
		}
	}
	if j := await("dead"); j.Attempts != 2 || j.LastError != "HTTP 503 Service Unavailable" {
		t.Fatalf("exhausted job = %+v", j)
	}
	var dlq []queue.Job
	request("GET", "/api/jobs?status=dead", "", 200, &dlq)
	if len(dlq) != 1 || dlq[0].ID != 1 {
		t.Fatalf("DLQ = %+v", dlq)
	}
	healthy.Store(true)
	request("POST", "/api/jobs/1/retry", "", 200, nil)
	if j := await("succeeded"); j.Result != "200 OK" || j.Attempts != 1 {
		t.Fatalf("retried job = %+v", j)
	}
	request("POST", "/api/jobs/1/cancel", "", 409, nil)
	request("GET", "/api/jobs/404", "", 404, nil)
	var stats map[string]int
	request("GET", "/api/stats", "", 200, &stats)
	if stats["succeeded"] != 1 || stats["dead"] != 0 {
		t.Fatalf("stats = %v", stats)
	}
}
