package queue

import (
	"context"
	"database/sql"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"dispatch/internal/testdb"
)

func openQueue(t *testing.T) *Queue {
	t.Helper()
	q, err := Open(t.Context(), testdb.URL(t))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := q.Close(); err != nil {
			t.Error(err)
		}
	})
	return q
}

func submit(t *testing.T, q *Queue, kind, input, priority string) Job {
	t.Helper()
	j, err := q.Create(t.Context(), Spec{Kind: kind, Input: input, Priority: priority, MaxAttempts: 3})
	if err != nil {
		t.Fatal(err)
	}
	return j
}

func TestClaimOrder(t *testing.T) {
	q := openQueue(t)
	low := submit(t, q, "echo", "one", "low")
	normal := submit(t, q, "echo", "two", "normal")
	first := submit(t, q, "echo", "three", "high")
	second := submit(t, q, "echo", "four", "high")
	for _, want := range []Job{first, second, normal, low} {
		got, err := q.claim(time.Now())
		if err != nil || got.ID != want.ID || got.Status != "running" || got.Attempts != 1 {
			t.Fatalf("claim = %+v, %v; want job %d on attempt 1", got, err, want.ID)
		}
	}
	if _, err := q.claim(time.Now()); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("claimed from empty queue: %v", err)
	}
}

func TestRetryScheduleAndDeadLetter(t *testing.T) {
	q := openQueue(t)
	j, err := q.Create(t.Context(), Spec{Kind: "http", Input: "https://example.org/", Priority: "high", MaxAttempts: 4})
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().Add(time.Hour).Truncate(time.Millisecond)
	failure := errors.New("HTTP 503 Service Unavailable")
	backoffs := []time.Duration{time.Second, 2 * time.Second, 4 * time.Second}
	for attempt := 1; attempt <= j.MaxAttempts; attempt++ {
		got, err := q.claim(now)
		if err != nil || got.ID != j.ID || got.Attempts != attempt {
			t.Fatalf("attempt %d: %+v, %v", attempt, got, err)
		}
		if err := q.finish(got, "", failure, false, now); err != nil {
			t.Fatal(err)
		}
		if attempt == j.MaxAttempts {
			break
		}
		if attempt == 1 {
			low := submit(t, q, "echo", "ready", "low")
			got, err := q.claim(now)
			if err != nil || got.ID != low.ID {
				t.Fatalf("backoff blocked ready work: %+v, %v", got, err)
			}
		}
		now = now.Add(backoffs[attempt-1])
		if _, err := q.claim(now.Add(-time.Millisecond)); !errors.Is(err, sql.ErrNoRows) {
			t.Fatalf("early claim: %v", err)
		}
	}
	dead, err := q.List(t.Context(), "dead", 0)
	if err != nil || len(dead) != 1 || dead[0].ID != j.ID || dead[0].LastError != failure.Error() {
		t.Fatalf("DLQ = %+v, %v", dead, err)
	}
	if _, err := q.claim(now.Add(time.Hour)); !errors.Is(err, sql.ErrNoRows) {
		t.Fatalf("claimed a dead job: %v", err)
	}
	got, err := q.Retry(t.Context(), j.ID)
	if err != nil || got.Status != "queued" || got.Attempts != 0 || got.LastError != "" {
		t.Fatalf("redrive = %+v, %v", got, err)
	}
	if _, err := q.Retry(t.Context(), j.ID); !errors.Is(err, ErrConflict) {
		t.Fatalf("second redrive: %v", err)
	}
}

func TestHTTPResultWithInvalidText(t *testing.T) {
	q := openQueue(t)
	submit(t, q, "http", "https://example.org/", "normal")
	j, err := q.claim(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if err := q.finish(j, "200 ok\xff\x00", nil, false, time.Now()); err != nil {
		t.Fatal(err)
	}
	got, err := q.Get(t.Context(), j.ID)
	if err != nil || got.Status != "succeeded" || got.Result != "200 ok\uFFFD\uFFFD" {
		t.Fatalf("stored HTTP result = %+v, %v", got, err)
	}
}

func TestExclusiveRecovery(t *testing.T) {
	dsn := testdb.URL(t)
	q, err := Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	j := submit(t, q, "echo", "persist", "normal")
	stale, err := q.claim(time.Now())
	if err != nil {
		t.Fatal(err)
	}
	if other, err := Open(t.Context(), dsn); err == nil {
		other.Close()
		t.Fatal("second process could recover a live claim")
	}
	var pid int
	if err := q.writer.QueryRowContext(t.Context(), "SELECT pg_backend_pid()").Scan(&pid); err != nil {
		t.Fatal(err)
	}
	if _, err := q.db.ExecContext(t.Context(), "SELECT pg_terminate_backend($1, 2000)", pid); err != nil {
		t.Fatal(err)
	}
	next, err := Open(t.Context(), dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer next.Close()
	got, err := next.claim(time.Now())
	if err != nil || got.ID != j.ID || got.Attempts != 1 {
		t.Fatalf("recovered = %+v, %v", got, err)
	}
	if err := q.finish(stale, "late result", nil, false, time.Now()); err == nil {
		t.Fatal("previous owner's result overwrote a recovered claim")
	}
}

func awaitStatus(t *testing.T, q *Queue, id int64, status string) Job {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for {
		changed := q.Changes()
		j, err := q.Get(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if j.Status == status {
			return j
		}
		select {
		case <-ctx.Done():
			t.Fatalf("job %d is %s, want %s", id, j.Status, status)
		case <-changed:
		}
	}
}

func TestWorkerLimitCancelAndDrain(t *testing.T) {
	q := openQueue(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		close(entered)
		select {
		case <-r.Context().Done():
		case <-release:
		}
	}))
	defer server.Close()
	defer close(release)
	first := submit(t, q, "delay", "1h", "normal")
	second := submit(t, q, "http", server.URL, "normal")
	third := submit(t, q, "echo", "later", "normal")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx, 1, 25*time.Millisecond) }()
	awaitStatus(t, q, first.ID, "running")
	if _, err := q.Cancel(t.Context(), first.ID); err != nil {
		t.Fatal(err)
	}
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("cancel did not release the active worker")
	}
	stop()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	awaitStatus(t, q, first.ID, "cancelled")
	for _, id := range []int64{second.ID, third.ID} {
		if j := awaitStatus(t, q, id, "queued"); j.Attempts != 0 {
			t.Fatalf("job %d used an attempt during shutdown", id)
		}
	}
}

func TestGracefulCompletion(t *testing.T) {
	q := openQueue(t)
	entered := make(chan struct{}, 2)
	release := make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		entered <- struct{}{}
		<-release
	}))
	defer server.Close()
	unblock := sync.OnceFunc(func() { close(release) })
	defer unblock()
	first := submit(t, q, "http", server.URL, "normal")
	second := submit(t, q, "http", server.URL, "normal")
	pending := submit(t, q, "echo", "later", "normal")
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	done := make(chan error, 1)
	go func() { done <- q.Run(ctx, 2, time.Second) }()
	for range 2 {
		select {
		case <-entered:
		case <-time.After(5 * time.Second):
			t.Fatal("two jobs did not run concurrently")
		}
	}
	awaitStatus(t, q, pending.ID, "queued")
	stop()
	unblock()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for _, id := range []int64{first.ID, second.ID} {
		if j := awaitStatus(t, q, id, "succeeded"); j.Result != "200 OK" {
			t.Fatalf("result = %q", j.Result)
		}
	}
	awaitStatus(t, q, pending.ID, "queued")
}
