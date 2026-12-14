package queue

import (
	"context"
	"database/sql"
	_ "embed"
	"errors"
	"fmt"
	"sync"
	"time"

	_ "github.com/jackc/pgx/v5/stdlib"
)

type Spec struct {
	Kind        string `json:"kind"`
	Input       string `json:"input"`
	Priority    string `json:"priority"`
	MaxAttempts int    `json:"max_attempts"`
}

type Job struct {
	Spec
	ID          int64  `json:"id"`
	Status      string `json:"status"`
	Attempts    int    `json:"attempts"`
	CreatedAt   int64  `json:"created_at"`
	AvailableAt int64  `json:"available_at"`
	Result      string `json:"result"`
	LastError   string `json:"last_error"`
}

const columns = "id, kind, input, priority, max_attempts, status, attempts, created_at, available_at, result, last_error"
const writeTimeout = 5 * time.Second

//go:embed migrations/001_jobs.sql
var schema string

func scan(row interface{ Scan(...any) error }) (Job, error) {
	var j Job
	var created, available time.Time
	err := row.Scan(&j.ID, &j.Kind, &j.Input, &j.Priority, &j.MaxAttempts, &j.Status,
		&j.Attempts, &created, &available, &j.Result, &j.LastError)
	if err != nil {
		return Job{}, err
	}
	j.CreatedAt, j.AvailableAt = created.UnixMilli(), available.UnixMilli()
	return j, nil
}

type Queue struct {
	db      *sql.DB
	writer  *sql.Conn
	mu      sync.Mutex
	changed chan struct{}
	active  map[int64]context.CancelFunc
}

func Open(ctx context.Context, dsn string) (*Queue, error) {
	if dsn == "" {
		return nil, errors.New("DATABASE_URL is required")
	}
	db, err := sql.Open("pgx", dsn)
	if err != nil {
		return nil, err
	}
	db.SetMaxOpenConns(16)
	writer, err := db.Conn(ctx)
	if err != nil {
		db.Close()
		return nil, err
	}
	q := &Queue{db: db, writer: writer, changed: make(chan struct{}), active: make(map[int64]context.CancelFunc)}
	if err := q.initialize(ctx); err != nil {
		q.Close()
		return nil, fmt.Errorf("initialize queue: %w", err)
	}
	return q, nil
}

func (q *Queue) initialize(ctx context.Context) error {
	var locked bool
	if err := q.writer.QueryRowContext(ctx,
		"SELECT pg_try_advisory_lock(hashtextextended(current_schema() || '.dispatch', 0))").Scan(&locked); err != nil {
		return err
	}
	if !locked {
		return errors.New("another dispatch owns this queue")
	}
	_, err := q.writer.ExecContext(ctx, schema+"\nUPDATE jobs SET status = 'queued', attempts = attempts - 1 WHERE status = 'running'")
	return err
}

func (q *Queue) Close() error {
	return errors.Join(q.db.Close(), q.writer.Close())
}

func (q *Queue) Changes() <-chan struct{} {
	q.mu.Lock()
	defer q.mu.Unlock()
	return q.changed
}

func (q *Queue) notifyLocked() {
	close(q.changed)
	q.changed = make(chan struct{})
}

var (
	ErrInvalid  = errors.New("invalid job")
	ErrConflict = errors.New("job status does not allow this action")
)

func (q *Queue) Create(ctx context.Context, s Spec) (Job, error) {
	if err := s.validate(); err != nil {
		return Job{}, fmt.Errorf("%w: %w", ErrInvalid, err)
	}
	return q.writeJob(ctx, `INSERT INTO jobs(kind, input, priority, max_attempts, created_at, available_at)
		VALUES ($1, $2, $3, $4, $5, $5)`, s.Kind, s.Input, s.Priority, s.MaxAttempts, time.Now())
}

func (q *Queue) writeJob(ctx context.Context, query string, args ...any) (Job, error) {
	q.mu.Lock()
	defer q.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), writeTimeout)
	defer cancel()
	j, err := scan(q.writer.QueryRowContext(ctx, query+" RETURNING "+columns, args...))
	// A broken writer must also wake an idle dispatcher so it can exit.
	if !errors.Is(err, sql.ErrNoRows) {
		q.notifyLocked()
	}
	return j, err
}

func (q *Queue) Get(ctx context.Context, id int64) (Job, error) {
	return scan(q.db.QueryRowContext(ctx, "SELECT "+columns+" FROM jobs WHERE id = $1", id))
}

const PageSize = 50

func (q *Queue) List(ctx context.Context, status string, before int64) ([]Job, error) {
	rows, err := q.db.QueryContext(ctx, `SELECT `+columns+` FROM jobs
		WHERE ($1::text = '' OR status = $1) AND ($2::bigint = 0 OR id < $2) ORDER BY id DESC LIMIT $3`,
		status, before, PageSize)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	jobs := make([]Job, 0)
	for rows.Next() {
		j, err := scan(rows)
		if err != nil {
			return nil, err
		}
		jobs = append(jobs, j)
	}
	return jobs, rows.Err()
}

var Statuses = [...]string{"queued", "running", "succeeded", "dead", "cancelled"}

func (q *Queue) Stats(ctx context.Context) (map[string]int, error) {
	rows, err := q.db.QueryContext(ctx, "SELECT status, count(*) FROM jobs GROUP BY status")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	counts := make(map[string]int, len(Statuses))
	for _, status := range Statuses {
		counts[status] = 0
	}
	for rows.Next() {
		var status string
		var n int
		if err := rows.Scan(&status, &n); err != nil {
			return nil, err
		}
		counts[status] = n
	}
	return counts, rows.Err()
}

func (q *Queue) transition(ctx context.Context, id int64, query string, args ...any) (Job, error) {
	j, err := q.writeJob(ctx, query, append([]any{id}, args...)...)
	if errors.Is(err, sql.ErrNoRows) {
		if _, err := q.Get(ctx, id); err != nil {
			return Job{}, err
		}
		return Job{}, ErrConflict
	}
	return j, err
}

func (q *Queue) Retry(ctx context.Context, id int64) (Job, error) {
	return q.transition(ctx, id, `UPDATE jobs SET status = 'queued', attempts = 0,
		available_at = $2, last_error = '' WHERE id = $1 AND status = 'dead'`, time.Now())
}

func (q *Queue) Cancel(ctx context.Context, id int64) (Job, error) {
	j, err := q.transition(ctx, id, `UPDATE jobs SET status = 'cancelled'
		WHERE id = $1 AND status IN ('queued', 'running')`)
	if err == nil {
		q.mu.Lock()
		if cancel := q.active[id]; cancel != nil {
			cancel()
		}
		q.mu.Unlock()
	}
	return j, err
}
