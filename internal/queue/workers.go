package queue

import (
	"context"
	"database/sql"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"
)

func (q *Queue) claim(now time.Time) (Job, error) {
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	return scan(q.writer.QueryRowContext(ctx, `UPDATE jobs SET status = 'running', attempts = attempts + 1
		WHERE id = (
			SELECT id FROM jobs WHERE status = 'queued' AND available_at <= $1
			ORDER BY CASE priority WHEN 'high' THEN 0 WHEN 'normal' THEN 1 ELSE 2 END, id
			LIMIT 1 FOR UPDATE
		) RETURNING `+columns, now))
}

func (q *Queue) wait(ctx context.Context, changed <-chan struct{}) error {
	var next sql.NullTime
	if err := q.db.QueryRowContext(ctx, "SELECT min(available_at) FROM jobs WHERE status = 'queued'").Scan(&next); err != nil {
		if ctx.Err() != nil {
			return nil
		}
		return err
	}
	var due <-chan time.Time
	if next.Valid {
		due = time.After(time.Until(next.Time))
	}
	select {
	case <-ctx.Done():
	case <-changed:
	case <-due:
	}
	return nil
}

func (q *Queue) Run(ctx context.Context, concurrency int, grace time.Duration) error {
	if concurrency < 1 {
		return errors.New("concurrency must be positive")
	}
	work, cancel := context.WithCancel(context.Background())
	defer cancel()
	group, claims := errgroup.WithContext(ctx)
	slots := semaphore.NewWeighted(int64(concurrency))

	var err error
	for slots.Acquire(claims, 1) == nil {
		// Cancel must see a claimed job's context even if it races RETURNING.
		q.mu.Lock()
		changed := q.changed
		j, claimErr := q.claim(time.Now())
		var run context.Context
		if claimErr == nil {
			var stop context.CancelFunc
			run, stop = context.WithCancel(work)
			q.active[j.ID] = stop
			q.notifyLocked()
		}
		q.mu.Unlock()

		if errors.Is(claimErr, sql.ErrNoRows) {
			slots.Release(1)
			if err = q.wait(claims, changed); err != nil {
				break
			}
			continue
		}
		if claimErr != nil {
			err = claimErr
			break
		}
		group.Go(func() error {
			defer slots.Release(1)
			result, runErr := execute(run, j.Spec)
			q.mu.Lock()
			q.active[j.ID]()
			delete(q.active, j.ID)
			q.mu.Unlock()
			return q.finish(j, result, runErr, work.Err() != nil, time.Now())
		})
	}

	timer := time.AfterFunc(grace, cancel)
	defer timer.Stop()
	return errors.Join(err, group.Wait())
}

func (q *Queue) finish(j Job, result string, runErr error, interrupted bool, now time.Time) error {
	status, message := "succeeded", ""
	attempts, due := j.Attempts, time.UnixMilli(j.AvailableAt)
	if runErr != nil {
		switch {
		case interrupted && errors.Is(runErr, context.Canceled):
			status, message = "queued", j.LastError
			attempts--
		case attempts < j.MaxAttempts:
			status, message = "queued", runErr.Error()
			delay := time.Second << (attempts - 1)
			due = now.Add(delay)
		default:
			status, message = "dead", runErr.Error()
		}
	}

	q.mu.Lock()
	defer q.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), writeTimeout)
	defer cancel()
	_, err := q.writer.ExecContext(ctx, `UPDATE jobs SET status = $1, attempts = $2, available_at = $3, result = $4, last_error = $5
		WHERE id = $6 AND status = 'running'`, status, attempts, due, postgresText(result), postgresText(message), j.ID)
	if err == nil {
		q.notifyLocked()
	}
	return err
}

// Remote HTTP reason phrases can contain bytes PostgreSQL text cannot store.
func postgresText(s string) string {
	return strings.ToValidUTF8(strings.ReplaceAll(s, "\x00", string(utf8.RuneError)), string(utf8.RuneError))
}
