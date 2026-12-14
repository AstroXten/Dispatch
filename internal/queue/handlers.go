package queue

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"
)

func (s Spec) validate() error {
	switch s.Priority {
	case "high", "normal", "low":
	default:
		return errors.New("priority must be high, normal or low")
	}
	if s.MaxAttempts < 1 || s.MaxAttempts > 10 {
		return errors.New("max_attempts must be between 1 and 10")
	}
	if strings.TrimSpace(s.Input) == "" || len(s.Input) > 8192 {
		return errors.New("input must contain text and fit in 8192 bytes")
	}
	if strings.ContainsRune(s.Input, '\x00') {
		return errors.New("input cannot contain a NUL character")
	}
	switch s.Kind {
	case "echo":
	case "delay":
		d, err := time.ParseDuration(s.Input)
		if err != nil || d <= 0 || d > time.Hour {
			return errors.New("delay must be a positive Go duration up to 1h")
		}
	case "http":
		u, err := url.ParseRequestURI(s.Input)
		if err != nil || (u.Scheme != "https" && u.Scheme != "http") || u.Hostname() == "" || u.User != nil {
			return errors.New("http requires an absolute HTTP(S) URL without credentials")
		}
	default:
		return errors.New("kind must be http, delay or echo")
	}
	return nil
}

var httpClient = &http.Client{Timeout: 15 * time.Second}

func execute(ctx context.Context, s Spec) (string, error) {
	switch s.Kind {
	case "echo":
		return s.Input, nil
	case "delay":
		d, err := time.ParseDuration(s.Input)
		if err != nil {
			return "", err
		}
		select {
		case <-time.After(d):
			return d.String(), nil
		case <-ctx.Done():
			return "", ctx.Err()
		}
	case "http":
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.Input, nil)
		if err != nil {
			return "", err
		}
		resp, err := httpClient.Do(req)
		if err != nil {
			return "", err
		}
		defer resp.Body.Close()
		if resp.StatusCode < 200 || resp.StatusCode >= 300 {
			return "", fmt.Errorf("HTTP %s", resp.Status)
		}
		return resp.Status, nil
	default:
		return "", fmt.Errorf("unknown job kind %q", s.Kind)
	}
}
