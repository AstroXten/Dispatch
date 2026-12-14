package web

import (
	"context"
	"database/sql"
	"embed"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"slices"
	"strconv"

	"dispatch/internal/queue"
)

//go:embed index.html style.css app.js
var files embed.FS

func Handler(q *queue.Queue) http.Handler {
	mux := http.NewServeMux()
	mux.Handle("GET /", http.FileServerFS(files))
	mux.HandleFunc("POST /api/jobs", func(w http.ResponseWriter, r *http.Request) {
		media, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type"))
		if media != "application/json" {
			problem(w, http.StatusUnsupportedMediaType, "expected application/json")
			return
		}
		r.Body = http.MaxBytesReader(w, r.Body, 64<<10)
		dec := json.NewDecoder(r.Body)
		dec.DisallowUnknownFields()
		s := queue.Spec{Priority: "normal", MaxAttempts: 3}
		if err := dec.Decode(&s); err != nil {
			var tooLarge *http.MaxBytesError
			if errors.As(err, &tooLarge) {
				problem(w, http.StatusRequestEntityTooLarge, err.Error())
			} else {
				problem(w, http.StatusBadRequest, err.Error())
			}
			return
		}
		if err := dec.Decode(new(json.RawMessage)); err != io.EOF {
			problem(w, http.StatusBadRequest, "expected one JSON object")
			return
		}
		j, err := q.Create(r.Context(), s)
		if err == nil {
			w.Header().Set("Location", "/api/jobs/"+strconv.FormatInt(j.ID, 10))
		}
		respond(w, http.StatusCreated, j, err)
	})
	mux.HandleFunc("GET /api/jobs", func(w http.ResponseWriter, r *http.Request) {
		params := r.URL.Query()
		status := params.Get("status")
		if status != "" && !slices.Contains(queue.Statuses[:], status) {
			problem(w, http.StatusBadRequest, "unknown status")
			return
		}
		var before int64
		if params.Has("before") {
			n, err := strconv.ParseInt(params.Get("before"), 10, 64)
			if err != nil || n <= 0 {
				problem(w, http.StatusBadRequest, "before must be a positive job ID")
				return
			}
			before = n
		}
		jobs, err := q.List(r.Context(), status, before)
		respond(w, http.StatusOK, jobs, err)
	})

	for pattern, action := range map[string]func(context.Context, int64) (queue.Job, error){
		"GET /api/jobs/{id}":         q.Get,
		"POST /api/jobs/{id}/retry":  q.Retry,
		"POST /api/jobs/{id}/cancel": q.Cancel,
	} {
		mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
			id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
			if err != nil || id < 1 {
				problem(w, http.StatusBadRequest, "invalid job ID")
				return
			}
			j, err := action(r.Context(), id)
			respond(w, http.StatusOK, j, err)
		})
	}
	mux.HandleFunc("GET /api/stats", func(w http.ResponseWriter, r *http.Request) {
		counts, err := q.Stats(r.Context())
		respond(w, http.StatusOK, counts, err)
	})
	mux.HandleFunc("GET /ws", events(q))
	return http.NewCrossOriginProtection().Handler(mux)
}

func respond(w http.ResponseWriter, code int, data any, err error) {
	switch {
	case err == nil:
		writeJSON(w, code, data)
	case errors.Is(err, queue.ErrInvalid):
		problem(w, http.StatusBadRequest, err.Error())
	case errors.Is(err, sql.ErrNoRows):
		problem(w, http.StatusNotFound, "job not found")
	case errors.Is(err, queue.ErrConflict):
		problem(w, http.StatusConflict, err.Error())
	default:
		slog.Error("queue request", "err", err)
		problem(w, http.StatusInternalServerError, "queue unavailable")
	}
}

func problem(w http.ResponseWriter, code int, message string) {
	writeJSON(w, code, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	if err := json.NewEncoder(w).Encode(data); err != nil {
		slog.Debug("write response", "err", err)
	}
}
