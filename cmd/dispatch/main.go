package main

import (
	"context"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"dispatch/internal/queue"
	"dispatch/internal/web"
	"golang.org/x/sync/errgroup"
)

func main() {
	if err := run(); err != nil {
		slog.Error("dispatch", "err", err)
		os.Exit(1)
	}
}

func run() error {
	addr := flag.String("addr", "127.0.0.1:8080", "HTTP listen address")
	workers := flag.Int("workers", 4, "maximum simultaneous jobs")
	flag.Parse()
	if *workers < 1 {
		return errors.New("workers must be positive")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	startup, cancelStartup := context.WithTimeout(ctx, 10*time.Second)
	q, err := queue.Open(startup, os.Getenv("DATABASE_URL"))
	cancelStartup()
	if err != nil {
		return err
	}
	defer q.Close()
	ln, err := net.Listen("tcp", *addr)
	if err != nil {
		return err
	}

	group, live := errgroup.WithContext(ctx)
	server := &http.Server{
		Handler:           web.Handler(q),
		ReadTimeout:       10 * time.Second,
		ReadHeaderTimeout: 5 * time.Second,
		IdleTimeout:       time.Minute,
		BaseContext:       func(net.Listener) context.Context { return live },
	}
	const grace = 10 * time.Second
	group.Go(func() error {
		err := server.Serve(ln)
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	})
	slog.Info("listening", "addr", ln.Addr(), "workers", *workers)
	group.Go(func() error { return q.Run(live, *workers, grace) })
	<-live.Done()
	drain, cancel := context.WithTimeout(context.Background(), grace)
	defer cancel()
	err = server.Shutdown(drain)
	if err != nil {
		err = errors.Join(err, server.Close())
	}
	return errors.Join(err, group.Wait())
}
