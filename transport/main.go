package main

import (
	"context"
	"flag"
	"log"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"remote-mcp/internal/logging"
)

func main() {
	listen := flag.String("listen", ":9098", "listen address")
	logLevel := flag.String("log-level", "info", "log level: debug, info, warn, or error")
	flag.Parse()
	level, err := logging.ParseLevel(*logLevel)
	if err != nil {
		slog.Error("[startup failed] invalid log level", "value", *logLevel, "error", err)
		os.Exit(1)
	}
	logging.SetDefault(level)
	log.SetFlags(0)
	log.SetOutput(slog.NewLogLogger(slog.Default().Handler(), slog.LevelInfo).Writer())
	if flag.NArg() != 0 {
		slog.Error("positional arguments are not accepted")
		os.Exit(1)
	}
	registry := NewRegistry()
	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	srv := &http.Server{Addr: *listen, Handler: registry.Handler(), ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		registry.Close()
		shutdown, done := context.WithTimeout(context.Background(), 5*time.Second)
		defer done()
		_ = srv.Shutdown(shutdown)
	}()
	slog.Info("transport listening", "addr", *listen)
	if err := srv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
		slog.Error(err.Error())
		os.Exit(1)
	}
}
