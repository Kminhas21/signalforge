package main

import (
	"context"
	"errors"
	"net/http"
	"os"
	"reflect"
	"sync"
	"testing"
)

type fakeHTTPServer struct {
	started  chan struct{}
	stopped  chan struct{}
	stopOnce sync.Once
}

func (f *fakeHTTPServer) ListenAndServe() error {
	close(f.started)
	<-f.stopped
	return http.ErrServerClosed
}

func (f *fakeHTTPServer) Shutdown(context.Context) error {
	f.stopOnce.Do(func() { close(f.stopped) })
	return nil
}

func TestLoadConfig(t *testing.T) {
	t.Setenv("SIGNALFORGE_POSTGRES_URL", "postgres://example")
	t.Setenv("SIGNALFORGE_KAFKA_BROKERS", "one:9092,two:9092")
	t.Setenv("SIGNALFORGE_API_ADDR", ":9090")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.postgresURL != "postgres://example" || cfg.address != ":9090" || !reflect.DeepEqual(cfg.brokers, []string{"one:9092", "two:9092"}) {
		t.Fatalf("config = %#v", cfg)
	}
}

func TestLoadConfigDefaultsAndRequiresPostgres(t *testing.T) {
	for _, key := range []string{"SIGNALFORGE_POSTGRES_URL", "SIGNALFORGE_KAFKA_BROKERS", "SIGNALFORGE_API_ADDR"} {
		if err := os.Unsetenv(key); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := loadConfig(); err == nil {
		t.Fatal("loadConfig() error = nil, want required Postgres URL error")
	}
	t.Setenv("SIGNALFORGE_POSTGRES_URL", "postgres://example")
	cfg, err := loadConfig()
	if err != nil {
		t.Fatal(err)
	}
	if cfg.address != ":8080" || !reflect.DeepEqual(cfg.brokers, []string{"localhost:29092"}) {
		t.Fatalf("defaults = %#v", cfg)
	}
}

func TestServeShutsDownOnCancellation(t *testing.T) {
	server := &fakeHTTPServer{started: make(chan struct{}), stopped: make(chan struct{})}
	ctx, cancel := context.WithCancel(context.Background())
	result := make(chan error, 1)
	go func() { result <- serve(ctx, server) }()
	<-server.started
	cancel()
	if err := <-result; err != nil {
		t.Fatalf("serve() error = %v", err)
	}
	select {
	case <-server.stopped:
	default:
		t.Fatal("Shutdown was not called")
	}
}

func TestServeReturnsListenerFailure(t *testing.T) {
	want := errors.New("listen failed")
	server := failingHTTPServer{err: want}
	if err := serve(context.Background(), server); !errors.Is(err, want) {
		t.Fatalf("serve() error = %v, want %v", err, want)
	}
}

type failingHTTPServer struct{ err error }

func (f failingHTTPServer) ListenAndServe() error          { return f.err }
func (f failingHTTPServer) Shutdown(context.Context) error { return nil }
