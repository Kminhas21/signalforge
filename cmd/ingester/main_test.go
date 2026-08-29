package main

import (
	"context"
	"testing"

	"github.com/signalforge/signalforge/internal/ingester"
	"github.com/signalforge/signalforge/internal/source"
)

func TestRunClosesProducerWhenContextIsCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	pub := &cancelingPublisher{cancel: cancel}
	cfg := ingester.Config{Topic: "events.raw"}
	if err := run(ctx, cfg, oneEventSource{}, pub); err != nil {
		t.Fatal(err)
	}
	if !pub.closed {
		t.Fatal("producer was not closed")
	}
}

type oneEventSource struct{}

func (oneEventSource) Fetch(context.Context) ([]source.RawEvent, error) {
	return []source.RawEvent{{ID: "1"}}, nil
}
func (oneEventSource) Name() string { return "fixture" }

type cancelingPublisher struct {
	cancel context.CancelFunc
	closed bool
}

func (p *cancelingPublisher) Publish(context.Context, string, source.RawEvent) error {
	p.cancel()
	return nil
}
func (p *cancelingPublisher) Close() { p.closed = true }
