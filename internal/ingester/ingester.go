package ingester

import (
	"context"
	"fmt"
	"time"

	"github.com/signalforge/signalforge/internal/source"
)

type Publisher interface {
	Publish(context.Context, string, source.RawEvent) error
	Close()
}

type Ingester struct {
	source    source.EventSource
	publisher Publisher
	topic     string
	now       func() time.Time
}

func New(src source.EventSource, publisher Publisher, topic string, now func() time.Time) *Ingester {
	return &Ingester{source: src, publisher: publisher, topic: topic, now: now}
}

func (i *Ingester) PollOnce(ctx context.Context) error {
	events, err := i.source.Fetch(ctx)
	if err != nil {
		return fmt.Errorf("fetch %s events: %w", i.source.Name(), err)
	}
	for _, event := range events {
		event.Source = i.source.Name()
		event.IngestedAt = i.now().UTC()
		if err := i.publisher.Publish(ctx, i.topic, event); err != nil {
			return fmt.Errorf("publish event %s: %w", event.ID, err)
		}
	}
	return nil
}

func (i *Ingester) Run(ctx context.Context, interval func() time.Duration) error {
	for {
		if err := i.PollOnce(ctx); err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		timer := time.NewTimer(interval())
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}
}
