package ingester

import (
	"context"
	"fmt"
	"time"

	"github.com/signalforge/signalforge/internal/source"
	"go.opentelemetry.io/otel"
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
	ctx, span := otel.Tracer("signalforge/ingester").Start(ctx, "ingester.poll")
	defer span.End()
	fetchCtx, fetchSpan := otel.Tracer("signalforge/ingester").Start(ctx, "ingester.source.fetch")
	events, err := i.source.Fetch(fetchCtx)
	fetchSpan.End()
	if err != nil {
		return fmt.Errorf("fetch %s events: %w", i.source.Name(), err)
	}
	for _, event := range events {
		event.Source = i.source.Name()
		event.IngestedAt = i.now().UTC()
		publishCtx, publishSpan := otel.Tracer("signalforge/ingester").Start(ctx, "ingester.publish")
		err := i.publisher.Publish(publishCtx, i.topic, event)
		publishSpan.End()
		if err != nil {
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
