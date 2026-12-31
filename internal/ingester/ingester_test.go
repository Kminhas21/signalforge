package ingester

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/signalforge/signalforge/internal/source"
)

func TestPollOncePublishesEveryEvent(t *testing.T) {
	src := &fakeSource{events: []source.RawEvent{{ID: "1", Repo: "acme/one"}, {ID: "2", Repo: "acme/two"}}}
	pub := &fakePublisher{}
	i := New(src, pub, "events.raw", func() time.Time { return time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC) })
	if err := i.PollOnce(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(pub.events) != 2 || pub.events[0].Source != "fixture" || !pub.events[0].IngestedAt.Equal(time.Date(2024, 1, 2, 3, 4, 5, 0, time.UTC)) {
		t.Fatalf("published = %#v", pub.events)
	}
}

func TestPollOnceDoesNotPublishAfterFetchError(t *testing.T) {
	src := &fakeSource{err: errors.New("unavailable")}
	pub := &fakePublisher{}
	if err := New(src, pub, "events.raw", time.Now).PollOnce(context.Background()); err == nil {
		t.Fatal("expected error")
	}
	if len(pub.events) != 0 {
		t.Fatal("published after fetch failure")
	}
}

func TestRunTreatsCancellationDuringFetchAsGraceful(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	src := canceledSource{}
	err := New(src, &fakePublisher{}, "events.raw", time.Now).Run(ctx, func() time.Duration { return time.Hour })
	if err != nil {
		t.Fatalf("Run returned cancellation error: %v", err)
	}
}

type fakeSource struct {
	events []source.RawEvent
	err    error
}

func (f *fakeSource) Fetch(context.Context) ([]source.RawEvent, error) { return f.events, f.err }
func (*fakeSource) Name() string                                       { return "fixture" }

type fakePublisher struct{ events []source.RawEvent }

func (f *fakePublisher) Publish(_ context.Context, _ string, e source.RawEvent) error {
	f.events = append(f.events, e)
	return nil
}
func (*fakePublisher) Close() {}

type canceledSource struct{}

func (canceledSource) Fetch(ctx context.Context) ([]source.RawEvent, error) { return nil, ctx.Err() }
func (canceledSource) Name() string                                         { return "fixture" }
