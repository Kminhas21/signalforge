package enricher

import (
	"context"
	"errors"
	"reflect"
	"testing"

	"github.com/signalforge/signalforge/internal/enrich"
	"github.com/signalforge/signalforge/internal/source"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeLLM struct {
	result enrich.Enrichment
	err    error
}

func (f fakeLLM) Enrich(context.Context, enrich.RawEvent) (enrich.Enrichment, error) {
	return f.result, f.err
}

type storeCall struct {
	event source.RawEvent
	raw   []byte
	out   enrich.Enrichment
}

type fakeStore struct {
	calls []storeCall
	err   error
}

func (f *fakeStore) Upsert(_ context.Context, event source.RawEvent, raw []byte, out enrich.Enrichment) error {
	f.calls = append(f.calls, storeCall{event, append([]byte(nil), raw...), out})
	return f.err
}

type fakeConsumer struct {
	record  *kgo.Record
	fetched bool
	commits int
	err     error
}

func (f *fakeConsumer) Fetch(ctx context.Context) (*kgo.Record, error) {
	if !f.fetched {
		f.fetched = true
		return f.record, nil
	}
	return nil, context.Canceled
}

func (f *fakeConsumer) Commit(context.Context, *kgo.Record) error {
	f.commits++
	return f.err
}

func TestRunPersistsRawJSONBeforeCommitting(t *testing.T) {
	raw := []byte(`{"id":"42","source":"github","event_type":"PushEvent","repo":"acme/widget","actor":"octo","payload":{"ref":"main"},"ingested_at":"2026-08-29T12:00:00Z"}`)
	consumer := &fakeConsumer{record: &kgo.Record{Value: raw}}
	db := &fakeStore{}
	out := enrich.Enrichment{Category: "feature", Summary: "A deterministic summary", Tags: []string{"go", "kafka"}}
	service := New(consumer, fakeLLM{result: out}, db)
	if err := service.Run(context.Background()); !errors.Is(err, context.Canceled) {
		t.Fatalf("Run() error = %v", err)
	}
	if consumer.commits != 1 {
		t.Fatalf("commits = %d, want 1", consumer.commits)
	}
	if len(db.calls) != 1 || !reflect.DeepEqual(db.calls[0].raw, raw) || !reflect.DeepEqual(db.calls[0].out, out) {
		t.Fatalf("store calls = %#v", db.calls)
	}
}

func TestRunDoesNotCommitWhenWriteFails(t *testing.T) {
	consumer := &fakeConsumer{record: &kgo.Record{Value: []byte(`{"id":"42","source":"github","event_type":"PushEvent","repo":"acme/widget","actor":"octo","payload":{},"ingested_at":"2026-08-29T12:00:00Z"}`)}}
	db := &fakeStore{err: errors.New("database unavailable")}
	service := New(consumer, fakeLLM{result: enrich.Enrichment{Category: "fix", Summary: "fixed", Tags: []string{}}}, db)
	if err := service.Run(context.Background()); err == nil {
		t.Fatal("Run() error = nil")
	}
	if consumer.commits != 0 {
		t.Fatalf("commits = %d, want 0", consumer.commits)
	}
}

func TestRunRejectsInvalidEnrichmentBeforeWrite(t *testing.T) {
	consumer := &fakeConsumer{record: &kgo.Record{Value: []byte(`{"id":"42","source":"github","event_type":"PushEvent","repo":"acme/widget","actor":"octo","payload":{},"ingested_at":"2026-08-29T12:00:00Z"}`)}}
	db := &fakeStore{}
	service := New(consumer, fakeLLM{result: enrich.Enrichment{Category: "documentation", Summary: "docs", Tags: []string{}}}, db)
	if err := service.Run(context.Background()); err == nil {
		t.Fatal("Run() error = nil")
	}
	if len(db.calls) != 0 || consumer.commits != 0 {
		t.Fatalf("writes = %d, commits = %d; want zero", len(db.calls), consumer.commits)
	}
}
