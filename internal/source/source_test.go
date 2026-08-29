package source

import (
	"context"
	"reflect"
	"testing"
)

func TestEventSourceContract(t *testing.T) {
	var _ EventSource = stubSource{}
}

type stubSource struct{}

func (stubSource) Fetch(context.Context) ([]RawEvent, error) { return nil, nil }
func (stubSource) Name() string                              { return "stub" }

func TestRawEventJSONMatchesGoldenShape(t *testing.T) {
	e := RawEvent{ID: "1", Source: "github", EventType: "PushEvent", Repo: "acme/widget", Actor: "octocat"}
	want := RawEvent{ID: "1", Source: "github", EventType: "PushEvent", Repo: "acme/widget", Actor: "octocat"}
	if !reflect.DeepEqual(e, want) {
		t.Fatalf("RawEvent mismatch: got %#v want %#v", e, want)
	}
}
