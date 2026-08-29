package kafka

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"regexp"
	"testing"

	"github.com/signalforge/signalforge/internal/source"
	"github.com/twmb/franz-go/pkg/kgo"
)

func header(headers []kgo.RecordHeader, key string) string {
	for _, h := range headers {
		if h.Key == key {
			return string(h.Value)
		}
	}
	return ""
}
func validTraceparent(value string) bool {
	return regexp.MustCompile(`^00-[0-9a-f]{32}-[0-9a-f]{16}-01$`).MatchString(value)
}
func mapsEqual(a, b map[string]any) bool { return reflect.DeepEqual(a, b) }

func TestMessageForEventUsesRepoKeyTraceparentAndGoldenJSON(t *testing.T) {
	b, err := os.ReadFile("../../testdata/events.raw.golden.json")
	if err != nil {
		t.Fatal(err)
	}
	var event source.RawEvent
	if err := json.Unmarshal(b, &event); err != nil {
		t.Fatal(err)
	}
	msg, err := MessageForEvent(context.Background(), "events.raw", event)
	if err != nil {
		t.Fatal(err)
	}
	if string(msg.Key) != "acme/widget" {
		t.Fatalf("key = %q", msg.Key)
	}
	if got := header(msg.Headers, "traceparent"); !validTraceparent(got) {
		t.Fatalf("traceparent = %q", got)
	}
	var got map[string]any
	var want map[string]any
	if err := json.Unmarshal(msg.Value, &got); err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, &want); err != nil {
		t.Fatal(err)
	}
	if !mapsEqual(got, want) {
		t.Fatalf("message JSON = %s, want %s", msg.Value, b)
	}
}
