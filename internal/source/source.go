package source

import (
	"context"
	"encoding/json"
	"time"
)

// EventSource is the pluggable input contract defined by SPEC.md section 6.1.
type EventSource interface {
	Fetch(ctx context.Context) ([]RawEvent, error)
	Name() string
}

// RawEvent is the normalized events.raw message.
type RawEvent struct {
	ID         string         `json:"id"`
	Source     string         `json:"source"`
	EventType  string         `json:"event_type"`
	Repo       string         `json:"repo"`
	Actor      string         `json:"actor"`
	Payload    map[string]any `json:"payload"`
	IngestedAt time.Time      `json:"ingested_at"`
}

func clonePayload(value map[string]any) map[string]any {
	data, _ := json.Marshal(value)
	var cloned map[string]any
	_ = json.Unmarshal(data, &cloned)
	return cloned
}
