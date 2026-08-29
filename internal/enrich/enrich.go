package enrich

import (
	"context"
	"fmt"
	"unicode/utf8"

	"github.com/signalforge/signalforge/internal/source"
)

// RawEvent keeps the interface in SPEC.md section 6.2 exact while sharing the
// events.raw wire type with the ingester.
type RawEvent = source.RawEvent

// LLMClient is the enrichment boundary defined by SPEC.md section 6.2.
type LLMClient interface {
	Enrich(ctx context.Context, e RawEvent) (Enrichment, error)
}

type Enrichment struct {
	Category string
	Summary  string
	Tags     []string
}

func (e Enrichment) Validate() error {
	switch e.Category {
	case "feature", "fix", "security", "release", "other":
	default:
		return fmt.Errorf("invalid enrichment category %q", e.Category)
	}
	if utf8.RuneCountInString(e.Summary) > 200 {
		return fmt.Errorf("enrichment summary exceeds 200 characters")
	}
	if e.Tags == nil {
		return fmt.Errorf("enrichment tags must be an array")
	}
	return nil
}

// StaticClient provides a usable deterministic development client until a live
// provider adapter is introduced in a later build step.
type StaticClient struct{}

func (StaticClient) Enrich(_ context.Context, event RawEvent) (Enrichment, error) {
	summary := []rune(fmt.Sprintf("GitHub %s event in %s", event.EventType, event.Repo))
	if len(summary) > 200 {
		summary = summary[:200]
	}
	return Enrichment{
		Category: "other",
		Summary:  string(summary),
		Tags:     []string{event.EventType},
	}, nil
}
