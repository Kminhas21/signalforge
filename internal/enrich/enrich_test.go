package enrich

import (
	"context"
	"strings"
	"testing"

	"github.com/signalforge/signalforge/internal/source"
)

func TestEnrichmentValidate(t *testing.T) {
	tests := []struct {
		name string
		in   Enrichment
		ok   bool
	}{
		{"valid", Enrichment{Category: "feature", Summary: "added a thing", Tags: []string{"go"}}, true},
		{"invalid category", Enrichment{Category: "docs", Summary: "updated docs"}, false},
		{"summary too long", Enrichment{Category: "other", Summary: strings.Repeat("x", 201)}, false},
		{"nil tags", Enrichment{Category: "fix", Summary: "fixed it", Tags: nil}, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := test.in.Validate()
			if (err == nil) != test.ok {
				t.Fatalf("Validate() error = %v, valid = %v", err, test.ok)
			}
		})
	}
}

func TestStaticClientAlwaysReturnsValidOutput(t *testing.T) {
	event := source.RawEvent{EventType: strings.Repeat("é", 150), Repo: strings.Repeat("r", 150)}
	out, err := (StaticClient{}).Enrich(context.Background(), event)
	if err != nil {
		t.Fatal(err)
	}
	if err := out.Validate(); err != nil {
		t.Fatalf("static enrichment is invalid: %v", err)
	}
}
