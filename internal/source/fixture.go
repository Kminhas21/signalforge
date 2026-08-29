package source

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"sync"
)

// FixtureSource is the deterministic, one-event source used by full-stack tests
// and local demos. GitHub remains the default runtime source.
type FixtureSource struct {
	path string
	once sync.Once
	data []RawEvent
	err  error
}

func NewFixtureSource(path string) *FixtureSource { return &FixtureSource{path: path} }

func (*FixtureSource) Name() string { return "fixture" }

func (s *FixtureSource) Fetch(context.Context) ([]RawEvent, error) {
	s.once.Do(func() {
		contents, err := os.ReadFile(s.path)
		if err != nil {
			s.err = fmt.Errorf("read fixture: %w", err)
			return
		}
		var event RawEvent
		if err := json.Unmarshal(contents, &event); err != nil {
			s.err = fmt.Errorf("decode fixture: %w", err)
			return
		}
		if event.ID == "" || event.EventType == "" {
			s.err = fmt.Errorf("fixture id and event_type are required")
			return
		}
		s.data = []RawEvent{event}
	})
	if s.err != nil {
		return nil, s.err
	}
	data := s.data
	s.data = nil
	return data, nil
}
