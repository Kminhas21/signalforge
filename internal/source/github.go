package source

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"go.opentelemetry.io/otel"
)

const maxGitHubResponseBytes = 10 << 20

type GitHubEventsSource struct {
	client       *http.Client
	url          string
	pollInterval time.Duration
	etag         string
}

func NewGitHubEventsSource(client *http.Client, url string, pollInterval time.Duration) *GitHubEventsSource {
	return &GitHubEventsSource{client: client, url: url, pollInterval: pollInterval}
}

func (*GitHubEventsSource) Name() string { return "github" }

func (s *GitHubEventsSource) PollInterval() time.Duration { return s.pollInterval }

func (s *GitHubEventsSource) Fetch(ctx context.Context) ([]RawEvent, error) {
	ctx, span := otel.Tracer("signalforge/source").Start(ctx, "github.api.request")
	defer span.End()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, s.url, nil)
	if err != nil {
		return nil, fmt.Errorf("create GitHub request: %w", err)
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("X-GitHub-Api-Version", "2022-11-28")
	req.Header.Set("User-Agent", "SignalForge-ingester")
	if s.etag != "" {
		req.Header.Set("If-None-Match", s.etag)
	}
	resp, err := s.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("fetch GitHub events: %w", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode == http.StatusNotModified {
		return []RawEvent{}, nil
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		return nil, fmt.Errorf("fetch GitHub events: status %s", resp.Status)
	}

	var upstream []struct {
		ID    string `json:"id"`
		Type  string `json:"type"`
		Actor struct {
			Login string `json:"login"`
		} `json:"actor"`
		Repo struct {
			Name string `json:"name"`
		} `json:"repo"`
		Payload map[string]any `json:"payload"`
	}
	decoder := json.NewDecoder(io.LimitReader(resp.Body, maxGitHubResponseBytes))
	if err := decoder.Decode(&upstream); err != nil {
		return nil, fmt.Errorf("decode GitHub events: %w", err)
	}
	s.etag = resp.Header.Get("ETag")
	if seconds, err := strconv.Atoi(resp.Header.Get("X-Poll-Interval")); err == nil && seconds > 0 {
		s.pollInterval = time.Duration(seconds) * time.Second
	}
	events := make([]RawEvent, 0, len(upstream))
	for _, item := range upstream {
		events = append(events, RawEvent{ID: item.ID, Source: s.Name(), EventType: item.Type, Repo: item.Repo.Name, Actor: item.Actor.Login, Payload: clonePayload(item.Payload)})
	}
	return events, nil
}
