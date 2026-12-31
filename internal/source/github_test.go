package source

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestGitHubEventsSourceFetchHonorsETagAndPollInterval(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests++
		if requests == 1 {
			if got := r.Header.Get("If-None-Match"); got != "" {
				t.Fatalf("first If-None-Match = %q", got)
			}
			w.Header().Set("ETag", `"fixture-v1"`)
			w.Header().Set("X-Poll-Interval", "60")
			_, _ = w.Write([]byte(`[{"id":"123","type":"PushEvent","actor":{"login":"octocat"},"repo":{"name":"acme/widget"},"payload":{"size":1}}]`))
			return
		}
		if got := r.Header.Get("If-None-Match"); got != `"fixture-v1"` {
			t.Fatalf("If-None-Match = %q", got)
		}
		w.WriteHeader(http.StatusNotModified)
	}))
	defer server.Close()

	s := NewGitHubEventsSource(server.Client(), server.URL, time.Second)
	got, err := s.Fetch(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Repo != "acme/widget" || got[0].Source != "github" {
		t.Fatalf("unexpected events: %#v", got)
	}
	if got[0].Payload["size"] != float64(1) {
		t.Fatalf("payload = %#v", got[0].Payload)
	}
	if got := s.PollInterval(); got != 60*time.Second {
		t.Fatalf("poll interval = %s", got)
	}
	got, err = s.Fetch(context.Background())
	if err != nil || len(got) != 0 {
		t.Fatalf("304 result = %#v, %v", got, err)
	}
}

func TestGitHubEventsSourceRejectsNonSuccess(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { http.Error(w, "boom", http.StatusBadGateway) }))
	defer server.Close()
	_, err := NewGitHubEventsSource(server.Client(), server.URL, time.Second).Fetch(context.Background())
	if err == nil {
		t.Fatal("expected error")
	}
}
