package api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
	"time"
)

type fakeStore struct {
	events    []Event
	event     Event
	counts    []AnalyticsEventCount
	trending  []TrendingRepository
	listErr   error
	getErr    error
	countsErr error
	trendErr  error
	pingErr   error
	gotFilter EventFilter
	gotID     string
	gotWindow time.Time
}

func (f *fakeStore) ListEvents(_ context.Context, filter EventFilter) ([]Event, error) {
	f.gotFilter = filter
	return f.events, f.listErr
}

func (f *fakeStore) GetEvent(_ context.Context, id string) (Event, error) {
	f.gotID = id
	return f.event, f.getErr
}

func (f *fakeStore) ListAnalyticsEventCounts(_ context.Context, window time.Time) ([]AnalyticsEventCount, error) {
	f.gotWindow = window
	return f.counts, f.countsErr
}

func (f *fakeStore) ListTrendingRepositories(_ context.Context, window time.Time) ([]TrendingRepository, error) {
	f.gotWindow = window
	return f.trending, f.trendErr
}

func (f *fakeStore) Ping(context.Context) error { return f.pingErr }

type fakeKafka struct{ err error }

func (f fakeKafka) Ping(context.Context) error { return f.err }

func request(t *testing.T, handler http.Handler, target string) *httptest.ResponseRecorder {
	t.Helper()
	recorder := httptest.NewRecorder()
	handler.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, target, nil))
	return recorder
}

func TestHealthz(t *testing.T) {
	response := request(t, NewHandler(&fakeStore{}, fakeKafka{}), "/healthz")
	if response.Code != http.StatusOK || response.Body.String() != "{\"status\":\"ok\"}\n" {
		t.Fatalf("response = (%d, %q)", response.Code, response.Body.String())
	}
}

func TestDashboardIsServerRenderedPollingTarget(t *testing.T) {
	response := request(t, NewHandler(&fakeStore{}, fakeKafka{}), "/")
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if got := response.Header().Get("Content-Type"); got != "text/html; charset=utf-8" {
		t.Fatalf("content type = %q", got)
	}
	body := response.Body.String()
	for _, want := range []string{
		`<h1>SignalForge</h1>`,
		`id="event-feed"`,
		`data-testid="feed-status"`,
		`fetch("/events?limit=50"`,
		`field("event-id", event.id`,
		`field("event-summary", event.summary`,
		`id="analytics-panel"`,
		`data-testid="analytics-status"`,
		`fetch("/analytics/counts?window=" + encodeURIComponent(window)`,
		`fetch("/analytics/trending?window=" + encodeURIComponent(window)`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("dashboard missing %q", want)
		}
	}
}

func TestAnalyticsCountsUsesExactWindowAndReturnsStoredOrder(t *testing.T) {
	window := time.Date(2024, 1, 2, 3, 0, 0, 0, time.UTC)
	store := &fakeStore{counts: []AnalyticsEventCount{
		{WindowStart: window, WindowEnd: window.Add(5 * time.Minute), EventType: "IssueCommentEvent", Count: 1},
		{WindowStart: window, WindowEnd: window.Add(5 * time.Minute), EventType: "PushEvent", Count: 2},
	}}
	response := request(t, NewHandler(store, fakeKafka{}), "/analytics/counts?window=2024-01-02T03:00:00Z")
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if !store.gotWindow.Equal(window) {
		t.Fatalf("window = %s, want %s", store.gotWindow, window)
	}
	var body struct {
		Counts []AnalyticsEventCount `json:"counts"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(body.Counts, store.counts) {
		t.Fatalf("counts = %#v, want %#v", body.Counts, store.counts)
	}
}

func TestAnalyticsTrendingUsesExactWindowAndReturnsStoredOrder(t *testing.T) {
	window := time.Date(2024, 1, 2, 3, 0, 0, 0, time.UTC)
	store := &fakeStore{trending: []TrendingRepository{
		{WindowStart: window, Repo: "acme/widget", Score: 2},
		{WindowStart: window, Repo: "signalforge/e2e", Score: 1},
	}}
	response := request(t, NewHandler(store, fakeKafka{}), "/analytics/trending?window=2024-01-02T03:00:00Z")
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	if !store.gotWindow.Equal(window) {
		t.Fatalf("window = %s, want %s", store.gotWindow, window)
	}
	var body struct {
		Trending []TrendingRepository `json:"trending"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(body.Trending, store.trending) {
		t.Fatalf("trending = %#v, want %#v", body.Trending, store.trending)
	}
}

func TestAnalyticsWindowValidation(t *testing.T) {
	for _, target := range []string{
		"/analytics/counts", "/analytics/counts?window=2024-01-02T03:00:00Z&window=2024-01-02T03:05:00Z",
		"/analytics/counts?window=2024-01-02T03:01:00Z", "/analytics/counts?window=2024-01-02T03:00:01Z",
		"/analytics/counts?window=2024-01-02T03:00:00%2B01:00", "/analytics/counts?window=not-a-time",
		"/analytics/trending", "/analytics/trending?window=2024-01-02T03:00:00.000Z",
	} {
		t.Run(target, func(t *testing.T) {
			if response := request(t, NewHandler(&fakeStore{}, fakeKafka{}), target); response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", response.Code)
			}
		})
	}
}

func TestAnalyticsStoreFailuresAreInternalErrors(t *testing.T) {
	counts := request(t, NewHandler(&fakeStore{countsErr: errors.New("query")}, fakeKafka{}), "/analytics/counts?window=2024-01-02T03:00:00Z")
	trending := request(t, NewHandler(&fakeStore{trendErr: errors.New("query")}, fakeKafka{}), "/analytics/trending?window=2024-01-02T03:00:00Z")
	if counts.Code != http.StatusInternalServerError || trending.Code != http.StatusInternalServerError {
		t.Fatalf("statuses = (%d, %d)", counts.Code, trending.Code)
	}
}

func TestDashboardDoesNotCaptureAPIRoutes(t *testing.T) {
	response := request(t, NewHandler(&fakeStore{}, fakeKafka{}), "/not-a-route")
	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", response.Code)
	}
}

func TestReadyzChecksPostgresAndKafka(t *testing.T) {
	tests := []struct {
		name       string
		storeErr   error
		kafkaErr   error
		wantCode   int
		wantStatus string
	}{
		{name: "ready", wantCode: http.StatusOK, wantStatus: "ok"},
		{name: "postgres unavailable", storeErr: errors.New("db down"), wantCode: http.StatusServiceUnavailable, wantStatus: "unavailable"},
		{name: "kafka unavailable", kafkaErr: errors.New("broker down"), wantCode: http.StatusServiceUnavailable, wantStatus: "unavailable"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			response := request(t, NewHandler(&fakeStore{pingErr: tt.storeErr}, fakeKafka{err: tt.kafkaErr}), "/readyz")
			if response.Code != tt.wantCode {
				t.Fatalf("status = %d, want %d", response.Code, tt.wantCode)
			}
			var body map[string]string
			if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
				t.Fatal(err)
			}
			if body["status"] != tt.wantStatus {
				t.Fatalf("body = %#v", body)
			}
		})
	}
}

func TestListEventsDefaultsAndFilters(t *testing.T) {
	store := &fakeStore{events: []Event{fixtureEvent()}}
	response := request(t, NewHandler(store, fakeKafka{}), "/events?type=PushEvent&repo=acme%2Fwidget")
	if response.Code != http.StatusOK {
		t.Fatalf("status = %d, body = %s", response.Code, response.Body.String())
	}
	want := EventFilter{Type: "PushEvent", Repo: "acme/widget", Limit: 50}
	if !reflect.DeepEqual(store.gotFilter, want) {
		t.Fatalf("filter = %#v, want %#v", store.gotFilter, want)
	}
	var body struct {
		Events []Event `json:"events"`
	}
	if err := json.Unmarshal(response.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(body.Events, store.events) {
		t.Fatalf("events = %#v, want %#v", body.Events, store.events)
	}
}

func TestListEventsPaginationValidation(t *testing.T) {
	tests := []string{"0", "-1", "201", "abc", "1&limit=2"}
	for _, limit := range tests {
		t.Run(limit, func(t *testing.T) {
			response := request(t, NewHandler(&fakeStore{}, fakeKafka{}), "/events?limit="+limit)
			if response.Code != http.StatusBadRequest {
				t.Fatalf("status = %d, want 400", response.Code)
			}
		})
	}
	store := &fakeStore{}
	response := request(t, NewHandler(store, fakeKafka{}), "/events?limit=200")
	if response.Code != http.StatusOK || store.gotFilter.Limit != 200 {
		t.Fatalf("boundary response = %d, filter = %#v", response.Code, store.gotFilter)
	}
}

func TestGetEvent(t *testing.T) {
	store := &fakeStore{event: fixtureEvent()}
	response := request(t, NewHandler(store, fakeKafka{}), "/events/event-1")
	if response.Code != http.StatusOK || store.gotID != "event-1" {
		t.Fatalf("response = %d, id = %q", response.Code, store.gotID)
	}
	var got Event
	if err := json.Unmarshal(response.Body.Bytes(), &got); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, store.event) {
		t.Fatalf("event = %#v, want %#v", got, store.event)
	}
}

func TestGetEventNotFound(t *testing.T) {
	response := request(t, NewHandler(&fakeStore{getErr: ErrNotFound}, fakeKafka{}), "/events/missing")
	if response.Code != http.StatusNotFound {
		t.Fatalf("status = %d, want 404", response.Code)
	}
}

func TestStoreFailuresAreInternalErrors(t *testing.T) {
	list := request(t, NewHandler(&fakeStore{listErr: errors.New("query")}, fakeKafka{}), "/events")
	get := request(t, NewHandler(&fakeStore{getErr: errors.New("query")}, fakeKafka{}), "/events/id")
	if list.Code != http.StatusInternalServerError || get.Code != http.StatusInternalServerError {
		t.Fatalf("statuses = (%d, %d)", list.Code, get.Code)
	}
}

func fixtureEvent() Event {
	repo, actor, category, summary := "acme/widget", "octocat", "feature", "Added a widget"
	enriched := time.Date(2026, 8, 29, 12, 1, 0, 0, time.UTC)
	return Event{
		ID: "event-1", Source: "github", EventType: "PushEvent", Repo: &repo, Actor: &actor,
		Raw: json.RawMessage(`{"commits":1}`), Category: &category, Summary: &summary,
		Tags: []string{"go", "api"}, IngestedAt: time.Date(2026, 8, 29, 12, 0, 0, 0, time.UTC), EnrichedAt: &enriched,
	}
}
