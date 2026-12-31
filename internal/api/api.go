package api

import (
	"context"
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"strconv"
	"time"

	"github.com/signalforge/signalforge/internal/store"
)

type Event = store.Event
type EventFilter = store.EventFilter
type AnalyticsEventCount = store.AnalyticsEventCount
type TrendingRepository = store.TrendingRepository

var ErrNotFound = store.ErrNotFound

type EventStore interface {
	ListEvents(context.Context, EventFilter) ([]Event, error)
	GetEvent(context.Context, string) (Event, error)
	ListAnalyticsEventCounts(context.Context, time.Time) ([]AnalyticsEventCount, error)
	ListTrendingRepositories(context.Context, time.Time) ([]TrendingRepository, error)
	Ping(context.Context) error
}

type ReadinessChecker interface {
	Ping(context.Context) error
}

type handler struct {
	store EventStore
	kafka ReadinessChecker
}

var dashboard = template.Must(template.New("dashboard").Parse(`<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>SignalForge live events</title>
  <style>
    :root { color-scheme: dark; font-family: ui-monospace, SFMono-Regular, Menlo, monospace; background: #0b1020; color: #e7edf7; }
    body { max-width: 70rem; margin: 0 auto; padding: 2rem 1rem; }
    header { border-bottom: 1px solid #334155; margin-bottom: 1.5rem; }
    h1 { color: #67e8f9; }
    #event-feed { display: grid; gap: .8rem; padding: 0; }
    article { background: #151d31; border-left: .25rem solid #22d3ee; border-radius: .25rem; padding: 1rem; }
    .meta { color: #94a3b8; font-size: .85rem; }
    [data-testid="feed-status"] { color: #a5f3fc; }
    #analytics-panel { border-top: 1px solid #334155; margin-top: 1.5rem; padding-top: 1rem; }
    #analytics-counts, #analytics-trending { display: grid; gap: .4rem; padding: 0; }
  </style>
</head>
<body>
  <header><h1>SignalForge</h1><p>Live enriched-event feed</p></header>
  <p data-testid="feed-status" role="status">Connecting…</p>
  <main id="event-feed" aria-live="polite"></main>
  <section id="analytics-panel" aria-labelledby="analytics-heading">
    <h2 id="analytics-heading">Analytics</h2>
    <p data-testid="analytics-status" role="status">Waiting for event window…</p>
    <h3>Event counts</h3><div id="analytics-counts" aria-live="polite"></div>
    <h3>Trending repositories</h3><div id="analytics-trending" aria-live="polite"></div>
  </section>
  <script>
    const feed = document.querySelector("#event-feed");
    const status = document.querySelector('[data-testid="feed-status"]');
    const analyticsStatus = document.querySelector('[data-testid="analytics-status"]');
    const counts = document.querySelector("#analytics-counts");
    const trending = document.querySelector("#analytics-trending");
    function field(testId, value, className) {
      const node = document.createElement("div");
      node.dataset.testid = testId;
      if (className) node.className = className;
      node.textContent = value;
      return node;
    }
    function render(events) {
      feed.replaceChildren(...events.map((event) => {
        const card = document.createElement("article");
        card.dataset.eventId = event.id;
        card.append(field("event-id", event.id, "meta"));
        card.append(field("event-summary", event.summary || "Awaiting enrichment"));
        card.append(field("event-meta", [event.event_type, event.repo, event.category].filter(Boolean).join(" · "), "meta"));
        return card;
      }));
      status.textContent = events.length ? "Showing " + events.length + " enriched event(s)" : "Waiting for enriched events…";
    }
    function windowFor(event) {
      const date = new Date(event.ingested_at);
      date.setUTCMinutes(Math.floor(date.getUTCMinutes() / 5) * 5, 0, 0);
      return date.toISOString().replace(".000Z", "Z");
    }
    function renderAnalytics(countRows, trendingRows) {
      counts.replaceChildren(...countRows.map((row) => field("analytics-count", row.event_type + ": " + row.count)));
      trending.replaceChildren(...trendingRows.map((row) => field("trending-repository", row.repo + ": " + row.score)));
      analyticsStatus.textContent = countRows.length ? "Showing analytics for " + countRows[0].window_start : "No analytics for this window yet";
    }
    async function refreshAnalytics(events) {
      if (!events.length) return;
      const window = windowFor(events[0]);
      try {
        const [countsResponse, trendingResponse] = await Promise.all([
          fetch("/analytics/counts?window=" + encodeURIComponent(window), { headers: { "Accept": "application/json" } }),
          fetch("/analytics/trending?window=" + encodeURIComponent(window), { headers: { "Accept": "application/json" } }),
        ]);
        if (!countsResponse.ok || !trendingResponse.ok) throw new Error("analytics request failed");
        const [countBody, trendingBody] = await Promise.all([countsResponse.json(), trendingResponse.json()]);
        renderAnalytics(countBody.counts, trendingBody.trending);
      } catch (error) {
        analyticsStatus.textContent = "Analytics unavailable; retrying…";
      }
    }
    async function refresh() {
      try {
        const response = await fetch("/events?limit=50", { headers: { "Accept": "application/json" } });
        if (!response.ok) throw new Error("events request failed: " + response.status);
        const events = (await response.json()).events;
        render(events);
        refreshAnalytics(events);
      } catch (error) {
        status.textContent = "Event feed unavailable; retrying…";
      }
    }
    refresh();
    setInterval(refresh, 1000);
  </script>
</body>
</html>`))

func NewHandler(store EventStore, kafka ReadinessChecker) http.Handler {
	h := &handler{store: store, kafka: kafka}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /{$}", h.dashboard)
	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("GET /readyz", h.readyz)
	mux.HandleFunc("GET /events", h.listEvents)
	mux.HandleFunc("GET /events/{id}", h.getEvent)
	mux.HandleFunc("GET /analytics/counts", h.analyticsCounts)
	mux.HandleFunc("GET /analytics/trending", h.analyticsTrending)
	return mux
}

func (h *handler) analyticsCounts(w http.ResponseWriter, r *http.Request) {
	window, ok := parseWindow(w, r)
	if !ok {
		return
	}
	counts, err := h.store.ListAnalyticsEventCounts(r.Context(), window)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list analytics event counts")
		return
	}
	if counts == nil {
		counts = []AnalyticsEventCount{}
	}
	writeJSON(w, http.StatusOK, struct {
		Counts []AnalyticsEventCount `json:"counts"`
	}{Counts: counts})
}

func (h *handler) analyticsTrending(w http.ResponseWriter, r *http.Request) {
	window, ok := parseWindow(w, r)
	if !ok {
		return
	}
	trending, err := h.store.ListTrendingRepositories(r.Context(), window)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list trending repositories")
		return
	}
	if trending == nil {
		trending = []TrendingRepository{}
	}
	writeJSON(w, http.StatusOK, struct {
		Trending []TrendingRepository `json:"trending"`
	}{Trending: trending})
}

func parseWindow(w http.ResponseWriter, r *http.Request) (time.Time, bool) {
	values, present := r.URL.Query()["window"]
	if !present || len(values) != 1 {
		writeError(w, http.StatusBadRequest, "window must be one UTC five-minute start in RFC3339 format")
		return time.Time{}, false
	}
	window, err := time.Parse("2006-01-02T15:04:05Z", values[0])
	if err != nil || values[0] != window.Format("2006-01-02T15:04:05Z") || window.Second() != 0 || window.Nanosecond() != 0 || window.Minute()%5 != 0 {
		writeError(w, http.StatusBadRequest, "window must be one UTC five-minute start in RFC3339 format")
		return time.Time{}, false
	}
	return window, true
}

func (h *handler) dashboard(w http.ResponseWriter, _ *http.Request) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	if err := dashboard.Execute(w, nil); err != nil {
		http.Error(w, "failed to render dashboard", http.StatusInternalServerError)
	}
}

func (h *handler) healthz(w http.ResponseWriter, _ *http.Request) {
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) readyz(w http.ResponseWriter, r *http.Request) {
	postgresErr := h.store.Ping(r.Context())
	kafkaErr := h.kafka.Ping(r.Context())
	if postgresErr != nil || kafkaErr != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"status": "unavailable"})
		return
	}
	writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
}

func (h *handler) listEvents(w http.ResponseWriter, r *http.Request) {
	query := r.URL.Query()
	limit := 50
	if values, present := query["limit"]; present {
		if len(values) != 1 {
			writeError(w, http.StatusBadRequest, "limit must be a single integer from 1 to 200")
			return
		}
		parsed, err := strconv.Atoi(values[0])
		if err != nil || parsed < 1 || parsed > 200 {
			writeError(w, http.StatusBadRequest, "limit must be an integer from 1 to 200")
			return
		}
		limit = parsed
	}
	events, err := h.store.ListEvents(r.Context(), EventFilter{Type: query.Get("type"), Repo: query.Get("repo"), Limit: limit})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to list events")
		return
	}
	if events == nil {
		events = []Event{}
	}
	writeJSON(w, http.StatusOK, struct {
		Events []Event `json:"events"`
	}{Events: events})
}

func (h *handler) getEvent(w http.ResponseWriter, r *http.Request) {
	event, err := h.store.GetEvent(r.Context(), r.PathValue("id"))
	if errors.Is(err, ErrNotFound) {
		writeError(w, http.StatusNotFound, "event not found")
		return
	}
	if err != nil {
		writeError(w, http.StatusInternalServerError, "failed to get event")
		return
	}
	writeJSON(w, http.StatusOK, event)
}

func writeError(w http.ResponseWriter, status int, message string) {
	writeJSON(w, status, map[string]string{"error": message})
}

func writeJSON(w http.ResponseWriter, status int, value any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(value)
}
