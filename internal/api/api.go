package api

import (
	"context"
	"encoding/json"
	"errors"
	"html/template"
	"net/http"
	"strconv"

	"github.com/signalforge/signalforge/internal/store"
)

type Event = store.Event
type EventFilter = store.EventFilter

var ErrNotFound = store.ErrNotFound

type EventStore interface {
	ListEvents(context.Context, EventFilter) ([]Event, error)
	GetEvent(context.Context, string) (Event, error)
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
  </style>
</head>
<body>
  <header><h1>SignalForge</h1><p>Live enriched-event feed</p></header>
  <p data-testid="feed-status" role="status">Connecting…</p>
  <main id="event-feed" aria-live="polite"></main>
  <script>
    const feed = document.querySelector("#event-feed");
    const status = document.querySelector('[data-testid="feed-status"]');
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
    async function refresh() {
      try {
        const response = await fetch("/events?limit=50", { headers: { "Accept": "application/json" } });
        if (!response.ok) throw new Error("events request failed: " + response.status);
        render((await response.json()).events);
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
	return mux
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
