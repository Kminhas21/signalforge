package api

import (
	"context"
	"encoding/json"
	"errors"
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

func NewHandler(store EventStore, kafka ReadinessChecker) http.Handler {
	h := &handler{store: store, kafka: kafka}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", h.healthz)
	mux.HandleFunc("GET /readyz", h.readyz)
	mux.HandleFunc("GET /events", h.listEvents)
	mux.HandleFunc("GET /events/{id}", h.getEvent)
	return mux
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
