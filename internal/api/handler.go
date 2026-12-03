package api

import (
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"time"

	"github.com/VasuBhakt/vahak/internal/metrics"
	"github.com/VasuBhakt/vahak/internal/models"
	"github.com/VasuBhakt/vahak/internal/queue"
	"github.com/VasuBhakt/vahak/internal/store"
	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"go.uber.org/zap"
)

type Handler struct {
	store      store.Storage
	logger     *zap.Logger
	hub        *Hub
	queue      *queue.JobQueue
	epCache    sync.Map
	ingestCh   chan *store.IngestItem
	ackMode    string
	resultPool sync.Pool
}

type CachedEndpoint struct {
	ep       *models.Endpoint
	cachedAt time.Time
}

func New(store store.Storage, logger *zap.Logger, hub *Hub, jq *queue.JobQueue, ingestCh chan *store.IngestItem, ackMode string) *Handler {
	if ackMode != "fast" {
		ackMode = "durable"
	}
	h := &Handler{
		store:    store,
		logger:   logger,
		hub:      hub,
		queue:    jq,
		ingestCh: ingestCh,
		ackMode:  ackMode,
	}
	h.resultPool = sync.Pool{
		New: func() any {
			return make(chan error, 1)
		},
	}
	return h
}

// helpers

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}

// POST /endpoints
func (h *Handler) CreateEndpoint(w http.ResponseWriter, r *http.Request) {
	var body struct {
		Name              string `json:"name"`
		TargetURL         string `json:"target_url"`
		TransformerScript string `json:"transformer_script"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}
	if body.TargetURL == "" || body.Name == "" {
		writeError(w, http.StatusBadRequest, "target_url is required")
		return
	}

	endpoint, err := h.store.CreateEndpoint(r.Context(), body.Name, body.TargetURL, body.TransformerScript)
	if err != nil {
		h.logger.Error("CreateEndpoint failed", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "failed to create endpoint")
		return
	}

	writeJSON(w, http.StatusCreated, endpoint)
}

// GET /endpoints
func (h *Handler) ListEndpoints(w http.ResponseWriter, r *http.Request) {
	endpoints, err := h.store.ListEndpoints(r.Context())
	if err != nil {
		h.logger.Error("ListEndpoints failed", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "failed to list endpoints")
		return
	}
	if endpoints == nil {
		endpoints = []models.Endpoint{}
	}
	writeJSON(w, http.StatusOK, endpoints)
}

// GET /endpoints/{id}
func (h *Handler) GetEndpoint(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}
	endpoint, err := h.store.GetEndpoint(r.Context(), id)
	if err != nil {
		h.logger.Error("GetEndpoint failed", zap.Error(err))
		writeError(w, http.StatusBadGateway, "failed to get endpoint")
		return
	}
	writeJSON(w, http.StatusOK, endpoint)
}

// PUT /endpoints/{id}
func (h *Handler) UpdateEndpoint(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}

	// Fetch existing endpoint first
	existing, err := h.store.GetEndpoint(r.Context(), id)
	if err != nil {
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}

	// Use pointers so we can distinguish between omitted fields (nil) and empty strings ("")
	var body struct {
		Name              *string `json:"name"`
		TargetURL         *string `json:"target_url"`
		TransformerScript *string `json:"transformer_script"`
	}
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		writeError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	// Merge fields if they were provided in the JSON payload
	if body.Name != nil {
		existing.Name = *body.Name
	}
	if body.TargetURL != nil {
		existing.TargetURL = *body.TargetURL
	}
	if body.TransformerScript != nil {
		existing.TransformerScript = *body.TransformerScript
	}

	if existing.TargetURL == "" || existing.Name == "" {
		writeError(w, http.StatusBadRequest, "target_url and name cannot be empty")
		return
	}

	endpoint, err := h.store.UpdateEndpoint(r.Context(), id, existing.Name, existing.TargetURL, existing.TransformerScript)
	if err != nil {
		h.logger.Error("UpdateEndpoint failed", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "failed to update endpoint")
		return
	}

	h.epCache.Store(id, &CachedEndpoint{
		ep:       endpoint,
		cachedAt: time.Now(),
	})

	writeJSON(w, http.StatusOK, endpoint)
}

// DELETE /endpoints/{id}
func (h *Handler) DeleteEndpoint(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}
	if err := h.store.DeleteEndpoint(r.Context(), id); err != nil {
		h.logger.Error("DeleteEndpoint failed", zap.Error(err))
		writeError(w, http.StatusBadGateway, "failed to delete endpoint")
		return
	}
	h.epCache.Delete(id)
	w.WriteHeader(http.StatusNoContent)
}

// GET /endpoints/{id}/requests
func (h *Handler) GetRequests(w http.ResponseWriter, r *http.Request) {
	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}

	requests, err := h.store.GetRequestsByEndpoint(r.Context(), id)
	if err != nil {
		h.logger.Error("GetRequests failed", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "failed to get requests")
		return
	}

	if requests == nil {
		requests = []models.Request{}
	}

	writeJSON(w, http.StatusOK, requests)
}

// POST /hooks/{id} - public, captures incoming webhook
func (h *Handler) CaptureWebhook(w http.ResponseWriter, r *http.Request) {
	status := "500"
	defer func() {
		metrics.IngestRequestsTotal.WithLabelValues(h.ackMode, status).Inc()
	}()

	id, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		status = "400"
		writeError(w, http.StatusBadRequest, "invalid endpoint id")
		return
	}

	// verify endpoint exists
	var endpoint *models.Endpoint
	if cached, ok := h.epCache.Load(id); ok {
		entry := cached.(*CachedEndpoint)
		if time.Since(entry.cachedAt) < time.Minute {
			endpoint = entry.ep
		} else {
			h.epCache.Delete(id)
		}
	}
	if endpoint == nil {
		ep, err := h.store.GetEndpoint(r.Context(), id)
		if err != nil {
			status = "404"
			writeError(w, http.StatusNotFound, "endpoint not found")
			return
		}
		h.epCache.Store(id, &CachedEndpoint{
			ep:       ep,
			cachedAt: time.Now(),
		})
		endpoint = ep
	}

	// extract only the headers that matter — skip noisy client headers
	headers := make(http.Header)
	for _, key := range []string{"Content-Type", "X-Signature", "X-Hub-Signature", "X-Hub-Signature-256", "User-Agent"} {
		if val := r.Header.Get(key); val != "" {
			headers.Set(key, val)
		}
	}

	// limit body size to 100KB to prevent Memory Exhaustion (OOM) DoS
	r.Body = http.MaxBytesReader(w, r.Body, 100*1024)

	// read body
	var bodyStr string
	if r.Body != nil {
		defer r.Body.Close()
		bodyBytes, err := io.ReadAll(r.Body)
		if err != nil {
			h.logger.Error("failed to read body", zap.Error(err))
			writeError(w, http.StatusInternalServerError, "failed to read request body")
			return
		}
		bodyStr = string(bodyBytes)
	}

	// save request
	req := &models.Request{
		ID:         uuid.New(),
		EndpointID: id,
		Method:     r.Method,
		Headers:    headers,
		Body:       bodyStr,
		SourceIP:   r.RemoteAddr,
		ReceivedAt: time.Now(),
	}

	// prepare delivery job - carry request data in-memory to skip DB reads in forwarder
	job := &models.DeliveryJob{
		ID:                     uuid.New(),
		RequestID:              req.ID,
		TargetURL:              endpoint.TargetURL,
		Status:                 models.JobStatusPending,
		Attempts:               0,
		NextAttempt:            time.Now().UTC().Add(15 * time.Second),
		CreatedAt:              time.Now().UTC(),
		InMemMethod:            req.Method,
		InMemHeaders:           headers,
		InMemBody:              bodyStr,
		InMemTransformerScript: endpoint.TransformerScript,
	}

	if h.ackMode == "fast" {
		item := &store.IngestItem{
			Request: req,
			Job:     nil, // failure-only queueing: only written to delivery_jobs if delivery fails
		}
		select {
		case h.ingestCh <- item:
			// fast path: accepted instantly with zero allocations
		default:
			// queue is temporarily full: wait with backpressure before rejecting
			timer := time.NewTimer(500 * time.Millisecond)
			select {
			case h.ingestCh <- item:
				timer.Stop()
			case <-timer.C:
				status = "503"
				writeError(w, http.StatusServiceUnavailable, "system overloaded, try again later")
				return
			case <-r.Context().Done():
				timer.Stop()
				status = "503"
				writeError(w, http.StatusServiceUnavailable, "request cancelled or timed out")
				return
			}
		}
		// In fast mode: dispatch immediately and return 200 OK
		h.queue.Push(*job)
		h.hub.Broadcast(id, req)
		status = "200"
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"status":"captured"}` + "\n"))
		return
	}

	// Durable mode (default): block until batch is committed to durable storage
	resultCh := h.resultPool.Get().(chan error)
	item := &store.IngestItem{
		Request: req,
		Job:     job,
		Result:  resultCh,
	}

	select {
	case h.ingestCh <- item:
	default:
		timer := time.NewTimer(2 * time.Second)
		select {
		case h.ingestCh <- item:
			timer.Stop()
		case <-timer.C:
			h.resultPool.Put(resultCh)
			status = "503"
			writeError(w, http.StatusServiceUnavailable, "system overloaded, try again later")
			return
		case <-r.Context().Done():
			timer.Stop()
			h.resultPool.Put(resultCh)
			status = "503"
			writeError(w, http.StatusServiceUnavailable, "request cancelled or timed out")
			return
		}
	}

	select {
	case err := <-resultCh:
		h.resultPool.Put(resultCh)
		if err != nil {
			h.logger.Error("durable batch ingest failed", zap.Error(err))
			writeError(w, http.StatusInternalServerError, "failed to durably record webhook")
			return
		}
	case <-r.Context().Done():
		h.resultPool.Put(resultCh)
		status = "503"
		writeError(w, http.StatusServiceUnavailable, "request cancelled or timed out")
		return
	}

	// Dispatch for delivery ONLY after batch commit has succeeded
	job.Persisted = true
	h.queue.Push(*job)
	h.hub.Broadcast(id, req)
	status = "200"
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusOK)
	_, _ = w.Write([]byte(`{"status":"captured"}` + "\n"))
}

// POST /endpoints/{id}/replay/{request_id}
func (h *Handler) ReplayRequest(w http.ResponseWriter, r *http.Request) {
	requestID, err := uuid.Parse(chi.URLParam(r, "request_id"))
	if err != nil {
		writeError(w, http.StatusBadRequest, "invalid request_id")
		return
	}
	req, err := h.store.GetRequest(r.Context(), requestID)
	if err != nil {
		h.logger.Error("GetRequest failed", zap.Error(err))
		writeError(w, http.StatusNotFound, "endpoint not found")
		return
	}
	endpoint, err := h.store.GetEndpoint(r.Context(), req.EndpointID)
	if err != nil {
		h.logger.Error("GetEndpoint failed", zap.Error(err))
		writeError(w, http.StatusBadGateway, "failed to get endpoint")
		return
	}
	// create a new delivery job for replay
	if _, err := h.store.CreateDeliveryJob(r.Context(), req.ID, endpoint.TargetURL); err != nil {
		h.logger.Error("CreateDeliveryJob failed", zap.Error(err))
		writeError(w, http.StatusInternalServerError, "failed to create delivery job")
		return
	}

	writeJSON(w, http.StatusOK, map[string]string{"status": "queued for replay"})
}
