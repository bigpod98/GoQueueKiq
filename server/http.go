package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Handler serves the HTTP API.
type Handler struct {
	engine      *Engine
	credentials *Credentials
	log         *slog.Logger
	bodyLimit   int64
	mux         *http.ServeMux
	authLogMu   sync.Mutex
	authLogNext time.Time
}

// NewHandler creates the API handler.
func NewHandler(engine *Engine, credentials *Credentials, log *slog.Logger) *Handler {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	h := &Handler{engine: engine, credentials: credentials, log: log, bodyLimit: int64(engine.config.ArgsLimit) + 64<<10, mux: http.NewServeMux()}
	h.mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusNoContent) })
	h.mux.HandleFunc("GET /readyz", h.ready)
	h.mux.HandleFunc("GET /metrics", h.auth(RoleMetrics, global(h.metrics)))

	h.mux.HandleFunc("POST /v1/jobs", h.auth(RoleProducer, h.enqueue))
	h.mux.HandleFunc("GET /v1/jobs", h.auth(RoleProducer, h.list))
	h.mux.HandleFunc("GET /v1/jobs/by-unique-key", h.auth(RoleProducer, h.byUniqueKey))
	h.mux.HandleFunc("GET /v1/jobs/{id}", h.auth(RoleProducer, h.get))
	h.mux.HandleFunc("POST /v1/jobs/{id}/cancel", h.auth(RoleProducer, h.updateJob(engine.Cancel)))
	h.mux.HandleFunc("POST /v1/jobs/{id}/retry", h.auth(RoleAdmin, h.updateJob(engine.Retry)))
	h.mux.HandleFunc("DELETE /v1/jobs/{id}", h.auth(RoleAdmin, h.delete))

	h.mux.HandleFunc("POST /v1/fetch", h.auth(RoleWorker, h.fetch))
	h.mux.HandleFunc("POST /v1/jobs/{id}/leases/{lease}/heartbeat", h.auth(RoleWorker, h.heartbeat))
	h.mux.HandleFunc("POST /v1/jobs/{id}/leases/{lease}/complete", h.auth(RoleWorker, h.complete))
	h.mux.HandleFunc("POST /v1/jobs/{id}/leases/{lease}/fail", h.auth(RoleWorker, h.fail))
	h.mux.HandleFunc("POST /v1/jobs/{id}/leases/{lease}/defer", h.auth(RoleWorker, h.deferJob))

	h.mux.HandleFunc("GET /v1/schedules", h.auth(RoleAdmin, global(h.schedules)))
	h.mux.HandleFunc("POST /v1/schedules", h.auth(RoleAdmin, global(h.registerSchedule)))
	h.mux.HandleFunc("POST /v1/schedules/{name}/pause", h.auth(RoleAdmin, global(h.scheduleAction(engine.PauseSchedule))))
	h.mux.HandleFunc("POST /v1/schedules/{name}/resume", h.auth(RoleAdmin, global(h.scheduleAction(engine.ResumeSchedule))))
	h.mux.HandleFunc("POST /v1/schedules/{name}/run", h.auth(RoleAdmin, global(h.scheduleAction(engine.RunSchedule))))
	h.mux.HandleFunc("DELETE /v1/schedules/{name}", h.auth(RoleAdmin, global(h.removeSchedule)))

	h.mux.HandleFunc("GET /v1/queues", h.auth(RoleAdmin, global(h.queues)))
	h.mux.HandleFunc("GET /v1/queues/{name}", h.auth(RoleAdmin, h.queue))
	h.mux.HandleFunc("POST /v1/queues/{name}/pause", h.auth(RoleAdmin, h.pauseQueue))
	h.mux.HandleFunc("POST /v1/queues/{name}/resume", h.auth(RoleAdmin, h.resumeQueue))
	h.mux.HandleFunc("GET /v1/stats", h.auth(RoleAdmin, global(h.stats)))
	h.mux.HandleFunc("GET /v1/workers", h.auth(RoleAdmin, global(h.workers)))
	return h
}

func (h *Handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	h.mux.ServeHTTP(w, r)
}

type authedHandler func(http.ResponseWriter, *http.Request, *Credential)

func (h *Handler) auth(role Role, next authedHandler) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		scheme, token, ok := strings.Cut(r.Header.Get("Authorization"), " ")
		credential := h.credentials.Authenticate(token)
		if !ok || !strings.EqualFold(scheme, "Bearer") || strings.ContainsAny(token, " \t\r\n") || credential == nil {
			h.logAuthenticationFailure(r)
			w.Header().Set("WWW-Authenticate", "Bearer")
			writeError(w, http.StatusUnauthorized, kiq.CodeUnauthorized, "")
			return
		}
		if !credential.Has(role) {
			writeError(w, http.StatusForbidden, kiq.CodeForbidden, "")
			return
		}
		next(w, r, credential)
	}
}

// RequireAdmin serves next only to admins with access to every queue, for
// pages that people open in a browser. They sign in with HTTP Basic
// authentication: the credential ID is the user name and its token the
// password. Escape colons in the ID as %3A. To get the verified ID, apply
// url.PathUnescape to the user name from Request.BasicAuth. Browsers
// attach these credentials to requests from other sites too, so next must
// protect its changes against cross-site request forgery.
func (h *Handler) RequireAdmin(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		username, token, _ := r.BasicAuth()
		id, err := url.PathUnescape(username)
		credential := h.credentials.Authenticate(token)
		signedIn := err == nil && credential != nil && credential.ID == id
		if signedIn && credential.Has(RoleAdmin) && !credential.Restricted() {
			next.ServeHTTP(w, r)
			return
		}
		w.Header().Set("Cache-Control", "no-store")
		if signedIn {
			http.Error(w, "This credential needs the admin role and access to every queue.", http.StatusForbidden)
			return
		}
		// A browser first asks without credentials to learn that it needs
		// them, which is no failure.
		if r.Header.Get("Authorization") != "" {
			h.logAuthenticationFailure(r)
		}
		w.Header().Set("WWW-Authenticate", `Basic realm="GoQueueKiq", charset="UTF-8"`)
		http.Error(w, "Sign in with a credential ID and its token.", http.StatusUnauthorized)
	})
}

const authLogInterval = time.Minute

// logAuthenticationFailure samples globally rather than keeping attacker-keyed
// state. Holding the lock through logging bounds concurrent writes; TryLock
// lets other rejected requests proceed even when the log sink is blocked.
func (h *Handler) logAuthenticationFailure(r *http.Request) {
	if !h.authLogMu.TryLock() {
		return
	}
	defer h.authLogMu.Unlock()
	now := time.Now()
	if now.Before(h.authLogNext) {
		return
	}
	h.authLogNext = now.Add(authLogInterval)
	peer := "unknown"
	// RemoteAddr comes from the socket, never Forwarded or X-Forwarded-For.
	// Parse only bounded IP literals so custom transports/middleware cannot
	// inject arbitrary text or credentials into this field.
	if len(r.RemoteAddr) <= 128 {
		if addr, err := netip.ParseAddrPort(r.RemoteAddr); err == nil {
			peer = addr.Addr().Unmap().WithZone("").String()
		}
	}
	h.log.Warn("authentication failed", "route", r.Pattern, "peer", peer)
}

// global protects data that cannot be attributed completely to individual queues,
// including lifetime counters and worker descriptions spanning several queues.
func global(next authedHandler) authedHandler {
	return func(w http.ResponseWriter, r *http.Request, credential *Credential) {
		if credential.Restricted() {
			writeError(w, http.StatusForbidden, kiq.CodeForbidden, "unrestricted queue access required")
			return
		}
		next(w, r, credential)
	}
}

func writeJSON(w http.ResponseWriter, status int, body any) {
	data, err := json.Marshal(body)
	if err != nil {
		status = http.StatusServiceUnavailable
		data = []byte(`{"error":"` + kiq.CodeUnavailable + `"}`)
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(data, '\n'))
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, kiq.ErrorResponse{Error: code, Message: message})
}

// fault writes the response for an engine or backend error.
func (h *Handler) fault(w http.ResponseWriter, r *http.Request, err error) {
	failure := apiError(err)
	if failure.Code == kiq.CodeUnavailable && !contextInterrupted(r.Context(), err) &&
		!(r.Pattern == "POST /v1/fetch" && contextInterrupted(h.engine.fetchCtx, err)) {
		h.log.Error("request failed", "route", r.Pattern, "error", redactLease(err.Error(), r.PathValue("lease")))
	}
	writeError(w, failure.Status, failure.Code, failure.Message)
}

// decode reads a JSON body, rejecting unknown fields and trailing data.
func (h *Handler) decode(w http.ResponseWriter, r *http.Request, into any) bool {
	data, err := io.ReadAll(http.MaxBytesReader(w, r.Body, h.bodyLimit))
	if err != nil {
		var tooLarge *http.MaxBytesError
		if errors.As(err, &tooLarge) {
			writeError(w, http.StatusRequestEntityTooLarge, kiq.CodeInvalidRequest, "body too large")
		} else {
			writeError(w, http.StatusBadRequest, kiq.CodeInvalidRequest, "could not read request body")
		}
		return false
	}
	// encoding/json silently replaces invalid bytes in strings, which
	// could turn distinct unique keys into the same printable key.
	if !utf8.Valid(data) {
		writeError(w, http.StatusBadRequest, kiq.CodeInvalidRequest, "body must be valid UTF-8")
		return false
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.DisallowUnknownFields()
	if err := decoder.Decode(into); err != nil {
		writeError(w, http.StatusBadRequest, kiq.CodeInvalidRequest, err.Error())
		return false
	}
	if err := decoder.Decode(new(any)); err != io.EOF {
		writeError(w, http.StatusBadRequest, kiq.CodeInvalidRequest, "trailing data after JSON body")
		return false
	}
	return true
}

func (h *Handler) decodeEmptyObject(w http.ResponseWriter, r *http.Request) bool {
	var request map[string]json.RawMessage
	if !h.decode(w, r, &request) {
		return false
	}
	if request == nil || len(request) != 0 {
		writeError(w, http.StatusBadRequest, kiq.CodeInvalidRequest, "body must be an empty object")
		return false
	}
	return true
}

func (h *Handler) ready(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
	defer cancel()
	if err := h.engine.Ping(ctx); err != nil {
		if !contextInterrupted(r.Context(), err) {
			h.log.Warn("backend not ready", "error", err)
		}
		writeError(w, http.StatusServiceUnavailable, kiq.CodeUnavailable, "")
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

// enqueueKey keeps encoding/json from silently replacing an unpaired UTF-16
// surrogate with U+FFFD. Only the key needs this check. Args retain raw JSON.
type enqueueKey string

func (key *enqueueKey) UnmarshalJSON(raw []byte) error {
	if err := json.Unmarshal(raw, (*string)(key)); err != nil {
		return err
	}
	if !strings.ContainsRune(string(*key), utf8.RuneError) {
		return nil
	}
	// The JSON decoder has already checked the syntax of each escape.
	// Skip escaped backslashes so literal text like "\\ud800" stays valid.
	for {
		i := bytes.IndexByte(raw, '\\')
		if i < 0 {
			return nil
		}
		raw = raw[i:]
		if raw[1] != 'u' {
			raw = raw[2:]
			continue
		}
		first, _ := strconv.ParseUint(string(raw[2:6]), 16, 16)
		raw = raw[6:]
		if !utf16.IsSurrogate(rune(first)) {
			continue
		}
		if bytes.HasPrefix(raw, []byte("\\u")) {
			second, _ := strconv.ParseUint(string(raw[2:6]), 16, 16)
			if utf16.DecodeRune(rune(first), rune(second)) != utf8.RuneError {
				raw = raw[6:]
				continue
			}
		}
		return errors.New("uniqueKey contains an unpaired surrogate")
	}
}

func (h *Handler) enqueue(w http.ResponseWriter, r *http.Request, credential *Credential) {
	var request struct {
		kiq.EnqueueRequest
		Key enqueueKey `json:"uniqueKey"`
	}
	if !h.decode(w, r, &request) {
		return
	}
	if !credential.Allows(request.Queue) {
		writeError(w, http.StatusForbidden, kiq.CodeForbidden, "")
		return
	}
	request.UniqueKey = string(request.Key)
	response, err := h.engine.Enqueue(r.Context(), request.EnqueueRequest)
	if !h.visible(w, r, credential, response.Job, err) {
		return
	}
	status := http.StatusOK
	if response.Created {
		status = http.StatusCreated
	}
	writeJSON(w, status, response)
}

// visible returns the job if the credential may see its queue; other
// queues' jobs are reported as missing.
func (h *Handler) visible(w http.ResponseWriter, r *http.Request, credential *Credential, job kiq.Job, err error) bool {
	if err == nil && !credential.Allows(job.Queue) {
		err = backend.ErrNotFound
	}
	if err != nil {
		h.fault(w, r, err)
		return false
	}
	return true
}

func (h *Handler) get(w http.ResponseWriter, r *http.Request, credential *Credential) {
	job, err := h.engine.Get(r.Context(), r.PathValue("id"))
	if h.visible(w, r, credential, job, err) {
		writeJSON(w, http.StatusOK, job)
	}
}

func (h *Handler) byUniqueKey(w http.ResponseWriter, r *http.Request, credential *Credential) {
	job, err := h.engine.GetByUniqueKey(r.Context(), r.URL.Query().Get("key"))
	if h.visible(w, r, credential, job, err) {
		writeJSON(w, http.StatusOK, job)
	}
}

func (h *Handler) list(w http.ResponseWriter, r *http.Request, credential *Credential) {
	values := r.URL.Query()
	query := backend.ListQuery{State: kiq.State(values.Get("state")), Queue: values.Get("queue"), Cursor: values.Get("cursor")}
	if raw := values.Get("limit"); raw != "" {
		limit, err := strconv.Atoi(raw)
		if err != nil {
			writeError(w, http.StatusBadRequest, kiq.CodeInvalidRequest, "limit must be a number")
			return
		}
		query.Limit = limit
	}
	if credential.Restricted() && (query.Queue == "" || !credential.Allows(query.Queue)) {
		writeError(w, http.StatusForbidden, kiq.CodeForbidden, "this credential must list one of its queues")
		return
	}
	list, err := h.engine.List(r.Context(), query)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, list)
}

// jobAction checks the job's queue before acting on it.
func (h *Handler) jobAction(w http.ResponseWriter, r *http.Request, credential *Credential) (string, bool) {
	id := r.PathValue("id")
	if !credential.Restricted() {
		return id, true
	}
	job, err := h.engine.Get(r.Context(), id)
	return id, h.visible(w, r, credential, job, err)
}

func (h *Handler) updateJob(action func(context.Context, string) (kiq.Job, error)) authedHandler {
	return func(w http.ResponseWriter, r *http.Request, credential *Credential) {
		id, ok := h.jobAction(w, r, credential)
		if !ok || !h.decodeEmptyObject(w, r) {
			return
		}
		job, err := action(r.Context(), id)
		if err != nil {
			h.fault(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, job)
	}
}

func (h *Handler) delete(w http.ResponseWriter, r *http.Request, credential *Credential) {
	id, ok := h.jobAction(w, r, credential)
	if !ok {
		return
	}
	if err := h.engine.Delete(r.Context(), id); err != nil {
		h.fault(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) fetch(w http.ResponseWriter, r *http.Request, credential *Credential) {
	var request kiq.FetchRequest
	if !h.decode(w, r, &request) {
		return
	}
	for _, queue := range request.Queues {
		if !credential.Allows(queue) {
			writeError(w, http.StatusForbidden, kiq.CodeForbidden, fmt.Sprintf("queue %q is not allowed", queue))
			return
		}
	}
	lease, err := h.engine.Fetch(r.Context(), credential.ID, request)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	// A successful long poll with no matching job finds nothing.
	if lease == nil {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	writeJSON(w, http.StatusOK, lease)
}

// leaseRef binds a lease operation to the credential that holds the lease.
func leaseRef(r *http.Request, credential *Credential) backend.LeaseRef {
	return backend.LeaseRef{JobID: r.PathValue("id"), LeaseID: r.PathValue("lease"), WorkerID: credential.ID}
}

func (h *Handler) heartbeat(w http.ResponseWriter, r *http.Request, credential *Credential) {
	var request kiq.HeartbeatRequest
	if !h.decode(w, r, &request) {
		return
	}
	response, err := h.engine.Heartbeat(r.Context(), leaseRef(r, credential), request)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, response)
}

func (h *Handler) complete(w http.ResponseWriter, r *http.Request, credential *Credential) {
	if !h.decodeEmptyObject(w, r) {
		return
	}
	if err := h.engine.Complete(r.Context(), leaseRef(r, credential)); err != nil {
		h.fault(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) fail(w http.ResponseWriter, r *http.Request, credential *Credential) {
	var request kiq.FailRequest
	if !h.decode(w, r, &request) {
		return
	}
	state, err := h.engine.Fail(r.Context(), leaseRef(r, credential), request)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, kiq.FailResponse{State: state})
}

func (h *Handler) deferJob(w http.ResponseWriter, r *http.Request, credential *Credential) {
	var request kiq.DeferRequest
	if !h.decode(w, r, &request) {
		return
	}
	state, err := h.engine.Defer(r.Context(), leaseRef(r, credential), request)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, kiq.DeferResponse{State: state})
}

func (h *Handler) schedules(w http.ResponseWriter, r *http.Request, _ *Credential) {
	list, err := h.engine.Schedules(r.Context())
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, kiq.SchedulesResponse{Schedules: list})
}

func (h *Handler) registerSchedule(w http.ResponseWriter, r *http.Request, _ *Credential) {
	var req kiq.ScheduleRequest
	if !h.decode(w, r, &req) {
		return
	}
	s, err := h.engine.RegisterSchedule(r.Context(), req)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, s)
}

func (h *Handler) scheduleAction(action func(context.Context, string) (kiq.Schedule, error)) authedHandler {
	return func(w http.ResponseWriter, r *http.Request, _ *Credential) {
		if !h.decodeEmptyObject(w, r) {
			return
		}
		s, err := action(r.Context(), r.PathValue("name"))
		if err != nil {
			h.fault(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, s)
	}
}

func (h *Handler) removeSchedule(w http.ResponseWriter, r *http.Request, _ *Credential) {
	if err := h.engine.RemoveSchedule(r.Context(), r.PathValue("name")); err != nil {
		h.fault(w, r, err)
		return
	}
	w.WriteHeader(http.StatusNoContent)
}

func (h *Handler) queues(w http.ResponseWriter, r *http.Request, _ *Credential) {
	queues, err := h.engine.Queues(r.Context())
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, kiq.QueuesResponse{Queues: queues})
}

// queueAction checks that the credential may use the queue in the path.
func queueAction(w http.ResponseWriter, r *http.Request, credential *Credential) (string, bool) {
	name := r.PathValue("name")
	if !credential.Allows(name) {
		writeError(w, http.StatusForbidden, kiq.CodeForbidden, fmt.Sprintf("queue %q is not allowed", name))
		return "", false
	}
	return name, true
}

func (h *Handler) queue(w http.ResponseWriter, r *http.Request, credential *Credential) {
	name, ok := queueAction(w, r, credential)
	if !ok {
		return
	}
	stats, err := h.engine.Queue(r.Context(), name)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (h *Handler) pauseQueue(w http.ResponseWriter, r *http.Request, credential *Credential) {
	h.setPaused(w, r, credential, true)
}

func (h *Handler) resumeQueue(w http.ResponseWriter, r *http.Request, credential *Credential) {
	h.setPaused(w, r, credential, false)
}

func (h *Handler) setPaused(w http.ResponseWriter, r *http.Request, credential *Credential, pause bool) {
	name, ok := queueAction(w, r, credential)
	if !ok {
		return
	}
	if !h.decodeEmptyObject(w, r) {
		return
	}
	action, change := h.engine.ResumeQueue, "queue resumed"
	if pause {
		action, change = h.engine.PauseQueue, "queue paused"
	}
	stats, err := action(r.Context(), name)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	h.log.Info(change, "queue", name, "credential", credential.ID)
	writeJSON(w, http.StatusOK, stats)
}

func (h *Handler) stats(w http.ResponseWriter, r *http.Request, _ *Credential) {
	stats, err := h.engine.Stats(r.Context())
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, stats)
}

func (h *Handler) workers(w http.ResponseWriter, r *http.Request, _ *Credential) {
	workers, err := h.engine.Workers(r.Context())
	if err != nil {
		h.fault(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, kiq.WorkersResponse{Workers: workers})
}

// metrics writes the Prometheus text exposition format.
func (h *Handler) metrics(w http.ResponseWriter, r *http.Request, _ *Credential) {
	ctx := r.Context()
	stats, err := h.engine.Stats(ctx)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	queues, err := h.engine.Queues(ctx)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	workers, err := h.engine.Workers(ctx)
	if err != nil {
		h.fault(w, r, err)
		return
	}
	var out bytes.Buffer
	family := func(name, kind, help string) {
		fmt.Fprintf(&out, "# HELP %s %s\n# TYPE %s %s\n", name, help, name, kind)
	}
	family("kiq_jobs", "gauge", "Jobs by state.")
	for _, state := range kiq.States {
		fmt.Fprintf(&out, "kiq_jobs{state=%q} %d\n", state, stats.States[state])
	}
	family("kiq_processed_total", "counter", "Attempts finished, successfully or not.")
	fmt.Fprintf(&out, "kiq_processed_total %d\n", stats.Processed)
	family("kiq_failed_total", "counter", "Attempts that failed.")
	fmt.Fprintf(&out, "kiq_failed_total %d\n", stats.Failed)
	family("kiq_deferred_total", "counter", "Deferrals: jobs handed back before processing started.")
	fmt.Fprintf(&out, "kiq_deferred_total %d\n", stats.Deferred)
	family("kiq_quarantined_jobs", "gauge", "Damaged job records currently set aside for operator inspection.")
	fmt.Fprintf(&out, "kiq_quarantined_jobs %d\n", stats.Quarantined)
	family("kiq_queue_pending", "gauge", "Ready jobs per queue.")
	for _, queue := range queues {
		fmt.Fprintf(&out, "kiq_queue_pending{queue=%q} %d\n", queue.Name, queue.Pending)
	}
	family("kiq_queue_latency_seconds", "gauge", "Wait of the oldest ready job per queue.")
	for _, queue := range queues {
		fmt.Fprintf(&out, "kiq_queue_latency_seconds{queue=%q} %g\n", queue.Name, queue.LatencySeconds)
	}
	family("kiq_queue_paused", "gauge", "Whether a queue is paused (1) and issues no new leases, or not (0).")
	for _, queue := range queues {
		paused := 0
		if queue.Paused {
			paused = 1
		}
		fmt.Fprintf(&out, "kiq_queue_paused{queue=%q} %d\n", queue.Name, paused)
	}
	family("kiq_workers", "gauge", "Workers seen recently.")
	fmt.Fprintf(&out, "kiq_workers %d\n", len(workers))
	w.Header().Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	_, _ = w.Write(out.Bytes())
}
