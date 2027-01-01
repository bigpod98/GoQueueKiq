// Package dashboard serves an optional web interface for operators of an
// engine: job counts, queues, jobs, schedules and workers. It needs no JavaScript and no external assets.
//
// The handler performs no authentication. Wrap it in the application's own,
// and mount it under any path with http.StripPrefix:
//
//	mux.Handle("/admin/jobs/", http.StripPrefix("/admin/jobs",
//		requireAdmin(dashboard.New(engine, dashboard.Options{}))))
//
// Everyone who passes that check sees every queue. See docs/dashboard.md.
package dashboard

import (
	"cmp"
	"context"
	"errors"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

// Action names a change an operator can make.
type Action string

const (
	ActionPause          Action = "pause"
	ActionResume         Action = "resume"
	ActionCancel         Action = "cancel"
	ActionRetry          Action = "retry"
	ActionDelete         Action = "delete"
	ActionSchedulePause  Action = "schedule-pause"
	ActionScheduleResume Action = "schedule-resume"
	ActionScheduleRun    Action = "schedule-run"
)

// Change describes one change to a queue, job or schedule.
type Change struct {
	Action Action
	// Queue is the queue to pause or resume, or the job's queue.
	// It is empty for schedules, which can move between queues.
	Queue string
	// Job is the job to change as it was read beforehand, without
	// redaction. It is nil for queue and schedule actions.
	Job *kiq.Job
	// Schedule is the deployment-wide schedule name for schedule actions.
	Schedule string
}

// Options configures the dashboard. The zero value shows everything and
// allows every change. Hooks may be called concurrently, and they receive
// the request so that they can use what the application's own middleware
// stored in its context.
type Options struct {
	// ReadOnly offers no changes and refuses every attempt to make one.
	ReadOnly bool
	// Authorize reports whether the request may make the change; nil allows
	// all. It runs before every change, and also while rendering a page to
	// decide which buttons to show, so it must be cheap and free of side
	// effects. It is not called in read-only mode.
	Authorize func(r *http.Request, change Change) bool
	// Changed is called after the engine accepts a request, for example to
	// write an audit record. This includes successful no-ops such as
	// cancelling a job that has already finished.
	Changed func(r *http.Request, change Change)
	// Titles returns display titles by job ID, for applications whose job
	// types say little. It is called once per page with all of its jobs, so
	// one query can serve them. Jobs without a title show their type. The
	// jobs are not redacted; a title is shown as it is returned.
	Titles func(r *http.Request, jobs []kiq.Job) map[string]string
	// Redact edits a job before it is shown, in lists as well as on its own
	// page. Args hold whatever producers enqueued, and a worker's error,
	// deferral, and progress messages often quote it. Cleared args, unique
	// keys, and messages are shown as hidden. HideData clears them all.
	Redact func(r *http.Request, job *kiq.Job)
}

// HideData is a Redact hook that withholds all data supplied by producers and
// handlers: args, the unique key, and error, deferral, and progress messages.
// Error and deferral codes remain.
func HideData(_ *http.Request, job *kiq.Job) {
	job.Args = nil
	job.UniqueKey = ""
	if job.LastError != nil {
		job.LastError.Message = ""
	}
	if job.LastDeferral != nil {
		job.LastDeferral.Message = ""
	}
	if job.Progress != nil {
		job.Progress.Message = ""
	}
}

type handler struct {
	client  *server.LocalClient
	options Options
	origin  http.CrossOriginProtection
}

// New returns a handler for an engine. It panics when the engine is nil or
// has no backend. The engine logs backend failures to its configured log;
// pages never show their details.
func New(engine *server.Engine, options Options) http.Handler {
	// The local client applies request timeouts, removes lease credentials
	// from jobs, and maps engine errors. It never fetches, so its worker ID
	// only names the dashboard in the engine's log.
	local, err := server.NewLocalClient(engine, "dashboard")
	if err != nil {
		panic("dashboard: " + err.Error())
	}
	return &handler{client: local, options: options}
}

// The pages need one stylesheet and one image, both served by this handler.
// html/template escapes job data; this policy stops anything that slips by.
const contentPolicy = "default-src 'none'; style-src 'self'; img-src 'self'; form-action 'self'; base-uri 'none'; frame-ancestors 'none'"

func (h *handler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	header := w.Header()
	header.Set("Content-Security-Policy", contentPolicy)
	header.Set("X-Content-Type-Options", "nosniff")
	header.Set("X-Frame-Options", "DENY")
	// Paths hold job IDs. A stricter policy would make browsers send
	// "Origin: null" with forms, which looks like a cross-origin request.
	header.Set("Referrer-Policy", "same-origin")
	header.Set("Cache-Control", "no-store")

	escaped := r.URL.EscapedPath()
	if escaped == "" && addSlash(w, r) {
		return
	}
	// Split before unescaping, as browsers do to resolve relative links. An
	// http.ServeMux would not do here: it redirects to absolute paths, which
	// lack the prefix this handler is mounted under.
	path := strings.Split(strings.TrimPrefix(escaped, "/"), "/")
	for i, segment := range path {
		path[i], _ = url.PathUnescape(segment) // valid: it came from a parsed URL
	}
	p := &page{Root: cmp.Or(strings.Repeat("../", len(path)-1), "./"), Now: time.Now().UTC(), ReadOnly: h.options.ReadOnly}

	if len(path) == 3 {
		action := Action(path[2])
		switch {
		case path[0] == "schedules" && (path[2] == "pause" || path[2] == "resume" || path[2] == "run"):
			if h.method(w, p, r, http.MethodPost) {
				h.change(w, r, p, Action("schedule-"+path[2]), path[1])
			}
			return
		case path[0] == "queues" && (action == ActionPause || action == ActionResume),
			path[0] == "jobs" && (action == ActionCancel || action == ActionRetry || action == ActionDelete):
			if h.method(w, p, r, http.MethodPost) {
				h.change(w, r, p, action, path[1])
			}
			return
		}
	}
	var view func(http.ResponseWriter, *http.Request, *page)
	switch {
	case len(path) == 1 && path[0] == "":
		view = h.overview
	case len(path) == 1 && path[0] == "queues":
		view = h.queues
	case len(path) == 1 && path[0] == "schedules":
		view = h.schedules
	case len(path) == 1 && path[0] == "jobs":
		view = h.jobs
	case len(path) == 1 && path[0] == "workers":
		view = h.workers
	case len(path) == 2 && path[0] == "jobs" && path[1] != "":
		view = func(w http.ResponseWriter, r *http.Request, p *page) { h.job(w, r, p, path[1]) }
	case len(path) == 2 && path[0] == "assets" && assets[path[1]] != nil:
		view = func(w http.ResponseWriter, r *http.Request, _ *page) { assets[path[1]].serve(w, r) }
	default:
		p.fail(w, http.StatusNotFound, "Page not found", "The dashboard has no page at this address.")
		return
	}
	if h.method(w, p, r, http.MethodGet, http.MethodHead) {
		view(w, r, p)
	}
}

// addSlash redirects the mount path to the same path with a trailing slash,
// without which relative links resolve one level too high. Stripping a prefix
// that itself ends in a slash also leaves an empty path, which needs none.
func addSlash(w http.ResponseWriter, r *http.Request) bool {
	full, err := url.ParseRequestURI(r.RequestURI)
	if err != nil {
		return false
	}
	path := full.EscapedPath()
	name := path[strings.LastIndexByte(path, '/')+1:]
	if name == "" {
		return false
	}
	redirect(w, http.StatusTemporaryRedirect, "./"+name+"/")
	return true
}

// redirect sends a relative location. http.Redirect would resolve it against
// the stripped path and lose the mount prefix.
func redirect(w http.ResponseWriter, status int, location string) {
	w.Header().Set("Location", location)
	w.WriteHeader(status)
}

func (h *handler) method(w http.ResponseWriter, p *page, r *http.Request, allowed ...string) bool {
	if slices.Contains(allowed, r.Method) {
		return true
	}
	w.Header().Set("Allow", strings.Join(allowed, ", "))
	p.fail(w, http.StatusMethodNotAllowed, "Method not allowed", "Nothing was changed.")
	return false
}

// fault shows an engine error. Backend diagnostics can quote stored data, so
// only the engine's log has them.
func (h *handler) fault(w http.ResponseWriter, r *http.Request, p *page, err error) {
	failure := &client.Error{Status: http.StatusServiceUnavailable}
	_ = errors.As(err, &failure)
	title, detail := "Queue storage is unavailable", "Try again shortly. The application's log has the details."
	if r.Method == http.MethodPost {
		detail = "The change may or may not have been applied. Check the current state before you repeat it."
	}
	switch failure.Code {
	case kiq.CodeNotFound:
		title, detail = "Job not found", "It may have been deleted, or removed at the end of its retention period."
		if p.Section == "schedules" {
			title, detail = "Schedule not found", "It may have been removed since this page was opened."
		}
	case kiq.CodeScheduleBusy:
		title, detail = "Job still unfinished", "This schedule does not allow overlap. Wait for the previous job to finish."
	case kiq.CodeScheduleChanged:
		title, detail = "Schedule changed", "Check the latest run before trying again."
	case kiq.CodeInvalidRequest:
		title, detail = "Invalid request", failure.Message
	case kiq.CodeNotRetryable:
		title, detail = "This job cannot be retried", "Only dead and cancelled jobs can be retried, and its state has changed."
	case kiq.CodeNotTerminal:
		title, detail = "This job cannot be deleted", "Only finished jobs can be deleted, and its state has changed."
	case kiq.CodeUniqueConflict:
		title, detail = "This job cannot be retried", "Another unfinished job holds its unique key."
	}
	p.fail(w, failure.Status, title, detail)
}

func (h *handler) allowed(r *http.Request, change Change) bool {
	return !h.options.ReadOnly && (h.options.Authorize == nil || h.options.Authorize(r, change))
}

func (h *handler) overview(w http.ResponseWriter, r *http.Request, p *page) {
	stats, err := h.client.Stats(r.Context())
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	queues, err := h.client.Queues(r.Context())
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	slices.SortStableFunc(queues, func(a, b kiq.QueueStats) int { return cmp.Compare(b.LatencySeconds, a.LatencySeconds) })
	const shown = 10
	p.Title, p.Section = "Overview", "overview"
	p.render(w, http.StatusOK, "overview", struct {
		Stats  kiq.Stats
		States []kiq.State
		Queues []kiq.QueueStats
		Known  int
	}{stats, kiq.States, queues[:min(shown, len(queues))], len(queues)})
}

func (h *handler) queues(w http.ResponseWriter, r *http.Request, p *page) {
	queues, err := h.client.Queues(r.Context())
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	type row struct {
		kiq.QueueStats
		Action Action // empty when no change is allowed
	}
	rows := make([]row, len(queues))
	for i, queue := range queues {
		action := ActionPause
		if queue.Paused {
			action = ActionResume
		}
		rows[i].QueueStats = queue
		if h.allowed(r, Change{Action: action, Queue: queue.Name}) {
			rows[i].Action = action
			p.addToken(w, r)
		}
	}
	p.Title, p.Section, p.Notice = "Queues", "queues", notices[r.URL.Query().Get("notice")]
	p.render(w, http.StatusOK, "queues", rows)
}

func (h *handler) schedules(w http.ResponseWriter, r *http.Request, p *page) {
	list, err := h.client.Schedules(r.Context())
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	type row struct {
		kiq.Schedule
		CanToggle, CanRun bool
	}
	rows := make([]row, len(list))
	for i, schedule := range list {
		action := ActionSchedulePause
		if schedule.Paused {
			action = ActionScheduleResume
		}
		rows[i] = row{
			Schedule:  schedule,
			CanToggle: h.allowed(r, Change{Action: action, Schedule: schedule.Name}),
			CanRun:    h.allowed(r, Change{Action: ActionScheduleRun, Schedule: schedule.Name}),
		}
		if rows[i].CanToggle || rows[i].CanRun {
			p.addToken(w, r)
		}
	}
	p.Title, p.Section, p.Notice = "Recurring jobs", "schedules", notices[r.URL.Query().Get("notice")]
	p.render(w, http.StatusOK, "schedules", rows)
}

func (h *handler) jobs(w http.ResponseWriter, r *http.Request, p *page) {
	query := r.URL.Query()
	state, queue, cursor := kiq.State(query.Get("state")), query.Get("queue"), query.Get("cursor")
	if state == "" {
		state = kiq.StateActive
	}
	list, err := h.client.List(r.Context(), client.ListOptions{State: state, Queue: queue, Cursor: cursor})
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	// The counts cover all queues, so they would mislead beside a filter.
	var counts map[kiq.State]int64
	if queue == "" {
		stats, err := h.client.Stats(r.Context())
		if err != nil {
			h.fault(w, r, p, err)
			return
		}
		counts = stats.States
	}
	p.Title, p.Section, p.Notice = stateLabel(state)+" jobs", "jobs", notices[query.Get("notice")]
	p.render(w, http.StatusOK, "jobs", struct {
		State         kiq.State
		Queue, Cursor string
		States        []kiq.State
		Counts        map[kiq.State]int64
		Jobs          []jobView
		Next          string
	}{state, queue, cursor, kiq.States, counts, h.present(r, list.Jobs), list.NextCursor})
}

func (h *handler) job(w http.ResponseWriter, r *http.Request, p *page, id string) {
	job, err := h.client.Get(r.Context(), id)
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	var offered, actions []Action
	switch {
	case job.State == kiq.StateDead || job.State == kiq.StateCancelled:
		offered = []Action{ActionRetry, ActionDelete}
	case job.State.Terminal():
		offered = []Action{ActionDelete}
	case !job.CancelRequested:
		offered = []Action{ActionCancel}
	}
	for _, action := range offered {
		subject := job
		if h.allowed(r, Change{Action: action, Queue: job.Queue, Job: &subject}) {
			actions = append(actions, action)
			p.addToken(w, r)
		}
	}
	view := h.present(r, []kiq.Job{job})[0]
	view.formatArgs()
	p.Title, p.Section, p.Notice = "Job "+id, "jobs", notices[r.URL.Query().Get("notice")]
	p.render(w, http.StatusOK, "job", struct {
		jobView
		Actions []Action
	}{view, actions})
}

func (h *handler) workers(w http.ResponseWriter, r *http.Request, p *page) {
	workers, err := h.client.Workers(r.Context())
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	p.Title, p.Section = "Workers", "workers"
	p.render(w, http.StatusOK, "workers", workers)
}

// notices are the results a redirect can name in its query string.
var notices = map[string]string{
	"paused":           "Queue paused. Running jobs continue, and no new ones start.",
	"resumed":          "Queue resumed.",
	"cancelled":        "Job cancelled.",
	"cancelling":       "Cancellation requested. The worker stops the job after its next heartbeat.",
	"finished":         "The job had already finished, so there was nothing to cancel.",
	"retried":          "Job queued again with fresh attempts.",
	"deleted":          "Job deleted.",
	"schedule-paused":  "Schedule paused. Existing jobs are unaffected.",
	"schedule-resumed": "Schedule resumed. Missed runs were skipped.",
	"schedule-ran":     "Job queued. The automatic schedule is unchanged.",
}

// change makes one change for a submitted form and redirects to its result.
func (h *handler) change(w http.ResponseWriter, r *http.Request, p *page, action Action, target string) {
	if h.options.ReadOnly {
		p.fail(w, http.StatusForbidden, "This dashboard is read-only", "Nothing was changed.")
		return
	}
	if h.origin.Check(r) != nil || !validForm(w, r) {
		p.fail(w, http.StatusForbidden, "This form could not be verified",
			"Nothing was changed. The form was sent from another site, has expired, or your browser blocks cookies. Open the page again and retry.")
		return
	}
	ctx := r.Context()
	change := Change{Action: action}
	switch action {
	case ActionSchedulePause, ActionScheduleResume, ActionScheduleRun:
		p.Section, change.Schedule = "schedules", target
	case ActionPause, ActionResume:
		change.Queue = target
	default:
		job, err := h.client.Get(ctx, target)
		if err != nil {
			h.fault(w, r, p, err)
			return
		}
		change.Queue, change.Job = job.Queue, &job
	}
	if !h.allowed(r, change) {
		p.fail(w, http.StatusForbidden, "You may not make this change", "Nothing was changed.")
		return
	}
	location, err := h.apply(ctx, p, change, target)
	if err != nil {
		h.fault(w, r, p, err)
		return
	}
	if h.options.Changed != nil {
		h.options.Changed(r, change)
	}
	redirect(w, http.StatusSeeOther, location)
}

// apply asks the engine for the change, which decides whether the current
// state permits it, and returns where to show the result.
func (h *handler) apply(ctx context.Context, p *page, change Change, target string) (string, error) {
	job := p.Path("jobs", target) + "?notice="
	schedule := p.Path("schedules") + "?notice="
	switch change.Action {
	case ActionSchedulePause:
		_, err := h.client.PauseSchedule(ctx, target)
		return schedule + "schedule-paused#schedule-" + target, err
	case ActionScheduleResume:
		_, err := h.client.ResumeSchedule(ctx, target)
		return schedule + "schedule-resumed#schedule-" + target, err
	case ActionScheduleRun:
		result, err := h.client.RunSchedule(ctx, target)
		return p.Path("jobs", result.LastJobID) + "?notice=schedule-ran", err
	case ActionPause:
		_, err := h.client.PauseQueue(ctx, target)
		return p.Path("queues") + "?notice=paused#queue-" + target, err
	case ActionResume:
		_, err := h.client.ResumeQueue(ctx, target)
		return p.Path("queues") + "?notice=resumed#queue-" + target, err
	case ActionCancel:
		cancelled, err := h.client.Cancel(ctx, target)
		switch {
		case cancelled.State == kiq.StateCancelled:
			return job + "cancelled", err
		case cancelled.State.Terminal():
			return job + "finished", err
		}
		return job + "cancelling", err
	case ActionRetry:
		_, err := h.client.Retry(ctx, target)
		return job + "retried", err
	case ActionDelete:
		return p.Jobs(change.Job.State, "", "") + "&notice=deleted", h.client.Delete(ctx, target)
	}
	panic("dashboard: unknown action " + change.Action)
}
