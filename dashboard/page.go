package dashboard

import (
	"bytes"
	"cmp"
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"html/template"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

//go:embed templates assets
var files embed.FS

var (
	pages = map[string]*template.Template{
		"overview": parse("overview"), "queues": parse("queues"), "jobs": parse("jobs"),
		"schedules": parse("schedules"), "job": parse("job"), "workers": parse("workers"), "error": parse("error"),
	}
	assets = map[string]*asset{
		"style.css": load("style.css", "text/css; charset=utf-8"),
		"icon.svg":  load("icon.svg", "image/svg+xml"),
	}
)

func parse(name string) *template.Template {
	return template.Must(template.New("layout.html").Funcs(template.FuncMap{
		"label": stateLabel, "order": listOrder, "when": whenLabel, "number": number, "span": span, "percent": percent,
	}).ParseFS(files, "templates/layout.html", "templates/"+name+".html"))
}

type asset struct {
	data          []byte
	kind, version string
}

func load(name, kind string) *asset {
	data, err := files.ReadFile("assets/" + name)
	if err != nil {
		panic(err)
	}
	sum := sha256.Sum256(data)
	return &asset{data: data, kind: kind, version: hex.EncodeToString(sum[:8])}
}

func (a *asset) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", a.kind)
	if r.URL.Query().Get("v") == a.version {
		w.Header().Set("Cache-Control", "private, max-age=31536000, immutable")
	}
	http.ServeContent(w, r, "", time.Time{}, bytes.NewReader(a.data))
}

// page is what every template receives. Its methods build links relative to
// the request, so pages work under any mount path without knowing it.
type page struct {
	Root     string // relative path to the overview, ending in a slash
	Now      time.Time
	ReadOnly bool

	Title, Section, Notice string
	Token                  string // set when the page has forms
	Data                   any
}

func (p *page) Path(segments ...string) string {
	for i, segment := range segments {
		segments[i] = url.PathEscape(segment)
	}
	return p.Root + strings.Join(segments, "/")
}

// Jobs links to the jobs in a state. Queue and cursor are optional.
func (p *page) Jobs(state kiq.State, queue, cursor string) string {
	query := "?state=" + url.QueryEscape(string(state))
	if queue != "" {
		query += "&queue=" + url.QueryEscape(queue)
	}
	if cursor != "" {
		query += "&cursor=" + url.QueryEscape(cursor)
	}
	return p.Path("jobs") + query
}

func (p *page) Asset(name string) string {
	return p.Path("assets", name) + "?v=" + assets[name].version
}

// FormField names the hidden input that repeats the token.
func (p *page) FormField() string { return formField }

// Moment is a time and its distance from now, for the "time" template.
type moment struct{ ISO, UTC, Distance string }

func (p *page) Moment(at time.Time) moment {
	at = at.UTC()
	return moment{at.Format(time.RFC3339Nano), at.Format("2006-01-02 15:04:05") + " UTC", distance(p.Now, at)}
}

// render writes a whole page, or nothing if the template fails.
func (p *page) render(w http.ResponseWriter, status int, name string, data any) {
	p.Data = data
	var out bytes.Buffer
	if err := pages[name].Execute(&out, p); err != nil {
		panic(err) // a defect in the template; net/http logs it
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.WriteHeader(status)
	_, _ = w.Write(out.Bytes())
}

func (p *page) fail(w http.ResponseWriter, status int, title, detail string) {
	p.Title = title
	p.render(w, status, "error", detail)
}

// jobView is a job as shown: after redaction, and with its display title.
type jobView struct {
	kiq.Job
	// Title is the application's title or the job type. Typed reports that
	// it is the type, which then needs no separate mention.
	Title string
	Typed bool
	// Text is the formatted args, filled in for a job's own page. Shortened
	// gives their full size when only the start is shown.
	Text, Shortened string
	// Hidden marks data that exists and was cleared by the Redact hook.
	Hidden struct{ Args, UniqueKey, Error, Deferral, Progress bool }
}

func messages(job *kiq.Job) (failure, deferral, progress string) {
	if job.LastError != nil {
		failure = job.LastError.Message
	}
	if job.LastDeferral != nil {
		deferral = job.LastDeferral.Message
	}
	if job.Progress != nil {
		progress = job.Progress.Message
	}
	return
}

// present applies the application's hooks. Only its results may be rendered.
func (h *handler) present(r *http.Request, jobs []kiq.Job) []jobView {
	var titles map[string]string
	if h.options.Titles != nil && len(jobs) > 0 {
		titles = h.options.Titles(r, slices.Clone(jobs))
	}
	views := make([]jobView, len(jobs))
	for i, job := range jobs {
		// Keep the identity for links, whatever the hook does to the job.
		id, state, key := job.ID, job.State, job.UniqueKey
		failure, deferral, progress := messages(&job)
		if h.options.Redact != nil {
			h.options.Redact(r, &job)
		}
		job.ID, job.State = id, state
		view := jobView{Job: job}
		newFailure, newDeferral, newProgress := messages(&job)
		view.Hidden.Args = len(job.Args) == 0 // the client reports absent args as null
		view.Hidden.UniqueKey = key != "" && job.UniqueKey == ""
		view.Hidden.Error = failure != "" && newFailure == ""
		view.Hidden.Deferral = deferral != "" && newDeferral == ""
		view.Hidden.Progress = progress != "" && newProgress == ""
		view.Title = cmp.Or(titles[id], job.Type, "Untitled")
		view.Typed = view.Title == job.Type
		views[i] = view
	}
	return views
}

// Limits that keep a page small whatever a producer enqueued: indenting
// deeply nested args can multiply their size by thousands.
const (
	maxArgsShown  = 64 << 10
	maxArgsIndent = 16
)

func (v *jobView) formatArgs() {
	args := v.Args
	if len(args) > maxArgsShown {
		v.Text = strings.ToValidUTF8(string(args[:maxArgsShown]), "")
		v.Shortened = number(len(args)) + " bytes"
		return
	}
	var out bytes.Buffer
	if nesting(args) <= maxArgsIndent && json.Indent(&out, args, "", "  ") == nil {
		args = out.Bytes()
	}
	v.Text = string(args)
}

// nesting returns the greatest depth of arrays and objects.
func nesting(args []byte) int {
	depth, deepest, quoted, escaped := 0, 0, false, false
	for _, c := range args {
		switch {
		case escaped:
			escaped = false
		case quoted && c == '\\':
			escaped = true
		case c == '"':
			quoted = !quoted
		case quoted:
		case c == '[' || c == '{':
			depth++
			deepest = max(deepest, depth)
		case c == ']' || c == '}':
			depth--
		}
	}
	return deepest
}

func stateLabel(state kiq.State) string {
	if state == kiq.StateActive {
		return "Running"
	}
	text := string(state)
	return strings.ToUpper(text[:1]) + text[1:]
}

// listOrder explains the order in which the engine lists a state's jobs.
func listOrder(state kiq.State) string {
	switch state {
	case kiq.StatePending:
		return "longest waiting first"
	case kiq.StateActive:
		return "earliest lease deadline first"
	case kiq.StateScheduled, kiq.StateRetrying, kiq.StateDeferred:
		return "next to run first"
	}
	return "earliest finished first"
}

// whenLabel heads the column of times in a list of jobs.
func whenLabel(state kiq.State) string {
	switch state {
	case kiq.StatePending:
		return "Ready since"
	case kiq.StateActive:
		return "Started"
	case kiq.StateScheduled, kiq.StateRetrying, kiq.StateDeferred:
		return "Runs"
	}
	return "Finished"
}

// When returns the time shown in a list of jobs, or nil.
func (v jobView) When() *time.Time {
	switch {
	case v.State.Terminal():
		return v.FinishedAt
	case v.State == kiq.StateActive:
		return v.StartedAt
	}
	return &v.RunAt
}

// Timeout returns the per-attempt limit, or nothing when there is none.
func (v jobView) Timeout() string {
	if v.TimeoutSeconds == 0 {
		return ""
	}
	return units(int64(v.TimeoutSeconds))
}

// number groups digits: 1234567 becomes 1,234,567.
func number(value any) string {
	digits := fmt.Sprint(value)
	for i := len(digits) - 3; i > 0 && digits[i-1] != '-'; i -= 3 {
		digits = digits[:i] + "," + digits[i:]
	}
	return digits
}

// percent rounds down, so that only finished work shows 100.
func percent(part float64) int { return int(part*100 + 1e-9) }

// span formats a duration in at most two units.
func span(seconds float64) string {
	if seconds < 10 {
		return strconv.FormatFloat(max(0, seconds), 'f', 1, 64) + "s"
	}
	return units(int64(seconds))
}

func units(seconds int64) string {
	out, left := "", 2
	for _, unit := range []struct {
		name string
		size int64
	}{{"y", 365 * 24 * 3600}, {"d", 24 * 3600}, {"h", 3600}, {"m", 60}, {"s", 1}} {
		count := seconds / unit.size
		seconds %= unit.size
		if count > 0 {
			out += fmt.Sprintf(" %d%s", count, unit.name)
		}
		if count > 0 || left < 2 {
			left--
		}
		if left == 0 {
			break
		}
	}
	return cmp.Or(strings.TrimSpace(out), "0s")
}

func distance(now, at time.Time) string {
	switch seconds := at.Unix() - now.Unix(); {
	case seconds > 0:
		return "in " + units(seconds)
	case seconds < 0:
		return units(-seconds) + " ago"
	}
	return "now"
}
