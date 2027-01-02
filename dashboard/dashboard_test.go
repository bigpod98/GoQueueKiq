package dashboard_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os/exec"
	"regexp"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/dashboard"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

func contains(t *testing.T, page response, wanted ...string) {
	t.Helper()
	for _, text := range wanted {
		if !strings.Contains(page.body, text) {
			t.Errorf("%s does not contain %q", page.Request.URL, text)
		}
	}
}

// An operator can see everything and use every change under a sub-path.
func TestOperate(t *testing.T) {
	t.Parallel()
	eachBackend(t, func(t *testing.T, storage backend.Backend) {
		s := open(t, storage, dashboard.Options{})
		jobs := s.populate("some text")
		pages := s.crawl()
		for state, lease := range jobs {
			if _, ok := pages["/jobs/"+lease.Job.ID]; !ok {
				t.Errorf("no link leads to the %s job", state)
			}
		}
		contains(t, pages["/"], "q.pending", "Attempts finished</dt><dd>3<")
		contains(t, pages["/workers"], "worker-1", "host-7", "gpu=yes", "1 of 3 slots")
		contains(t, pages["/jobs/"+jobs[kiq.StateActive].Job.ID], `value="50"`, "some text", "Lease ends", "gpu=yes", "1 of 25", "app.work")
		contains(t, pages["/jobs/"+jobs[kiq.StateDead].Job.ID], "<code>broken</code>", "Finished", "&#34;note&#34;: &#34;some text&#34;")
		contains(t, pages["/jobs/"+jobs[kiq.StateDeferred].Job.ID], "<code>upstream_busy</code>", "1 of 100")

		// Each state offers the changes the engine accepts for it.
		for state, want := range map[kiq.State][]string{
			kiq.StateScheduled: {"cancel"}, kiq.StatePending: {"cancel"}, kiq.StateActive: {"cancel"},
			kiq.StateRetrying: {"cancel"}, kiq.StateDeferred: {"cancel"}, kiq.StateCompleted: {"delete"},
			kiq.StateDead: {"retry", "delete"}, kiq.StateCancelled: {"retry", "delete"},
		} {
			var got []string
			for _, form := range formPattern.FindAllStringSubmatch(pages["/jobs/"+jobs[state].Job.ID].body, -1) {
				got = append(got, form[1][strings.LastIndex(form[1], "/")+1:])
			}
			if !slices.Equal(got, want) {
				t.Errorf("%s job offers %v, want %v", state, got, want)
			}
		}

		paused := s.submit(pages["/queues"], "queues/q.pending/pause")
		contains(t, paused, "Queue paused.", "Resume q.pending")
		if stats, err := s.queue.Queue(context.Background(), "q.pending"); err != nil || !stats.Paused {
			t.Fatalf("queue after pause: %+v, %v", stats, err)
		}
		contains(t, s.submit(paused, "queues/q.pending/resume"), "Queue resumed.", "Pause q.pending")
		if stats, err := s.queue.Queue(context.Background(), "q.pending"); err != nil || stats.Paused {
			t.Fatalf("queue after resume: %+v, %v", stats, err)
		}

		change := func(state kiq.State, action, notice string) string {
			t.Helper()
			id := jobs[state].Job.ID
			contains(t, s.submit(s.get("/jobs/"+id, http.StatusOK), "jobs/"+id+"/"+action), notice)
			return id
		}
		if job := s.stored(change(kiq.StateDead, "retry", "queued again")); job.State != kiq.StatePending || job.Attempt != 0 {
			t.Errorf("retried job: %+v", job)
		}
		if job := s.stored(change(kiq.StateScheduled, "cancel", "Job cancelled.")); job.State != kiq.StateCancelled {
			t.Errorf("cancelled job: %+v", job)
		}
		if job := s.stored(change(kiq.StateActive, "cancel", "Cancellation requested.")); job.State != kiq.StateActive || !job.CancelRequested {
			t.Errorf("cancelled active job: %+v", job)
		}
		deleted := change(kiq.StateCompleted, "delete", "Job deleted.")
		s.get("/jobs/"+deleted, http.StatusNotFound)
	})
}

// Applications and proxies differ in which part of the path they strip.
func TestMountPaths(t *testing.T) {
	t.Parallel()
	create := func() (*server.Engine, http.Handler) {
		engine := server.NewEngine(server.Config{Backend: memory.New()})
		return engine, dashboard.New(engine, dashboard.Options{})
	}
	for name, strip := range map[string]func(string, http.Handler) http.Handler{
		"without slash": http.StripPrefix,
		"with slash": func(prefix string, h http.Handler) http.Handler {
			return http.StripPrefix(prefix+"/", h)
		},
	} {
		t.Run(name, func(t *testing.T) {
			engine, pages := create()
			mux := http.NewServeMux()
			mux.Handle(mount+"/", strip(mount, pages))
			s := serve(t, engine, mux)
			s.populate("text")
			s.crawl()
		})
	}
	t.Run("root", func(t *testing.T) {
		engine, pages := create()
		s := serve(t, engine, pages)
		s.url = strings.TrimSuffix(s.url, mount)
		s.populate("text")
		s.crawl()
	})
	t.Run("redirect to slash", func(t *testing.T) {
		// Routers that match a prefix also pass on the bare mount path.
		engine, pages := create()
		s := serve(t, engine, http.StripPrefix(mount, pages))
		for _, query := range []string{"", "?utm=https://evil.example/"} {
			if page := s.get(query, http.StatusOK); page.Request.URL.Path != mount+"/" {
				t.Errorf("ended at %s", page.Request.URL)
			}
		}
	})
	t.Run("unknown paths", func(t *testing.T) {
		s := open(t, memory.New(), dashboard.Options{})
		for _, path := range []string{"/nope", "/queues/", "/jobs/", "/jobs/a/b", "/jobs/a/b/c", "/assets/", "/assets/layout.html", "/jobs/%2e%2e%2fqueues", "/queues/a%2Fb/pause/x"} {
			page := s.get(path, http.StatusNotFound)
			for _, link := range s.inspect(page) {
				if target, _ := page.Request.URL.Parse(link); !strings.HasPrefix(target.Path, mount+"/") {
					t.Errorf("%s links to %s", path, target)
				}
			}
		}
	})
}

func TestReadOnly(t *testing.T) {
	t.Parallel()
	s := open(t, memory.New(), dashboard.Options{
		ReadOnly:  true,
		Authorize: func(*http.Request, dashboard.Change) bool { return true },
		Changed:   func(_ *http.Request, change dashboard.Change) { t.Errorf("changed: %+v", change) },
	})
	dead := s.populate("text")[kiq.StateDead].Job.ID
	for path, page := range s.crawl() {
		if strings.Contains(page.body, `method="post"`) || len(page.Cookies()) > 0 {
			t.Errorf("%s offers changes", path)
		}
	}
	contains(t, s.get("/", http.StatusOK), "Read-only")
	// A request that passes every other check is refused as well.
	token := kiq.NewToken()
	for _, change := range []string{"/schedules/example/pause", "/schedules/example/resume", "/schedules/example/run", "/queues/q.pending/pause", "/queues/q.pending/resume", "/jobs/" + dead + "/retry", "/jobs/" + dead + "/cancel", "/jobs/" + dead + "/delete"} {
		r := s.request(http.MethodPost, change, url.Values{"token": {token}})
		r.AddCookie(&http.Cookie{Name: "kiq-dashboard", Value: token})
		if result := s.do(r); result.StatusCode != http.StatusForbidden {
			t.Errorf("POST %s: %d", change, result.StatusCode)
		}
	}
	if job := s.stored(dead); job.State != kiq.StateDead {
		t.Errorf("job changed: %+v", job)
	}
}

func TestRejectsForgedForms(t *testing.T) {
	t.Parallel()
	changes := 0
	s := open(t, memory.New(), dashboard.Options{Changed: func(*http.Request, dashboard.Change) { changes++ }})
	dead := s.populate("text")[kiq.StateDead].Job.ID
	page := s.get("/jobs/"+dead, http.StatusOK)
	token := formPattern.FindStringSubmatch(page.body)[2]
	valid := url.Values{"token": {token}}
	if len(page.Cookies()) != 1 || page.Cookies()[0].Value != token || !page.Cookies()[0].HttpOnly || page.Cookies()[0].SameSite != http.SameSiteLaxMode {
		t.Fatalf("cookies: %v", page.Cookies())
	}

	cookies := s.browser.Jar
	empty, _ := cookiejar.New(nil)
	for _, test := range []struct {
		name   string
		form   url.Values
		modify func(*http.Request)
	}{
		{"no token", nil, nil},
		{"empty token", url.Values{"token": {""}}, nil},
		{"wrong token", url.Values{"token": {kiq.NewToken()}}, nil},
		{"duplicate token", url.Values{"token": {token, token}}, nil},
		{"token in the query", nil, func(r *http.Request) { r.URL.RawQuery = valid.Encode() }},
		{"no cookie", valid, func(*http.Request) { s.browser.Jar = empty }},
		{"empty cookie and token", url.Values{"token": {""}}, func(r *http.Request) {
			s.browser.Jar = empty
			r.AddCookie(&http.Cookie{Name: "kiq-dashboard", Value: ""})
		}},
		{"another site", valid, func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "cross-site") }},
		{"a sibling domain", valid, func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "same-site") }},
		{"missing origin headers", valid, func(r *http.Request) { r.Header.Del("Sec-Fetch-Site") }},
		{"direct navigation", valid, func(r *http.Request) { r.Header.Set("Sec-Fetch-Site", "none") }},
		{"another origin", valid, func(r *http.Request) {
			r.Header.Del("Sec-Fetch-Site")
			r.Header.Set("Origin", "https://evil.example")
		}},
		{"an opaque origin", valid, func(r *http.Request) {
			r.Header.Del("Sec-Fetch-Site")
			r.Header.Set("Origin", "null")
		}},
	} {
		for _, change := range []string{"/jobs/" + dead + "/retry", "/jobs/" + dead + "/delete", "/queues/q.pending/pause", "/schedules/example/run"} {
			r := s.request(http.MethodPost, change, test.form)
			if test.modify != nil {
				test.modify(r)
			}
			if result := s.do(r); result.StatusCode != http.StatusForbidden {
				t.Errorf("%s: POST %s returned %d", test.name, change, result.StatusCode)
			}
			s.browser.Jar = cookies
		}
	}
	// Changes never happen through other methods, even with a valid token.
	for _, method := range []string{http.MethodGet, http.MethodHead, http.MethodPut, http.MethodDelete} {
		r := s.request(method, "/jobs/"+dead+"/delete?"+valid.Encode(), valid)
		if result := s.do(r); result.StatusCode != http.StatusMethodNotAllowed || result.Header.Get("Allow") != http.MethodPost {
			t.Errorf("%s: %d, Allow %q", method, result.StatusCode, result.Header.Get("Allow"))
		}
	}
	if result := s.do(s.request(http.MethodPost, "/queues", valid)); result.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("POST to a page: %d", result.StatusCode)
	}
	queue, err := s.queue.Queue(context.Background(), "q.pending")
	if err != nil || queue.Paused || changes != 0 || s.stored(dead).State != kiq.StateDead {
		t.Fatalf("a rejected form changed something: %+v, %v, %d changes", queue, err, changes)
	}

	// The same token works from the dashboard's own pages.
	s.submit(page, "/retry")
	if changes != 1 || s.stored(dead).State != kiq.StatePending {
		t.Fatalf("%d changes, job %+v", changes, s.stored(dead))
	}
}

func TestSecureCookie(t *testing.T) {
	t.Parallel()
	engine := server.NewEngine(server.Config{Backend: memory.New()})
	s := serve(t, engine, http.NotFoundHandler())
	httpServer := httptest.NewTLSServer(http.StripPrefix(mount, dashboard.New(engine, dashboard.Options{})))
	defer httpServer.Close()
	s.url, s.browser = httpServer.URL+mount, httpServer.Client()
	s.browser.Jar, _ = cookiejar.New(nil)
	s.enqueue("mail", `{}`, kiq.EnqueueRequest{})
	page := s.get("/queues", http.StatusOK)
	if cookies := page.Cookies(); len(cookies) != 1 || cookies[0].Name != "__Host-kiq-dashboard" || !cookies[0].Secure || cookies[0].Path != "/" {
		t.Fatalf("cookies: %v", cookies)
	}
	s.submit(page, "queues/mail/pause")
}

func TestAuthorizePerRequest(t *testing.T) {
	t.Parallel()
	type user struct{}
	var changed []dashboard.Change
	options := dashboard.Options{
		Authorize: func(r *http.Request, change dashboard.Change) bool {
			// The application sees the stored job, but no lease credential.
			if change.Job != nil && (!strings.Contains(string(change.Job.Args), "text") || change.Job.LeaseID != "" || change.Queue != change.Job.Queue) {
				t.Errorf("unexpected change: %+v", change)
			}
			return r.Context().Value(user{}) == "operator" && change.Queue != "q.dead" && change.Action != dashboard.ActionDelete
		},
		Changed: func(_ *http.Request, change dashboard.Change) { changed = append(changed, change) },
		Redact:  dashboard.HideData,
	}
	engine := server.NewEngine(server.Config{Backend: memory.New()})
	pages := http.StripPrefix(mount, dashboard.New(engine, options))
	s := serve(t, engine, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		pages.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), user{}, r.Header.Get("X-User"))))
	}))
	jobs := s.populate("text")
	as := func(name, method, path string, form url.Values) response {
		r := s.request(method, path, form)
		r.Header.Set("X-User", name)
		return s.do(r)
	}
	cancelled, dead := jobs[kiq.StateCancelled].Job.ID, jobs[kiq.StateDead].Job.ID

	page := as("operator", http.MethodGet, "/queues", nil)
	contains(t, page, "q.pending/pause")
	if strings.Contains(page.body, "q.dead/pause") {
		t.Error("the page offers a change that is not allowed")
	}
	token := url.Values{"token": {formPattern.FindStringSubmatch(page.body)[2]}}
	if page := as("viewer", http.MethodGet, "/queues", nil); strings.Contains(page.body, `method="post"`) {
		t.Error("a viewer is offered changes")
	}
	if page := as("operator", http.MethodGet, "/jobs/"+cancelled, nil); !strings.Contains(page.body, "/retry") || strings.Contains(page.body, "/delete") {
		t.Error("the job page does not match what is allowed")
	}
	for _, test := range []struct {
		user, path string
		status     int
	}{
		{"viewer", "/queues/q.pending/pause", 403}, {"operator", "/queues/q.dead/pause", 403},
		{"viewer", "/jobs/" + cancelled + "/retry", 403}, {"operator", "/jobs/" + dead + "/retry", 403},
		{"operator", "/jobs/" + cancelled + "/delete", 403}, {"operator", "/jobs/missing/retry", 404},
	} {
		if result := as(test.user, http.MethodPost, test.path, token); result.StatusCode != test.status {
			t.Errorf("%s %s: %d, want %d", test.user, test.path, result.StatusCode, test.status)
		}
	}
	if len(changed) != 0 {
		t.Fatalf("refused changes were made: %+v", changed)
	}
	as("operator", http.MethodPost, "/queues/q.pending/pause", token)
	as("operator", http.MethodPost, "/jobs/"+cancelled+"/retry", token)
	if len(changed) != 2 || changed[0].Action != dashboard.ActionPause || changed[0].Queue != "q.pending" || changed[0].Job != nil ||
		changed[1].Action != dashboard.ActionRetry || changed[1].Job == nil || changed[1].Job.ID != cancelled {
		t.Fatalf("changes: %+v", changed)
	}
}

func TestRedaction(t *testing.T) {
	t.Parallel()
	const secret = "jane.doe-4711"
	eachBackend(t, func(t *testing.T, storage backend.Backend) {
		redact := dashboard.HideData
		s := open(t, storage, dashboard.Options{Redact: func(r *http.Request, job *kiq.Job) { redact(r, job) }})
		jobs := s.populate(secret)
		// A second failure, so that a list holds several jobs.
		lease := s.claim("q.more", `{}`, kiq.EnqueueRequest{})
		if _, err := s.queue.Fail(context.Background(), lease.Job.ID, lease.LeaseID, kiq.FailRequest{Code: "broken", Message: secret}); err != nil {
			t.Fatal(err)
		}
		visible := func() (paths []string) {
			for path, page := range s.crawl() {
				if strings.Contains(page.body, secret) {
					paths = append(paths, path)
				}
				for state, lease := range jobs {
					if lease.LeaseID != "" && strings.Contains(page.body, lease.LeaseID) {
						t.Errorf("%s shows the %s job's lease credential", path, state)
					}
				}
			}
			return paths
		}
		if paths := visible(); len(paths) > 0 {
			t.Errorf("hidden data is shown on %v", paths)
		}
		contains(t, s.get("/jobs/"+jobs[kiq.StateDead].Job.ID, http.StatusOK), "<code>broken</code>", `<dt>Unique key</dt><dd><span class="muted">Hidden`, `<h2>Args</h2>
<p><span class="muted">Hidden`)

		// Without redaction the same text appears on lists and job pages, so
		// the check above looked in the right places.
		redact = func(*http.Request, *kiq.Job) {}
		shown := visible()
		for _, state := range kiq.States {
			if !slices.Contains(shown, "/jobs/"+jobs[state].Job.ID) {
				t.Errorf("the %s job's page lacks its data", state)
			}
		}
		for _, state := range []kiq.State{kiq.StateActive, kiq.StateDead, kiq.StateRetrying, kiq.StateDeferred} {
			if !slices.Contains(shown, "/jobs?state="+string(state)) {
				t.Errorf("the list of %s jobs lacks their messages", state)
			}
		}

		// A hook can edit data instead of hiding it, and it cannot change
		// the stored job or where links lead.
		redact = func(_ *http.Request, job *kiq.Job) {
			job.Args = bytes.ReplaceAll(job.Args, []byte(secret), []byte("[name]"))
			job.UniqueKey, job.ID, job.LastDeferral, job.Progress = "", "", nil, nil
			if job.LastError != nil {
				job.LastError.Message = strings.ReplaceAll(job.LastError.Message, secret, "[name]")
			}
		}
		if paths := visible(); len(paths) > 0 {
			t.Errorf("edited data is shown on %v", paths)
		}
		dead := jobs[kiq.StateDead].Job.ID
		contains(t, s.get("/jobs/"+dead, http.StatusOK), "<pre>[name]</pre>", "&#34;note&#34;: &#34;[name]&#34;")
		if job := s.stored(dead); !strings.Contains(string(job.Args), secret) || job.LastError.Message != secret || job.UniqueKey == "" {
			t.Errorf("redaction changed the stored job: %+v", job)
		}
	})
}

func TestEscapesHostileText(t *testing.T) {
	t.Parallel()
	const hostile = `</pre></title><script>alert(1)</script><img src=x onerror=alert(2)>" onmouseover="alert(3)" style="x:y" '{{.}}`
	eachBackend(t, func(t *testing.T, storage backend.Backend) {
		s := open(t, storage, dashboard.Options{Titles: func(_ *http.Request, jobs []kiq.Job) map[string]string {
			titles := map[string]string{}
			for _, job := range jobs {
				titles[job.ID] = hostile
			}
			return titles
		}})
		jobs := s.populate(hostile)
		const escaped = `&lt;script&gt;alert(1)&lt;/script&gt;`
		for path, page := range s.crawl() { // crawl inspects every tag
			for _, raw := range []string{"<script", "<img src=x", `" onmouseover`, `" style=`} {
				if strings.Contains(page.body, raw) {
					t.Errorf("%s contains %q", path, raw)
				}
			}
		}
		for state, lease := range jobs {
			// The title, the unique key, the args, and any message.
			if count := strings.Count(s.get("/jobs/"+lease.Job.ID, http.StatusOK).body, escaped); count < 3 {
				t.Errorf("the %s job's page shows the text %d times", state, count)
			}
		}
	})
	t.Run("requests", func(t *testing.T) {
		s := open(t, memory.New(), dashboard.Options{})
		query := url.QueryEscape(hostile)
		for path, status := range map[string]int{
			"/jobs?state=" + query: 400, "/jobs?state=dead&queue=" + query: 400, "/jobs?state=dead&cursor=" + query: 400,
			"/jobs?notice=" + query: 200, "/jobs/" + url.PathEscape(hostile): 404, "/" + url.PathEscape(hostile): 404,
		} {
			page := s.get(path, status)
			s.inspect(page)
			if strings.Contains(page.body, "<script") {
				t.Errorf("%s contains a script", path)
			}
		}
	})
}

// Args can be large, or small but deeply nested, which indenting would
// multiply by thousands.
func TestLimitsArgs(t *testing.T) {
	t.Parallel()
	s := open(t, memory.New(), dashboard.Options{})
	deep := strings.Repeat("[", 9000)
	deep += "1" + strings.Repeat(",1", 20_000) + strings.Repeat("]", 9000)
	large := `{"text":"` + strings.Repeat("é", 200_000) + `"}`
	disguised := `["` + strings.Repeat("]", 9000) + `",` + deep[:9000] + deep[len(deep)-9000:] + `]`
	for name, args := range map[string]string{"deep": deep, "large": large, "disguised": disguised} {
		page := s.get("/jobs/"+s.enqueue("q", args, kiq.EnqueueRequest{}).ID, http.StatusOK)
		if len(page.body) > 200_000 {
			t.Errorf("%s args make a page of %d bytes", name, len(page.body))
		}
		if shortened := strings.Contains(page.body, "Showing the start of"); shortened != (name == "large") {
			t.Errorf("%s args: shortened %v", name, shortened)
		}
	}
}

func TestTitles(t *testing.T) {
	t.Parallel()
	var calls [][]string
	s := open(t, memory.New(), dashboard.Options{
		Titles: func(_ *http.Request, jobs []kiq.Job) map[string]string {
			titles := map[string]string{}
			var ids []string
			for _, job := range jobs {
				ids = append(ids, job.ID)
				var args struct{ Request string }
				if err := json.Unmarshal(job.Args, &args); err != nil {
					t.Errorf("hook got args %q: %v", job.Args, err)
				}
				if args.Request != "" {
					titles[job.ID] = "Transcode " + args.Request
				}
			}
			calls = append(calls, ids)
			slices.Reverse(jobs) // must not affect the page
			return titles
		},
		Redact: dashboard.HideData,
	})
	titled := s.enqueue("q", `{"request":"trailer"}`, kiq.EnqueueRequest{})
	plain := s.enqueue("q", `{}`, kiq.EnqueueRequest{})
	list := s.get("/jobs?state=pending", http.StatusOK)
	if len(calls) != 1 || len(calls[0]) != 2 || !slices.Contains(calls[0], titled.ID) || !slices.Contains(calls[0], plain.ID) {
		t.Errorf("hook calls: %v", calls)
	}
	contains(t, list, `/jobs/`+titled.ID+`"><bdi>Transcode trailer</bdi>`, "app.work · ", `/jobs/`+plain.ID+`"><bdi>app.work</bdi>`)
	contains(t, s.get("/jobs/"+titled.ID, http.StatusOK), "<h1><bdi>Transcode trailer</bdi></h1>", "<dt>Type</dt><dd>app.work</dd>")
}

var (
	nextPattern = regexp.MustCompile(`rel="next" href="([^"]+)"`)
	jobPattern  = regexp.MustCompile(`href="\./jobs/([0-9a-f]{32})"`)
)

func TestPaging(t *testing.T) {
	t.Parallel()
	eachBackend(t, func(t *testing.T, storage backend.Backend) {
		s := open(t, storage, dashboard.Options{})
		want := map[string]bool{}
		for i := range 120 {
			queue := "even"
			if i%2 == 1 {
				queue = "odd"
			}
			want[s.enqueue(queue, `{}`, kiq.EnqueueRequest{}).ID] = queue == "even"
		}
		for path, sizes := range map[string][]int{"/jobs?state=pending": {50, 50, 20}, "/jobs?state=pending&queue=even": {50, 10}} {
			seen := map[string]bool{}
			for i, size := range sizes {
				page := s.get(path, http.StatusOK)
				jobs := jobPattern.FindAllStringSubmatch(page.body, -1)
				if len(jobs) != size {
					t.Fatalf("%s lists %d jobs, want %d", path, len(jobs), size)
				}
				for _, job := range jobs {
					if even, known := want[job[1]]; seen[job[1]] || !known || len(sizes) == 2 && !even {
						t.Errorf("%s lists %s, which was seen or does not belong there", path, job[1])
					}
					seen[job[1]] = true
				}
				next := nextPattern.FindStringSubmatch(page.body)
				if (next == nil) != (i == len(sizes)-1) {
					t.Fatalf("%s: next page %q", path, next)
				}
				if next != nil {
					target, err := page.Request.URL.Parse(strings.ReplaceAll(next[1], "&amp;", "&"))
					if err != nil {
						t.Fatal(err)
					}
					path = strings.TrimPrefix(target.String(), s.url)
				}
			}
		}
		contains(t, s.get("/jobs?state=pending&cursor=500", http.StatusOK), "No more jobs", "First page")
	})
}

// The engine decides, even when the state changed after the page was shown.
func TestStaleChanges(t *testing.T) {
	t.Parallel()
	changes := 0
	s := open(t, memory.New(), dashboard.Options{Changed: func(*http.Request, dashboard.Change) { changes++ }})
	jobs := s.populate("text")
	token := url.Values{"token": {formPattern.FindStringSubmatch(s.get("/queues", http.StatusOK).body)[2]}}
	pending, completed := jobs[kiq.StatePending].Job, jobs[kiq.StateCompleted].Job.ID
	s.enqueue("q", `{}`, kiq.EnqueueRequest{UniqueKey: "cancelled" + "text"})
	for path, status := range map[string]int{
		"/jobs/" + pending.ID + "/delete": 409, "/jobs/" + pending.ID + "/retry": 409, "/jobs/" + completed + "/retry": 409,
		"/jobs/" + jobs[kiq.StateCancelled].Job.ID + "/retry": 409, // its unique key was taken
		"/jobs/missing/delete":                                404, "/queues/-bad-/pause": 400,
	} {
		if result := s.do(s.request(http.MethodPost, path, token)); result.StatusCode != status {
			t.Errorf("%s: %d, want %d", path, result.StatusCode, status)
		}
	}
	if changes != 0 || s.stored(pending.ID).State != kiq.StatePending {
		t.Errorf("%d changes, job %+v", changes, s.stored(pending.ID))
	}
	contains(t, s.do(s.request(http.MethodPost, "/jobs/"+completed+"/cancel", token)), "already finished")
	if changes != 1 {
		t.Errorf("expected one accepted request, got %d", changes)
	}
}

type failingBackend struct{ backend.Backend }

var errStorage = errors.New(`malformed field args: {"password":"hunter2"}`)

func (failingBackend) Stats(context.Context) (kiq.Stats, error) { return kiq.Stats{}, errStorage }
func (failingBackend) Queues(context.Context, time.Time) ([]kiq.QueueStats, error) {
	return nil, errStorage
}
func (failingBackend) Get(context.Context, string) (kiq.Job, error) { return kiq.Job{}, errStorage }
func (failingBackend) List(context.Context, backend.ListQuery) (kiq.JobList, error) {
	return kiq.JobList{}, errStorage
}
func (failingBackend) Schedules(context.Context) ([]kiq.Schedule, error) {
	return nil, errStorage
}
func (failingBackend) Workers(context.Context, time.Time) ([]kiq.WorkerInfo, error) {
	return nil, errStorage
}
func (failingBackend) PauseQueue(context.Context, string, time.Time) (kiq.QueueStats, error) {
	return kiq.QueueStats{}, errStorage
}

func TestStorageFailure(t *testing.T) {
	t.Parallel()
	var logs bytes.Buffer
	engine := server.NewEngine(server.Config{Backend: failingBackend{memory.New()}, Log: slog.New(slog.NewTextHandler(&logs, nil))})
	s := serve(t, engine, http.StripPrefix(mount, dashboard.New(engine, dashboard.Options{})))
	check := func(result response) {
		t.Helper()
		if result.StatusCode != http.StatusServiceUnavailable || strings.Contains(result.body, "hunter2") || strings.Contains(result.body, "malformed") {
			t.Errorf("%s: %d %s", result.Request.URL, result.StatusCode, result.body)
		}
	}
	for _, path := range []string{"/", "/queues", "/jobs", "/jobs/0", "/workers", "/schedules"} {
		check(s.do(s.request(http.MethodGet, path, nil)))
	}
	token := kiq.NewToken()
	r := s.request(http.MethodPost, "/queues/q/pause", url.Values{"token": {token}})
	r.AddCookie(&http.Cookie{Name: "kiq-dashboard", Value: token})
	result := s.do(r)
	check(result)
	contains(t, result, "may or may not have been applied")
	if !strings.Contains(logs.String(), "operation=PauseQueue") || !strings.Contains(logs.String(), "malformed") {
		t.Errorf("the engine's log lacks the failure: %s", &logs)
	}
}

func TestAssets(t *testing.T) {
	t.Parallel()
	s := open(t, memory.New(), dashboard.Options{})
	page := s.get("/", http.StatusOK)
	if page.Header.Get("Cache-Control") != "no-store" || page.Header.Get("X-Content-Type-Options") != "nosniff" || page.Header.Get("Referrer-Policy") != "same-origin" {
		t.Errorf("headers: %v", page.Header)
	}
	link := regexp.MustCompile(`rel="stylesheet" href="\.(/assets/style\.css\?v=[0-9a-f]+)"`).FindStringSubmatch(page.body)
	if link == nil {
		t.Fatal("no stylesheet")
	}
	style := s.get(link[1], http.StatusOK)
	if style.Header.Get("Content-Type") != "text/css; charset=utf-8" || !strings.Contains(style.Header.Get("Cache-Control"), "immutable") {
		t.Errorf("headers: %v", style.Header)
	}
	if regexp.MustCompile(`url\(|@import|https?:`).MatchString(style.body) {
		t.Error("the stylesheet refers to other resources")
	}
	// An old version must not be cached as the current one.
	if cache := s.get("/assets/style.css?v=old", http.StatusOK).Header.Get("Cache-Control"); cache != "no-store" {
		t.Errorf("outdated version: Cache-Control %q", cache)
	}
}

func TestNewRequiresEngine(t *testing.T) {
	defer func() {
		if message := fmt.Sprint(recover()); !strings.Contains(message, "engine") {
			t.Errorf("panic: %s", message)
		}
	}()
	dashboard.New(nil, dashboard.Options{})
}

// Applications that do not mount the dashboard must not link it.
func TestCorePackagesDoNotImportDashboard(t *testing.T) {
	t.Parallel()
	const module = "github.com/bigpod98/GoQueueKiq/"
	packages := []string{"kiq", "client", "worker", "server", "backend", "backend/memory", "backend/redisbackend", "cmd/kiq"}
	args := []string{"list", "-buildvcs=false", "-deps"}
	for _, name := range packages {
		args = append(args, module+name)
	}
	output, err := exec.Command("go", args...).Output()
	if err != nil {
		t.Fatal(err)
	}
	dependencies := strings.Fields(string(output))
	if !slices.Contains(dependencies, module+"server") {
		t.Fatalf("unexpected output: %s", output)
	}
	for _, unwanted := range []string{module + "dashboard", "html/template"} {
		if slices.Contains(dependencies, unwanted) {
			t.Errorf("a core package imports %s", unwanted)
		}
	}
}

func TestSchedules(t *testing.T) {
	t.Parallel()
	eachBackend(t, func(t *testing.T, storage backend.Backend) {
		var changes []dashboard.Change
		s := open(t, storage, dashboard.Options{
			Authorize: func(_ *http.Request, change dashboard.Change) bool {
				return change.Schedule != "locked"
			},
			Changed: func(_ *http.Request, change dashboard.Change) {
				changes = append(changes, change)
			},
			Redact: dashboard.HideData,
		})
		contains(t, s.get("/schedules", http.StatusOK), "No recurring jobs")
		req := kiq.ScheduleRequest{
			Name: "digest", Cron: "0 8 * * 1-5", TimeZone: "Europe/Ljubljana",
			Job: kiq.EnqueueRequest{Queue: "mail", Type: "staff.send", Args: json.RawMessage(`"private"`)},
		}
		if _, err := s.queue.RegisterSchedule(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		req.Name, req.Cron, req.TimeZone, req.IntervalSeconds = "locked", "", "", 3600
		if _, err := s.queue.RegisterSchedule(t.Context(), req); err != nil {
			t.Fatal(err)
		}
		page := s.crawl()["/schedules"]
		contains(t, page, "Europe/Ljubljana", "0 8 * * 1-5", "staff.send", "Every 3,600 seconds", "Pause digest")
		if strings.Contains(page.body, "schedules/locked/") || strings.Contains(page.body, "private") {
			t.Fatal("schedule exposed a forbidden action or payload")
		}
		token := url.Values{"token": {formPattern.FindStringSubmatch(page.body)[2]}}
		post := func(path string, want int) response {
			t.Helper()
			res := s.do(s.request(http.MethodPost, "/schedules/"+path, token))
			if res.StatusCode != want {
				t.Fatalf("%s: %d, want %d", path, res.StatusCode, want)
			}
			return res
		}
		post("locked/run", http.StatusForbidden)
		s.get("/schedules/digest/run", http.StatusMethodNotAllowed)
		paused := s.submit(page, "schedules/digest/pause")
		contains(t, paused, "Schedule paused", "Resume digest")
		job := s.submit(paused, "schedules/digest/run")
		contains(t, job, "Job queued", "Hidden")
		list, err := s.queue.Schedules(t.Context())
		if err != nil || len(list) != 2 || !list[0].Paused || list[0].LastJobID == "" || list[1].LastJobID != "" {
			t.Fatalf("unexpected schedule state: %+v %v", list, err)
		}
		contains(t, post("digest/run", http.StatusConflict), "Job still unfinished")
		resumed := s.submit(paused, "schedules/digest/resume")
		contains(t, resumed, "Schedule resumed", "Pause digest", "jobs/"+list[0].LastJobID)
		if err := s.queue.RemoveSchedule(t.Context(), "digest"); err != nil {
			t.Fatal(err)
		}
		contains(t, post("digest/pause", http.StatusNotFound), "Schedule not found")
		want := []dashboard.Change{
			{Action: dashboard.ActionSchedulePause, Schedule: "digest"},
			{Action: dashboard.ActionScheduleRun, Schedule: "digest"},
			{Action: dashboard.ActionScheduleResume, Schedule: "digest"},
		}
		if !slices.Equal(changes, want) {
			t.Fatalf("audit: %+v", changes)
		}
	})
}
