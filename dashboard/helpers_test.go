package dashboard_test

import (
	"context"
	"encoding/json"
	"html"
	"io"
	"net/http"
	"net/http/cookiejar"
	"net/http/httptest"
	"net/url"
	"os"
	"regexp"
	"strings"
	"testing"

	"github.com/redis/go-redis/v9"

	"github.com/bigpod98/GoQueueKiq/backend"
	"github.com/bigpod98/GoQueueKiq/backend/memory"
	"github.com/bigpod98/GoQueueKiq/backend/redisbackend"
	"github.com/bigpod98/GoQueueKiq/dashboard"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

const mount = "/admin/jobs"

// site is a dashboard mounted under a sub-path of an application, and a
// browser without JavaScript: it keeps cookies and follows redirects.
type site struct {
	t       *testing.T
	url     string // the mount path's URL, without a trailing slash
	browser *http.Client
	queue   *server.LocalClient // to prepare and inspect jobs
}

func open(t *testing.T, storage backend.Backend, options dashboard.Options) *site {
	t.Helper()
	engine := server.NewEngine(server.Config{Backend: storage})
	mux := http.NewServeMux()
	mux.Handle(mount+"/", http.StripPrefix(mount, dashboard.New(engine, options)))
	mux.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		t.Errorf("%s %s left the mount path", r.Method, r.URL)
		http.NotFound(w, r)
	})
	return serve(t, engine, mux)
}

func serve(t *testing.T, engine *server.Engine, application http.Handler) *site {
	t.Helper()
	httpServer := httptest.NewServer(application)
	t.Cleanup(httpServer.Close)
	queue, err := server.NewLocalClient(engine, "worker-1")
	if err != nil {
		t.Fatal(err)
	}
	browser := httpServer.Client()
	browser.Jar, _ = cookiejar.New(nil)
	return &site{t: t, url: httpServer.URL + mount, browser: browser, queue: queue}
}

// eachBackend runs a scenario on memory and, under `make test-redis`, Redis.
func eachBackend(t *testing.T, scenario func(*testing.T, backend.Backend)) {
	t.Run("memory", func(t *testing.T) { scenario(t, memory.New()) })
	t.Run("redis", func(t *testing.T) {
		rawURL := os.Getenv("KIQ_TEST_REDIS_URL")
		if rawURL == "" {
			t.Skip("KIQ_TEST_REDIS_URL is not set")
		}
		options, err := redis.ParseURL(rawURL)
		if err != nil {
			t.Fatal(err)
		}
		prefix := "{kiq-dashboard-test-" + kiq.NewToken()[:12] + "}:"
		raw := redis.NewClient(options)
		t.Cleanup(func() {
			if keys := raw.Keys(context.Background(), prefix+"*").Val(); len(keys) > 0 {
				raw.Del(context.Background(), keys...)
			}
			_ = raw.Close()
		})
		scenario(t, redisbackend.New(raw, redisbackend.Options{Prefix: prefix}))
	})
}

type response struct {
	*http.Response
	body string
}

func (s *site) do(r *http.Request) response {
	s.t.Helper()
	result, err := s.browser.Do(r)
	if err != nil {
		s.t.Fatal(err)
	}
	defer result.Body.Close()
	body, err := io.ReadAll(result.Body)
	if err != nil {
		s.t.Fatal(err)
	}
	return response{result, string(body)}
}

func (s *site) request(method, path string, form url.Values) *http.Request {
	s.t.Helper()
	r, err := http.NewRequest(method, s.url+path, strings.NewReader(form.Encode()))
	if err != nil {
		s.t.Fatal(err)
	}
	if method == http.MethodPost {
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		r.Header.Set("Sec-Fetch-Site", "same-origin")
	}
	return r
}

// get opens a page and checks its status.
func (s *site) get(path string, status int) response {
	s.t.Helper()
	page := s.do(s.request(http.MethodGet, path, nil))
	if page.StatusCode != status {
		s.t.Fatalf("GET %s: status %d, want %d", path, page.StatusCode, status)
	}
	return page
}

var formPattern = regexp.MustCompile(`<form method="post" action="([^"]+)">(?s:.*?)name="token" value="([0-9a-f]{64})"`)

// submit sends the form for a change, such as "jobs/ID/retry", found on the
// page, and returns the page the browser ends up on.
func (s *site) submit(page response, change string) response {
	s.t.Helper()
	for _, form := range formPattern.FindAllStringSubmatch(page.body, -1) {
		if !strings.HasSuffix(form[1], change) {
			continue
		}
		target, err := page.Request.URL.Parse(html.UnescapeString(form[1]))
		if err != nil {
			s.t.Fatal(err)
		}
		path, ok := strings.CutPrefix(target.String(), s.url)
		if !ok {
			s.t.Fatalf("form posts to %s, outside the mount path", target)
		}
		result := s.do(s.request(http.MethodPost, path, url.Values{"token": {form[2]}}))
		if result.StatusCode != http.StatusOK || result.Request.Method != http.MethodGet {
			s.t.Fatalf("%s: %s %s returned %d", change, result.Request.Method, result.Request.URL, result.StatusCode)
		}
		return result
	}
	s.t.Fatalf("%s has no form for %s", page.Request.URL, change)
	panic("unreachable")
}

func (s *site) enqueue(queue, args string, request kiq.EnqueueRequest) kiq.Job {
	s.t.Helper()
	request.Queue, request.Type, request.Args = queue, "app.work", json.RawMessage(args)
	result, err := s.queue.Enqueue(context.Background(), request)
	if err != nil || !result.Created {
		s.t.Fatalf("enqueue: %+v, %v", result, err)
	}
	return result.Job
}

// claim enqueues a job on its own queue and leases it.
func (s *site) claim(queue, args string, request kiq.EnqueueRequest) *kiq.Lease {
	s.t.Helper()
	s.enqueue(queue, args, request)
	lease, err := s.queue.Fetch(context.Background(), kiq.FetchRequest{
		Instance: "host-7", Queues: []string{queue}, Labels: map[string]string{"gpu": "yes"}, Concurrency: 3, LeaseSeconds: 600,
	})
	if err != nil || lease == nil {
		s.t.Fatalf("fetch: %+v, %v", lease, err)
	}
	return lease
}

func (s *site) stored(id string) kiq.Job {
	s.t.Helper()
	job, err := s.queue.Get(context.Background(), id)
	if err != nil {
		s.t.Fatal(err)
	}
	return job
}

// populate creates one job in every state and returns their leases, if any.
// Every text a producer or handler can supply contains text.
func (s *site) populate(text string) map[kiq.State]*kiq.Lease {
	s.t.Helper()
	ctx := context.Background()
	quoted, err := json.Marshal(text)
	if err != nil {
		s.t.Fatal(err)
	}
	// Undo Marshal's HTML escaping: producers need not escape.
	args := strings.NewReplacer(`\u003c`, "<", `\u003e`, ">", `\u0026`, "&").Replace(`{"note":` + string(quoted) + `}`)
	check := func(_ kiq.State, err error) {
		s.t.Helper()
		if err != nil {
			s.t.Fatal(err)
		}
	}
	jobs := map[kiq.State]*kiq.Lease{}
	claim := func(state kiq.State) *kiq.Lease {
		lease := s.claim("q."+string(state), args, kiq.EnqueueRequest{UniqueKey: string(state) + text, Requires: map[string]string{"gpu": "yes"}})
		jobs[state] = lease
		return lease
	}

	active := claim(kiq.StateActive)
	half := 0.5
	if _, err := s.queue.Heartbeat(ctx, active.Job.ID, active.LeaseID, kiq.HeartbeatRequest{Progress: &half, Message: text, LeaseSeconds: 600}); err != nil {
		s.t.Fatal(err)
	}
	completed := claim(kiq.StateCompleted)
	check("", s.queue.Complete(ctx, completed.Job.ID, completed.LeaseID))
	dead := claim(kiq.StateDead)
	check(s.queue.Fail(ctx, dead.Job.ID, dead.LeaseID, kiq.FailRequest{Code: "broken", Message: text}))
	retrying := claim(kiq.StateRetrying)
	check(s.queue.Fail(ctx, retrying.Job.ID, retrying.LeaseID, kiq.FailRequest{Code: "flaky", Message: text, Retryable: true}))
	deferred := claim(kiq.StateDeferred)
	check(s.queue.Defer(ctx, deferred.Job.ID, deferred.LeaseID, kiq.DeferRequest{Code: "upstream_busy", Message: text}))

	later := deferred.Deadline.AddDate(0, 0, 3)
	for state, request := range map[kiq.State]kiq.EnqueueRequest{
		kiq.StateScheduled: {RunAt: &later}, kiq.StatePending: {}, kiq.StateCancelled: {},
	} {
		request.UniqueKey = string(state) + text
		jobs[state] = &kiq.Lease{Job: s.enqueue("q."+string(state), args, request)}
	}
	if _, err := s.queue.Cancel(ctx, jobs[kiq.StateCancelled].Job.ID); err != nil {
		s.t.Fatal(err)
	}
	return jobs
}

var (
	tagPattern       = regexp.MustCompile(`<([a-z][a-z0-9]*)((?:[^>"]|"[^"]*")*)>`)
	attributePattern = regexp.MustCompile(`([a-zA-Z-]+)(?:="([^"]*)")?`)
)

// crawl follows every link from the overview and returns all pages by path.
// It fails for links that leave the mount path, and for any script, inline
// style, event handler, or external reference.
func (s *site) crawl() map[string]response {
	s.t.Helper()
	pages := map[string]response{}
	pending := []string{"/"}
	for len(pending) > 0 {
		path := pending[0]
		pending = pending[1:]
		if _, seen := pages[path]; seen {
			continue
		}
		page := s.get(path, http.StatusOK)
		pages[path] = page
		if policy := page.Header.Get("Content-Security-Policy"); !strings.Contains(policy, "default-src 'none'") || strings.Contains(policy, "unsafe") || strings.Contains(policy, "script") {
			s.t.Fatalf("%s: policy %q", path, policy)
		}
		if !strings.HasPrefix(page.Header.Get("Content-Type"), "text/html") {
			continue
		}
		for _, link := range s.inspect(page) {
			target, err := page.Request.URL.Parse(link)
			if err != nil {
				s.t.Fatal(err)
			}
			target.Fragment = ""
			next, ok := strings.CutPrefix(target.String(), s.url)
			if !ok || !strings.HasPrefix(next, "/") {
				s.t.Fatalf("%s links to %s, outside the mount path", path, target)
			}
			pending = append(pending, next)
		}
	}
	return pages
}

// inspect checks a page's markup and returns its links.
func (s *site) inspect(page response) (links []string) {
	s.t.Helper()
	for _, tag := range tagPattern.FindAllStringSubmatch(page.body, -1) {
		if tag[1] == "script" || tag[1] == "style" || tag[1] == "iframe" {
			s.t.Errorf("%s contains %s", page.Request.URL, tag[0])
		}
		for _, attribute := range attributePattern.FindAllStringSubmatch(tag[2], -1) {
			name, value := strings.ToLower(attribute[1]), html.UnescapeString(attribute[2])
			switch {
			case name == "style" || strings.HasPrefix(name, "on"):
				s.t.Errorf("%s contains %s", page.Request.URL, tag[0])
			case name == "href" || name == "src" || name == "action":
				if !strings.HasPrefix(value, "./") && !strings.HasPrefix(value, "../") && !strings.HasPrefix(value, "#") {
					s.t.Errorf("%s: %s is not relative to the page", page.Request.URL, tag[0])
				}
				if name != "action" {
					links = append(links, value)
				}
			}
		}
	}
	return links
}
