# Web dashboard

The `dashboard` package is an optional web interface for operators. It shows
job counts, queue latency, queues, jobs by state, single jobs, schedules and workers.
Operators can pause and resume queues, and cancel, retry and delete jobs.
The Schedules page lists each [recurring job](design.md#recurring-jobs), its
timing, policies and last and next runs. Operators can pause or resume a
schedule or queue a manual run, even while paused. Run now opens the new job.
The last job link can expire when the job is deleted or pruned. Register,
edit and remove schedules through the client or CLI.

The dashboard works without JavaScript and loads nothing from other sites.

Mount it in an application that [embeds the engine](design.md#deployment-modes),
or let [kiqd serve it](#serving-it-from-kiqd). Programs that do not import the
package do not link it.

## Mounting it in an application

`dashboard.New` returns an `http.Handler`. **It performs no authentication.**
Everyone who reaches it sees every queue and, by default, can change them.
Put it behind the check that protects the rest of your admin area.

```go
pages := dashboard.New(engine, dashboard.Options{})
mux.Handle("/admin/jobs/", http.StripPrefix("/admin/jobs", requireAdmin(pages)))
```

`engine` is the `*server.Engine` the application already uses, with any
backend. Any path works, because every link is relative to the current page.
Strip the whole mount path, as above. Include static files under `assets/` in
the same check.

Maintenance still needs [`engine.Run`](design.md#deployment-modes) somewhere.
The dashboard does not run it.

## Limiting changes

Set `ReadOnly` to offer no changes and refuse every attempt. To decide per
request, supply `Authorize`. The engine still decides whether the job's state
permits the change.

```go
dashboard.Options{
	Authorize: func(r *http.Request, change dashboard.Change) bool {
		user := currentUser(r.Context())
		return user.IsOperator && change.Action != dashboard.ActionDelete
	},
	Changed: func(r *http.Request, change dashboard.Change) {
		audit(r.Context(), change.Action, change.Queue, change.Schedule)
	},
}
```

`Authorize` runs before each change and also while a page is rendered, to
leave out buttons that would fail. Keep it cheap and free of side effects.
`Changed` runs after the engine accepts an action, even if it had no effect
(for example, a request to cancel a job that already finished). It records
accepted requests, so do not use it to count state transitions.
`change.Job` is nil for
queue and schedule changes. Authorize schedule operations by `change.Schedule`,
the deployment-wide name. The queue can change on re-registration, so
`change.Queue` is empty for these actions. An application granting only
queue-specific access should deny all changes with a nonempty `change.Schedule`.

## Hiding private data

Args hold whatever producers enqueued, and error messages often quote it.
`Redact` edits a copy of each job before it is shown, in lists too. Use the
supplied `HideData` to withhold args, unique keys, and error, deferral and
progress messages. Error codes stay visible.

```go
dashboard.Options{Redact: dashboard.HideData}
```

Supply your own function to hide less, or to decide by request.

```go
Redact: func(r *http.Request, job *kiq.Job) {
	if !currentUser(r.Context()).MaySeePersonalData {
		dashboard.HideData(r, job)
	}
},
```

Queue names, job types, requirement labels, codes and worker names are always
shown unless the hook changes them. Lease credentials never reach the pages or
the hooks. Backend failures appear as a general message; the details go to
`server.Config.Log`.

## Display titles

Applications that use one job type for many kinds of work can supply titles.
`Titles` receives all jobs of a page at once, so one database query is enough.

```go
Titles: func(r *http.Request, jobs []kiq.Job) map[string]string {
	titles, err := store.TitlesForJobs(r.Context(), jobs) // by job ID
	if err != nil {
		log.Print(err)
	}
	return titles
},
```

Jobs without a title show their type. This hook and `Authorize` receive
unredacted jobs. A title is escaped but otherwise shown as it is returned, so
leave private data out of it.

## Request forgery and response headers

Changes are made only by POST. Each one passes two checks.

- The browser must send `Sec-Fetch-Site: same-origin`. If that header is
  absent, Go's `http.CrossOriginProtection` checks that the `Origin` header
  names the request host. Forms with neither header return 403.
- The form must repeat a random token from the `kiq-dashboard` cookie (named
  `__Host-kiq-dashboard` when Go terminates TLS). The cookie is `HttpOnly`
  and `SameSite=Lax`. Replicas need no shared secret.

When a proxy terminates TLS and forwards plain HTTP, the dashboard sees
an HTTP request and uses `kiq-dashboard`. Serve the public endpoint only
over HTTPS. Preserve the original `Host`, `Sec-Fetch-Site` and `Origin`
headers through the proxy. If the application also checks form tokens,
make sure the checks are compatible with the dashboard’s own forms.

Every response sets a `Content-Security-Policy` that allows only the
dashboard's own stylesheet, icon and forms. It forbids scripts and framing.
Pages are not cached. Do not replace these headers in outer middleware.

## Serving it from kiqd

kiqd leaves the dashboard off unless you choose a mode.

| `--dashboard` (`KIQ_DASHBOARD`) | Effect |
| --- | --- |
| `off` (default) | No dashboard routes |
| `read-only` | Serves `/dashboard/` without changes |
| `read-write` | Serves `/dashboard/` with every change |

Browsers ask for a user name and password. Enter the ID of a
[credential](../api/http.md#credentials) and its token. Type any colon in
the ID as `%3A` because Basic authentication uses a colon as its separator.
The credential needs the `admin` role and unrestricted queue access. As in
the API, these admins can see job arguments and messages. kiqd logs each
accepted action with the credential ID.

**Use HTTPS outside a trusted network**, because the browser sends the token
with every request and keeps it until it closes. If workers reach kiqd through
a public ingress, consider leaving `/dashboard/` out of that route.

To try it with the [development server](../README.md#with-kiqd), start the
server as follows and open <http://127.0.0.1:7480/dashboard/>. Sign in as `dev`
with the token from `.kiq-dev/token`.

```sh
KIQ_DASHBOARD=read-write make dev-kiqd
```

## Limits

- Lists are in the engine's order, oldest first, 50 jobs to a page. Large args
  can make a page shorter. Jobs that change state between pages can shift the
  next page.
- A job's page shows at most the first 64 KiB of its args.
- Pages do not update themselves. Times are in UTC.
- Use [`/metrics`](../api/http.md#operations) with Prometheus for history.
