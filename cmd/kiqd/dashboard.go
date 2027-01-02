package main

import (
	"log/slog"
	"net/http"
	"net/url"

	"github.com/bigpod98/GoQueueKiq/dashboard"
	"github.com/bigpod98/GoQueueKiq/server"
)

// Values of --dashboard.
const (
	dashboardOff       = "off"
	dashboardReadOnly  = "read-only"
	dashboardReadWrite = "read-write"
)

// withDashboard adds the dashboard to the API unless it is off. It shows every
// queue, so it requires the same credentials as the API's global views.
func withDashboard(mode string, engine *server.Engine, api *server.Handler, log *slog.Logger) http.Handler {
	if mode == dashboardOff {
		return api
	}
	pages := dashboard.New(engine, dashboard.Options{
		ReadOnly: mode != dashboardReadWrite,
		Changed: func(r *http.Request, change dashboard.Change) {
			username, _, _ := r.BasicAuth() // verified by RequireAdmin
			credential, _ := url.PathUnescape(username)
			fields := []any{"action", change.Action}
			if change.Schedule != "" {
				fields = append(fields, "schedule", change.Schedule)
			} else {
				fields = append(fields, "queue", change.Queue)
			}
			fields = append(fields, "credential", credential)
			if change.Job != nil {
				fields = append(fields, "job", change.Job.ID)
			}
			log.Info("dashboard action accepted", fields...)
		},
	})
	mux := http.NewServeMux()
	mux.Handle("/", api)
	mux.Handle("/dashboard/", api.RequireAdmin(http.StripPrefix("/dashboard", pages)))
	return mux
}
