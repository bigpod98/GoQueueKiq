package client

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/bigpod98/GoQueueKiq/kiq"
)

// Schedules lists all registrations in name order.
func (c *Client) Schedules(ctx context.Context) ([]kiq.Schedule, error) {
	var response kiq.SchedulesResponse
	_, err := c.do(ctx, http.MethodGet, "/v1/schedules", nil, nil, &response, 0)
	return response.Schedules, err
}

// RegisterSchedule creates or updates a named recurring job.
func (c *Client) RegisterSchedule(ctx context.Context, req kiq.ScheduleRequest) (kiq.Schedule, error) {
	return c.postSchedule(ctx, req.Name, "/v1/schedules", req)
}

func schedulePath(name string) string { return "/v1/schedules/" + url.PathEscape(name) }

func (c *Client) postSchedule(ctx context.Context, name, path string, body any) (kiq.Schedule, error) {
	var s kiq.Schedule
	_, err := c.do(ctx, http.MethodPost, path, nil, body, &s, 0)
	if err == nil && s.Name != name {
		return kiq.Schedule{}, fmt.Errorf("%w: schedule name disagrees with request", ErrProtocol)
	}
	return s, err
}

// RunSchedule enqueues a manual run without moving the next automatic run.
// Repeating the request may create another job.
func (c *Client) RunSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return c.postSchedule(ctx, name, schedulePath(name)+"/run", struct{}{})
}

// PauseSchedule stops automatic enqueues.
func (c *Client) PauseSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return c.postSchedule(ctx, name, schedulePath(name)+"/pause", struct{}{})
}

// ResumeSchedule restarts automatic enqueues in the future.
func (c *Client) ResumeSchedule(ctx context.Context, name string) (kiq.Schedule, error) {
	return c.postSchedule(ctx, name, schedulePath(name)+"/resume", struct{}{})
}

// RemoveSchedule forgets a registration without cancelling existing jobs.
func (c *Client) RemoveSchedule(ctx context.Context, name string) error {
	_, err := c.do(ctx, http.MethodDelete, schedulePath(name), nil, nil, nil, 0, http.StatusNoContent)
	return err
}
