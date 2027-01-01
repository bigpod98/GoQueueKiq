// kiq is the GoQueueKiq operator CLI. It generates credentials and manages
// jobs, recurring schedules and queues through kiqd.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/bigpod98/GoQueueKiq/client"
	"github.com/bigpod98/GoQueueKiq/kiq"
	"github.com/bigpod98/GoQueueKiq/server"
)

var version = "dev"

const usage = `Usage: kiq <command> [options] [arguments]

Commands:
  token                 Generate a token and its SHA-256 hash for the credential file
  enqueue               Enqueue a job (--queue, --type, and optional --args JSON)
  get JOB_ID            Print a job
  find UNIQUE_KEY       Print the unfinished job holding a unique key
  list                  List jobs in a state (--state, --queue, --limit, --cursor)
  cancel JOB_ID         Cancel a job, or ask its worker to stop
  retry JOB_ID          Make a dead or cancelled job pending again (admin)
  delete JOB_ID         Delete a finished job (admin)
  queues                Summarize queues, including whether each is paused (admin)
  queue QUEUE           Summarize one queue, including whether it is paused (admin)
  pause QUEUE           Stop new claims from a queue on every engine (admin)
  resume QUEUE          Let workers claim a paused queue's jobs again (admin)
  stats                 Show job counts by state, quarantine count and lifetime totals (admin)
  workers               List recently seen workers (admin)
  version               Print the build version

Recurring jobs (unrestricted admin):
  schedules               List schedules and last and next runs
  schedule-register NAME  Register or update (--cron or --interval-seconds, --queue, --type)
  schedule-run NAME       Enqueue a manual run
  schedule-pause NAME     Stop automatic enqueues
  schedule-resume NAME    Restart automatic enqueues
  schedule-remove NAME    Remove a schedule, keeping existing jobs

Every command except token and version calls kiqd at --url (KIQ_URL) with
the token in KIQ_TOKEN. Output is JSON. Options precede arguments, for
example: kiq pause --url https://kiq.example.com media.encode

Pausing keeps running jobs going and keeps every waiting job; enqueue,
cancel, retry, and delete still work. Pause and resume are safe to repeat.
`

func main() {
	if len(os.Args) < 2 {
		fmt.Fprint(os.Stderr, usage)
		os.Exit(2)
	}
	if err := run(os.Args[1], os.Args[2:]); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return
		}
		fmt.Fprintln(os.Stderr, "kiq:", err)
		os.Exit(1)
	}
}

func output(value any) error {
	encoder := json.NewEncoder(os.Stdout)
	encoder.SetIndent("", "  ")
	return encoder.Encode(value)
}

// labels parses repeated key=value flags.
type labels map[string]string

func (l labels) String() string { return fmt.Sprint(map[string]string(l)) }

func (l labels) Set(value string) error {
	key, val, ok := strings.Cut(value, "=")
	if !ok {
		return errors.New("use key=value")
	}
	l[key] = val
	return nil
}

// operands lists the API commands and their required positional arguments.
var operands = map[string]string{
	"enqueue": "", "list": "", "queues": "", "stats": "", "workers": "",
	"get": " JOB_ID", "find": " UNIQUE_KEY", "cancel": " JOB_ID", "retry": " JOB_ID", "delete": " JOB_ID",
	"schedules": "", "schedule-register": " NAME", "schedule-run": " NAME",
	"schedule-pause": " NAME", "schedule-resume": " NAME", "schedule-remove": " NAME",
	"queue": " QUEUE", "pause": " QUEUE", "resume": " QUEUE",
}

// commandUsage prints a command's synopsis and its options in the
// --long-option form.
func commandUsage(flags *flag.FlagSet, command string) {
	out := flags.Output()
	fmt.Fprintf(out, "Usage: kiq %s [options]%s\n\nOptions:\n", command, operands[command])
	flags.VisitAll(func(f *flag.Flag) {
		kind, usage := flag.UnquoteUsage(f)
		fmt.Fprintf(out, "  --%s", f.Name)
		if kind != "" {
			fmt.Fprintf(out, " %s", kind)
		}
		fmt.Fprintf(out, "\n        %s", usage)
		switch f.DefValue {
		case "", "0", "false", "0s":
		default:
			fmt.Fprintf(out, " (default %s)", f.DefValue)
		}
		fmt.Fprintln(out)
	})
}

func run(command string, args []string) error {
	switch command {
	case "help", "--help", "-h":
		fmt.Print(usage)
		return nil
	case "version", "--version":
		fmt.Println("kiq", version)
		return nil
	case "token":
		token := kiq.NewToken()
		return output(map[string]string{"token": token, "tokenSha256": server.HashToken(token)})
	}

	operand, known := operands[command]
	if !known {
		return fmt.Errorf("unknown command %q; run kiq help", command)
	}
	flags := flag.NewFlagSet("kiq "+command, flag.ContinueOnError)
	flags.Usage = func() { commandUsage(flags, command) }
	url := flags.String("url", os.Getenv("KIQ_URL"), "kiqd URL (KIQ_URL)")
	insecure := flags.Bool("allow-insecure-http", false, "permit a plain-HTTP URL for local development")
	timeout := flags.Duration("timeout", 30*time.Second, "request timeout")
	var enqueue kiq.EnqueueRequest
	var schedule kiq.ScheduleRequest
	var argsJSON, runAt string
	var delay time.Duration
	requires := labels{}
	var list client.ListOptions
	switch command {
	case "enqueue", "schedule-register":
		flags.StringVar(&enqueue.Queue, "queue", "", "queue name")
		flags.StringVar(&enqueue.Type, "type", "", "job type")
		flags.StringVar(&argsJSON, "args", "", "job args as JSON")
		flags.Var(requires, "require", "worker label the job requires, as key=value (repeatable)")
		if command == "schedule-register" {
			flags.StringVar(&schedule.Cron, "cron", "", "five numeric cron fields")
			flags.StringVar(&schedule.TimeZone, "time-zone", "", "IANA time zone for cron (default UTC)")
			flags.IntVar(&schedule.IntervalSeconds, "interval-seconds", 0, "fixed interval in seconds")
			flags.BoolVar(&schedule.SkipMissed, "skip-missed", false, "skip overdue runs after three maintenance intervals or five seconds, whichever is longer")
			flags.BoolVar(&schedule.AllowOverlap, "allow-overlap", false, "enqueue even if the previous job is unfinished")
			flags.BoolVar(&schedule.StartPaused, "start-paused", false, "pause on first registration")
		} else {
			flags.StringVar(&enqueue.UniqueKey, "unique-key", "", "unique key: return the unfinished job holding it instead")
			flags.StringVar(&runAt, "run-at", "", "run time (RFC 3339)")
			flags.DurationVar(&delay, "in", 0, "delay before the job runs")
		}
		flags.IntVar(&enqueue.MaxAttempts, "max-attempts", 0, fmt.Sprintf("attempts before the job dies (default %d)", kiq.DefaultMaxAttempts))
		flags.IntVar(&enqueue.MaxDeferrals, "max-deferrals", 0, fmt.Sprintf("deferrals before the job dies (default %d)", kiq.DefaultMaxDeferrals))
		flags.IntVar(&enqueue.TimeoutSeconds, "timeout-seconds", 0, "per-attempt execution limit")
	case "list":
		flags.Func("state", "job state: "+fmt.Sprint(kiq.States), func(value string) error {
			list.State = kiq.State(value)
			return nil
		})
		flags.StringVar(&list.Queue, "queue", "", "restrict to one queue")
		flags.IntVar(&list.Limit, "limit", 0, "page size")
		flags.StringVar(&list.Cursor, "cursor", "", "cursor from the previous page")
	}
	if err := flags.Parse(args); err != nil {
		return err
	}
	c, err := client.New(*url, os.Getenv("KIQ_TOKEN"), client.Options{AllowHTTP: *insecure, RequestTimeout: *timeout})
	if err != nil {
		return fmt.Errorf("%w (set KIQ_URL and KIQ_TOKEN)", err)
	}
	ctx := context.Background()
	if operand != "" && flags.NArg() != 1 {
		return fmt.Errorf("%s takes exactly one argument", command)
	}
	if operand == "" && flags.NArg() != 0 {
		return fmt.Errorf("%s takes no arguments", command)
	}
	arg := flags.Arg(0)

	switch command {
	case "enqueue", "schedule-register":
		if argsJSON != "" {
			enqueue.Args = json.RawMessage(argsJSON)
			if !json.Valid(enqueue.Args) {
				return errors.New("--args must be JSON")
			}
		}
		if len(requires) > 0 {
			enqueue.Requires = requires
		}
		if command == "schedule-register" {
			schedule.Name, schedule.Job = arg, enqueue
			return outputResult(c.RegisterSchedule(ctx, schedule))
		}
		switch {
		case runAt != "" && delay != 0:
			return errors.New("use --run-at or --in, not both")
		case runAt != "":
			parsed, err := time.Parse(time.RFC3339, runAt)
			if err != nil {
				return fmt.Errorf("--run-at: %w", err)
			}
			enqueue.RunAt = &parsed
		case delay != 0:
			at := time.Now().Add(delay)
			enqueue.RunAt = &at
		}
		return outputResult(c.Enqueue(ctx, enqueue))
	case "get":
		return outputResult(c.Get(ctx, arg))
	case "find":
		return outputResult(c.GetByUniqueKey(ctx, arg))
	case "cancel":
		return outputResult(c.Cancel(ctx, arg))
	case "retry":
		return outputResult(c.Retry(ctx, arg))
	case "delete":
		if err := c.Delete(ctx, arg); err != nil {
			return err
		}
		return output(map[string]string{"deleted": arg})
	case "list":
		if list.State == "" {
			return errors.New("--state is required")
		}
		return outputResult(c.List(ctx, list))
	case "queue":
		return outputResult(c.Queue(ctx, arg))
	case "pause":
		return outputResult(c.PauseQueue(ctx, arg))
	case "resume":
		return outputResult(c.ResumeQueue(ctx, arg))
	case "schedules":
		return outputResult(c.Schedules(ctx))
	case "schedule-run":
		return outputResult(c.RunSchedule(ctx, arg))
	case "schedule-pause":
		return outputResult(c.PauseSchedule(ctx, arg))
	case "schedule-resume":
		return outputResult(c.ResumeSchedule(ctx, arg))
	case "schedule-remove":
		if err := c.RemoveSchedule(ctx, arg); err != nil {
			return err
		}
		return output(map[string]string{"removed": arg})
	case "queues":
		return outputResult(c.Queues(ctx))
	case "stats":
		return outputResult(c.Stats(ctx))
	case "workers":
		return outputResult(c.Workers(ctx))
	}
	panic("unreachable")
}

func outputResult(value any, err error) error {
	if err != nil {
		return err
	}
	return output(value)
}
