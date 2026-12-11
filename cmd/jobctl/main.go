// Command jobctl submits, inspects, aborts and reruns orchestrator jobs, and manages the process
// catalog.
package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/DanBrown95/redis-job-orchestrator/client"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/redis/go-redis/v9"
)

const usage = `Usage: jobctl [global flags] <command> [args]

Commands:
  submit (-steps a,b,c | -workflow KEY) [-payload JSON | -payload-file FILE] [-id ID] [-dry-run]
  status [-json] <job id>
  list [-n 20] [-offset 0] [-json]
  abort <job id>
  rerun [-from failed|start] <job id>
  process list
  process put [-name NAME] -sequential=true|false [-disabled]
              [-default-payload JSON | -default-payload-file FILE] <process key>
  process enable <process key>
  process disable <process key>
  workflow list
  workflow show <workflow key>
  workflow put [-name NAME] -steps a,b,c [-payload JSON | -payload-file FILE] <workflow key>
  workflow delete <workflow key>

put replaces the whole entry. Payloads are merged: process default, then the saved workflow's
entry, then the job's, with JSON Merge Patch (objects merge, other values replace, null removes).

Global flags:
`

func main() {
	if err := run(context.Background(), os.Args[1:], os.Stdout, os.Stderr); err != nil {
		if !errors.Is(err, flag.ErrHelp) {
			fmt.Fprintln(os.Stderr, "jobctl:", err)
		}
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	global := flag.NewFlagSet("jobctl", flag.ContinueOnError)
	global.SetOutput(stderr)
	redisURL := global.String("redis", envOr("JOBCTL_REDIS", "redis://localhost:6379"), "Redis URL (env JOBCTL_REDIS)")
	prefix := global.String("prefix", envOr("JOBCTL_PREFIX", "redis-job-orchestrator:dev"), "key prefix, the orchestrator's Redis.StreamPrefix (env JOBCTL_PREFIX)")
	ttlHours := global.Int("ttl-hours", 720, "job record TTL in hours; match the orchestrator's JobRecordTTLHours (0 = keep forever)")
	global.Usage = func() {
		fmt.Fprint(stderr, usage)
		global.PrintDefaults()
	}
	if err := global.Parse(args); err != nil {
		return err
	}
	if global.NArg() == 0 {
		global.Usage()
		return flag.ErrHelp
	}

	opt, err := redis.ParseURL(*redisURL)
	if err != nil {
		return fmt.Errorf("invalid -redis URL: %w", err)
	}
	rdb := redis.NewClient(opt)
	defer rdb.Close()
	c := client.New(rdb, protocol.Keys{Prefix: *prefix}, client.WithRecordTTL(time.Duration(*ttlHours)*time.Hour))

	cmd, rest := global.Arg(0), global.Args()[1:]
	switch cmd {
	case "submit":
		return cmdSubmit(ctx, c, rest, stdout, stderr)
	case "status":
		return cmdStatus(ctx, c, rest, stdout, stderr)
	case "list":
		return cmdList(ctx, c, rest, stdout, stderr)
	case "abort":
		return cmdAbort(ctx, c, rest, stdout, stderr)
	case "rerun":
		return cmdRerun(ctx, c, rest, stdout, stderr)
	case "process":
		return cmdProcess(ctx, c, rest, stdout, stderr)
	case "workflow":
		return cmdWorkflow(ctx, c, rest, stdout, stderr)
	default:
		global.Usage()
		return fmt.Errorf("unknown command %q", cmd)
	}
}

// parse parses flags that may come before or after the positional arguments, and checks the
// number of positional arguments.
func parse(fs *flag.FlagSet, args []string, positional int) ([]string, error) {
	var pos []string
	for {
		if err := fs.Parse(args); err != nil {
			return nil, err
		}
		if fs.NArg() == 0 {
			break
		}
		pos = append(pos, fs.Arg(0))
		args = fs.Args()[1:]
	}
	if len(pos) != positional {
		return nil, fmt.Errorf("%s: expected %d argument(s), got %d", fs.Name(), positional, len(pos))
	}
	return pos, nil
}

func newFlags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}

func cmdSubmit(ctx context.Context, c *client.Client, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("submit", stderr)
	steps := fs.String("steps", "", "comma-separated process keys, in order")
	saved := fs.String("workflow", "", "key of a saved workflow to use instead of -steps")
	payload := fs.String("payload", "", `payload overrides keyed by process key, e.g. {"video.transcode":{"format":"h264"}}`)
	payloadFile := fs.String("payload-file", "", "file containing the payload overrides")
	id := fs.String("id", "", "job ID (default: a new ULID)")
	dryRun := fs.Bool("dry-run", false, "print the job that would be sent, with its merged payload, and send nothing")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	if *steps != "" && *saved != "" {
		return errors.New("submit: use -steps or -workflow, not both")
	}
	p, err := readPayload("submit", *payload, *payloadFile)
	if err != nil {
		return err
	}

	req := client.SubmitRequest{ID: *id, Workflow: splitList(*steps), SavedWorkflow: *saved, Payload: p}
	if *dryRun {
		job, err := c.Prepare(ctx, req)
		if err != nil {
			return err
		}
		return printJSON(stdout, job)
	}
	jobID, err := c.Submit(ctx, req)
	if err != nil {
		return err
	}
	fmt.Fprintln(stdout, jobID)
	return nil
}

// readPayload reads a JSON object keyed by process key from a flag value or a file.
func readPayload(cmd, inline, file string) (map[string]json.RawMessage, error) {
	if inline != "" && file != "" {
		return nil, fmt.Errorf("%s: use -payload or -payload-file, not both", cmd)
	}
	raw := []byte(inline)
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	if len(raw) == 0 {
		return nil, nil
	}
	var p map[string]json.RawMessage
	if err := json.Unmarshal(raw, &p); err != nil {
		return nil, fmt.Errorf("%s: payload must be a JSON object keyed by process key: %w", cmd, err)
	}
	return p, nil
}

// readJSON reads a JSON value from a flag value or a file; it returns nil when both are empty.
func readJSON(cmd, name, inline, file string) (json.RawMessage, error) {
	if inline != "" && file != "" {
		return nil, fmt.Errorf("%s: use -%s or -%s-file, not both", cmd, name, name)
	}
	raw := []byte(inline)
	if file != "" {
		b, err := os.ReadFile(file)
		if err != nil {
			return nil, err
		}
		raw = b
	}
	if len(raw) == 0 {
		return nil, nil
	}
	if !json.Valid(raw) {
		return nil, fmt.Errorf("%s: -%s is not valid JSON", cmd, name)
	}
	return json.RawMessage(raw), nil
}

func splitList(s string) []string {
	var out []string
	for v := range strings.SplitSeq(s, ",") {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}

func cmdStatus(ctx context.Context, c *client.Client, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("status", stderr)
	asJSON := fs.Bool("json", false, "print the record as JSON")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	r, err := c.Get(ctx, pos[0])
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(stdout, r)
	}

	w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintf(w, "Job\t%s\n", r.ID)
	fmt.Fprintf(w, "Status\t%s\n", r.Status)
	if r.Error != "" {
		fmt.Fprintf(w, "Error\t%s\n", r.Error)
	}
	fmt.Fprintf(w, "Created\t%s\n", formatTime(r.CreatedUTC))
	if !r.StartedUTC.IsZero() {
		fmt.Fprintf(w, "Started\t%s\n", formatTime(r.StartedUTC))
	}
	if !r.CompletedUTC.IsZero() {
		fmt.Fprintf(w, "Finished\t%s (%s)\n", formatTime(r.CompletedUTC), r.CompletedUTC.Sub(r.CreatedUTC).Round(time.Millisecond))
	}
	if r.SavedWorkflow != "" {
		fmt.Fprintf(w, "Saved workflow\t%s\n", r.SavedWorkflow)
	}
	if r.RerunOf != "" {
		fmt.Fprintf(w, "Rerun of\t%s (%s)\n", r.RerunOf, r.RerunMode)
	}
	if len(r.Reruns) > 0 {
		fmt.Fprintf(w, "Reruns\t%s\n", strings.Join(r.Reruns, ", "))
	}
	fmt.Fprintln(w)

	header := "STEP\tPROCESS\tSTATUS\tERROR"
	if r.RerunOf != "" {
		header = "STEP\tORIGINAL STEP\tPROCESS\tSTATUS\tERROR"
	}
	fmt.Fprintln(w, header)
	for _, s := range r.Steps {
		status := string(s.Status)
		if status == "" {
			status = "-"
		}
		if r.RerunOf != "" {
			orig := "-"
			if s.Index < len(r.RerunSteps) {
				orig = fmt.Sprint(r.RerunSteps[s.Index])
			}
			fmt.Fprintf(w, "%d\t%s\t%s\t%s\t%s\n", s.Index, orig, s.ProcessKey, status, s.Error)
		} else {
			fmt.Fprintf(w, "%d\t%s\t%s\t%s\n", s.Index, s.ProcessKey, status, s.Error)
		}
	}
	return w.Flush()
}

func cmdList(ctx context.Context, c *client.Client, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("list", stderr)
	n := fs.Int("n", 20, "how many jobs to show")
	offset := fs.Int("offset", 0, "how many of the newest jobs to skip")
	asJSON := fs.Bool("json", false, "print the records as JSON")
	if _, err := parse(fs, args, 0); err != nil {
		return err
	}
	records, err := c.List(ctx, *offset, *n)
	if err != nil {
		return err
	}
	if *asJSON {
		return printJSON(stdout, records)
	}
	w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
	fmt.Fprintln(w, "JOB\tSTATUS\tCREATED\tWORKFLOW\tRERUN OF")
	for _, r := range records {
		workflow := strings.Join(r.Job.Workflow, ",")
		if r.SavedWorkflow != "" {
			workflow = fmt.Sprintf("%s (%d steps)", r.SavedWorkflow, len(r.Job.Workflow))
		}
		fmt.Fprintf(w, "%s\t%s\t%s\t%s\t%s\n", r.ID, r.Status, formatTime(r.CreatedUTC), workflow, r.RerunOf)
	}
	return w.Flush()
}

func cmdAbort(ctx context.Context, c *client.Client, args []string, stdout, stderr io.Writer) error {
	pos, err := parse(newFlags("abort", stderr), args, 1)
	if err != nil {
		return err
	}
	if err := c.Abort(ctx, pos[0]); err != nil {
		return err
	}
	fmt.Fprintf(stdout, "abort requested for %s; it stops when its current step reports back\n", pos[0])
	return nil
}

func cmdRerun(ctx context.Context, c *client.Client, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("rerun", stderr)
	from := fs.String("from", "failed", "failed: only the steps that didn't complete; start: the whole workflow")
	pos, err := parse(fs, args, 1)
	if err != nil {
		return err
	}
	var mode protocol.RerunMode
	switch *from {
	case "failed":
		mode = protocol.RerunFromFailed
	case "start":
		mode = protocol.RerunFromStart
	default:
		return fmt.Errorf("rerun: -from must be failed or start, got %q", *from)
	}
	newID, err := c.Rerun(ctx, pos[0], mode)
	if newID != "" {
		fmt.Fprintln(stdout, newID)
	}
	return err
}

func cmdProcess(ctx context.Context, c *client.Client, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("process: expected list, put, enable or disable")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "list":
		if _, err := parse(newFlags("process list", stderr), rest, 0); err != nil {
			return err
		}
		entries, err := c.Processes(ctx)
		if err != nil {
			return err
		}
		w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "PROCESS\tNAME\tSEQUENTIAL\tENABLED\tDEFAULT PAYLOAD")
		for _, e := range entries {
			if e.Err != nil {
				fmt.Fprintf(w, "%s\t(invalid entry: %v)\t\t\t\n", e.Key, e.Err)
				continue
			}
			fmt.Fprintf(w, "%s\t%s\t%t\t%t\t%s\n", e.Key, e.Name, e.IsSequential, e.IsEnabled, compact(e.DefaultPayload))
		}
		return w.Flush()

	case "put":
		fs := newFlags("process put", stderr)
		name := fs.String("name", "", "readable name")
		sequential := fs.String("sequential", "", "true: runs on its own; false: runs alongside neighbouring parallel steps (required)")
		disabled := fs.Bool("disabled", false, "add the process disabled")
		defPayload := fs.String("default-payload", "", "the process's default payload entry (JSON)")
		defPayloadFile := fs.String("default-payload-file", "", "file containing the default payload entry")
		pos, err := parse(fs, rest, 1)
		if err != nil {
			return err
		}
		if *sequential != "true" && *sequential != "false" {
			return errors.New("process put: -sequential=true or -sequential=false is required")
		}
		defaults, err := readJSON("process put", "default-payload", *defPayload, *defPayloadFile)
		if err != nil {
			return err
		}
		return c.PutProcess(ctx, protocol.Process{
			Key:            pos[0],
			Name:           *name,
			IsSequential:   *sequential == "true",
			IsEnabled:      !*disabled,
			DefaultPayload: defaults,
		})

	case "enable", "disable":
		pos, err := parse(newFlags("process "+sub, stderr), rest, 1)
		if err != nil {
			return err
		}
		return c.SetProcessEnabled(ctx, pos[0], sub == "enable")

	default:
		return fmt.Errorf("process: unknown subcommand %q", sub)
	}
}

func printJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

func formatTime(t time.Time) string {
	if t.IsZero() {
		return "-"
	}
	return t.Format(time.RFC3339)
}

func envOr(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func cmdWorkflow(ctx context.Context, c *client.Client, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return errors.New("workflow: expected list, show, put or delete")
	}
	sub, rest := args[0], args[1:]
	switch sub {
	case "list":
		if _, err := parse(newFlags("workflow list", stderr), rest, 0); err != nil {
			return err
		}
		entries, err := c.Workflows(ctx)
		if err != nil {
			return err
		}
		w := tabwriter.NewWriter(stdout, 0, 0, 2, ' ', 0)
		fmt.Fprintln(w, "WORKFLOW\tNAME\tSTEPS")
		for _, e := range entries {
			if e.Err != nil {
				fmt.Fprintf(w, "%s\t(invalid entry: %v)\t\n", e.Key, e.Err)
				continue
			}
			fmt.Fprintf(w, "%s\t%s\t%s\n", e.Key, e.Name, strings.Join(e.Steps, ","))
		}
		return w.Flush()

	case "show":
		pos, err := parse(newFlags("workflow show", stderr), rest, 1)
		if err != nil {
			return err
		}
		wf, err := c.Workflow(ctx, pos[0])
		if err != nil {
			return err
		}
		return printJSON(stdout, protocol.WorkflowEntry{Name: wf.Name, Steps: wf.Steps, Payload: wf.Payload})

	case "put":
		fs := newFlags("workflow put", stderr)
		name := fs.String("name", "", "readable name")
		steps := fs.String("steps", "", "comma-separated process keys, in order (required)")
		payload := fs.String("payload", "", "payload overrides keyed by process key (JSON)")
		payloadFile := fs.String("payload-file", "", "file containing the payload overrides")
		pos, err := parse(fs, rest, 1)
		if err != nil {
			return err
		}
		p, err := readPayload("workflow put", *payload, *payloadFile)
		if err != nil {
			return err
		}
		return c.PutWorkflow(ctx, protocol.Workflow{Key: pos[0], Name: *name, Steps: splitList(*steps), Payload: p})

	case "delete":
		pos, err := parse(newFlags("workflow delete", stderr), rest, 1)
		if err != nil {
			return err
		}
		return c.DeleteWorkflow(ctx, pos[0])

	default:
		return fmt.Errorf("workflow: unknown subcommand %q", sub)
	}
}

// compact prints a JSON value on one line, or "-" when there is none.
func compact(v json.RawMessage) string {
	if len(v) == 0 {
		return "-"
	}
	var b bytes.Buffer
	if err := json.Compact(&b, v); err != nil {
		return string(v)
	}
	return b.String()
}
