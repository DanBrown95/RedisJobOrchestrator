// Package client starts, inspects, aborts and reruns orchestrator jobs, and manages the process
// catalog. It talks only to Redis, using the layout in package protocol.
package client

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/oklog/ulid/v2"
	"github.com/redis/go-redis/v9"
)

var (
	ErrNotFound         = errors.New("job not found")
	ErrJobExists        = errors.New("job ID already exists")
	ErrNotFinished      = errors.New("job has not finished")
	ErrFinished         = errors.New("job has already finished")
	ErrNothingToRerun   = errors.New("every step completed; nothing to rerun")
	ErrProcessNotFound  = errors.New("process not found in catalog")
	ErrWorkflowNotFound = errors.New("saved workflow not found")
)

// DefaultRecordTTL matches JobRecordTTLHours in config/appsettings.json.
const DefaultRecordTTL = 30 * 24 * time.Hour

type Client struct {
	rdb   redis.Cmdable
	keys  protocol.Keys
	ttl   time.Duration
	now   func() time.Time
	newID func() string
}

type Option func(*Client)

// WithRecordTTL sets how long a job record lives after its last change. Use the orchestrator's
// JobRecordTTLHours; 0 keeps records forever.
func WithRecordTTL(ttl time.Duration) Option {
	return func(c *Client) { c.ttl = ttl }
}

func New(rdb redis.Cmdable, keys protocol.Keys, opts ...Option) *Client {
	c := &Client{
		rdb:   rdb,
		keys:  keys,
		ttl:   DefaultRecordTTL,
		now:   func() time.Time { return time.Now().UTC() },
		newID: func() string { return ulid.Make().String() },
	}
	for _, o := range opts {
		o(c)
	}
	return c
}

// SubmitRequest describes a new job. Set Workflow or SavedWorkflow, not both.
type SubmitRequest struct {
	// ID is optional; a ULID is generated when it's empty.
	ID string
	// Workflow lists the job's process keys in run order.
	Workflow []string
	// SavedWorkflow is the key of a saved workflow to take the steps and payload overrides from.
	SavedWorkflow string
	// Payload is merged over the saved workflow's payload and the processes' default payloads,
	// keyed by process key (see Prepare).
	Payload map[string]json.RawMessage
}

// Prepare builds the job Submit would send, without writing anything. It takes the steps from the
// request or the saved workflow and checks every process is in the catalog and enabled. It builds
// each process's payload by starting from its catalog default, then applying the saved workflow's
// entry and then the request's entry with JSON Merge Patch (RFC 7396): objects merge recursively,
// any other value replaces, and null removes. The job's ID is the request's, so it's empty unless
// one was given.
func (c *Client) Prepare(ctx context.Context, req SubmitRequest) (protocol.Job, error) {
	steps := req.Workflow
	var saved map[string]json.RawMessage
	if req.SavedWorkflow != "" {
		if len(req.Workflow) > 0 {
			return protocol.Job{}, errors.New("set a workflow or a saved workflow, not both")
		}
		wf, err := c.Workflow(ctx, req.SavedWorkflow)
		if err != nil {
			return protocol.Job{}, err
		}
		steps, saved = wf.Steps, wf.Payload
	}

	procs, err := c.lookupProcesses(ctx, steps)
	if err != nil {
		return protocol.Job{}, err
	}
	if err := requireEnabled(steps, procs); err != nil {
		return protocol.Job{}, err
	}
	if err := checkPayloadKeys(steps, req.Payload); err != nil {
		return protocol.Job{}, err
	}

	payload := map[string]json.RawMessage{}
	for _, key := range steps {
		if d := procs[key].DefaultPayload; len(d) > 0 {
			payload[key] = d
		}
	}
	if err := applyPatch(payload, saved); err != nil {
		return protocol.Job{}, fmt.Errorf("saved workflow %s payload: %w", req.SavedWorkflow, err)
	}
	if err := applyPatch(payload, req.Payload); err != nil {
		return protocol.Job{}, fmt.Errorf("payload: %w", err)
	}

	return protocol.Job{ID: req.ID, Workflow: steps, Payload: payload, LastCompletedIndex: -1}, nil
}

// Submit builds the job (see Prepare), writes its record, and puts it on the manager stream. It
// returns the job's ID.
func (c *Client) Submit(ctx context.Context, req SubmitRequest) (string, error) {
	job, err := c.Prepare(ctx, req)
	if err != nil {
		return "", err
	}
	var extra map[string]any
	if req.SavedWorkflow != "" {
		extra = map[string]any{protocol.FieldSavedWorkflow: req.SavedWorkflow}
	}
	return c.submit(ctx, job, extra)
}

// submit writes a built job's record, with any extra fields, and queues it.
func (c *Client) submit(ctx context.Context, job protocol.Job, extra map[string]any) (string, error) {
	if job.ID == "" {
		job.ID = c.newID()
	}
	id := job.ID
	body, err := json.Marshal(job)
	if err != nil {
		return "", err
	}

	// Claim the ID: the job field is only ever written once per record.
	key := c.keys.Job(id)
	claimed, err := c.rdb.HSetNX(ctx, key, protocol.FieldJob, string(body)).Result()
	if err != nil {
		return "", err
	}
	if !claimed {
		return "", fmt.Errorf("%w: %s", ErrJobExists, id)
	}

	now := c.now()
	fields := map[string]any{
		protocol.FieldStatus:             string(protocol.StatusCreated),
		protocol.FieldLastCompletedIndex: -1,
		protocol.FieldCreatedUTC:         timestamp(now),
		protocol.FieldUpdatedUTC:         timestamp(now),
	}
	maps.Copy(fields, extra)
	_, err = c.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, key, fields)
		if c.ttl > 0 {
			p.Expire(ctx, key, c.ttl)
		}
		p.ZAdd(ctx, c.keys.Jobs(), redis.Z{Score: float64(now.UnixMilli()), Member: id})
		if c.ttl > 0 {
			p.ZRemRangeByScore(ctx, c.keys.Jobs(), "-inf", "("+strconv.FormatInt(now.Add(-c.ttl).UnixMilli(), 10))
		}
		p.XAdd(ctx, &redis.XAddArgs{Stream: c.keys.Manager(), Values: map[string]any{protocol.BodyField: string(body)}})
		return nil
	})
	if err != nil {
		// Nothing was queued; release the ID so the caller can retry with it.
		c.rdb.Del(ctx, key)
		c.rdb.ZRem(ctx, c.keys.Jobs(), id)
		return "", err
	}
	return id, nil
}

// lookupProcesses returns the catalog entry of every process in steps, failing on one that is
// missing or can't be parsed.
func (c *Client) lookupProcesses(ctx context.Context, steps []string) (map[string]protocol.Process, error) {
	if len(steps) == 0 {
		return nil, errors.New("workflow is empty")
	}
	values, err := c.rdb.HMGet(ctx, c.keys.Catalog(), steps...).Result()
	if err != nil {
		return nil, err
	}
	procs := make(map[string]protocol.Process, len(steps))
	for i, key := range steps {
		raw, ok := values[i].(string)
		if !ok {
			return nil, fmt.Errorf("unknown process: %s", key)
		}
		p, err := protocol.ParseCatalogEntry(key, raw)
		if err != nil {
			return nil, fmt.Errorf("invalid catalog entry for %s: %w", key, err)
		}
		procs[key] = p
	}
	return procs, nil
}

func requireEnabled(steps []string, procs map[string]protocol.Process) error {
	for _, key := range steps {
		if !procs[key].IsEnabled {
			return fmt.Errorf("process is disabled: %s", key)
		}
	}
	return nil
}

// checkPayloadKeys rejects payload entries for processes that aren't in the workflow, which are
// almost always a typo in a process key.
func checkPayloadKeys(steps []string, payload map[string]json.RawMessage) error {
	for key := range payload {
		if !slices.Contains(steps, key) {
			return fmt.Errorf("payload has an entry for %s, which is not a step in the workflow", key)
		}
	}
	return nil
}

// Record is a job's record as the orchestrator and client keep it.
type Record struct {
	ID                 string             `json:"id"`
	Status             protocol.Status    `json:"status"`
	Job                protocol.Job       `json:"job"`
	LastCompletedIndex int                `json:"last_completed_index"`
	Error              string             `json:"error,omitempty"`
	CreatedUTC         time.Time          `json:"created_utc"`
	StartedUTC         time.Time          `json:"started_utc"`
	UpdatedUTC         time.Time          `json:"updated_utc"`
	CompletedUTC       time.Time          `json:"completed_utc"`
	SavedWorkflow      string             `json:"saved_workflow,omitempty"`
	Steps              []Step             `json:"steps"`
	RerunOf            string             `json:"rerun_of,omitempty"`
	RerunMode          protocol.RerunMode `json:"rerun_mode,omitempty"`
	RerunSteps         []int              `json:"rerun_steps,omitempty"`
	Reruns             []string           `json:"reruns,omitempty"`
}

// Step is one position in a job's workflow. Status is empty for a step that was never dispatched.
type Step struct {
	Index      int             `json:"index"`
	ProcessKey string          `json:"process_key"`
	Status     protocol.Status `json:"status,omitempty"`
	Error      string          `json:"error,omitempty"`
	StartedUTC time.Time       `json:"started_utc"`
	UpdatedUTC time.Time       `json:"updated_utc"`
}

// Get returns a job's record.
func (c *Client) Get(ctx context.Context, id string) (*Record, error) {
	fields, err := c.rdb.HGetAll(ctx, c.keys.Job(id)).Result()
	if err != nil {
		return nil, err
	}
	if len(fields) == 0 {
		return nil, fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	return parseRecord(id, fields)
}

func parseRecord(id string, f map[string]string) (*Record, error) {
	r := &Record{
		ID:            id,
		Status:        protocol.Status(f[protocol.FieldStatus]),
		Error:         f[protocol.FieldError],
		CreatedUTC:    parseTime(f[protocol.FieldCreatedUTC]),
		StartedUTC:    parseTime(f[protocol.FieldStartedUTC]),
		UpdatedUTC:    parseTime(f[protocol.FieldUpdatedUTC]),
		CompletedUTC:  parseTime(f[protocol.FieldCompletedUTC]),
		RerunOf:       f[protocol.FieldRerunOf],
		SavedWorkflow: f[protocol.FieldSavedWorkflow],
		RerunMode:     protocol.RerunMode(f[protocol.FieldRerunMode]),
	}
	if v, ok := f[protocol.FieldJob]; ok {
		if err := json.Unmarshal([]byte(v), &r.Job); err != nil {
			return nil, fmt.Errorf("job %s: invalid job field: %w", id, err)
		}
	}
	if v, ok := f[protocol.FieldLastCompletedIndex]; ok {
		r.LastCompletedIndex, _ = strconv.Atoi(v)
	}
	if v, ok := f[protocol.FieldRerunSteps]; ok {
		if err := json.Unmarshal([]byte(v), &r.RerunSteps); err != nil {
			return nil, fmt.Errorf("job %s: invalid rerun_steps field: %w", id, err)
		}
	}

	// One step per workflow position, plus any step fields beyond it (a record without a job field).
	n := len(r.Job.Workflow)
	type rerun struct{ id, created string }
	var reruns []rerun
	for name, v := range f {
		if rerunID, ok := strings.CutPrefix(name, protocol.RerunFieldPrefix); ok {
			reruns = append(reruns, rerun{rerunID, v})
			continue
		}
		if idx, _, ok := splitStepField(name); ok && idx >= n {
			n = idx + 1
		}
	}
	r.Steps = make([]Step, n)
	for i := range r.Steps {
		s := Step{
			Index:      i,
			ProcessKey: f[protocol.StepField(i, protocol.StepFieldProcessKey)],
			Status:     protocol.Status(f[protocol.StepField(i, protocol.StepFieldStatus)]),
			Error:      f[protocol.StepField(i, protocol.StepFieldError)],
			StartedUTC: parseTime(f[protocol.StepField(i, protocol.StepFieldStartedUTC)]),
			UpdatedUTC: parseTime(f[protocol.StepField(i, protocol.StepFieldUpdatedUTC)]),
		}
		if s.ProcessKey == "" && i < len(r.Job.Workflow) {
			s.ProcessKey = r.Job.Workflow[i]
		}
		r.Steps[i] = s
	}

	sort.Slice(reruns, func(i, j int) bool {
		if reruns[i].created != reruns[j].created {
			return reruns[i].created < reruns[j].created
		}
		return reruns[i].id < reruns[j].id
	})
	for _, x := range reruns {
		r.Reruns = append(r.Reruns, x.id)
	}
	return r, nil
}

// splitStepField parses step:<index>:<field>.
func splitStepField(name string) (int, string, bool) {
	rest, ok := strings.CutPrefix(name, "step:")
	if !ok {
		return 0, "", false
	}
	idx, field, ok := strings.Cut(rest, ":")
	if !ok {
		return 0, "", false
	}
	i, err := strconv.Atoi(idx)
	if err != nil {
		return 0, "", false
	}
	return i, field, true
}

// List returns up to limit job records, newest first, skipping offset. Records that have expired
// since they were indexed are left out.
func (c *Client) List(ctx context.Context, offset, limit int) ([]*Record, error) {
	if limit <= 0 {
		return nil, nil
	}
	ids, err := c.rdb.ZRevRange(ctx, c.keys.Jobs(), int64(offset), int64(offset+limit-1)).Result()
	if err != nil {
		return nil, err
	}
	cmds := make([]*redis.MapStringStringCmd, len(ids))
	_, err = c.rdb.Pipelined(ctx, func(p redis.Pipeliner) error {
		for i, id := range ids {
			cmds[i] = p.HGetAll(ctx, c.keys.Job(id))
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	records := make([]*Record, 0, len(ids))
	for i, id := range ids {
		fields := cmds[i].Val()
		if len(fields) == 0 {
			continue
		}
		r, err := parseRecord(id, fields)
		if err != nil {
			return nil, err
		}
		records = append(records, r)
	}
	return records, nil
}

// Abort stops a running job. The orchestrator marks it aborted when the job's next message
// arrives, so Get reports the old status until then.
func (c *Client) Abort(ctx context.Context, id string) error {
	status, err := c.rdb.HGet(ctx, c.keys.Job(id), protocol.FieldStatus).Result()
	if errors.Is(err, redis.Nil) {
		return fmt.Errorf("%w: %s", ErrNotFound, id)
	}
	if err != nil {
		return err
	}
	if protocol.Status(status).Finished() {
		return fmt.Errorf("%w: %s is %s", ErrFinished, id, status)
	}
	return c.rdb.SAdd(ctx, c.keys.Aborted(), id).Err()
}

// Rerun starts a new job from a finished one and links the two. RerunFromStart repeats the whole
// workflow; RerunFromFailed (failed or aborted jobs only) repeats only the steps that didn't
// complete, in their original order. The new job's rerun_steps maps its steps to the original's.
func (c *Client) Rerun(ctx context.Context, id string, mode protocol.RerunMode) (string, error) {
	orig, err := c.Get(ctx, id)
	if err != nil {
		return "", err
	}
	if !orig.Status.Finished() {
		return "", fmt.Errorf("%w: %s is %s", ErrNotFinished, id, orig.Status)
	}
	if len(orig.Job.Workflow) == 0 {
		return "", fmt.Errorf("job %s has no saved workflow to rerun", id)
	}

	var steps []int
	switch mode {
	case protocol.RerunFromStart:
		for i := range orig.Job.Workflow {
			steps = append(steps, i)
		}
	case protocol.RerunFromFailed:
		if orig.Status == protocol.StatusCompleted {
			return "", fmt.Errorf("%w: %s completed", ErrNothingToRerun, id)
		}
		for i := range orig.Job.Workflow {
			if orig.Steps[i].Status != protocol.StatusCompleted {
				steps = append(steps, i)
			}
		}
		if len(steps) == 0 {
			return "", fmt.Errorf("%w: %s", ErrNothingToRerun, id)
		}
	default:
		return "", fmt.Errorf("unknown rerun mode %q", mode)
	}

	workflow := make([]string, len(steps))
	for i, s := range steps {
		workflow[i] = orig.Job.Workflow[s]
	}
	stepsJSON, err := json.Marshal(steps)
	if err != nil {
		return "", err
	}

	// The processes must still exist and be enabled. The payload is the one the original ran with;
	// catalog defaults that changed since are not merged in again.
	procs, err := c.lookupProcesses(ctx, workflow)
	if err != nil {
		return "", err
	}
	if err := requireEnabled(workflow, procs); err != nil {
		return "", err
	}
	extra := map[string]any{
		protocol.FieldRerunOf:    id,
		protocol.FieldRerunMode:  string(mode),
		protocol.FieldRerunSteps: string(stepsJSON),
	}
	if orig.SavedWorkflow != "" {
		extra[protocol.FieldSavedWorkflow] = orig.SavedWorkflow
	}
	newID, err := c.submit(ctx, protocol.Job{Workflow: workflow, Payload: orig.Job.Payload, LastCompletedIndex: -1}, extra)
	if err != nil {
		return "", err
	}

	// Link the original to its rerun. This also resets the original's TTL, so it lives at least
	// as long as the rerun.
	origKey := c.keys.Job(id)
	_, err = c.rdb.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, origKey, protocol.RerunFieldPrefix+newID, timestamp(c.now()))
		if c.ttl > 0 {
			p.Expire(ctx, origKey, c.ttl)
		}
		return nil
	})
	if err != nil {
		return newID, fmt.Errorf("rerun %s started, but linking it to %s failed: %w", newID, id, err)
	}
	return newID, nil
}

func timestamp(t time.Time) string {
	return t.Format(time.RFC3339Nano)
}

func parseTime(v string) time.Time {
	t, _ := time.Parse(time.RFC3339Nano, v)
	return t
}
