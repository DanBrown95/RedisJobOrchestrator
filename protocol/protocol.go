// Package protocol defines what the orchestrator, its clients and process workers share through
// Redis: the job message, the key layout, the job record fields and the process catalog entries.
package protocol

import (
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
)

// Job is the message carried in the `body` field of every manager and process stream entry.
//
// A worker reports a step's result by sending the job back with only Error changed. Every other
// field, including other processes' payload entries, must go back exactly as received.
type Job struct {
	// ID identifies the job everywhere: its record, its completed_steps set, the aborted_jobs set
	// and the logs. The producer chooses it (e.g. a UUID or ULID).
	ID string `json:"job_id"`
	// Workflow lists the job's process keys in run order. Each position is a step.
	Workflow []string `json:"workflow"`
	// Payload holds each process's input, keyed by process key. Entries are kept raw so they
	// pass through the orchestrator unchanged.
	Payload map[string]json.RawMessage `json:"payload"`
	// LastCompletedIndex is, on a process stream, the index of the step being run. Workers send
	// it back unchanged; the orchestrator assigns indexes when it dispatches.
	LastCompletedIndex int `json:"last_completed_index"`
	// Error is set by the worker when its step failed, which fails the job.
	Error string `json:"error"`
}

// BodyField is the single field of every stream entry; its value is the Job as JSON.
const BodyField = "body"

// Status is a job's or a step's status.
type Status string

const (
	StatusCreated    Status = "created"    // record written, first message not yet routed (jobs only)
	StatusProcessing Status = "processing" // jobs and steps
	StatusCompleted  Status = "completed"  // jobs and steps
	StatusFailed     Status = "failed"     // jobs and steps
	StatusAborted    Status = "aborted"    // jobs only
)

// Finished reports whether a job in this status will not change again.
func (s Status) Finished() bool {
	return s == StatusCompleted || s == StatusFailed || s == StatusAborted
}

// Keys builds the Redis key names. Prefix is required; the other names default to the values in
// config/appsettings.json when empty.
type Keys struct {
	Prefix          string
	ManagerStream   string // default "job_manager"
	AbortedJobs     string // default "aborted_jobs"
	ProcessCatalog  string // default "process_catalog"
	WorkflowCatalog string // default "workflow_catalog"
}

func (k Keys) name(v, def string) string {
	if v == "" {
		v = def
	}
	return k.Prefix + ":" + v
}

// Manager is the stream the orchestrator consumes: new jobs and step results.
func (k Keys) Manager() string { return k.name(k.ManagerStream, "job_manager") }

// Process is the stream a process's worker consumes.
func (k Keys) Process(processKey string) string { return k.Prefix + ":process:" + processKey }

// Catalog is the hash of process definitions, one field per process key.
func (k Keys) Catalog() string { return k.name(k.ProcessCatalog, "process_catalog") }

// Workflows is the hash of saved workflows, one field per workflow key. Only clients use it; the
// orchestrator never reads it.
func (k Keys) Workflows() string { return k.name(k.WorkflowCatalog, "workflow_catalog") }

// Aborted is the set of job IDs to stop.
func (k Keys) Aborted() string { return k.name(k.AbortedJobs, "aborted_jobs") }

// Job is the hash holding a job's record.
func (k Keys) Job(jobID string) string { return k.Prefix + ":job:" + jobID }

// Jobs is the sorted set of job IDs scored by creation time (Unix milliseconds), newest last.
func (k Keys) Jobs() string { return k.Prefix + ":jobs" }

// CompletedSteps is the set of finished step indexes the orchestrator keeps while a parallel
// group is running.
func (k Keys) CompletedSteps(jobID string) string { return k.Prefix + ":completed_steps:" + jobID }

// Fields of the job record hash. Timestamps are RFC 3339 in UTC.
const (
	FieldJob                = "job" // the job's first message as JSON; what a rerun is built from
	FieldStatus             = "status"
	FieldLastCompletedIndex = "last_completed_index"
	FieldError              = "error"
	FieldCreatedUTC         = "created_utc"
	FieldStartedUTC         = "started_utc"
	FieldUpdatedUTC         = "updated_utc"
	FieldCompletedUTC       = "completed_utc"
	FieldSavedWorkflow      = "saved_workflow" // key of the saved workflow the job was built from, if any

	// Set on a rerun's record.
	FieldRerunOf    = "rerun_of"    // ID of the job this one reruns
	FieldRerunMode  = "rerun_mode"  // a RerunMode
	FieldRerunSteps = "rerun_steps" // JSON array: for each step of this job, its index in the rerun_of job

	// RerunFieldPrefix marks fields on the original job's record, one per rerun:
	// rerun:<new job id> = the rerun's created_utc.
	RerunFieldPrefix = "rerun:"
)

// Fields of each step in the job record, stored as step:<index>:<field> (see StepField).
const (
	StepFieldProcessKey = "process_key"
	StepFieldStatus     = "status"
	StepFieldError      = "error"
	StepFieldStartedUTC = "started_utc"
	StepFieldUpdatedUTC = "updated_utc"
)

// StepField returns the record field name for a step's field.
func StepField(stepIndex int, field string) string {
	return "step:" + strconv.Itoa(stepIndex) + ":" + field
}

// RerunMode says which steps a rerun repeats.
type RerunMode string

const (
	RerunFromStart  RerunMode = "from_start"  // the whole workflow
	RerunFromFailed RerunMode = "from_failed" // only the steps that didn't complete
)

// CatalogEntry is the JSON value stored for each process in the catalog hash, keyed by process
// key. Sequential is required; Enabled defaults to true.
type CatalogEntry struct {
	Name       string `json:"name,omitempty"`
	Sequential *bool  `json:"sequential"`
	Enabled    *bool  `json:"enabled,omitempty"`
	// DefaultPayload is the process's payload entry when a job doesn't override it. The client
	// merges overrides over it with JSON Merge Patch (RFC 7396) when a job is submitted.
	DefaultPayload json.RawMessage `json:"default_payload,omitempty"`
}

// Process is a parsed catalog entry.
type Process struct {
	Key            string
	Name           string
	IsSequential   bool
	IsEnabled      bool
	DefaultPayload json.RawMessage // nil when the process has none
}

// ParseCatalogEntry decodes the catalog hash value stored for key.
func ParseCatalogEntry(key, value string) (Process, error) {
	var e CatalogEntry
	if err := json.Unmarshal([]byte(value), &e); err != nil {
		return Process{}, err
	}
	if e.Sequential == nil {
		return Process{}, errors.New(`"sequential" is required`)
	}
	p := Process{Key: key, Name: e.Name, IsSequential: *e.Sequential, IsEnabled: true, DefaultPayload: e.DefaultPayload}
	if e.Enabled != nil {
		p.IsEnabled = *e.Enabled
	}
	return p, nil
}

// MarshalCatalogEntry encodes a process for the catalog hash.
func MarshalCatalogEntry(p Process) (string, error) {
	b, err := json.Marshal(CatalogEntry{
		Name:           p.Name,
		Sequential:     &p.IsSequential,
		Enabled:        &p.IsEnabled,
		DefaultPayload: p.DefaultPayload,
	})
	if err != nil {
		return "", fmt.Errorf("encode catalog entry for %s: %w", p.Key, err)
	}
	return string(b), nil
}

// WorkflowEntry is the JSON value stored for each saved workflow in the workflow catalog hash,
// keyed by workflow key. Steps is required.
type WorkflowEntry struct {
	Name  string   `json:"name,omitempty"`
	Steps []string `json:"steps"`
	// Payload overrides the processes' default payloads, keyed by process key. It's merged over
	// the defaults, and the job's own payload over it, when a job is submitted.
	Payload map[string]json.RawMessage `json:"payload,omitempty"`
}

// Workflow is a parsed saved workflow.
type Workflow struct {
	Key     string
	Name    string
	Steps   []string
	Payload map[string]json.RawMessage
}

// ParseWorkflowEntry decodes the workflow catalog hash value stored for key.
func ParseWorkflowEntry(key, value string) (Workflow, error) {
	var e WorkflowEntry
	if err := json.Unmarshal([]byte(value), &e); err != nil {
		return Workflow{}, err
	}
	if len(e.Steps) == 0 {
		return Workflow{}, errors.New(`"steps" is required`)
	}
	return Workflow{Key: key, Name: e.Name, Steps: e.Steps, Payload: e.Payload}, nil
}

// MarshalWorkflowEntry encodes a saved workflow for the workflow catalog hash.
func MarshalWorkflowEntry(w Workflow) (string, error) {
	b, err := json.Marshal(WorkflowEntry{Name: w.Name, Steps: w.Steps, Payload: w.Payload})
	if err != nil {
		return "", fmt.Errorf("encode workflow entry for %s: %w", w.Key, err)
	}
	return string(b), nil
}
