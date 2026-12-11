package client

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/alicebob/miniredis/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// setupDefaults adds a transcode process with a default payload, and a saved workflow that uses it.
func setupDefaults(t *testing.T) (*miniredis.Miniredis, *Client) {
	s, c := setup(t)
	s.HSet(keys.Catalog(), "transcode",
		`{"sequential":true,"default_payload":{"format":"h264","bitrate":{"video":5000,"audio":128},"watermark":"logo.png"}}`)
	s.HSet(keys.Workflows(), "vod",
		`{"name":"VOD","steps":["transcode","b"],"payload":{"transcode":{"bitrate":{"video":8000}},"b":{"count":3}}}`)
	return s, c
}

func TestPrepareMergesDefaults(t *testing.T) {
	_, c := setupDefaults(t)
	ctx := context.Background()

	// Defaults only.
	job, err := c.Prepare(ctx, SubmitRequest{Workflow: []string{"transcode", "a"}})
	require.NoError(t, err)
	assert.Equal(t, []string{"transcode", "a"}, job.Workflow)
	assert.JSONEq(t, `{"format":"h264","bitrate":{"video":5000,"audio":128},"watermark":"logo.png"}`, string(job.Payload["transcode"]))
	assert.NotContains(t, job.Payload, "a", "a process with no default and no override has no entry")

	// Default ← saved workflow ← request. Nested objects merge; null removes.
	job, err = c.Prepare(ctx, SubmitRequest{
		SavedWorkflow: "vod",
		Payload: map[string]json.RawMessage{
			"transcode": json.RawMessage(`{"format":"hevc","bitrate":{"audio":256},"watermark":null}`),
		},
	})
	require.NoError(t, err)
	assert.Equal(t, []string{"transcode", "b"}, job.Workflow)
	assert.JSONEq(t, `{"format":"hevc","bitrate":{"video":8000,"audio":256}}`, string(job.Payload["transcode"]))
	assert.JSONEq(t, `{"count":3}`, string(job.Payload["b"]))

	// A null entry drops a process's payload entirely; a non-object replaces it.
	job, err = c.Prepare(ctx, SubmitRequest{SavedWorkflow: "vod", Payload: map[string]json.RawMessage{
		"transcode": json.RawMessage(`null`),
		"b":         json.RawMessage(`"plain"`),
	}})
	require.NoError(t, err)
	assert.NotContains(t, job.Payload, "transcode")
	assert.JSONEq(t, `"plain"`, string(job.Payload["b"]))
}

func TestPrepareRejects(t *testing.T) {
	s, c := setupDefaults(t)
	ctx := context.Background()

	_, err := c.Prepare(ctx, SubmitRequest{SavedWorkflow: "nope"})
	assert.ErrorIs(t, err, ErrWorkflowNotFound)

	_, err = c.Prepare(ctx, SubmitRequest{SavedWorkflow: "vod", Workflow: []string{"a"}})
	assert.EqualError(t, err, "set a workflow or a saved workflow, not both")

	_, err = c.Prepare(ctx, SubmitRequest{Workflow: []string{"a"}, Payload: map[string]json.RawMessage{"transcod": json.RawMessage(`{}`)}})
	assert.EqualError(t, err, "payload has an entry for transcod, which is not a step in the workflow")

	// A saved workflow is checked against the catalog as it is now.
	s.HSet(keys.Catalog(), "b", `{"sequential":false,"enabled":false}`)
	_, err = c.Prepare(ctx, SubmitRequest{SavedWorkflow: "vod"})
	assert.EqualError(t, err, "process is disabled: b")
}

func TestSubmitSavedWorkflow(t *testing.T) {
	s, c := setupDefaults(t)
	ctx := context.Background()

	id, err := c.Submit(ctx, SubmitRequest{SavedWorkflow: "vod"})
	require.NoError(t, err)
	assert.Equal(t, "vod", s.HGet(keys.Job(id), "saved_workflow"))

	r, err := c.Get(ctx, id)
	require.NoError(t, err)
	assert.Equal(t, "vod", r.SavedWorkflow)
	assert.JSONEq(t, `{"format":"h264","bitrate":{"video":8000,"audio":128},"watermark":"logo.png"}`, string(r.Job.Payload["transcode"]),
		"the record holds the merged payload")

	// A rerun keeps the payload the job ran with, even though the default has changed since,
	// and stays linked to the saved workflow.
	s.HSet(keys.Job(id), "status", "failed")
	s.HSet(keys.Catalog(), "transcode", `{"sequential":true,"default_payload":{"format":"av1"}}`)
	rerunID, err := c.Rerun(ctx, id, protocol.RerunFromStart)
	require.NoError(t, err)
	rerun, err := c.Get(ctx, rerunID)
	require.NoError(t, err)
	assert.Equal(t, "vod", rerun.SavedWorkflow)
	assert.Equal(t, r.Job.Payload, rerun.Job.Payload)
}

func TestWorkflowCatalog(t *testing.T) {
	s, c := setupDefaults(t)
	ctx := context.Background()

	wf := protocol.Workflow{
		Key:     "thumbs",
		Name:    "Thumbnails",
		Steps:   []string{"a", "off"},
		Payload: map[string]json.RawMessage{"a": json.RawMessage(`{"n":1}`)},
	}
	require.NoError(t, c.PutWorkflow(ctx, wf), "a disabled process can be saved in a workflow")
	assert.JSONEq(t, `{"name":"Thumbnails","steps":["a","off"],"payload":{"a":{"n":1}}}`, s.HGet(keys.Workflows(), "thumbs"))

	got, err := c.Workflow(ctx, "thumbs")
	require.NoError(t, err)
	assert.Equal(t, wf, got)

	assert.EqualError(t, c.PutWorkflow(ctx, protocol.Workflow{Key: "x"}), "workflow is empty")
	assert.EqualError(t, c.PutWorkflow(ctx, protocol.Workflow{Key: "x", Steps: []string{"nope"}}), "unknown process: nope")
	assert.EqualError(t, c.PutWorkflow(ctx, protocol.Workflow{Key: "x", Steps: []string{"a"},
		Payload: map[string]json.RawMessage{"b": json.RawMessage(`{}`)}}),
		"payload has an entry for b, which is not a step in the workflow")
	assert.EqualError(t, c.PutWorkflow(ctx, protocol.Workflow{Key: "x", Steps: []string{"a"},
		Payload: map[string]json.RawMessage{"a": json.RawMessage(`{`)}}),
		"payload entry for a is not valid JSON")

	s.HSet(keys.Workflows(), "broken", `{"name":"no steps"}`)
	entries, err := c.Workflows(ctx)
	require.NoError(t, err)
	var keysSeen []string
	for _, e := range entries {
		keysSeen = append(keysSeen, e.Key)
	}
	assert.Equal(t, []string{"broken", "thumbs", "vod"}, keysSeen)
	assert.EqualError(t, entries[0].Err, `"steps" is required`)

	require.NoError(t, c.DeleteWorkflow(ctx, "thumbs"))
	assert.ErrorIs(t, c.DeleteWorkflow(ctx, "thumbs"), ErrWorkflowNotFound)
}

func TestDefaultPayloadSurvivesEnableDisable(t *testing.T) {
	s, c := setupDefaults(t)
	ctx := context.Background()

	require.NoError(t, c.SetProcessEnabled(ctx, "transcode", false))
	assert.JSONEq(t,
		`{"sequential":true,"enabled":false,"default_payload":{"format":"h264","bitrate":{"video":5000,"audio":128},"watermark":"logo.png"}}`,
		s.HGet(keys.Catalog(), "transcode"))

	err := c.PutProcess(ctx, protocol.Process{Key: "x", IsSequential: true, DefaultPayload: json.RawMessage(`{`)})
	assert.EqualError(t, err, "default payload for x is not valid JSON")
}
