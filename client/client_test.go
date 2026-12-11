package client

import (
	"context"
	"encoding/json"
	"fmt"
	"testing"
	"time"

	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	keys = protocol.Keys{Prefix: "orchestrator:test"}
	t0   = time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
)

func setup(t *testing.T) (*miniredis.Miniredis, *Client) {
	s := miniredis.RunT(t)
	rdb := redis.NewClient(&redis.Options{Addr: s.Addr()})
	t.Cleanup(func() { rdb.Close() })
	c := New(rdb, keys, WithRecordTTL(24*time.Hour))
	c.now = func() time.Time { return t0 }
	n := 0
	c.newID = func() string { n++; return fmt.Sprintf("id-%d", n) }

	s.HSet(keys.Catalog(),
		"a", `{"sequential":true}`,
		"b", `{"sequential":false}`,
		"c", `{"sequential":false}`,
		"d", `{"sequential":true}`,
		"off", `{"sequential":true,"enabled":false}`,
	)
	return s, c
}

func TestSubmit(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()
	payload := map[string]json.RawMessage{"a": json.RawMessage(`{"x":1}`)}

	id, err := c.Submit(ctx, SubmitRequest{Workflow: []string{"a", "b"}, Payload: payload})
	require.NoError(t, err)
	assert.Equal(t, "id-1", id)

	// The record.
	key := keys.Job(id)
	wantBody := `{"job_id":"id-1","workflow":["a","b"],"payload":{"a":{"x":1}},"last_completed_index":-1,"error":""}`
	assert.Equal(t, wantBody, s.HGet(key, "job"))
	assert.Equal(t, "created", s.HGet(key, "status"))
	assert.Equal(t, timestamp(t0), s.HGet(key, "created_utc"))
	assert.Equal(t, 24*time.Hour, s.TTL(key))

	// The index and the message.
	members, _ := s.ZMembers(keys.Jobs())
	assert.Equal(t, []string{"id-1"}, members)
	entries, err := s.Stream(keys.Manager())
	require.NoError(t, err)
	require.Len(t, entries, 1)
	assert.Equal(t, []string{"body", wantBody}, entries[0].Values)
}

func TestSubmitRejects(t *testing.T) {
	_, c := setup(t)
	ctx := context.Background()

	_, err := c.Submit(ctx, SubmitRequest{})
	assert.EqualError(t, err, "workflow is empty")

	_, err = c.Submit(ctx, SubmitRequest{Workflow: []string{"a", "nope"}})
	assert.EqualError(t, err, "unknown process: nope")

	_, err = c.Submit(ctx, SubmitRequest{Workflow: []string{"off"}})
	assert.EqualError(t, err, "process is disabled: off")

	_, err = c.Submit(ctx, SubmitRequest{ID: "mine", Workflow: []string{"a"}})
	require.NoError(t, err)
	_, err = c.Submit(ctx, SubmitRequest{ID: "mine", Workflow: []string{"a"}})
	assert.ErrorIs(t, err, ErrJobExists)
}

func TestGet(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()

	_, err := c.Get(ctx, "missing")
	assert.ErrorIs(t, err, ErrNotFound)

	key := keys.Job("j")
	s.HSet(key,
		"job", `{"job_id":"j","workflow":["a","b","c","d"],"payload":{},"last_completed_index":-1,"error":""}`,
		"status", "failed",
		"error", "step 2 (c) failed: boom",
		"last_completed_index", "1",
		"created_utc", "2026-12-11T09:00:00Z",
		"step:0:process_key", "a", "step:0:status", "completed",
		"step:1:process_key", "b", "step:1:status", "completed",
		"step:2:process_key", "c", "step:2:status", "failed", "step:2:error", "boom",
		"rerun:second", "2026-12-11T10:00:00Z",
		"rerun:first", "2026-12-11T09:30:00Z",
	)

	r, err := c.Get(ctx, "j")
	require.NoError(t, err)
	assert.Equal(t, protocol.StatusFailed, r.Status)
	assert.Equal(t, 1, r.LastCompletedIndex)
	assert.Equal(t, t0, r.CreatedUTC)
	assert.Equal(t, []string{"first", "second"}, r.Reruns)
	require.Len(t, r.Steps, 4)
	assert.Equal(t, Step{Index: 2, ProcessKey: "c", Status: protocol.StatusFailed, Error: "boom"}, r.Steps[2])
	assert.Equal(t, Step{Index: 3, ProcessKey: "d"}, r.Steps[3], "never dispatched")
}

func TestList(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()

	for i := 1; i <= 3; i++ {
		c.now = func() time.Time { return t0.Add(time.Duration(i) * time.Minute) }
		_, err := c.Submit(ctx, SubmitRequest{Workflow: []string{"a"}})
		require.NoError(t, err)
	}
	s.Del(keys.Job("id-2")) // expired since it was indexed

	records, err := c.List(ctx, 0, 10)
	require.NoError(t, err)
	var ids []string
	for _, r := range records {
		ids = append(ids, r.ID)
	}
	assert.Equal(t, []string{"id-3", "id-1"}, ids)

	records, err = c.List(ctx, 0, 1)
	require.NoError(t, err)
	require.Len(t, records, 1)
	assert.Equal(t, "id-3", records[0].ID)
}

func TestAbort(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()

	assert.ErrorIs(t, c.Abort(ctx, "missing"), ErrNotFound)

	s.HSet(keys.Job("done"), "status", "completed")
	assert.ErrorIs(t, c.Abort(ctx, "done"), ErrFinished)

	s.HSet(keys.Job("running"), "status", "processing")
	require.NoError(t, c.Abort(ctx, "running"))
	ok, _ := s.SIsMember(keys.Aborted(), "running")
	assert.True(t, ok)
}

// failedJob stores a finished job [a, b‖, c‖, d] where a and b completed and c failed.
func failedJob(s *miniredis.Miniredis, id, status string) {
	s.HSet(keys.Job(id),
		"job", `{"job_id":"`+id+`","workflow":["a","b","c","d"],"payload":{"c":{"retry":true}},"last_completed_index":-1,"error":""}`,
		"status", status,
		"step:0:status", "completed",
		"step:1:status", "completed",
		"step:2:status", "failed",
	)
}

func TestRerunFromFailed(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()
	failedJob(s, "orig", "failed")

	newID, err := c.Rerun(ctx, "orig", protocol.RerunFromFailed)
	require.NoError(t, err)

	r, err := c.Get(ctx, newID)
	require.NoError(t, err)
	assert.Equal(t, []string{"c", "d"}, r.Job.Workflow, "skips the steps that completed")
	assert.Equal(t, []int{2, 3}, r.RerunSteps)
	assert.Equal(t, "orig", r.RerunOf)
	assert.Equal(t, protocol.RerunFromFailed, r.RerunMode)
	assert.JSONEq(t, `{"retry":true}`, string(r.Job.Payload["c"]))
	assert.Equal(t, protocol.StatusCreated, r.Status)

	orig, err := c.Get(ctx, "orig")
	require.NoError(t, err)
	assert.Equal(t, []string{newID}, orig.Reruns)
	assert.Equal(t, 24*time.Hour, s.TTL(keys.Job("orig")))
}

func TestRerunFromStart(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()
	failedJob(s, "orig", "aborted")

	newID, err := c.Rerun(ctx, "orig", protocol.RerunFromStart)
	require.NoError(t, err)
	r, err := c.Get(ctx, newID)
	require.NoError(t, err)
	assert.Equal(t, []string{"a", "b", "c", "d"}, r.Job.Workflow)
	assert.Equal(t, []int{0, 1, 2, 3}, r.RerunSteps)
}

func TestRerunRejects(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()

	_, err := c.Rerun(ctx, "missing", protocol.RerunFromStart)
	assert.ErrorIs(t, err, ErrNotFound)

	failedJob(s, "running", "processing")
	_, err = c.Rerun(ctx, "running", protocol.RerunFromStart)
	assert.ErrorIs(t, err, ErrNotFinished)

	failedJob(s, "done", "completed")
	_, err = c.Rerun(ctx, "done", protocol.RerunFromFailed)
	assert.ErrorIs(t, err, ErrNothingToRerun)
	_, err = c.Rerun(ctx, "done", protocol.RerunFromStart)
	assert.NoError(t, err, "a completed job can be rerun from the start")

	// The workflow is validated again: a process disabled since the original ran blocks the rerun.
	failedJob(s, "uses-disabled", "failed")
	s.HSet(keys.Catalog(), "d", `{"sequential":true,"enabled":false}`)
	_, err = c.Rerun(ctx, "uses-disabled", protocol.RerunFromFailed)
	assert.EqualError(t, err, "process is disabled: d")
}

func TestCatalog(t *testing.T) {
	s, c := setup(t)
	ctx := context.Background()
	s.HSet(keys.Catalog(), "broken", `{`)

	require.NoError(t, c.PutProcess(ctx, protocol.Process{Key: "e", Name: "Extract", IsSequential: false, IsEnabled: true}))
	assert.JSONEq(t, `{"name":"Extract","sequential":false,"enabled":true}`, s.HGet(keys.Catalog(), "e"))

	require.NoError(t, c.SetProcessEnabled(ctx, "e", false))
	assert.JSONEq(t, `{"name":"Extract","sequential":false,"enabled":false}`, s.HGet(keys.Catalog(), "e"))
	assert.ErrorIs(t, c.SetProcessEnabled(ctx, "nope", true), ErrProcessNotFound)

	entries, err := c.Processes(ctx)
	require.NoError(t, err)
	var got []string
	for _, e := range entries {
		got = append(got, e.Key)
	}
	assert.Equal(t, []string{"a", "b", "broken", "c", "d", "e", "off"}, got)
	assert.Error(t, entries[2].Err)
}
