package main

import (
	"context"
	"encoding/json"
	"io"
	"sort"
	"testing"
	"time"

	"github.com/DanBrown95/redis-job-orchestrator/client"
	"github.com/DanBrown95/redis-job-orchestrator/internal/catalog"
	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	iredis "github.com/DanBrown95/redis-job-orchestrator/internal/redis"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	jobRepository "github.com/DanBrown95/redis-job-orchestrator/repository/job"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// harness runs the orchestrator's real processor, catalog and job repository against miniredis,
// with fake workers, so a job can be driven from submission to the end.
type harness struct {
	t      *testing.T
	s      *miniredis.Miniredis
	rdb    *redis.Client
	keys   protocol.Keys
	jp     *JobProcessor
	client *client.Client
	// work decides each step's outcome: a non-empty string fails the step with that error.
	work func(job protocol.Job, processKey string) string
	// ran records each step as a worker ran it, in order.
	ran []string
}

func newHarness(t *testing.T) *harness {
	s := miniredis.RunT(t)
	keys := protocol.Keys{Prefix: "orchestrator:e2e"}
	redisClient, err := iredis.NewRedisClient("redis://"+s.Addr(), keys.Manager(), "job_consumer", "e2e")
	require.NoError(t, err)
	t.Cleanup(func() { redisClient.Client.Close() })

	logger := logging.NewZerologAdapter(zerolog.New(io.Discard))
	cat := catalog.New(redisClient.Client, keys.Catalog(), logger)
	repo := jobRepository.NewRepository(redisClient.Client, keys, 24*time.Hour, logger)

	h := &harness{
		t:      t,
		s:      s,
		rdb:    redisClient.Client,
		keys:   keys,
		jp:     NewJobProcessor(redisClient, repo, cat, logger),
		client: client.New(redisClient.Client, keys),
		work:   func(protocol.Job, string) string { return "" },
	}

	// a and d run alone; b and c run in parallel between them.
	ctx := context.Background()
	for _, p := range []protocol.Process{
		{Key: "a", IsSequential: true, IsEnabled: true},
		{Key: "b", IsSequential: false, IsEnabled: true},
		{Key: "c", IsSequential: false, IsEnabled: true},
		{Key: "d", IsSequential: true, IsEnabled: true},
	} {
		require.NoError(t, h.client.PutProcess(ctx, p))
	}
	return h
}

// drain takes every entry off a stream, oldest first.
func (h *harness) drain(stream string) []protocol.Job {
	entries, err := h.rdb.XRange(context.Background(), stream, "-", "+").Result()
	require.NoError(h.t, err)
	var jobs []protocol.Job
	for _, e := range entries {
		var job protocol.Job
		require.NoError(h.t, json.Unmarshal([]byte(e.Values[protocol.BodyField].(string)), &job))
		jobs = append(jobs, job)
		h.rdb.XDel(context.Background(), stream, e.ID)
	}
	return jobs
}

// run alternates routing and working until nothing is left to do.
func (h *harness) run() {
	ctx := context.Background()
	for round := 0; round < 50; round++ {
		busy := false

		entries, err := h.rdb.XRange(ctx, h.keys.Manager(), "-", "+").Result()
		require.NoError(h.t, err)
		for _, e := range entries {
			h.jp.handleMessage(ctx, h.keys, e)
			h.rdb.XDel(ctx, h.keys.Manager(), e.ID)
			busy = true
		}

		// Workers, in a fixed order so runs are repeatable.
		for _, key := range []string{"a", "b", "c", "d"} {
			for _, job := range h.drain(h.keys.Process(key)) {
				h.ran = append(h.ran, key)
				job.Error = h.work(job, key)
				body, err := json.Marshal(job)
				require.NoError(h.t, err)
				h.rdb.XAdd(ctx, &redis.XAddArgs{Stream: h.keys.Manager(), Values: map[string]any{protocol.BodyField: string(body)}})
				busy = true
			}
		}

		if !busy {
			return
		}
	}
	h.t.Fatal("jobs did not settle")
}

func (h *harness) get(id string) *client.Record {
	r, err := h.client.Get(context.Background(), id)
	require.NoError(h.t, err)
	return r
}

func stepStatuses(r *client.Record) []protocol.Status {
	out := make([]protocol.Status, len(r.Steps))
	for i, s := range r.Steps {
		out[i] = s.Status
	}
	return out
}

func TestEndToEndParallelWorkflow(t *testing.T) {
	h := newHarness(t)
	id, err := h.client.Submit(context.Background(), client.SubmitRequest{Workflow: []string{"a", "b", "c", "d"}})
	require.NoError(t, err)
	assert.Equal(t, protocol.StatusCreated, h.get(id).Status)

	h.run()

	r := h.get(id)
	assert.Equal(t, protocol.StatusCompleted, r.Status)
	assert.Equal(t, 3, r.LastCompletedIndex)
	assert.Equal(t, []protocol.Status{"completed", "completed", "completed", "completed"}, stepStatuses(r))
	assert.False(t, r.CompletedUTC.IsZero())
	assert.Equal(t, []string{"a", "b", "c", "d"}, h.ran)
	assert.False(t, h.s.Exists(h.keys.CompletedSteps(id)), "completed_steps is cleaned up")
}

func TestEndToEndFailureThenRerunFromFailed(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()
	payload := map[string]json.RawMessage{"c": json.RawMessage(`{"attempt":1}`)}

	// c fails the first time only.
	failed := false
	h.work = func(job protocol.Job, key string) string {
		if key == "c" && !failed {
			failed = true
			return "disk full"
		}
		return ""
	}

	id, err := h.client.Submit(ctx, client.SubmitRequest{Workflow: []string{"a", "b", "c", "d"}, Payload: payload})
	require.NoError(t, err)
	h.run()

	orig := h.get(id)
	assert.Equal(t, protocol.StatusFailed, orig.Status)
	assert.Equal(t, "step 2 (c) failed: disk full", orig.Error)
	assert.Equal(t, []protocol.Status{"completed", "completed", "failed", ""}, stepStatuses(orig))
	assert.Equal(t, "disk full", orig.Steps[2].Error)

	h.ran = nil
	rerunID, err := h.client.Rerun(ctx, id, protocol.RerunFromFailed)
	require.NoError(t, err)
	h.run()

	rerun := h.get(rerunID)
	assert.Equal(t, protocol.StatusCompleted, rerun.Status)
	assert.Equal(t, []string{"c", "d"}, rerun.Job.Workflow)
	assert.Equal(t, []int{2, 3}, rerun.RerunSteps)
	assert.JSONEq(t, `{"attempt":1}`, string(rerun.Job.Payload["c"]))
	assert.Equal(t, []string{"c", "d"}, h.ran, "a and b are not run again")

	orig = h.get(id)
	assert.Equal(t, protocol.StatusFailed, orig.Status, "the original record is unchanged")
	assert.Equal(t, []string{rerunID}, orig.Reruns)
}

func TestEndToEndAbort(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	id, err := h.client.Submit(ctx, client.SubmitRequest{Workflow: []string{"a", "d"}})
	require.NoError(t, err)

	// Abort while a is running: a's reply is the next message the orchestrator sees.
	h.work = func(job protocol.Job, key string) string {
		require.NoError(t, h.client.Abort(ctx, id))
		h.work = func(protocol.Job, string) string { return "" }
		return ""
	}
	h.run()

	r := h.get(id)
	assert.Equal(t, protocol.StatusAborted, r.Status)
	assert.Equal(t, []string{"a"}, h.ran, "d is never dispatched")
	assert.ErrorIs(t, h.client.Abort(ctx, id), client.ErrFinished)
}

func TestEndToEndProducerWithoutClient(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	// A producer that writes straight to the stream, with no record.
	h.rdb.XAdd(ctx, &redis.XAddArgs{Stream: h.keys.Manager(), Values: map[string]any{
		protocol.BodyField: `{"job_id":"direct-1","workflow":["a"],"payload":{},"last_completed_index":-1}`,
	}})
	h.run()

	r := h.get("direct-1")
	assert.Equal(t, protocol.StatusCompleted, r.Status)
	assert.Equal(t, []string{"a"}, r.Job.Workflow, "the orchestrator saved the job so it can be rerun")

	records, err := h.client.List(ctx, 0, 10)
	require.NoError(t, err)
	var ids []string
	for _, rec := range records {
		ids = append(ids, rec.ID)
	}
	sort.Strings(ids)
	assert.Equal(t, []string{"direct-1"}, ids)

	rerunID, err := h.client.Rerun(ctx, "direct-1", protocol.RerunFromStart)
	require.NoError(t, err)
	h.run()
	assert.Equal(t, protocol.StatusCompleted, h.get(rerunID).Status)
}

func TestEndToEndSavedWorkflowPayloads(t *testing.T) {
	h := newHarness(t)
	ctx := context.Background()

	require.NoError(t, h.client.PutProcess(ctx, protocol.Process{
		Key: "a", IsSequential: true, IsEnabled: true,
		DefaultPayload: json.RawMessage(`{"format":"h264","size":{"w":1920,"h":1080}}`),
	}))
	require.NoError(t, h.client.PutWorkflow(ctx, protocol.Workflow{
		Key:     "publish",
		Steps:   []string{"a", "b", "c", "d"},
		Payload: map[string]json.RawMessage{"a": json.RawMessage(`{"size":{"h":720}}`), "d": json.RawMessage(`{"channel":"web"}`)},
	}))

	received := map[string]map[string]json.RawMessage{}
	h.work = func(job protocol.Job, key string) string {
		received[key] = job.Payload
		return ""
	}

	id, err := h.client.Submit(ctx, client.SubmitRequest{
		SavedWorkflow: "publish",
		Payload:       map[string]json.RawMessage{"a": json.RawMessage(`{"format":"hevc"}`)},
	})
	require.NoError(t, err)
	h.run()

	r := h.get(id)
	assert.Equal(t, protocol.StatusCompleted, r.Status)
	assert.Equal(t, "publish", r.SavedWorkflow)

	// Every worker gets the whole merged payload, exactly as the client built it.
	for _, key := range []string{"a", "b", "c", "d"} {
		assert.Equal(t, r.Job.Payload, received[key], key)
	}
	assert.JSONEq(t, `{"format":"hevc","size":{"w":1920,"h":720}}`, string(received["a"]["a"]))
	assert.JSONEq(t, `{"channel":"web"}`, string(received["d"]["d"]))
}
