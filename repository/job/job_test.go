package job

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

var (
	keys = protocol.Keys{Prefix: "orchestrator:test"}
	t0   = time.Date(2026, 12, 11, 9, 0, 0, 0, time.UTC)
	t1   = t0.Add(time.Minute)
	t2   = t0.Add(2 * time.Minute)
)

func setup(t *testing.T, ttl time.Duration) (*miniredis.Miniredis, *JobRepository, *time.Time) {
	s := miniredis.RunT(t)
	client := redis.NewClient(&redis.Options{Addr: s.Addr()})
	t.Cleanup(func() { client.Close() })
	r := NewRepository(client, keys, ttl, logging.NewZerologAdapter(zerolog.New(io.Discard)))
	clock := t0
	r.now = func() time.Time { return clock }
	return s, r, &clock
}

func job(id string) protocol.Job {
	return protocol.Job{ID: id, Workflow: []string{"video.transcode"}, LastCompletedIndex: -1}
}

func TestJobLifecycle(t *testing.T) {
	s, r, clock := setup(t, 0)
	ctx := context.Background()

	require.NoError(t, r.RecordJobStarted(ctx, job("job-1")))
	require.NoError(t, r.LogStepStarted(ctx, "job-1", 0, "video.transcode"))

	*clock = t1
	require.NoError(t, r.UpdateLastCompletedIndex(ctx, "job-1", 0))
	require.NoError(t, r.LogStepUpdate(ctx, "job-1", 0, "video.transcode", protocol.StatusCompleted, ""))

	*clock = t2
	require.NoError(t, r.MarkJobAsCompleted(ctx, "job-1"))

	assert.Equal(t, map[string]string{
		"job":                  `{"job_id":"job-1","workflow":["video.transcode"],"payload":null,"last_completed_index":-1,"error":""}`,
		"status":               "completed",
		"last_completed_index": "0",
		"created_utc":          timestamp(t0),
		"started_utc":          timestamp(t0),
		"updated_utc":          timestamp(t2),
		"completed_utc":        timestamp(t2),
		"step:0:process_key":   "video.transcode",
		"step:0:status":        "completed",
		"step:0:started_utc":   timestamp(t0),
		"step:0:updated_utc":   timestamp(t1),
	}, hgetall(t, s, keys.Job("job-1")))
}

func TestRecordJobStartedKeepsClientRecord(t *testing.T) {
	s, r, clock := setup(t, 0)
	ctx := context.Background()
	key := keys.Job("job-2")

	// A client wrote the record when it submitted the job.
	s.HSet(key, "job", `{"from":"client"}`, "created_utc", "2026-12-11T08:00:00Z", "status", "created", "rerun_of", "job-1")
	s.ZAdd(keys.Jobs(), 1000, "job-2")

	*clock = t1
	require.NoError(t, r.RecordJobStarted(ctx, job("job-2")))

	got := hgetall(t, s, key)
	assert.Equal(t, `{"from":"client"}`, got["job"])
	assert.Equal(t, "2026-12-11T08:00:00Z", got["created_utc"])
	assert.Equal(t, "job-1", got["rerun_of"])
	assert.Equal(t, "processing", got["status"])
	assert.Equal(t, timestamp(t1), got["started_utc"])

	score, err := s.ZScore(keys.Jobs(), "job-2")
	require.NoError(t, err)
	assert.Equal(t, float64(1000), score, "index entry keeps the client's creation time")
}

func TestRecordJobStartedIndexesAndTrims(t *testing.T) {
	s, r, clock := setup(t, 24*time.Hour)
	ctx := context.Background()

	s.ZAdd(keys.Jobs(), float64(t0.Add(-25*time.Hour).UnixMilli()), "old")
	s.ZAdd(keys.Jobs(), float64(t0.Add(-23*time.Hour).UnixMilli()), "recent")

	*clock = t0
	require.NoError(t, r.RecordJobStarted(ctx, job("job-3")))

	members, err := s.ZMembers(keys.Jobs())
	require.NoError(t, err)
	assert.Equal(t, []string{"recent", "job-3"}, members)
	assert.Equal(t, 24*time.Hour, s.TTL(keys.Job("job-3")))
}

func TestStepFailureAndJobFailure(t *testing.T) {
	s, r, _ := setup(t, 0)
	ctx := context.Background()
	key := keys.Job("job-4")

	require.NoError(t, r.LogStepStarted(ctx, "job-4", 1, "thumbnail.generate"))
	require.NoError(t, r.LogStepUpdate(ctx, "job-4", 1, "thumbnail.generate", protocol.StatusFailed, "boom"))
	require.NoError(t, r.MarkJobAsFailed(ctx, "job-4", errors.New("step 1 (thumbnail.generate) failed: boom")))

	got := hgetall(t, s, key)
	assert.Equal(t, "failed", got["status"])
	assert.Equal(t, "step 1 (thumbnail.generate) failed: boom", got["error"])
	assert.Equal(t, "failed", got["step:1:status"])
	assert.Equal(t, "boom", got["step:1:error"])

	// Dispatching the step again clears its old error.
	require.NoError(t, r.LogStepStarted(ctx, "job-4", 1, "thumbnail.generate"))
	_, ok := hgetall(t, s, key)["step:1:error"]
	assert.False(t, ok)
}

func TestAbortOnlyAppliesOnce(t *testing.T) {
	s, r, clock := setup(t, 0)
	ctx := context.Background()

	require.NoError(t, r.MarkJobAsAborted(ctx, "job-5"))
	*clock = t1
	require.NoError(t, r.MarkJobAsAborted(ctx, "job-5"))

	got := hgetall(t, s, keys.Job("job-5"))
	assert.Equal(t, "aborted", got["status"])
	assert.Equal(t, timestamp(t0), got["completed_utc"], "a later reply must not move the abort time")
}

func TestAbortDoesNotOverrideFinishedJob(t *testing.T) {
	s, r, clock := setup(t, 0)
	ctx := context.Background()

	require.NoError(t, r.MarkJobAsCompleted(ctx, "job-6"))
	*clock = t1
	require.NoError(t, r.MarkJobAsAborted(ctx, "job-6"))

	got := hgetall(t, s, keys.Job("job-6"))
	assert.Equal(t, "completed", got["status"])
	assert.Equal(t, timestamp(t0), got["completed_utc"])
}

func TestEveryWriteResetsTTL(t *testing.T) {
	s, r, _ := setup(t, 24*time.Hour)
	ctx := context.Background()
	key := keys.Job("job-7")

	require.NoError(t, r.LogStepStarted(ctx, "job-7", 0, "video.transcode"))
	assert.Equal(t, 24*time.Hour, s.TTL(key))

	s.FastForward(23 * time.Hour)
	require.NoError(t, r.LogStepUpdate(ctx, "job-7", 0, "video.transcode", protocol.StatusCompleted, ""))
	assert.Equal(t, 24*time.Hour, s.TTL(key))

	s.FastForward(25 * time.Hour)
	assert.False(t, s.Exists(key))
}

func hgetall(t *testing.T, s *miniredis.Miniredis, key string) map[string]string {
	t.Helper()
	fields, err := s.HKeys(key)
	require.NoError(t, err)
	out := make(map[string]string, len(fields))
	for _, f := range fields {
		out[f] = s.HGet(key, f)
	}
	return out
}
