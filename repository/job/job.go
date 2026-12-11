package job

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/redis/go-redis/v9"
)

// JobRepository keeps each job's record in a Redis hash (protocol.Keys.Job; fields are the
// protocol.Field* constants) and lists jobs in the protocol.Keys.Jobs index. The structured logs
// written alongside each change are the job's detailed history.
//
// Every write resets the record's TTL, so a record expires ttl after its last change, and index
// entries older than ttl are trimmed when a job starts. A ttl of 0 keeps records forever.
type JobRepository struct {
	client redis.Cmdable
	keys   protocol.Keys
	ttl    time.Duration
	Logger logging.LoggerAdapter
	now    func() time.Time
}

func NewRepository(client redis.Cmdable, keys protocol.Keys, ttl time.Duration, logger logging.LoggerAdapter) *JobRepository {
	return &JobRepository{
		client: client,
		keys:   keys,
		ttl:    ttl,
		Logger: logger,
		now:    func() time.Time { return time.Now().UTC() },
	}
}

func timestamp(t time.Time) string {
	return t.Format(time.RFC3339Nano)
}

// write sets fields on the job's record, deletes the fields in del, and resets the TTL, atomically.
func (r *JobRepository) write(ctx context.Context, jobID string, set map[string]any, del ...string) error {
	key := r.keys.Job(jobID)
	_, err := r.client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSet(ctx, key, set)
		if len(del) > 0 {
			p.HDel(ctx, key, del...)
		}
		if r.ttl > 0 {
			p.Expire(ctx, key, r.ttl)
		}
		return nil
	})
	return err
}

// RecordJobStarted marks the job processing. If no client wrote a record first (a producer that
// XADDs directly), it also saves the job and its creation time so the job can be listed and rerun.
func (r *JobRepository) RecordJobStarted(ctx context.Context, job protocol.Job) error {
	now := r.now()
	body, err := json.Marshal(job)
	if err != nil {
		return err
	}

	r.Logger.Info().
		Str("jobID", job.ID).
		Strs("workflow", job.Workflow).
		Str("status", string(protocol.StatusProcessing)).
		Time("startedUTC", now).
		Msg("job started")

	key := r.keys.Job(job.ID)
	_, err = r.client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.HSetNX(ctx, key, protocol.FieldJob, string(body))
		p.HSetNX(ctx, key, protocol.FieldCreatedUTC, timestamp(now))
		p.HSet(ctx, key,
			protocol.FieldStatus, string(protocol.StatusProcessing),
			protocol.FieldLastCompletedIndex, -1,
			protocol.FieldStartedUTC, timestamp(now),
			protocol.FieldUpdatedUTC, timestamp(now),
		)
		if r.ttl > 0 {
			p.Expire(ctx, key, r.ttl)
		}
		p.ZAddNX(ctx, r.keys.Jobs(), redis.Z{Score: float64(now.UnixMilli()), Member: job.ID})
		if r.ttl > 0 {
			p.ZRemRangeByScore(ctx, r.keys.Jobs(), "-inf", "("+strconv.FormatInt(now.Add(-r.ttl).UnixMilli(), 10))
		}
		return nil
	})
	return err
}

func (r *JobRepository) MarkJobAsCompleted(ctx context.Context, jobID string) error {
	now := r.now()

	r.Logger.Info().
		Str("jobID", jobID).
		Str("status", string(protocol.StatusCompleted)).
		Time("completedUTC", now).
		Msg("job completed")

	return r.write(ctx, jobID, map[string]any{
		protocol.FieldStatus:       string(protocol.StatusCompleted),
		protocol.FieldCompletedUTC: timestamp(now),
		protocol.FieldUpdatedUTC:   timestamp(now),
	})
}

func (r *JobRepository) MarkJobAsFailed(ctx context.Context, jobID string, err error) error {
	now := r.now()

	r.Logger.Error().
		Str("jobID", jobID).
		Str("status", string(protocol.StatusFailed)).
		Time("completedUTC", now).
		Err(err).
		Msg("job failed")

	return r.write(ctx, jobID, map[string]any{
		protocol.FieldStatus:       string(protocol.StatusFailed),
		protocol.FieldError:        err.Error(),
		protocol.FieldCompletedUTC: timestamp(now),
		protocol.FieldUpdatedUTC:   timestamp(now),
	})
}

// MarkJobAsAborted records the abort. Every worker reply for an aborted job lands here; only the
// first one, on a job that hasn't already finished, sets the status and completion time.
func (r *JobRepository) MarkJobAsAborted(ctx context.Context, jobID string) error {
	now := r.now()

	r.Logger.Info().
		Str("jobID", jobID).
		Str("status", string(protocol.StatusAborted)).
		Time("completedUTC", now).
		Msg("job aborted")

	first, err := r.client.HSetNX(ctx, r.keys.Job(jobID), protocol.FieldCompletedUTC, timestamp(now)).Result()
	if err != nil {
		return err
	}
	if !first {
		return nil
	}
	return r.write(ctx, jobID, map[string]any{
		protocol.FieldStatus:     string(protocol.StatusAborted),
		protocol.FieldUpdatedUTC: timestamp(now),
	})
}

// UpdateLastCompletedIndex records the job's progress.
func (r *JobRepository) UpdateLastCompletedIndex(ctx context.Context, jobID string, lastCompletedIndex int) error {
	return r.write(ctx, jobID, map[string]any{
		protocol.FieldLastCompletedIndex: lastCompletedIndex,
		protocol.FieldUpdatedUTC:         timestamp(r.now()),
	})
}

func (r *JobRepository) LogStepStarted(ctx context.Context, jobID string, stepIndex int, processKey string) error {
	now := r.now()

	r.Logger.Info().
		Str("jobID", jobID).
		Int("stepIndex", stepIndex).
		Str("processKey", processKey).
		Str("status", string(protocol.StatusProcessing)).
		Time("startedUTC", now).
		Msg("step started")

	return r.write(ctx, jobID, map[string]any{
		protocol.StepField(stepIndex, protocol.StepFieldProcessKey): processKey,
		protocol.StepField(stepIndex, protocol.StepFieldStatus):     string(protocol.StatusProcessing),
		protocol.StepField(stepIndex, protocol.StepFieldStartedUTC): timestamp(now),
		protocol.StepField(stepIndex, protocol.StepFieldUpdatedUTC): timestamp(now),
		protocol.FieldUpdatedUTC:                                    timestamp(now),
	}, protocol.StepField(stepIndex, protocol.StepFieldError))
}

func (r *JobRepository) LogStepUpdate(ctx context.Context, jobID string, stepIndex int, processKey string, status protocol.Status, errorMessage string) error {
	now := r.now()

	if errorMessage == "" {
		r.Logger.Info().
			Str("jobID", jobID).
			Int("stepIndex", stepIndex).
			Str("processKey", processKey).
			Str("status", string(status)).
			Time("updatedUTC", now).
			Msg("step updated")
	} else {
		r.Logger.Error().
			Str("jobID", jobID).
			Int("stepIndex", stepIndex).
			Str("processKey", processKey).
			Str("status", string(status)).
			Time("updatedUTC", now).
			Err(errors.New(errorMessage)).
			Msg("step updated")
	}

	set := map[string]any{
		protocol.StepField(stepIndex, protocol.StepFieldStatus):     string(status),
		protocol.StepField(stepIndex, protocol.StepFieldUpdatedUTC): timestamp(now),
		protocol.FieldUpdatedUTC:                                    timestamp(now),
	}
	if errorMessage != "" {
		set[protocol.StepField(stepIndex, protocol.StepFieldError)] = errorMessage
		return r.write(ctx, jobID, set)
	}
	return r.write(ctx, jobID, set, protocol.StepField(stepIndex, protocol.StepFieldError))
}
