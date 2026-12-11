package job

import (
	"context"

	"github.com/DanBrown95/redis-job-orchestrator/protocol"
)

type JobRepositoryInterface interface {
	// RecordJobStarted is called for a job's first message (last_completed_index -1).
	RecordJobStarted(ctx context.Context, job protocol.Job) error
	MarkJobAsCompleted(ctx context.Context, jobID string) error
	MarkJobAsFailed(ctx context.Context, jobID string, err error) error
	MarkJobAsAborted(ctx context.Context, jobID string) error
	UpdateLastCompletedIndex(ctx context.Context, jobID string, lastCompletedIndex int) error
	LogStepStarted(ctx context.Context, jobID string, stepIndex int, processKey string) error
	LogStepUpdate(ctx context.Context, jobID string, stepIndex int, processKey string, status protocol.Status, errorMessage string) error
}
