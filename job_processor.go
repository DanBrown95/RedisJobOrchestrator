package main

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/DanBrown95/redis-job-orchestrator/internal/catalog"
	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	iredis "github.com/DanBrown95/redis-job-orchestrator/internal/redis"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	repo "github.com/DanBrown95/redis-job-orchestrator/repository/job"
	"github.com/redis/go-redis/v9"
)

type JobProcessor struct {
	redisClient *iredis.RedisClient
	repo        repo.JobRepositoryInterface
	catalog     catalog.CatalogInterface
	logger      logging.LoggerAdapter
}

func NewJobProcessor(redisClient *iredis.RedisClient, repo repo.JobRepositoryInterface, catalog catalog.CatalogInterface, logger logging.LoggerAdapter) *JobProcessor {
	return &JobProcessor{
		redisClient: redisClient,
		repo:        repo,
		catalog:     catalog,
		logger:      logger,
	}
}

// handleMessage runs a manager-stream message through processMessage and, if that fails the job,
// marks it failed and deletes its completed_steps set. It doesn't acknowledge the message.
func (jp *JobProcessor) handleMessage(ctx context.Context, keys protocol.Keys, message redis.XMessage) {
	failedJobID, err := jp.processMessage(ctx, keys.Prefix, keys.Aborted(), message)
	if err == nil {
		return
	}
	if failedJobID != nil {
		if err := jp.repo.MarkJobAsFailed(ctx, *failedJobID, err); err != nil {
			jp.logger.Error().Str("jobID", *failedJobID).Err(err).Msg("failed to mark job as failed")
		}
		jp.redisClient.Client.Del(ctx, keys.CompletedSteps(*failedJobID))
	}
	jp.logger.Error().Err(err).Msgf("failed to process message %+v", message)
}

// Process and dispatch the job
// This function is called when a new message is read from the stream.
// It unmarshals the message, checks if the job has an error, and determines the next steps in the workflow.
// If the job is complete, it marks it as completed in the job's record.
// If the job has an error, it marks it as failed in the job's record.
// If the job is still in progress, it adds the next steps to the appropriate Redis streams.
// It returns nil nil if there are no errors.
// If there is an error, it returns the job ID and the error message.
func (jp *JobProcessor) processMessage(ctx context.Context, streamPrefix, abortedJobsKey string, message redis.XMessage) (*string, error) {
	jp.logger.Info().Msgf("Processing message ID %s: %v", message.ID, message.Values)

	rawBody, ok := message.Values[protocol.BodyField].(string)
	if !ok {
		return nil, fmt.Errorf("missing or invalid body field in message %s", message.ID)
	}

	var job Job
	if err := json.Unmarshal([]byte(rawBody), &job); err != nil {
		return nil, fmt.Errorf("failed to unmarshal job: %v", err)
	}
	// Without an ID the job can't be tracked, aborted or failed, so the message is unusable.
	if job.ID == "" {
		return nil, fmt.Errorf("missing job_id in message %s", message.ID)
	}

	// check if job has been aborted
	isAborted, err := jp.redisClient.IsJobAborted(ctx, abortedJobsKey, job.ID)
	if err != nil {
		jp.logger.Error().Str("jobID", job.ID).Err(err).Msg("failed to check if job is aborted")
	}
	if isAborted {
		if err := jp.repo.MarkJobAsAborted(ctx, job.ID); err != nil {
			jp.logger.Error().Str("jobID", job.ID).Err(err).Msg("failed to mark job as aborted")
		}
		return nil, nil
	}

	if job.LastCompletedIndex < -1 || job.LastCompletedIndex >= len(job.Workflow) {
		return &job.ID, fmt.Errorf("last_completed_index: %d is out of range [-1,%d]",
			job.LastCompletedIndex, len(job.Workflow)-1)
	}

	// check if the job has an error reported back by the worker process. If so record the step as failed
	if job.Error != "" {
		// an error with no dispatched step can't be attributed to a process
		if job.LastCompletedIndex < 0 {
			return &job.ID, fmt.Errorf("job has an error but no step was dispatched: %s", job.Error)
		}
		completedProcessKey := job.Workflow[job.LastCompletedIndex]

		err := jp.repo.LogStepUpdate(ctx, job.ID, job.LastCompletedIndex, completedProcessKey, protocol.StatusFailed, job.Error)
		if err != nil {
			jp.logger.Error().Str("jobID", job.ID).Str("processKey", completedProcessKey).Err(err).Msg("failed to log process worker error")
		}
		return &job.ID, fmt.Errorf("step %d (%s) failed: %s", job.LastCompletedIndex, completedProcessKey, job.Error)
	}

	// No errors: a job's first message starts it; later ones record progress. Only the first message
	// sets the status, so a parallel sibling finishing after another one failed doesn't overwrite it.
	if job.LastCompletedIndex < 0 {
		if err := jp.repo.RecordJobStarted(ctx, job); err != nil {
			jp.logger.Error().Str("jobID", job.ID).Err(err).Msg("failed to record job started")
		}
	} else if err := jp.repo.UpdateLastCompletedIndex(ctx, job.ID, job.LastCompletedIndex); err != nil {
		jp.logger.Error().Str("jobID", job.ID).Err(err).Msg("failed to update last completed index")
	}

	// if its a message from a process worker, update the step log with complete
	if job.LastCompletedIndex >= 0 {
		completedProcessKey := job.Workflow[job.LastCompletedIndex]
		err := jp.repo.LogStepUpdate(ctx, job.ID, job.LastCompletedIndex, completedProcessKey, protocol.StatusCompleted, "")
		if err != nil {
			jp.logger.Error().Str("jobID", job.ID).Err(err).Msg("failed to log step update")
		}
	}

	advance, lastJob, err := jp.shouldAdvance(ctx, streamPrefix, &job)
	if err != nil {
		return &job.ID, fmt.Errorf("error checking advance status for %s: %v", job.ID, err)
	}
	if !advance {
		jp.logger.Info().Str("jobID", job.ID).Msg("Waiting for more parallel steps to finish")
		return nil, nil
	}

	nextProcesses, err := jp.determineNextSteps(ctx, lastJob)
	if err != nil {
		return &job.ID, err
	}

	if len(nextProcesses) == 0 {
		jp.redisClient.Client.Del(ctx, protocol.Keys{Prefix: streamPrefix}.CompletedSteps(job.ID))
		err = jp.repo.MarkJobAsCompleted(ctx, job.ID)
		if err != nil {
			jp.logger.Error().Str("jobID", job.ID).Err(err).Msg("Failed to mark Job as completed")
		}
		return nil, nil
	}

	for i, processKey := range nextProcesses {
		jobclone := job
		jobclone.LastCompletedIndex = job.LastCompletedIndex + (i + 1)

		// marshal the job back to JSON
		jobBytes, err := json.Marshal(jobclone)
		if err != nil {
			return &job.ID, err
		}

		stream := protocol.Keys{Prefix: streamPrefix}.Process(processKey)

		_, err = jp.redisClient.Client.XAdd(ctx, &redis.XAddArgs{
			Stream: stream,
			Values: map[string]interface{}{
				protocol.BodyField: string(jobBytes),
			},
		}).Result()

		if err != nil {
			return &job.ID, fmt.Errorf("failed to add job to stream %s: %v", stream, err)
		}
		err = jp.repo.LogStepStarted(ctx, job.ID, jobclone.LastCompletedIndex, processKey)
		if err != nil {
			jp.logger.Error().Str("jobID", job.ID).Str("processKey", processKey).Err(err).Msg("failed to log step started")
			continue
		}
	}
	return nil, nil
}

// Used to determine whether this message is part of a parallel step group and if all steps in the group are done before advancing
// If this is the first step, return true and the job unchanged
// If the message is a sequential step, return true and the job unchanged
// If the message is part of a parallel step group, but not all steps are done, return false
// If all parallel steps are done, return true and the job with the last_completed_index set to the last step in the parallel group
// If the lastCompletedIndex value in workflow is unknown and does not map to a stream, return false
func (jp *JobProcessor) shouldAdvance(ctx context.Context, streamPrefix string, job *Job) (bool, *Job, error) {
	// No steps completed yet, so we can advance
	if job.LastCompletedIndex < 0 {
		return true, job, nil
	}

	// Validate the step index is within range
	if job.LastCompletedIndex >= len(job.Workflow) {
		return false, nil, fmt.Errorf("last_completed_step_index: %d is out of range [0,%d]",
			job.LastCompletedIndex, len(job.Workflow)-1)
	}

	// Get the completed step's process key
	completedProcessKey := job.Workflow[job.LastCompletedIndex]

	jobKey := protocol.Keys{Prefix: streamPrefix}.CompletedSteps(job.ID)

	// Check if the current process is sequential
	process, ok, err := jp.catalog.Get(ctx, completedProcessKey)
	if err != nil {
		return false, nil, err
	}
	if !ok {
		return false, nil, fmt.Errorf("unknown process in workflow: %s", completedProcessKey)
	}
	if process.IsSequential {
		if err := jp.redisClient.Client.SAdd(ctx, jobKey, job.LastCompletedIndex).Err(); err != nil {
			return false, nil, err
		}
		return true, job, nil
	}

	// For a step whose process runs in parallel, collect the neighbouring steps whose processes are also parallel, stopping at a sequential one in each direction
	parallelGroup := []int{job.LastCompletedIndex}
	// Check backwards for any sequential processes
	for i := job.LastCompletedIndex - 1; i >= 0; i-- {
		p, ok, err := jp.catalog.Get(ctx, job.Workflow[i])
		if err != nil {
			return false, nil, err
		}
		if !ok {
			continue // unknown process, skip it
		}
		if p.IsSequential {
			break
		}
		parallelGroup = append([]int{i}, parallelGroup...)
	}
	// Check forwards for any sequential processes
	for i := job.LastCompletedIndex + 1; i < len(job.Workflow); i++ {
		p, ok, err := jp.catalog.Get(ctx, job.Workflow[i])
		if err != nil {
			return false, nil, err
		}
		if !ok {
			continue // unknown process, skip it
		}
		if p.IsSequential {
			break
		}
		parallelGroup = append(parallelGroup, i)
	}

	// Record this step and check the whole group in one transaction. Replies from the same group
	// can be handled at the same moment by different orchestrator instances; Redis runs their
	// transactions one after the other, so exactly one of them sees the group complete and
	// advances the job. With separate commands, both could see it and dispatch the next step twice.
	members := make([]any, len(parallelGroup))
	for i, idx := range parallelGroup {
		members[i] = idx
	}
	var done *redis.BoolSliceCmd
	_, err = jp.redisClient.Client.TxPipelined(ctx, func(p redis.Pipeliner) error {
		p.SAdd(ctx, jobKey, job.LastCompletedIndex)
		done = p.SMIsMember(ctx, jobKey, members...)
		return nil
	})
	if err != nil {
		return false, nil, err
	}
	for _, isDone := range done.Val() {
		if !isDone {
			return false, nil, nil // Still waiting
		}
	}

	// as this may not be the last parallel step, we need to modify the job last_completed_step to the last step in the group to kick off the appropriate next step past the parallel group
	job.LastCompletedIndex = parallelGroup[len(parallelGroup)-1]
	return true, job, nil
}

// Given last_completed_step, figure out what next steps are in the workflow.
// If the next step is sequential, return only that step, otherwise return all parallel steps until the next sequential step
// If the last completed step is the last step in the workflow, return nil signifying the workflow is complete
// If the last completed step is not in the workflow, return error
func (jp *JobProcessor) determineNextSteps(ctx context.Context, job *Job) ([]string, error) {
	// workflow is empty, return error
	if len(job.Workflow) == 0 {
		return nil, fmt.Errorf("workflow is empty")
	}

	startIdx := 0
	if job.LastCompletedIndex >= 0 {
		startIdx = job.LastCompletedIndex + 1
	}

	// workflow step was final step. mark as complete
	if startIdx >= len(job.Workflow) {
		return nil, nil // workflow complete
	}

	// Get first next step
	firstProcessKey := job.Workflow[startIdx]
	first, ok, err := jp.catalog.Get(ctx, firstProcessKey)
	if err != nil {
		return nil, err
	}
	if !ok {
		return nil, fmt.Errorf("unknown process in workflow: %s", firstProcessKey)
	}
	nextProcesses := []string{firstProcessKey}

	// If it's sequential, return it immediately
	if first.IsSequential {
		return nextProcesses, nil
	}

	// Otherwise, gather all following parallel processes until the next sequential process
	for i := startIdx + 1; i < len(job.Workflow); i++ {
		processKey := job.Workflow[i]
		p, ok, err := jp.catalog.Get(ctx, processKey)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("unknown process in workflow: %s", processKey)
		}
		if p.IsSequential {
			break
		}
		nextProcesses = append(nextProcesses, processKey)
	}

	return nextProcesses, nil
}
