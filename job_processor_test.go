package main

import (
	"context"
	"fmt"
	"io"
	"testing"

	"github.com/DanBrown95/redis-job-orchestrator/internal/catalog"
	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	iredis "github.com/DanBrown95/redis-job-orchestrator/internal/redis"
	"github.com/DanBrown95/redis-job-orchestrator/protocol"
	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
)

type fakeCatalog map[string]catalog.Process

func (f fakeCatalog) Get(ctx context.Context, key string) (catalog.Process, bool, error) {
	p, ok := f[key]
	return p, ok, nil
}

var testCatalog = fakeCatalog{
	"test.seq_1": {Key: "test.seq_1", IsSequential: true, IsEnabled: true},
	"test.seq_2": {Key: "test.seq_2", IsSequential: true, IsEnabled: true},
	"test.par_3": {Key: "test.par_3", IsSequential: false, IsEnabled: true},
	"test.par_4": {Key: "test.par_4", IsSequential: false, IsEnabled: true},
	"test.seq_5": {Key: "test.seq_5", IsSequential: true, IsEnabled: true},
}

func setupRedis(t *testing.T) (*miniredis.Miniredis, *iredis.RedisClient) {
	s, err := miniredis.Run()
	if err != nil {
		t.Fatalf("Failed to start miniredis: %v", err)
	}

	redisClient, err := iredis.NewRedisClient("redis://"+s.Addr(), "orchestrator:test", "testGroup", "testConsumer")
	if err != nil {
		t.Fatalf("Failed to create Redis client: %v", err)
	}
	return s, redisClient
}

func TestDetermineNextSteps(t *testing.T) {
	tests := []struct {
		name      string
		payload   Job
		expected  []string
		expectLog string
	}{
		{
			name: "Test empty workflow",
			payload: Job{
				Workflow:           []string{},
				LastCompletedIndex: -1,
			},
			expected:  nil,
			expectLog: "workflow is empty",
		},
		{
			name: "Test unknown first process exits",
			payload: Job{
				Workflow:           []string{"test.unknown", "test.seq_1", "test.seq_2"},
				LastCompletedIndex: -1,
			},
			expected:  nil,
			expectLog: "unknown process in workflow: test.unknown",
		},
		{
			name: "First process is sequential",
			payload: Job{
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: -1,
			},
			expected:  []string{"test.seq_1"},
			expectLog: "",
		},
		{
			name: "Test next process is sequential",
			payload: Job{
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: 0,
			},
			expected:  []string{"test.seq_2"},
			expectLog: "",
		},
		{
			name: "Test first process is parallel",
			payload: Job{
				Workflow:           []string{"test.par_3", "test.par_4"},
				LastCompletedIndex: -1,
			},
			expected:  []string{"test.par_3", "test.par_4"},
			expectLog: "",
		},
		{
			name: "Test next process is parallel",
			payload: Job{
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.par_4"},
				LastCompletedIndex: 1,
			},
			expected:  []string{"test.par_3", "test.par_4"},
			expectLog: "",
		},
		{
			name: "Test parallel processes stop at sequential process",
			payload: Job{
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.par_4", "test.seq_5"},
				LastCompletedIndex: 1,
			},
			expected:  []string{"test.par_3", "test.par_4"},
			expectLog: "",
		},
		{
			name: "Test last process",
			payload: Job{
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: 2,
			},
			expected:  nil,
			expectLog: "",
		},
		{
			name: "Test unknown next process exits",
			payload: Job{
				Workflow:           []string{"test.seq_1", "test.unknown", "test.seq_2"},
				LastCompletedIndex: 0,
			},
			expected:  nil,
			expectLog: "unknown process in workflow: test.unknown",
		},
		{
			name: "Test unknown parallel process exits",
			payload: Job{
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.unknown", "test.par_4"},
				LastCompletedIndex: 1,
			},
			expected:  nil,
			expectLog: "unknown process in workflow: test.unknown",
		},
	}

	silent := zerolog.New(io.Discard)
	testLogger := logging.NewZerologAdapter(silent)

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			processor := NewJobProcessor(nil, nil, testCatalog, testLogger)

			result, err := processor.determineNextSteps(context.Background(), &tt.payload)
			if err != nil {
				assert.EqualError(t, err, tt.expectLog)
				return
			}
			assert.Equal(t, tt.expected, result)
		})
	}
}

func TestShouldAdvance(t *testing.T) {
	tests := []struct {
		name           string
		payload        Job
		expectedBool   bool
		expectedJob    *Job
		expectedError  string
		completedSteps []int
	}{
		{
			name: "Test first step advances",
			payload: Job{
				ID:                 "job-1",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: -1,
			},
			expectedBool:  true,
			expectedError: "",
			expectedJob: &Job{
				ID:                 "job-1",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: -1,
			},
		},
		{
			name: "Test step index out of bounds",
			payload: Job{
				ID:                 "job-2",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: 3,
			},
			expectedBool:  false,
			expectedError: "last_completed_step_index: 3 is out of range [0,2]",
			expectedJob:   nil,
		},
		{
			name: "Unknown workflow process fails",
			payload: Job{
				ID:                 "job-3",
				Workflow:           []string{"test.seq_1", "test.unknown", "test.par_3"},
				LastCompletedIndex: 1,
			},
			expectedBool:  false,
			expectedError: "unknown process in workflow: test.unknown",
			expectedJob:   nil,
		},
		{
			name: "Sequential process advances",
			payload: Job{
				ID:                 "job-4",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: 1,
			},
			expectedBool:  true,
			expectedError: "",
			expectedJob: &Job{
				ID:                 "job-4",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: 1,
			},
		},
		{
			name: "Single Parallel process advances",
			payload: Job{
				ID:                 "job-5",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: 2,
			},
			expectedBool:  true,
			expectedError: "",
			expectedJob: &Job{
				ID:                 "job-5",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3"},
				LastCompletedIndex: 2,
			},
		},
		{
			name: "Parallel process waits for others",
			payload: Job{
				ID:                 "job-6",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.par_4"},
				LastCompletedIndex: 3,
			},
			expectedBool:  false,
			expectedError: "",
			expectedJob:   nil,
		},
		{
			name: "All parallel steps done. Advance",
			payload: Job{
				ID:                 "job-7",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.par_4", "test.seq_5"},
				LastCompletedIndex: 3,
			},
			expectedBool:  true,
			expectedError: "",
			expectedJob: &Job{
				ID:                 "job-7",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.par_4", "test.seq_5"},
				LastCompletedIndex: 3,
			},
			completedSteps: []int{2},
		},
		{
			name: "All parallel steps done. Advance lastCompletedIndex to LAST parallel step",
			payload: Job{
				ID:                 "job-8",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.par_4"},
				LastCompletedIndex: 2,
			},
			expectedBool:  true,
			expectedError: "",
			expectedJob: &Job{
				ID:                 "job-8",
				Workflow:           []string{"test.seq_1", "test.seq_2", "test.par_3", "test.par_4"},
				LastCompletedIndex: 3,
			},
			completedSteps: []int{3},
		},
	}

	silent := zerolog.New(io.Discard)
	testLogger := logging.NewZerologAdapter(silent)
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			redisServer, redisClient := setupRedis(t)
			defer redisServer.Close()

			ctx := context.Background()
			streamPrefix := "orchestrator:test"

			processor := NewJobProcessor(redisClient, nil, testCatalog, testLogger)

			// add completed parallel steps to redis if needed
			if len(tt.completedSteps) > 0 {
				jobKey := fmt.Sprintf("%s:completed_steps:%s", streamPrefix, tt.payload.ID)
				for _, step := range tt.completedSteps {
					err := redisClient.Client.SAdd(ctx, jobKey, step).Err()
					if err != nil {
						t.Fatalf("Failed to add completed step to redis: %v", err)
					}
				}
			}

			shouldAdvance, job, err := processor.shouldAdvance(ctx, streamPrefix, &tt.payload)
			assert.Equal(t, tt.expectedBool, shouldAdvance)
			assert.Equal(t, tt.expectedJob, job)
			if tt.expectedError != "" {
				assert.Error(t, err)
				assert.EqualError(t, err, tt.expectedError)
			} else {
				assert.NoError(t, err)
			}
		})
	}

}

func TestProcessMessage(t *testing.T) {
	silent := zerolog.New(io.Discard)
	testLogger := logging.NewZerologAdapter(silent)

	tests := []struct {
		name           string
		body           redis.XMessage
		expectedJobId  *string
		expectLog      string
		abortedJobs    []string
		expectedCalls  expectedRepoCalls
		expectedStream string
	}{
		{
			name: "Bad JSON in message fails",
			body: redis.XMessage{
				ID: "123-456",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-1","workflow":["test.seq_1""test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":-1,"error":""`,
				},
			},
			expectedJobId: nil,
			expectLog:     "failed to unmarshal job:",
		},
		{
			name: "non-string process key fails",
			body: redis.XMessage{
				ID: "123-456",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-1","workflow":[3,"test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":-1,"error":""}`,
				},
			},
			expectedJobId: nil,
			expectLog:     "failed to unmarshal job:",
		},
		{
			name: "missing job_id fails without a job to fail",
			body: redis.XMessage{
				ID: "123-462",
				Values: map[string]interface{}{
					"body": `{"workflow":["test.seq_1"],"payload":{},"last_completed_index":-1,"error":""}`,
				},
			},
			expectedJobId: nil,
			expectLog:     "missing job_id in message 123-462",
		},
		{
			name: "Test stops when job is in aborted jobs",
			body: redis.XMessage{
				ID: "123-456",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-2","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":-1,"error":""}`,
				},
			},
			expectedJobId: nil,
			expectLog:     "",
			abortedJobs:   []string{"job-2"},
			expectedCalls: expectedRepoCalls{
				MarkJobAsAborted: true,
			},
		},
		{
			name: "Test stops and logs when worker returns error",
			body: redis.XMessage{
				ID: "123-456",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-4","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":0,"error":"test error"}`,
				},
			},
			expectedJobId: func() *string {
				id := "job-4"
				return &id
			}(),
			expectLog: "step 0 (test.seq_1) failed: test error",
			expectedCalls: expectedRepoCalls{
				LogStepUpdate: true,
			},
		},
		{
			name: "successfully adds first step to stream",
			body: redis.XMessage{
				ID: "123-456",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-5","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":-1,"error":""}`,
				},
			},
			expectedJobId: nil,
			expectLog:     "",
			expectedCalls: expectedRepoCalls{
				RecordJobStarted: true,
				LogStepStarted:   true,
			},
			expectedStream: "orchestrator:test:process:test.seq_1",
		},
		{
			name: "successfully adds next step to stream",
			body: redis.XMessage{
				ID: "123-457",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-6","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":0,"error":""}`,
				},
			},
			expectedJobId: nil,
			expectLog:     "",
			expectedCalls: expectedRepoCalls{
				UpdateLastCompletedIndex: true,
				LogStepUpdate:            true,
				LogStepStarted:           true,
			},
			expectedStream: "orchestrator:test:process:test.seq_2",
		},
		{
			name: "fails last_completed-index out of range",
			body: redis.XMessage{
				ID: "123-458",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-7","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":2,"error":""}`,
				},
			},
			expectedJobId: func() *string {
				id := "job-7"
				return &id
			}(),
			expectLog: "last_completed_index: 2 is out of range [-1,1]",
		},
		{
			name: "fails last_completed_index below -1",
			body: redis.XMessage{
				ID: "123-460",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-9","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":-2,"error":""}`,
				},
			},
			expectedJobId: func() *string {
				id := "job-9"
				return &id
			}(),
			expectLog: "last_completed_index: -2 is out of range [-1,1]",
		},
		{
			name: "fails worker error with no dispatched step",
			body: redis.XMessage{
				ID: "123-461",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-10","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":-1,"error":"test error"}`,
				},
			},
			expectedJobId: func() *string {
				id := "job-10"
				return &id
			}(),
			expectLog: "job has an error but no step was dispatched",
		},
		{
			name: "successfully marks job as completed",
			body: redis.XMessage{
				ID: "123-459",
				Values: map[string]interface{}{
					"body": `{"job_id":"job-8","workflow":["test.seq_1","test.seq_2"],"payload":{"foo":"bar"},"last_completed_index":1,"error":""}`,
				},
			},
			expectedJobId: nil,
			expectLog:     "",
			expectedCalls: expectedRepoCalls{
				LogStepUpdate:            true,
				UpdateLastCompletedIndex: true,
				MarkJobAsCompleted:       true,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx := context.Background()

			redisServer, redisClient := setupRedis(t)
			defer redisServer.Close()
			streamPrefix := "orchestrator:test"
			abortedJobsKey := fmt.Sprintf("%s:aborted_jobs", streamPrefix)

			jobRepo := &fakeJobRepo{}
			processor := NewJobProcessor(redisClient, jobRepo, testCatalog, testLogger)

			// Add jobid to aborted jobs redis key
			if len(tt.abortedJobs) > 0 {
				for _, jobId := range tt.abortedJobs {
					err := redisClient.Client.SAdd(ctx, abortedJobsKey, jobId).Err()
					if err != nil {
						t.Fatalf("Failed to add aborted job to Redis: %v", err)
					}
				}
			}

			failedJobId, err := processor.processMessage(ctx, streamPrefix, abortedJobsKey, tt.body)

			if tt.expectLog != "" {
				assert.ErrorContains(t, err, tt.expectLog)
			} else {
				assert.NoError(t, err)
			}

			if tt.expectedJobId != nil {
				assert.NotNil(t, failedJobId, "expected failedJobId to be non-nil: got: %v", failedJobId)
				assert.Equal(t, *tt.expectedJobId, *failedJobId)
			} else {
				assert.Nil(t, failedJobId, "expected failedJobId to be nil")
			}

			// Check which job state writes were made
			assert.Equal(t, tt.expectedCalls.RecordJobStarted, jobRepo.recordJobStartedCalled, "RecordJobStarted call mismatch")
			assert.Equal(t, tt.expectedCalls.MarkJobAsAborted, jobRepo.markJobAsAbortedCalled, "MarkJobAsAborted call mismatch")
			assert.Equal(t, tt.expectedCalls.LogStepUpdate, jobRepo.logStepUpdateCalled, "LogStepUpdate call mismatch")
			assert.Equal(t, tt.expectedCalls.UpdateLastCompletedIndex, jobRepo.updateLastCompletedIndexCalled, "UpdateLastCompletedIndex call mismatch")
			assert.Equal(t, tt.expectedCalls.LogStepStarted, jobRepo.logStepStartedCalled, "LogStepStarted call mismatch")
			assert.Equal(t, tt.expectedCalls.MarkJobAsFailed, jobRepo.markJobAsFailedCalled, "MarkJobAsFailed call mismatch")
			assert.Equal(t, tt.expectedCalls.MarkJobAsCompleted, jobRepo.markJobAsCompletedCalled, "MarkJobAsCompleted call mismatch")

			if tt.expectedStream != "" {
				length, err := redisClient.Client.XLen(ctx, tt.expectedStream).Result()
				assert.NoError(t, err)
				assert.Equal(t, int64(1), length, "expected one message on %s", tt.expectedStream)
			}
		})
	}
}

type expectedRepoCalls struct {
	RecordJobStarted         bool
	MarkJobAsAborted         bool
	MarkJobAsCompleted       bool
	MarkJobAsFailed          bool
	LogStepUpdate            bool
	UpdateLastCompletedIndex bool
	LogStepStarted           bool
}

type fakeJobRepo struct {
	recordJobStartedCalled         bool
	markJobAsCompletedCalled       bool
	markJobAsFailedCalled          bool
	markJobAsAbortedCalled         bool
	updateLastCompletedIndexCalled bool
	logStepStartedCalled           bool
	logStepUpdateCalled            bool
}

func (f *fakeJobRepo) MarkJobAsCompleted(ctx context.Context, jobID string) error {
	f.markJobAsCompletedCalled = true
	return nil
}

func (f *fakeJobRepo) MarkJobAsFailed(ctx context.Context, jobID string, err error) error {
	f.markJobAsFailedCalled = true
	return nil
}

func (f *fakeJobRepo) MarkJobAsAborted(ctx context.Context, jobID string) error {
	f.markJobAsAbortedCalled = true
	return nil
}

func (f *fakeJobRepo) UpdateLastCompletedIndex(ctx context.Context, jobID string, index int) error {
	f.updateLastCompletedIndexCalled = true
	return nil
}

func (f *fakeJobRepo) LogStepStarted(ctx context.Context, jobID string, stepIndex int, processKey string) error {
	f.logStepStartedCalled = true
	return nil
}

func (f *fakeJobRepo) LogStepUpdate(ctx context.Context, jobID string, stepIndex int, processKey string, status protocol.Status, msg string) error {
	f.logStepUpdateCalled = true
	return nil
}

func (f *fakeJobRepo) RecordJobStarted(ctx context.Context, job protocol.Job) error {
	f.recordJobStartedCalled = true
	return nil
}
