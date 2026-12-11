package main

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/DanBrown95/redis-job-orchestrator/internal/catalog"
	logging "github.com/DanBrown95/redis-job-orchestrator/internal/log"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slowCatalog answers like testCatalog, but slowly, as a busy instance might.
type slowCatalog struct{ fakeCatalog }

func (s slowCatalog) Get(ctx context.Context, key string) (catalog.Process, bool, error) {
	time.Sleep(200 * time.Microsecond)
	return s.fakeCatalog.Get(ctx, key)
}

// Two orchestrator instances can handle the replies of one parallel group at the same time.
// Exactly one of them must see the group complete; if both do, the next step is dispatched twice.
func TestShouldAdvanceConcurrentParallelReplies(t *testing.T) {
	redisServer, redisClient := setupRedis(t)
	defer redisServer.Close()
	ctx := context.Background()
	processor := NewJobProcessor(redisClient, nil, slowCatalog{testCatalog}, logging.NewZerologAdapter(zerolog.Nop()))
	workflow := []string{"test.seq_1", "test.par_3", "test.par_4", "test.seq_5"}

	doubles, none := 0, 0
	for i := range 200 {
		id := fmt.Sprintf("race-%d", i)
		var (
			wg       sync.WaitGroup
			start    = make(chan struct{})
			advanced [2]bool
			lci      [2]int
			errs     [2]error
		)
		for n, step := range []int{1, 2} {
			wg.Add(1)
			go func() {
				defer wg.Done()
				job := &Job{ID: id, Workflow: workflow, LastCompletedIndex: step}
				<-start
				ok, next, err := processor.shouldAdvance(ctx, "orchestrator:test", job)
				advanced[n], errs[n] = ok, err
				if next != nil {
					lci[n] = next.LastCompletedIndex
				}
			}()
		}
		close(start)
		wg.Wait()
		require.NoError(t, errs[0])
		require.NoError(t, errs[1])

		switch {
		case advanced[0] && advanced[1]:
			doubles++
		case !advanced[0] && !advanced[1]:
			none++
		default:
			winner := 0
			if advanced[1] {
				winner = 1
			}
			assert.Equal(t, 2, lci[winner], "the advancing reply moves to the end of the group")
		}
	}
	assert.Zero(t, doubles, "both replies advanced the job (next step dispatched twice)")
	assert.Zero(t, none, "neither reply advanced the job (job stuck)")
}
