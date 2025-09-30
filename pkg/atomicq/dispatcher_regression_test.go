package atomicq_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"bitbucket.org/justdaile/atomic_queue/pkg/atomicq"
	"github.com/stretchr/testify/assert"
)

// This is a regression test that demonstrates what the bug would look like
// if we accidentally reintroduce the double-dispatch issue.

// SlowDispatchCountingTask is like DispatchCountingTask but with processing delay
// This makes it easier to catch timing-related double dispatch issues
type SlowDispatchCountingTask struct {
	ID            int
	DispatchCount *atomic.Int64
	WaitGroup     *sync.WaitGroup
	ProcessDelay  time.Duration
}

func (t *SlowDispatchCountingTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	// This counter increment is the key - it reveals double dispatch
	count := t.DispatchCount.Add(1)

	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)

		// Add some processing time to make race conditions more likely
		if t.ProcessDelay > 0 {
			time.Sleep(t.ProcessDelay)
		}

		// Include dispatch count in result for debugging
		resultChan <- map[string]interface{}{
			"id":             t.ID,
			"dispatch_count": count,
		}

		if t.WaitGroup != nil {
			t.WaitGroup.Done()
		}
	}()
	return resultChan
}

// This test would FAIL if we had the original double-dispatch bug
func TestAtomicDispatcher_RegressionTest_DoubleDispatchDetection(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 2) // Worker pool

	const numTasks = 5
	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(numTasks)

	// Create tasks with some processing delay
	for i := 0; i < numTasks; i++ {
		task := &SlowDispatchCountingTask{
			ID:            i,
			DispatchCount: dispatchCount,
			WaitGroup:     wg,
			ProcessDelay:  10 * time.Millisecond, // Small delay to expose race conditions
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks*3) // Extra buffer to catch double results

	// Track all results
	var results []interface{}
	var resultsMutex sync.Mutex

	// Result consumer that tracks everything
	go func() {
		for result := range resultChan {
			resultsMutex.Lock()
			results = append(results, result)
			resultsMutex.Unlock()
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for all tasks to be processed
	wg.Wait()
	time.Sleep(200 * time.Millisecond) // Give extra time for any double processing

	// Close result channel to stop consumer
	close(resultChan)
	time.Sleep(10 * time.Millisecond)

	// Critical assertions that would catch the double-dispatch bug
	finalDispatchCount := dispatchCount.Load()

	// Primary assertion: Each task should be dispatched exactly once
	assert.Equal(t, int64(numTasks), finalDispatchCount,
		"REGRESSION: Dispatch count indicates double dispatch! Expected %d dispatches, got %d",
		numTasks, finalDispatchCount)

	// Secondary assertion: Number of results should equal number of tasks
	resultsMutex.Lock()
	numResults := len(results)
	resultsMutex.Unlock()

	// If we had double dispatch, we'd get 2x results
	assert.Equal(t, numTasks, numResults,
		"REGRESSION: Got %d results but expected %d (possible double dispatch)",
		numResults, numTasks)

	// Log details for debugging if test fails
	if finalDispatchCount != int64(numTasks) || numResults != numTasks {
		t.Logf("REGRESSION DETECTED:")
		t.Logf("  Tasks enqueued: %d", numTasks)
		t.Logf("  Dispatch calls: %d", finalDispatchCount)
		t.Logf("  Results received: %d", numResults)
		t.Logf("  This suggests each task was dispatched %.1f times on average",
			float64(finalDispatchCount)/float64(numTasks))
	}
}

// Test that specifically targets the worker pool double-dispatch pattern
func TestAtomicDispatcher_WorkerPoolSpecific_NoDoubleDispatch(t *testing.T) {
	// This test is designed to catch the specific pattern where:
	// 1. Main loop calls item.Dispatch()
	// 2. THEN sends same item to worker pool
	// 3. Worker calls item.Dispatch() again

	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 1) // Single worker

	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(1)

	task := &DispatchCountingTask{
		ID:            42,
		DispatchCount: dispatchCount,
		WaitGroup:     wg,
	}

	queue.Enqueue(task)
	resultChan := make(chan any, 5) // Small buffer

	// Start consumer
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for processing
	wg.Wait()
	time.Sleep(100 * time.Millisecond)

	// This assertion would fail with the original bug
	dispatchCountValue := dispatchCount.Load()
	assert.Equal(t, int64(1), dispatchCountValue,
		"Worker pool should not cause double dispatch. Got %d dispatch calls, expected 1",
		dispatchCountValue)
}

// Stress test to catch intermittent double dispatch issues
func TestAtomicDispatcher_StressTest_NoDoubleDispatch(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 4) // 4 workers

	const numTasks = 100
	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(numTasks)

	// Enqueue tasks rapidly
	for i := 0; i < numTasks; i++ {
		task := &DispatchCountingTask{
			ID:            i,
			DispatchCount: dispatchCount,
			WaitGroup:     wg,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks*2)

	// Consumer
	go func() {
		for range resultChan {
			// Consume rapidly
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for all tasks
	wg.Wait()
	time.Sleep(500 * time.Millisecond) // Extra time for any stragglers

	// Verify no double dispatch under stress
	finalCount := dispatchCount.Load()
	assert.Equal(t, int64(numTasks), finalCount,
		"Stress test revealed double dispatch: expected %d, got %d dispatches",
		numTasks, finalCount)
}
