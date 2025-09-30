package atomicq_test

import (
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"bitbucket.org/justdaile/atomic_queue/pkg/atomicq"
	"github.com/stretchr/testify/assert"
)

// DispatchCountingTask counts how many times Dispatch is called
type DispatchCountingTask struct {
	ID            int
	DispatchCount *atomic.Int64
	WaitGroup     *sync.WaitGroup
	Result        string
}

func (t *DispatchCountingTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	// Increment dispatch counter - this is what we're testing!
	t.DispatchCount.Add(1)

	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)
		if t.Result != "" {
			resultChan <- t.Result
		} else {
			resultChan <- t.ID
		}
		if t.WaitGroup != nil {
			t.WaitGroup.Done()
		}
	}()
	return resultChan
}

func TestAtomicDispatcher_SequentialMode_DispatchCalledOnce(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0) // Sequential mode

	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(1)

	task := &DispatchCountingTask{
		ID:            1,
		DispatchCount: dispatchCount,
		WaitGroup:     wg,
	}

	queue.Enqueue(task)
	resultChan := make(chan any, 10)
	dispatcher.Listen(resultChan)

	// Wait for task to be processed
	wg.Wait()
	time.Sleep(10 * time.Millisecond) // Give dispatcher time to process

	// Verify Dispatch was called exactly once
	assert.Equal(t, int64(1), dispatchCount.Load(), "Dispatch should be called exactly once in sequential mode")
}

func TestAtomicDispatcher_UnlimitedMode_DispatchCalledOnce(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", -1) // Unlimited mode

	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(1)

	task := &DispatchCountingTask{
		ID:            1,
		DispatchCount: dispatchCount,
		WaitGroup:     wg,
	}

	queue.Enqueue(task)
	resultChan := make(chan any, 10)
	dispatcher.Listen(resultChan)

	// Wait for task to be processed
	wg.Wait()
	time.Sleep(10 * time.Millisecond) // Give dispatcher time to process

	// Verify Dispatch was called exactly once
	assert.Equal(t, int64(1), dispatchCount.Load(), "Dispatch should be called exactly once in unlimited mode")
}

func TestAtomicDispatcher_WorkerPoolMode_DispatchCalledOnce(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 3) // Worker pool mode

	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(1)

	task := &DispatchCountingTask{
		ID:            1,
		DispatchCount: dispatchCount,
		WaitGroup:     wg,
	}

	queue.Enqueue(task)
	resultChan := make(chan any, 10)

	// Start result consumer to prevent backpressure
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for task to be processed
	wg.Wait()
	time.Sleep(50 * time.Millisecond) // Give workers time to process

	// Verify Dispatch was called exactly once
	assert.Equal(t, int64(1), dispatchCount.Load(), "Dispatch should be called exactly once in worker pool mode")
}

func TestAtomicDispatcher_MultipleTasksInWorkerPool_EachDispatchedOnce(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 2) // 2 workers

	const numTasks = 10
	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(numTasks)

	// Create multiple tasks
	tasks := make([]*DispatchCountingTask, numTasks)
	for i := 0; i < numTasks; i++ {
		tasks[i] = &DispatchCountingTask{
			ID:            i,
			DispatchCount: dispatchCount,
			WaitGroup:     wg,
		}
		queue.Enqueue(tasks[i])
	}

	resultChan := make(chan any, numTasks*2) // Large buffer to prevent blocking

	// Start result consumer
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for all tasks to be processed
	wg.Wait()
	time.Sleep(100 * time.Millisecond) // Give workers time to process

	// Verify each task was dispatched exactly once
	assert.Equal(t, int64(numTasks), dispatchCount.Load(),
		"Each task should be dispatched exactly once (total: %d, actual: %d)",
		numTasks, dispatchCount.Load())
}

func TestAtomicDispatcher_ConcurrentEnqueuing_NoDoubleDispatch(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 3) // Worker pool

	const numTasks = 50
	dispatchCount := &atomic.Int64{}
	enqueueWg := &sync.WaitGroup{}
	processWg := &sync.WaitGroup{}

	enqueueWg.Add(1)
	processWg.Add(numTasks)

	resultChan := make(chan any, numTasks*2)

	// Start result consumer
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Concurrently enqueue tasks while dispatcher is running
	go func() {
		defer enqueueWg.Done()
		for i := 0; i < numTasks; i++ {
			task := &DispatchCountingTask{
				ID:            i,
				DispatchCount: dispatchCount,
				WaitGroup:     processWg,
			}
			queue.Enqueue(task)

			// Small delay to simulate real-world enqueuing
			if i%10 == 0 {
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	// Wait for all enqueuing to complete
	enqueueWg.Wait()

	// Wait for all tasks to be processed
	processWg.Wait()
	time.Sleep(100 * time.Millisecond) // Extra time for workers

	// Verify no double dispatch occurred
	assert.Equal(t, int64(numTasks), dispatchCount.Load(),
		"No task should be dispatched more than once during concurrent enqueuing (expected: %d, actual: %d)",
		numTasks, dispatchCount.Load())
}

// Test that switching between different pool modes doesn't cause double dispatch
func TestAtomicDispatcher_DifferentModes_ConsistentDispatchBehavior(t *testing.T) {
	modes := []struct {
		name     string
		poolSize int
	}{
		{"Sequential", 0},
		{"Unlimited", -1},
		{"WorkerPool_1", 1},
		{"WorkerPool_3", 3},
		{"WorkerPool_5", 5},
	}

	for _, mode := range modes {
		t.Run(mode.name, func(t *testing.T) {
			queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
			dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", mode.poolSize)

			const numTasks = 5
			dispatchCount := &atomic.Int64{}
			wg := &sync.WaitGroup{}
			wg.Add(numTasks)

			// Create tasks
			for i := 0; i < numTasks; i++ {
				task := &DispatchCountingTask{
					ID:            i,
					DispatchCount: dispatchCount,
					WaitGroup:     wg,
				}
				queue.Enqueue(task)
			}

			resultChan := make(chan any, numTasks*2)

			// Start result consumer for worker pool modes
			if mode.poolSize > 0 {
				go func() {
					for range resultChan {
						// Consume results
					}
				}()
			}

			dispatcher.Listen(resultChan)

			// Wait for all tasks to be processed
			wg.Wait()
			time.Sleep(50 * time.Millisecond)

			// Verify consistent behavior across all modes
			assert.Equal(t, int64(numTasks), dispatchCount.Load(),
				"Mode %s should dispatch each task exactly once (expected: %d, actual: %d)",
				mode.name, numTasks, dispatchCount.Load())
		})
	}
}

// Regression test: Ensure worker pool doesn't cause double dispatch when mixed with stops
func TestAtomicDispatcher_WorkerPoolWithStop_NoDoubleDispatch(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 2)

	const numTasks = 20
	dispatchCount := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(numTasks)

	// Create tasks
	for i := 0; i < numTasks; i++ {
		task := &DispatchCountingTask{
			ID:            i,
			DispatchCount: dispatchCount,
			WaitGroup:     wg,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks*2)

	// Start result consumer
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for all tasks to complete
	wg.Wait()

	// Stop the dispatcher
	dispatcher.Stop()
	time.Sleep(100 * time.Millisecond)

	// Verify no double dispatch occurred even with stop
	assert.Equal(t, int64(numTasks), dispatchCount.Load(),
		"Stop operation should not cause double dispatch (expected: %d, actual: %d)",
		numTasks, dispatchCount.Load())
}
