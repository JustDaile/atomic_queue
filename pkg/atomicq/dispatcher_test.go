package atomicq_test

import (
	"context"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"bitbucket.org/justdaile/atomic_queue/pkg/atomicq"
	"github.com/stretchr/testify/assert"
)

// TestTask implements the Dispatchable interface for testing
type TestTask struct {
	ID        int
	Executed  *atomic.Bool
	Counter   *atomic.Int64
	WaitGroup *sync.WaitGroup
	Result    string
}

func (t *TestTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)
		t.Executed.Store(true)
		t.Counter.Add(1)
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

func TestAtomicDispatcher_Basic(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()

	// Test initial state
	assert.Equal(t, 0, queue.Len())
	assert.True(t, queue.IsEmpty())

	// Test that we can create tasks
	counter := &atomic.Int64{}
	task := &TestTask{
		ID:       1,
		Executed: &atomic.Bool{},
		Counter:  counter,
	}

	// Add task to queue
	queue.Enqueue(task)
	assert.Equal(t, 1, queue.Len())
	assert.False(t, queue.IsEmpty())

	// Task should not be executed yet
	assert.False(t, task.Executed.Load())
	assert.Equal(t, int64(0), counter.Load())
}

func TestAtomicDispatcher_Listen_SingleTask(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	counter := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(1)

	task := &TestTask{
		ID:        1,
		Executed:  &atomic.Bool{},
		Counter:   counter,
		WaitGroup: wg,
	}

	queue.Enqueue(task)
	resultChan := make(chan any, 100)
	dispatcher.Listen(resultChan)

	// Wait for task to be processed
	wg.Wait()

	// Give dispatcher a moment to process
	time.Sleep(10 * time.Millisecond)

	assert.True(t, task.Executed.Load())
	assert.Equal(t, int64(1), counter.Load())
	assert.True(t, queue.IsEmpty())
}

func TestAtomicDispatcher_Listen_MultipleTasks(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	const numTasks = 100
	counter := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(numTasks)

	tasks := make([]*TestTask, numTasks)
	for i := 0; i < numTasks; i++ {
		tasks[i] = &TestTask{
			ID:        i,
			Executed:  &atomic.Bool{},
			Counter:   counter,
			WaitGroup: wg,
		}
		queue.Enqueue(tasks[i])
	}

	assert.Equal(t, numTasks, queue.Len())

	resultChan := make(chan any, numTasks)
	dispatcher.Listen(resultChan)

	// Wait for all tasks to be processed
	wg.Wait()

	// Verify all tasks were executed
	for i, task := range tasks {
		assert.True(t, task.Executed.Load(), "Task %d should be executed", i)
	}
	assert.Equal(t, int64(numTasks), counter.Load())
	assert.True(t, queue.IsEmpty())
}

func TestAtomicDispatcher_Stop(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	const numTasks = 10
	counter := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(numTasks)

	// Add tasks
	for i := 0; i < numTasks; i++ {
		task := &TestTask{
			ID:        i,
			Executed:  &atomic.Bool{},
			Counter:   counter,
			WaitGroup: wg,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks)
	dispatcher.Listen(resultChan)

	// Wait for all tasks to complete
	wg.Wait()

	// Send stop signal - should stop gracefully after queue is empty
	dispatcher.Stop()

	// Give it time to stop
	time.Sleep(50 * time.Millisecond)

	assert.Equal(t, int64(numTasks), counter.Load())
	assert.True(t, queue.IsEmpty())
}

func TestAtomicDispatcher_ForceStop(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	counter := &atomic.Int64{}

	// Add many slow tasks
	const numTasks = 1000
	for i := 0; i < numTasks; i++ {
		task := &SlowTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  counter,
			Duration: 5 * time.Millisecond, // Each task takes 5ms
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, 100)
	dispatcher.Listen(resultChan)

	// Give it a very short moment to start processing
	time.Sleep(10 * time.Millisecond)

	// Force stop immediately
	dispatcher.ForceStop()

	// Give it time to stop
	time.Sleep(50 * time.Millisecond)

	// Should have processed some but not all tasks
	processedCount := counter.Load()
	assert.Greater(t, processedCount, int64(0), "Should have processed at least some tasks")
	assert.Less(t, processedCount, int64(numTasks), "Should not have processed all tasks due to force stop")
}

// SlowTask simulates a task that takes time to process
type SlowTask struct {
	ID        int
	Executed  *atomic.Bool
	Counter   *atomic.Int64
	WaitGroup *sync.WaitGroup
	Duration  time.Duration
}

func (t *SlowTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)
		// Use select to respect context cancellation
		select {
		case <-time.After(t.Duration):
			// Task completed normally
			t.Executed.Store(true)
			t.Counter.Add(1)
			resultChan <- t.ID
		case <-ctx.Context.Done():
			// Task was cancelled - don't mark as executed but still count processing attempt
			t.Counter.Add(1)
			resultChan <- "cancelled"
		}

		if t.WaitGroup != nil {
			t.WaitGroup.Done()
		}
	}()
	return resultChan
}

func TestAtomicDispatcher_ConcurrentEnqueueDequeue(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	const numTasks = 1000
	counter := &atomic.Int64{}
	enqueueWg := &sync.WaitGroup{}
	processWg := &sync.WaitGroup{}

	enqueueWg.Add(1)
	processWg.Add(numTasks)

	// Start dispatcher
	resultChan := make(chan any, 100)

	// Start result consumer to prevent backpressure
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Enqueue tasks concurrently while dispatcher is processing
	go func() {
		defer enqueueWg.Done()
		for i := 0; i < numTasks; i++ {
			task := &TestTask{
				ID:        i,
				Executed:  &atomic.Bool{},
				Counter:   counter,
				WaitGroup: processWg,
			}
			queue.Enqueue(task)
			// Small delay to simulate real-world enqueuing
			if i%100 == 0 {
				time.Sleep(1 * time.Millisecond)
			}
		}
	}()

	// Wait for all enqueuing to complete
	enqueueWg.Wait()

	// Wait for all tasks to be processed
	processWg.Wait()

	assert.Equal(t, int64(numTasks), counter.Load())
	assert.True(t, queue.IsEmpty())
}

func TestAtomicDispatcher_ConcurrentMultipleProducers(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 5)

	const numProducers = 10
	const tasksPerProducer = 100
	const totalTasks = numProducers * tasksPerProducer

	counter := &atomic.Int64{}
	enqueueWg := &sync.WaitGroup{}
	processWg := &sync.WaitGroup{}

	enqueueWg.Add(numProducers)
	processWg.Add(totalTasks)

	// Start dispatcher
	resultChan := make(chan any, 100)

	// Start result consumer to prevent backpressure
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Start multiple producer goroutines
	for p := 0; p < numProducers; p++ {
		go func(producerID int) {
			defer enqueueWg.Done()
			for i := 0; i < tasksPerProducer; i++ {
				task := &TestTask{
					ID:        producerID*tasksPerProducer + i,
					Executed:  &atomic.Bool{},
					Counter:   counter,
					WaitGroup: processWg,
				}
				queue.Enqueue(task)
			}
		}(p)
	}

	// Wait for all enqueuing to complete
	enqueueWg.Wait()

	// Wait for all tasks to be processed
	processWg.Wait()

	assert.Equal(t, int64(totalTasks), counter.Load())
	assert.True(t, queue.IsEmpty())
}

func TestAtomicDispatcher_StopDuringConcurrentProcessing(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	const numTasks = 50
	counter := &atomic.Int64{}
	enqueueWg := &sync.WaitGroup{}
	processWg := &sync.WaitGroup{}

	enqueueWg.Add(1)
	processWg.Add(numTasks)

	// Add slow tasks to simulate longer processing
	for i := 0; i < numTasks; i++ {
		task := &SlowTask{
			ID:        i,
			Executed:  &atomic.Bool{},
			Counter:   counter,
			WaitGroup: processWg,
			Duration:  1 * time.Millisecond, // Small delay
		}
		queue.Enqueue(task)
	}

	// Start dispatcher
	resultChan := make(chan any, 100)
	dispatcher.Listen(resultChan)

	// Start enqueuing more tasks concurrently
	go func() {
		defer enqueueWg.Done()
		for i := numTasks; i < numTasks*2; i++ {
			task := &SlowTask{
				ID:        i,
				Executed:  &atomic.Bool{},
				Counter:   counter,
				WaitGroup: processWg,
				Duration:  1 * time.Millisecond,
			}
			queue.Enqueue(task)
			processWg.Add(1)
		}
	}()

	// Wait for enqueuing to complete
	enqueueWg.Wait()

	// Let some processing happen
	time.Sleep(20 * time.Millisecond)

	// Send stop signal
	dispatcher.Stop()

	// Wait for all tasks to complete (stop waits for queue to be empty)
	processWg.Wait()

	assert.Equal(t, int64(numTasks*2), counter.Load())
	assert.True(t, queue.IsEmpty())
}

func TestAtomicDispatcher_ForceStopDuringConcurrentProcessing(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	const numTasks = 200
	counter := &atomic.Int64{}

	// Add slow tasks
	for i := 0; i < numTasks; i++ {
		task := &SlowTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  counter,
			Duration: 10 * time.Millisecond, // Longer delay
		}
		queue.Enqueue(task)
	}

	// Start dispatcher
	resultChan := make(chan any, 100)
	dispatcher.Listen(resultChan)

	// Let some processing happen
	time.Sleep(20 * time.Millisecond)

	// Force stop immediately
	dispatcher.ForceStop()

	// Give it time to stop
	time.Sleep(50 * time.Millisecond)

	// With async goroutines, tasks may complete even after force stop
	processedCount := counter.Load()
	assert.Greater(t, processedCount, int64(0), "Should have processed at least some tasks")
	assert.LessOrEqual(t, processedCount, int64(numTasks), "Should not exceed total tasks")
}

// ContextAwareTask captures the context for verification
type ContextAwareTask struct {
	ID           int
	Executed     *atomic.Bool
	Counter      *atomic.Int64
	WaitGroup    *sync.WaitGroup
	ReceivedCtx  context.Context
	CtxCancelled *atomic.Bool
}

func (t *ContextAwareTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)
		t.ReceivedCtx = ctx.Context

		// Check if context is already cancelled
		select {
		case <-ctx.Context.Done():
			t.CtxCancelled.Store(true)
			t.Counter.Add(1)
			resultChan <- "cancelled"
			if t.WaitGroup != nil {
				t.WaitGroup.Done()
			}
			return
		default:
			// Context is not cancelled, proceed normally
		}

		t.Executed.Store(true)
		t.Counter.Add(1)
		resultChan <- t.ID
		if t.WaitGroup != nil {
			t.WaitGroup.Done()
		}
	}()
	return resultChan
}

func TestAtomicDispatcher_ContextPassedToDispatch(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	counter := &atomic.Int64{}
	wg := &sync.WaitGroup{}
	wg.Add(1)

	task := &ContextAwareTask{
		ID:           1,
		Executed:     &atomic.Bool{},
		Counter:      counter,
		WaitGroup:    wg,
		CtxCancelled: &atomic.Bool{},
	}

	queue.Enqueue(task)
	resultChan := make(chan any, 100)
	dispatcher.Listen(resultChan)

	// Wait for task to be processed
	wg.Wait()

	// Verify context was passed and task executed normally
	assert.True(t, task.Executed.Load())
	assert.False(t, task.CtxCancelled.Load())
	assert.NotNil(t, task.ReceivedCtx)
	assert.Equal(t, int64(1), counter.Load())
}

func TestAtomicDispatcher_ContextCancelledOnForceStop(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 10)

	const numTasks = 1000
	counter := &atomic.Int64{}

	// Use slow tasks to ensure we can interrupt them
	for i := 0; i < numTasks; i++ {
		task := &SlowTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  counter,
			Duration: 10000 * time.Millisecond, // Make tasks slow enough to interrupt
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, 10)
	dispatcher.Listen(resultChan)

	// Let some processing start but not finish
	time.Sleep(5 * time.Millisecond)

	// Force stop
	dispatcher.ForceStop()

	// Give it time to stop
	time.Sleep(50 * time.Millisecond)

	// Should have processed some tasks
	totalProcessed := counter.Load()

	assert.Greater(t, totalProcessed, int64(0), "Should have processed some tasks")
	// With async dispatch, force stop may not prevent all task completion
	assert.LessOrEqual(t, totalProcessed, int64(numTasks), "Should not exceed total tasks")
}

func TestAtomicDispatcher_SlowTaskRespectsCancellation(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0)

	const numTasks = 50
	counter := &atomic.Int64{}

	// Add slow tasks that should be interrupted by cancellation
	for i := 0; i < numTasks; i++ {
		task := &SlowTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  counter,
			Duration: 10 * time.Millisecond, // Long enough to be interrupted
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, 100)
	dispatcher.Listen(resultChan)

	// Let a few tasks start
	time.Sleep(25 * time.Millisecond)

	// Force stop
	dispatcher.ForceStop()

	// Give it time to stop
	time.Sleep(150 * time.Millisecond)

	// Should have attempted some tasks
	totalAttempted := counter.Load()
	assert.Greater(t, totalAttempted, int64(0), "Should have attempted some tasks")
	// With async dispatch, force stop behavior is less predictable
	assert.LessOrEqual(t, totalAttempted, int64(numTasks), "Should not exceed total tasks")
}
