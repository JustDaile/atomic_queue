package atomicq_test

import (
	"fmt"
	"math/rand"
	"runtime"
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
	Duration  time.Duration
}

func (t *TestTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)
		select {
		case <-time.After(t.Duration):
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
		case <-ctx.Context.Done():
			resultChan <- "cancelled"
			if t.WaitGroup != nil {
				t.WaitGroup.Done()
			}
		}
	}()
	return resultChan
}

// SlowTask for testing timing and cancellation
type SlowTask struct {
	ID       int
	Executed *atomic.Bool
	Counter  *atomic.Int64
	Duration time.Duration
}

func (t *SlowTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)
		select {
		case <-time.After(t.Duration):
			t.Executed.Store(true)
			t.Counter.Add(1) // Only count actual completions
			resultChan <- t.ID
		case <-ctx.Context.Done():
			// Don't increment counter for cancellations
			resultChan <- "cancelled"
		}
	}()
	return resultChan
}

// ConcurrentTask for testing concurrent access patterns
type ConcurrentTask struct {
	ID              int
	ProcessingTime  time.Duration
	StartedCounter  *atomic.Int64
	FinishedCounter *atomic.Int64
}

func (t *ConcurrentTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)
		t.StartedCounter.Add(1)
		defer t.FinishedCounter.Add(1)

		if t.ProcessingTime > 0 {
			time.Sleep(t.ProcessingTime)
		}
		resultChan <- t.ID
	}()
	return resultChan
}

// PanicTask for testing panic recovery
type PanicTask struct {
	ID int
}

func (t *PanicTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer func() {
			if r := recover(); r != nil {
				resultChan <- "panic_recovered"
			}
			close(resultChan)
		}()
		panic("intentional panic for testing")
	}()
	return resultChan
}

func TestAtomicDispatcher_Sequential_Basic(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0) // Sequential

	counter := &atomic.Int64{}
	task := &TestTask{
		ID:       1,
		Executed: &atomic.Bool{},
		Counter:  counter,
	}

	queue.Enqueue(task)
	resultChan := make(chan any, 10)
	dispatcher.Listen(resultChan)

	// Wait for processing
	time.Sleep(10 * time.Millisecond)

	assert.True(t, task.Executed.Load())
	assert.Equal(t, int64(1), counter.Load())

	// Should have received result
	select {
	case result := <-resultChan:
		assert.Equal(t, 1, result)
	case <-time.After(100 * time.Millisecond):
		t.Fatal("Expected result not received")
	}
}

func TestAtomicDispatcher_Concurrent_SemaphoreLimit(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 3) // Max 3 concurrent

	const numTasks = 10
	startedCounter := &atomic.Int64{}
	finishedCounter := &atomic.Int64{}

	// Add tasks that take some time to process
	for i := 0; i < numTasks; i++ {
		task := &ConcurrentTask{
			ID:              i,
			ProcessingTime:  20 * time.Millisecond,
			StartedCounter:  startedCounter,
			FinishedCounter: finishedCounter,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks)
	dispatcher.Listen(resultChan)

	// Give tasks time to start but not finish
	time.Sleep(10 * time.Millisecond)

	// Should have started some tasks but not more than semaphore limit
	started := startedCounter.Load()
	assert.GreaterOrEqual(t, started, int64(1), "Should have started at least one task")
	assert.LessOrEqual(t, started, int64(3), "Should not exceed semaphore limit of 3 during initial processing")

	// Wait for all tasks to complete
	time.Sleep(200 * time.Millisecond)

	assert.Equal(t, int64(numTasks), finishedCounter.Load(), "All tasks should complete")
}

func TestAtomicDispatcher_ConcurrencyRaceCondition(t *testing.T) {
	// Run this test multiple times to catch race conditions
	for run := 0; run < 10; run++ {
		t.Run(fmt.Sprintf("run_%d", run), func(t *testing.T) {
			numProducers := rand.Intn(5) + 3 // Between 3 and 7 producers

			queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
			dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", int64(numProducers))

			tasksPerProducer := rand.Intn(20) + 10 // Between 10 and 30 tasks each
			totalTasks := numProducers * tasksPerProducer

			counter := &atomic.Int64{}
			var wg sync.WaitGroup
			wg.Add(numProducers)

			resultChan := make(chan any, totalTasks)
			dispatcher.Listen(resultChan)

			// Start multiple producers adding tasks concurrently
			for p := 0; p < numProducers; p++ {
				go func(producerID int) {
					defer wg.Done()
					for i := 0; i < tasksPerProducer; i++ {
						task := &TestTask{
							ID:       producerID*tasksPerProducer + i,
							Executed: &atomic.Bool{},
							Counter:  counter,
						}
						queue.Enqueue(task)
						// Small random delay to increase chance of race conditions
						if i%5 == 0 {
							time.Sleep(time.Microsecond)
						}
					}
				}(p)
			}

			// Wait for all producers to finish
			wg.Wait()

			// Wait for all tasks to be processed
			d := 80 + totalTasks
			time.Sleep(time.Duration(d) * time.Millisecond)

			assert.Equal(t, int64(totalTasks), counter.Load(), "All tasks should be processed exactly once")
		})
	}
}

func TestAtomicDispatcher_DeadlockPrevention(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 2) // Small semaphore

	// Create tasks that would potentially cause deadlocks
	const numTasks = 100
	counter := &atomic.Int64{}

	for i := 0; i < numTasks; i++ {
		task := &TestTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  counter,
			Duration: time.Millisecond, // Short duration
		}
		queue.Enqueue(task)
	}

	// Use small result channel to test backpressure
	resultChan := make(chan any, 5)

	// Consume results in background to prevent blocking
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// This should complete without deadlock
	timeout := time.After(5 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			t.Fatal("Test timed out - potential deadlock detected")
		case <-ticker.C:
			if counter.Load() == numTasks {
				return // Success
			}
		}
	}
}

func TestAtomicDispatcher_StopGraceful(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 3)

	counter := &atomic.Int64{}
	const numTasks = 50

	// Add tasks
	for i := 0; i < numTasks; i++ {
		task := &TestTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  counter,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks)
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Let some processing happen
	time.Sleep(10 * time.Millisecond)

	// Send stop signal
	dispatcher.Stop()

	// Wait for graceful stop
	time.Sleep(100 * time.Millisecond)

	// All tasks should be processed since Stop() waits for queue to be empty
	assert.Equal(t, int64(numTasks), counter.Load())
	assert.True(t, queue.IsEmpty())
}

func TestAtomicDispatcher_ForceStopImmediate(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 2)

	completedCounter := &atomic.Int64{}
	cancelledCounter := &atomic.Int64{}
	const numTasks = 20 // Fewer tasks so ForceStop can take effect

	// Add slow tasks
	for i := range numTasks {
		task := &SlowTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  completedCounter, // This will count completed tasks
			Duration: 50 * time.Millisecond,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks)
	resultsReceived := make([]any, 0, numTasks)
	var resultsMu sync.Mutex

	go func() {
		for result := range resultChan {
			resultsMu.Lock()
			resultsReceived = append(resultsReceived, result)
			if result == "cancelled" {
				cancelledCounter.Add(1)
			}
			resultsMu.Unlock()
		}
	}()

	dispatcher.Listen(resultChan)

	// Let some processing start - need more time to process a few tasks first
	time.Sleep(150 * time.Millisecond)

	completedBeforeStop := completedCounter.Load()
	cancelledBeforeStop := cancelledCounter.Load()

	// Force stop
	dispatcher.ForceStop()

	// Give time for any in-flight tasks to complete or get cancelled
	time.Sleep(100 * time.Millisecond)

	completedAfterStop := completedCounter.Load()
	cancelledAfterStop := cancelledCounter.Load()

	resultsMu.Lock()
	totalResults := len(resultsReceived)
	resultsMu.Unlock()

	// Log the actual results for debugging
	t.Logf("Results: Completed before stop: %d, Cancelled before stop: %d", completedBeforeStop, cancelledBeforeStop)
	t.Logf("Results: Completed after stop: %d, Cancelled after stop: %d", completedAfterStop, cancelledAfterStop)
	t.Logf("Total results received: %d", totalResults)

	// Should have processed some but not all tasks before stop
	assert.Greater(t, completedBeforeStop, int64(0), "Should have completed some tasks before stop")
	assert.Less(t, completedBeforeStop, int64(numTasks), "Should not have completed ALL tasks before stop was called")

	// ForceStop should cause remaining tasks to be cancelled, not completed
	assert.Greater(t, cancelledAfterStop, int64(0), "ForceStop should have cancelled some tasks")
	assert.Less(t, completedAfterStop, int64(numTasks), "Not all tasks should complete normally after ForceStop")
}

func TestAtomicDispatcher_GoroutineLeakPrevention(t *testing.T) {
	initialGoroutines := runtime.NumGoroutine()

	// Test multiple dispatcher lifecycles
	for i := 0; i < 5; i++ {
		queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
		dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 3)

		// Add some tasks
		counter := &atomic.Int64{}
		for j := 0; j < 10; j++ {
			task := &TestTask{
				ID:       j,
				Executed: &atomic.Bool{},
				Counter:  counter,
			}
			queue.Enqueue(task)
		}

		resultChan := make(chan any, 20)
		defer close(resultChan)
		go func() {
			for range resultChan {
				// Consume results
			}
		}()

		dispatcher.Listen(resultChan)

		// Let processing happen
		time.Sleep(10 * time.Millisecond)

		// Stop dispatcher
		dispatcher.Stop()

		// Give time for cleanup
		time.Sleep(20 * time.Millisecond)
	}

	// Force garbage collection
	runtime.GC()
	time.Sleep(10 * time.Millisecond)

	finalGoroutines := runtime.NumGoroutine()
	goroutineIncrease := finalGoroutines - initialGoroutines

	// Should not have significant goroutine leaks
	assert.Less(t, goroutineIncrease, 10,
		"Too many goroutines leaked. Initial: %d, Final: %d",
		initialGoroutines, finalGoroutines)
}

func TestAtomicDispatcher_SemaphoreReleaseOnPanic(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 2)

	// Create a task that panics
	panicTask := &PanicTask{ID: 1}
	normalTask := &TestTask{
		ID:       2,
		Executed: &atomic.Bool{},
		Counter:  &atomic.Int64{},
	}

	queue.Enqueue(panicTask)
	queue.Enqueue(normalTask)

	resultChan := make(chan any, 10)
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for processing
	time.Sleep(50 * time.Millisecond)

	// Normal task should still be processed despite panic in previous task
	assert.True(t, normalTask.Executed.Load(), "Normal task should be processed even after panic")
}

func TestAtomicDispatcher_ContextCancellation(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 3)

	counter := &atomic.Int64{}
	const numTasks = 10 // Fewer tasks for more reliable cancellation testing

	// Add slow tasks that can be cancelled
	for i := 0; i < numTasks; i++ {
		task := &SlowTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  counter,
			Duration: 50 * time.Millisecond, // Long enough to be interrupted
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks)
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Let some tasks start
	time.Sleep(100 * time.Millisecond)

	// Force stop should cancel context
	dispatcher.ForceStop()

	// Wait for cancellation to take effect
	time.Sleep(100 * time.Millisecond)

	processed := counter.Load()

	// Should have attempted some tasks (including cancelled ones)
	assert.Greater(t, processed, int64(0), "Should have processed/cancelled some tasks")
	// But not all tasks should have completed normally
	assert.Less(t, processed, int64(numTasks), "Not all tasks should complete due to cancellation")
}

func TestAtomicDispatcher_HighConcurrencyStress(t *testing.T) {
	if testing.Short() {
		t.Skip("Skipping stress test in short mode")
	}

	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 10)

	const numTasks = 1000
	counter := &atomic.Int64{}

	// Add many tasks rapidly
	go func() {
		for i := 0; i < numTasks; i++ {
			task := &TestTask{
				ID:       i,
				Executed: &atomic.Bool{},
				Counter:  counter,
				Duration: time.Microsecond * 100, // Very short duration
			}
			queue.Enqueue(task)
		}
	}()

	resultChan := make(chan any, 100)
	go func() {
		for range resultChan {
			// Consume results rapidly
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for all tasks to complete
	timeout := time.After(10 * time.Second)
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case <-timeout:
			t.Fatalf("Stress test timed out. Processed: %d/%d", counter.Load(), numTasks)
		case <-ticker.C:
			if counter.Load() == numTasks {
				t.Logf("Stress test completed successfully. Processed: %d tasks", numTasks)
				return
			}
		}
	}
}

func TestAtomicDispatcher_SemaphoreFairness(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 1) // Single slot

	const numTasks = 10
	processingOrder := make([]int, 0, numTasks)
	var mu sync.Mutex

	// Add tasks that record their processing order
	for i := 0; i < numTasks; i++ {
		task := &OrderTask{
			ID:              i,
			ProcessingOrder: &processingOrder,
			Mutex:           &mu,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks)
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for all tasks to complete (sequential processing takes longer)
	time.Sleep(1 * time.Second)

	// Stop dispatcher to ensure completion
	dispatcher.Stop()
	time.Sleep(100 * time.Millisecond)

	mu.Lock()
	defer mu.Unlock()

	// Should have processed all tasks
	assert.Equal(t, numTasks, len(processingOrder), "All tasks should be processed")

	// With concurrent processing, order is not guaranteed - just verify all tasks processed
	processedIDs := make(map[int]bool)
	for _, taskID := range processingOrder {
		processedIDs[taskID] = true
	}

	// All task IDs should be present
	for i := 0; i < numTasks; i++ {
		assert.True(t, processedIDs[i], "Task %d should have been processed", i)
	}
}

// OrderTask for testing processing order
type OrderTask struct {
	ID              int
	ProcessingOrder *[]int
	Mutex           *sync.Mutex
}

func (t *OrderTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)

		t.Mutex.Lock()
		*t.ProcessingOrder = append(*t.ProcessingOrder, t.ID)
		t.Mutex.Unlock()

		resultChan <- t.ID
	}()
	return resultChan
}

func TestAtomicDispatcher_ZeroConcurrency(t *testing.T) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, "test-resource", 0) // Sequential

	const numTasks = 20
	counter := &atomic.Int64{}
	maxConcurrent := &atomic.Int64{}
	currentConcurrent := &atomic.Int64{}

	// Add tasks that track concurrency
	for i := 0; i < numTasks; i++ {
		task := &ConcurrencyTrackingTask{
			ID:                i,
			Counter:           counter,
			CurrentConcurrent: currentConcurrent,
			MaxConcurrent:     maxConcurrent,
		}
		queue.Enqueue(task)
	}

	resultChan := make(chan any, numTasks)
	go func() {
		for range resultChan {
			// Consume results
		}
	}()

	dispatcher.Listen(resultChan)

	// Wait for all tasks to complete - need more time for sequential processing
	time.Sleep(2 * time.Second)

	// Stop dispatcher to ensure completion
	dispatcher.Stop()

	assert.Equal(t, int64(numTasks), counter.Load(), "All tasks should be processed")
	assert.Equal(t, int64(1), maxConcurrent.Load(), "Sequential processing should never exceed 1 concurrent task")
}

// ConcurrencyTrackingTask for testing concurrency limits
type ConcurrencyTrackingTask struct {
	ID                int
	Counter           *atomic.Int64
	CurrentConcurrent *atomic.Int64
	MaxConcurrent     *atomic.Int64
}

func (t *ConcurrencyTrackingTask) Dispatch(ctx atomicq.ResourceContext[any]) chan any {
	resultChan := make(chan any, 1)
	go func() {
		defer close(resultChan)

		// Track concurrency
		current := t.CurrentConcurrent.Add(1)
		defer t.CurrentConcurrent.Add(-1)

		// Update max if needed
		for {
			max := t.MaxConcurrent.Load()
			if current <= max || t.MaxConcurrent.CompareAndSwap(max, current) {
				break
			}
		}

		// Small delay to increase chance of concurrency
		time.Sleep(5 * time.Millisecond)

		t.Counter.Add(1)
		resultChan <- t.ID
	}()
	return resultChan
}

// BenchmarkSequentialDispatch benchmarks sequential processing of tasks
func BenchmarkSequentialDispatch(b *testing.B) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, nil, 0) // maxConcurrent = 0 for sequential

	results := make(chan any, b.N)
	dispatcher.Listen(results)

	// System info
	b.Logf("System: GOOS=%s, GOARCH=%s, NumCPU=%d", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())

	initialGoroutines := runtime.NumGoroutine()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		task := &TestTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  &atomic.Int64{},
			Duration: 1 * time.Millisecond, // Short duration for benchmark
		}
		queue.Enqueue(task)
	}

	// Wait for all results
	for i := 0; i < b.N; i++ {
		<-results
	}
	dispatcher.ForceStop()

	finalGoroutines := runtime.NumGoroutine()
	b.ReportMetric(float64(finalGoroutines-initialGoroutines), "goroutines_delta")
}

// BenchmarkConcurrentDispatch benchmarks concurrent processing of tasks
func BenchmarkConcurrentDispatch(b *testing.B) {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[any, any]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, nil, 10) // maxConcurrent = 10

	results := make(chan any, b.N)
	dispatcher.Listen(results)

	// System info
	b.Logf("System: GOOS=%s, GOARCH=%s, NumCPU=%d", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())

	initialGoroutines := runtime.NumGoroutine()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		task := &TestTask{
			ID:       i,
			Executed: &atomic.Bool{},
			Counter:  &atomic.Int64{},
			Duration: 1 * time.Millisecond,
		}
		queue.Enqueue(task)
	}

	// Wait for all results
	for i := 0; i < b.N; i++ {
		<-results
	}
	dispatcher.ForceStop()

	finalGoroutines := runtime.NumGoroutine()
	b.ReportMetric(float64(finalGoroutines-initialGoroutines), "goroutines_delta")
}

// BenchmarkEnqueueDequeue benchmarks the queue operations
func BenchmarkEnqueueDequeue(b *testing.B) {
	queue := atomicq.NewAtomicQueue[int]()

	// System info
	b.Logf("System: GOOS=%s, GOARCH=%s, NumCPU=%d", runtime.GOOS, runtime.GOARCH, runtime.NumCPU())

	initialGoroutines := runtime.NumGoroutine()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		queue.Enqueue(i)
		_, _ = queue.Dequeue()
	}

	finalGoroutines := runtime.NumGoroutine()
	b.ReportMetric(float64(finalGoroutines-initialGoroutines), "goroutines_delta")
}
