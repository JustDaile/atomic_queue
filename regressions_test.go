package atomic_queue_test

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/justdaile/atomic_queue"
)

// These are regression tests: some intentionally FAIL against the current
// implementation. Run them one at a time while fixing the dispatcher.

const regressionTimeout = 2 * time.Second

type regressionTask struct {
	started chan<- context.Context
	result  chan int
}

func (t regressionTask) Dispatch(rc atomic_queue.ResourceContext[struct{}]) chan int {
	if t.started != nil {
		t.started <- rc.Context
	}
	return t.result
}

func waitSignal(t *testing.T, ch <-chan struct{}, description string) {
	t.Helper()
	select {
	case <-ch:
	case <-time.After(regressionTimeout):
		t.Fatalf("timed out waiting for %s", description)
	}
}

func waitContext(t *testing.T, ch <-chan context.Context) context.Context {
	t.Helper()
	select {
	case ctx := <-ch:
		return ctx
	case <-time.After(regressionTimeout):
		t.Fatal("task did not start")
		return nil
	}
}

// A task that closes without producing a value must not generate a made-up 0.
func TestRegression_ClosedResultChannelDoesNotEmitZero(t *testing.T) {
	d := atomic_queue.NewAtomicDispatcher[struct{}, int](struct{}{}, 0)
	results := make(chan int, 1)
	started := make(chan context.Context, 1)
	finished := make(chan int)
	close(finished)
	d.Enqueue(regressionTask{started: started, result: finished})
	d.Listen(results)
	_ = waitContext(t, started)
	// Allow the receive / forwarding path to execute.
	time.Sleep(150 * time.Millisecond)
	select {
	case got := <-results:
		t.Fatalf("closed task-result channel generated phantom result %d", got)
	default:
	}
	d.ForceStop()
}

// The constructor should copy the input, otherwise the caller can mutate
// queue contents without holding its mutex.
func TestRegression_FromSliceOwnsBackingStorage(t *testing.T) {
	source := []int{10, 20, 30}
	q := atomic_queue.AtomicQueueFromSlice(source)
	source[0] = 999
	got, ok := q.Peek()
	if !ok || got != 10 {
		t.Fatalf("constructor aliases caller's slice: Peek() = %d, %v; want 10, true", got, ok)
	}
}

// ForceStop should cancel a running task even when the task never sends a
// result. Current sequential dispatch blocks the same loop that reads signals.
func TestRegression_ForceStopCancelsBlockedSequentialTask(t *testing.T) {
	d := atomic_queue.NewAtomicDispatcher[struct{}, int](struct{}{}, 0)
	started := make(chan context.Context, 1)
	blocked := make(chan int)
	d.Enqueue(regressionTask{started: started, result: blocked})
	d.Listen(nil)
	ctx := waitContext(t, started)
	stopReturned := make(chan struct{})
	go func() { d.ForceStop(); close(stopReturned) }()
	waitSignal(t, stopReturned, "ForceStop to return")
	select {
	case <-ctx.Done():
	case <-time.After(300 * time.Millisecond):
		// Release the blocked receiver so a failing test does not leak it.
		close(blocked)
		t.Fatal("ForceStop did not cancel a running sequential task")
	}
	close(blocked)
}

// A graceful stop should preserve task context until in-flight tasks finish.
// Queue.IsEmpty() can become true while a task is still executing.
func TestRegression_GracefulStopPreservesRunningTask(t *testing.T) {
	d := atomic_queue.NewAtomicDispatcher[struct{}, int](struct{}{}, 1)
	started := make(chan context.Context, 1)
	result := make(chan int, 1)
	d.Enqueue(regressionTask{started: started, result: result})
	d.Listen(nil)
	ctx := waitContext(t, started)
	d.Stop()
	select {
	case <-ctx.Done():
		result <- 1
		t.Fatal("graceful Stop cancelled an in-flight task")
	case <-time.After(350 * time.Millisecond):
	}
	result <- 1
}

// Shutdown must remain callable twice. Current channel sends can block if
// there is no receiver and its one-element buffer is already occupied.
func TestRegression_RepeatedStopDoesNotBlock(t *testing.T) {
	d := atomic_queue.NewAtomicDispatcher[struct{}, int](struct{}{}, 0)
	d.Listen(nil)
	// Let the dispatcher enter its empty-queue loop, then request shutdown.
	d.Stop()
	time.Sleep(200 * time.Millisecond)
	finished := make(chan struct{})
	go func() {
		d.Stop()
		d.Stop()
		close(finished)
	}()
	waitSignal(t, finished, "repeated Stop calls")
}

// A worker blocked on publishing a result must respect ForceStop. This test
// checks that the worker is released, not just that the signal send returns.
func TestRegression_ForceStopReleasesBlockedOutput(t *testing.T) {
	d := atomic_queue.NewAtomicDispatcher[struct{}, int](struct{}{}, 1)
	started := make(chan context.Context, 1)
	result := make(chan int, 1)
	out := make(chan int) // no receiver
	d.Enqueue(regressionTask{started: started, result: result})
	d.Listen(out)
	_ = waitContext(t, started)
	result <- 123
	time.Sleep(100 * time.Millisecond)
	d.ForceStop()
	deadline := time.After(400 * time.Millisecond)
	for d.GetInflight() != 0 {
		select {
		case <-deadline:
			// Unblock the old implementation to reduce test interference.
			select {
			case <-out:
			case <-time.After(100 * time.Millisecond):
			}
			t.Fatal("worker stuck sending to result output after ForceStop")
		default:
			runtime.Gosched()
		}
	}
}
