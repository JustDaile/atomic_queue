package atomicq

import (
	"context"
	"sync/atomic"
	"time"
)

// Signal represents control signals for the dispatcher.
type Signal string

const (
	// StopSignal indicates the dispatcher should stop processing but does not cancel ongoing tasks.
	StopSignal Signal = "stop"
	// ForceStopSignal indicates the dispatcher should stop processing and cancel ongoing tasks.
	ForceStopSignal Signal = "force_stop"
)

// ResourceContext provides context and resources for dispatchable items.
// R: Type of the shared resource used during dispatch
type ResourceContext[R any] struct {
	Resource R               // Shared resource for dispatching
	Context  context.Context // Context for cancellation
}

// Dispatchable represents an item that can be dispatched to produce a result of type C.
// R: Type of the shared resource used during dispatch
// C: Type of the result produced by dispatching the item
type Dispatchable[R any, C any] interface {
	Dispatch(ctx ResourceContext[R]) chan C // Dispatch processes the item and returns a channel for the result
}

// AtomicDispatcher is a dispatcher that processes items from a queue.
// T: Type of the queue containing dispatchable items
// R: Type of the shared resource used during dispatch
// C: Type of the result produced by dispatching an item
type AtomicDispatcher[T Queue[Dispatchable[R, C]], R any, C any] struct {
	queue         T             // Queue of dispatchable items
	s             chan Signal   // Channel for control signals
	r             R             // Shared resource for dispatching
	semaphore     chan struct{} // Limits concurrent async sends
	maxConcurrent int64         // Max concurrent async sends, 0 for sequential processing
	jobsRunning   atomic.Int64  // Tracks number of currently running jobs
}

// NewAtomicDispatcher creates a new dispatcher
// queue: Queue of dispatchable items
// res: Shared resource for dispatching
// maxConcurrent: Maximum number of concurrent dispatches
// maxConcurrent=0: Sequential processing, predictable resource usage
// maxConcurrent>0: Concurrent processing with limit, higher throughput, more resources
func NewAtomicDispatcher[T Queue[Dispatchable[R, C]], R any, C any](queue T, res R, maxConcurrent int64) AtomicDispatcher[T, R, C] {
	var semaphore chan struct{}
	if maxConcurrent > 0 {
		semaphore = make(chan struct{}, maxConcurrent)
	}

	return AtomicDispatcher[T, R, C]{
		queue:         queue,
		s:             make(chan Signal, 1), // Buffered channel to prevent blocking
		r:             res,
		semaphore:     semaphore,
		maxConcurrent: maxConcurrent,
		jobsRunning:   atomic.Int64{},
	}
}

// Listen awaits and processes items from the queue.
// out: Channel to send processed results
func (d *AtomicDispatcher[T, R, C]) Listen(out chan C) {
	go func() {
		var signal Signal
		ctx, cancel := context.WithCancel(context.Background())
		resCtx := ResourceContext[R]{
			Resource: d.r,
			Context:  ctx,
		}
		for {
			select {
			case signal = <-d.s:
				if signal == ForceStopSignal {
					cancel()
					return
				}
			default:
				trySend := func() {
					if signal == ForceStopSignal || signal == StopSignal {
						return
					}
					item, ok := d.queue.Dequeue()
					if !ok {
						return
					}
					d.jobsRunning.Add(1)
					defer d.jobsRunning.Add(-1)
					resultChan := item.Dispatch(resCtx)
					result := <-resultChan
					if out != nil {
						out <- result
					}
				}

				if d.maxConcurrent == 0 {
					trySend()
				} else if d.jobsRunning.Load() < d.maxConcurrent {
					go func() {
						d.semaphore <- struct{}{}        // Acquire semaphore
						defer func() { <-d.semaphore }() // Release semaphore
						trySend()
					}()
				}
				if signal == StopSignal && d.queue.IsEmpty() || signal == ForceStopSignal {
					cancel()
					return
				}
				if d.queue.IsEmpty() {
					time.Sleep(100 * time.Millisecond) // Avoid busy waiting
				}
			}
		}
	}()
}

// Stop signals the dispatcher to stop processing after the queue is empty.
// doesn't cancel ongoing tasks.
func (d *AtomicDispatcher[T, R, C]) Stop() {
	d.s <- StopSignal
}

// ForceStop signals the dispatcher to stop processing immediately.
// cancels ongoing tasks.
func (d *AtomicDispatcher[T, R, C]) ForceStop() {
	d.s <- ForceStopSignal
}

// GetInflight returns the number of currently running jobs.
// useful for graceful shutdowns.
func (d *AtomicDispatcher[T, R, C]) GetInflight() int64 {
	return d.jobsRunning.Load()
}
