package atomicq

import (
	"context"
	"sync/atomic"
	"time"
)

// Signal represents control signals for the dispatcher.
type Signal string

const (
	StopSignal      Signal = "stop"
	ForceStopSignal Signal = "force_stop"
)

type ResourceContext[R any] struct {
	Resource R
	Context  context.Context
}

// Dispatchable represents an item that can be dispatched to produce a result of type C.
type Dispatchable[R any, C any] interface {
	Dispatch(ctx ResourceContext[R]) chan C
}

// AtomicDispatcher is a dispatcher that processes items from a queue.
type AtomicDispatcher[T Queue[Dispatchable[R, C]], R any, C any] struct {
	queue         T
	s             chan Signal
	r             R
	semaphore     chan struct{} // Limits concurrent async sends
	maxConcurrent int64
	jobsRunning   atomic.Int64 // Tracks number of currently running jobs
}

// NewAtomicDispatcher creates a new dispatcher.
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
func (d *AtomicDispatcher[T, R, C]) Stop() {
	d.s <- StopSignal
}

// ForceStop signals the dispatcher to stop processing immediately.
func (d *AtomicDispatcher[T, R, C]) ForceStop() {
	d.s <- ForceStopSignal
}

func (d *AtomicDispatcher[T, R, C]) GetInflight() int64 {
	return d.jobsRunning.Load()
}
