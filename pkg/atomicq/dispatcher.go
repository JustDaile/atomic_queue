package atomicq

import (
	"context"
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
	queue    T
	s        chan Signal
	poolSize int
	workChan chan WorkItem[R, C] // Direct work channel instead of worker management
	r        R
}

// NewAtomicDispatcher creates a new dispatcher.
// async=false: Sequential processing, predictable resource usage
// async=true: Concurrent processing, higher throughput, more resources
func NewAtomicDispatcher[T Queue[Dispatchable[R, C]], R any, C any](queue T, res R, poolSize int) AtomicDispatcher[T, R, C] {
	var workChan chan WorkItem[R, C]
	if poolSize > 0 {
		workChan = make(chan WorkItem[R, C]) // Unbuffered channel
	}
	return AtomicDispatcher[T, R, C]{
		queue:    queue,
		s:        make(chan Signal, 1), // Buffered channel to prevent blocking
		poolSize: poolSize,
		workChan: workChan,
		r:        res,
	}
}

// Listen awaits and processes items from the queue.
func (d *AtomicDispatcher[T, R, C]) Listen(out chan C) {
	// Start workers if using worker pool
	if d.poolSize > 0 {
		for i := 0; i < d.poolSize; i++ {
			go func() {
				for {
					workItem := <-d.workChan
					// Process the work
					result := <-workItem.item.Dispatch(workItem.resCtx)
					if workItem.out != nil {
						workItem.out <- result
					}
				}
			}()
		}
	}

	go func() {
		var signal Signal
		ctx, cancel := context.WithCancel(context.Background())
		resCtx := ResourceContext[R]{
			Resource: d.r,
			Context:  ctx,
		}
		for {
			item, ok := d.queue.Dequeue()
			if ok {
				send := func(resultChan chan C) {
					result := <-resultChan
					if out != nil {
						out <- result
					}
				}

				switch d.poolSize {
				case 0: // Sequential
					resultChan := item.Dispatch(resCtx)
					send(resultChan)
				case -1: // Unlimited
					resultChan := item.Dispatch(resCtx)
					go send(resultChan)
				default: // Worker pool - dispatch happens in worker, not here
					d.sendToPool(item, resCtx, out)
				}
			}

			select {
			case signal = <-d.s:
				// Stop signal received
				if signal == ForceStopSignal {
					cancel()
					return
				}
			default:
				// Continue processing
			}

			if signal == StopSignal && d.queue.IsEmpty() {
				cancel()
				return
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

func (d *AtomicDispatcher[T, R, C]) sendToPool(item Dispatchable[R, C], resCtx ResourceContext[R], out chan C) {
	workItem := WorkItem[R, C]{
		item:   item,
		resCtx: resCtx,
		out:    out,
	}

	// Send work to worker pool - block if pool is full
	d.workChan <- workItem
}
