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
	queue T
	s     chan Signal
	async bool
	r     R
}

// NewAtomicDispatcher creates a new dispatcher.
// async=false: Sequential processing, predictable resource usage
// async=true: Concurrent processing, higher throughput, more resources
func NewAtomicDispatcher[T Queue[Dispatchable[R, C]], R any, C any](queue T, res R, async bool) AtomicDispatcher[T, R, C] {
	return AtomicDispatcher[T, R, C]{
		queue: queue,
		s:     make(chan Signal, 1), // Buffered channel to prevent blocking
		async: async,
		r:     res,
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
			item, ok := d.queue.Dequeue()
			if ok {
				resultChan := item.Dispatch(resCtx)
				send := func() {
					result := <-resultChan
					if out != nil {
						out <- result
					}
				}

				// Execute synchronously or asynchronously
				if !d.async {
					send()
				} else {
					go send()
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
