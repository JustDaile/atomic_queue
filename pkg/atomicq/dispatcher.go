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

// Dispatchable represents an item that can be dispatched to produce a result of type T.
type Dispatchable[T any] interface {
	Dispatch(ctx context.Context) chan T
}

// AtomicDispatcher is a dispatcher that processes items from a queue.
type AtomicDispatcher[E any, T Queue[Dispatchable[E]]] struct {
	queue T
	s     chan Signal
	async bool
}

// NewAtomicDispatcher creates a new dispatcher.
// async=false: Sequential processing, predictable resource usage
// async=true: Concurrent processing, higher throughput, more resources
func NewAtomicDispatcher[E any, T Queue[Dispatchable[E]]](queue T, async bool) AtomicDispatcher[E, T] {
	return AtomicDispatcher[E, T]{
		queue: queue,
		s:     make(chan Signal, 1), // Buffered channel to prevent blocking
		async: async,
	}
}

// Listen awaits and processes items from the queue.
func (d *AtomicDispatcher[E, T]) Listen(out chan E) {
	go func() {
		var signal Signal
		ctx, cancel := context.WithCancel(context.Background())
		for {
			item, ok := d.queue.Dequeue()
			if ok {
				resultChan := item.Dispatch(ctx)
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
func (d *AtomicDispatcher[E, T]) Stop() {
	d.s <- StopSignal
}

// ForceStop signals the dispatcher to stop processing immediately.
func (d *AtomicDispatcher[E, T]) ForceStop() {
	d.s <- ForceStopSignal
}
