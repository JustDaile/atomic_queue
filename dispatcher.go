// MIT License
//
// Copyright (c) 2025 justdaile
//
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions:
//
// The above copyright notice and this permission notice shall be included in all
// copies or substantial portions of the Software.
//
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

// Package atomic_queue provides a high-performance, thread-safe queue and dispatcher for concurrent task processing.
package atomic_queue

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
	Context  context.Context // Context provided by the dispatcher for shutdown/cancellation
}

// Dispatchable represents an item that can be dispatched to produce a result of type C.
// R: Type of the shared resource used during dispatch
// C: Type of the channel to produce when dispatching the item
type Dispatchable[R any, C any] interface {
	// Dispatch processes the item using the provided context and resources.
	// ctx: Containing a dispatcher context and dynamic resource type.
	// Returns a channel of type C that will receive the result of the dispatch.
	Dispatch(ctx ResourceContext[R]) chan C
}

// AtomicDispatcher is a dispatcher that processes items from a queue.
type AtomicDispatcher[R any, C any] struct {
	Queue[Dispatchable[R, C]]
	s             chan Signal
	r             R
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
func NewAtomicDispatcher[R any, C any](res R, maxConcurrent int64) AtomicDispatcher[R, C] {
	var semaphore chan struct{}
	if maxConcurrent > 0 {
		semaphore = make(chan struct{}, maxConcurrent)
	}

	N := NewAtomicQueue[Dispatchable[R, C]]()
	return AtomicDispatcher[R, C]{
		Queue:         &N,
		s:             make(chan Signal, 1), // Buffered channel to prevent blocking
		r:             res,
		semaphore:     semaphore,
		maxConcurrent: maxConcurrent,
		jobsRunning:   atomic.Int64{},
	}
}

// Listen awaits and processes items from the queue.
func (d *AtomicDispatcher[R, C]) Listen(out chan C) {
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
					item, ok := d.Queue.Dequeue()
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
				if signal == StopSignal && d.Queue.IsEmpty() || signal == ForceStopSignal {
					cancel()
					return
				}
				if d.Queue.IsEmpty() {
					time.Sleep(100 * time.Millisecond) // Avoid busy waiting
				}
			}
		}
	}()
}

// Stop signals the dispatcher to stop processing after the queue is empty.
func (d *AtomicDispatcher[R, C]) Stop() {
	d.s <- StopSignal
}

// ForceStop signals the dispatcher to stop processing immediately.
func (d *AtomicDispatcher[R, C]) ForceStop() {
	d.s <- ForceStopSignal
}

// GetInflight returns the number of currently running jobs.
func (d *AtomicDispatcher[R, C]) GetInflight() int64 {
	return d.jobsRunning.Load()
}
