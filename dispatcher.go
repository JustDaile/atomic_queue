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

// Package atomic_queue provides a thread-safe queue and dispatcher.
package atomic_queue

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

type Signal string

const (
	StopSignal      Signal = "stop"
	ForceStopSignal Signal = "force_stop"
)

type ResourceContext[R any] struct {
	Resource R
	Context  context.Context
}

type Dispatchable[R any, C any] interface {
	Dispatch(ctx ResourceContext[R]) chan C
}

// AtomicDispatcher runs a bounded number of workers against its queue.
// After Stop or ForceStop, callers must not enqueue further tasks.
// Listen may be called once. The output channel is owned by the caller
// and is never closed by the dispatcher.
// Do not copy the dispatcher after first use.
type AtomicDispatcher[R any, C any] struct {
	Queue[Dispatchable[R, C]]
	r             R
	maxConcurrent int64
	jobsRunning   atomic.Int64

	startOnce sync.Once
	stopOnce  sync.Once
	forceOnce sync.Once
	stopCh    chan struct{}
	forceCh   chan struct{}
	doneCh    chan struct{}
}

// NewAtomicDispatcher constructs a dispatcher. maxConcurrent <= 0 means
// sequential execution; positive values select that many workers.
func NewAtomicDispatcher[R any, C any](res R, maxConcurrent int64) AtomicDispatcher[R, C] {
	q := NewAtomicQueue[Dispatchable[R, C]]()
	return AtomicDispatcher[R, C]{
		Queue:         &q,
		r:             res,
		maxConcurrent: maxConcurrent,
		stopCh:        make(chan struct{}),
		forceCh:       make(chan struct{}),
		doneCh:        make(chan struct{}),
	}
}

// Listen starts workers once and returns immediately.
// Stop drains all tasks already queued, waits for running tasks, then exits.
// ForceStop cancels running tasks and terminates workers as soon as their
// Dispatch calls cooperate (and blocked sends/receives are unblocked).
func (d *AtomicDispatcher[R, C]) Listen(out chan C) {
	d.startOnce.Do(func() {
		go d.run(out)
	})
}

func (d *AtomicDispatcher[R, C]) run(out chan C) {
	defer close(d.doneCh)

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	// Cancellation must work even while all workers are blocked in Dispatch.
	cancelWatchDone := make(chan struct{})
	go func() {
		select {
		case <-d.forceCh:
			cancel()
		case <-cancelWatchDone:
		}
	}()
	defer close(cancelWatchDone)

	workerCount := d.maxConcurrent
	if workerCount <= 0 {
		workerCount = 1
	}

	var wg sync.WaitGroup
	// A fixed worker pool bounds goroutine count even with a huge queue.
	for i := int64(0); i < workerCount; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.worker(ctx, out)
		}()
	}
	wg.Wait()
}

func (d *AtomicDispatcher[R, C]) worker(ctx context.Context, out chan C) {
	resourceCtx := ResourceContext[R]{Resource: d.r, Context: ctx}
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()

	for {
		// Give a requested force-stop priority over dequeuing more work.
		if ctx.Err() != nil {
			return
		}

		item, ok := d.Queue.Dequeue()
		if !ok {
			// Once graceful shutdown is requested and no tasks remain,
			// this worker has nothing left to process.
			select {
			case <-d.stopCh:
				return
			default:
			}
			select {
			case <-ctx.Done():
				return
			case <-d.stopCh:
				// Recheck queue before exiting.
			case <-ticker.C:
			}
			continue
		}

		// A dequeued task is in flight even while Dispatch executes.
		d.jobsRunning.Add(1)
		func() {
			defer d.jobsRunning.Add(-1)

			if ctx.Err() != nil {
				return
			}
			results := item.Dispatch(resourceCtx)
			select {
			case <-ctx.Done():
				return
			case result, ok := <-results:
				if !ok || out == nil {
					return
				}
				select {
				case <-ctx.Done():
				case out <- result:
				}
			}
		}()
	}
}

// Stop requests graceful shutdown. It is safe to call repeatedly and does not
// wait for completion. Do not enqueue new tasks after calling Stop.
func (d *AtomicDispatcher[R, C]) Stop() {
	d.stopOnce.Do(func() { close(d.stopCh) })
}

// ForceStop requests cancellation. Dispatch implementations must respect
// ResourceContext.Context for their underlying work to be interruptible.
// It is safe to call repeatedly and does not wait for completion.
func (d *AtomicDispatcher[R, C]) ForceStop() {
	d.forceOnce.Do(func() { close(d.forceCh) })
}

// Done is closed when workers have all exited. Listen must be called first.
// A task whose Dispatch method blocks without honoring cancellation can delay it.
func (d *AtomicDispatcher[R, C]) Done() <-chan struct{} {
	return d.doneCh
}

func (d *AtomicDispatcher[R, C]) GetInflight() int64 {
	return d.jobsRunning.Load()
}
