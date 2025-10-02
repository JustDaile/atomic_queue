package atomic_queue_test

import (
	"fmt"
	"testing"

	"bitbucket.org/justdaile/atomic_queue"
	"github.com/stretchr/testify/assert"
)

func TestAtomicQueue_Basic(t *testing.T) {
	queue := atomic_queue.NewAtomicQueue[int]()
	assert.Equal(t, queue.Len(), 0)
	assert.Equal(t, queue.IsEmpty(), true)

	queue.Enqueue(1)
	assert.Equal(t, queue.Len(), 1)
	assert.Equal(t, queue.IsEmpty(), false)

	queue.Enqueue(2)
	assert.Equal(t, queue.Len(), 2)

	item, ok := queue.Peek()
	assert.Equal(t, ok, true)
	assert.Equal(t, item, 1)
	assert.Equal(t, queue.Len(), 2)

	item, ok = queue.Dequeue()
	assert.Equal(t, ok, true)
	assert.Equal(t, item, 1)
	assert.Equal(t, queue.Len(), 1)

	item, ok = queue.Dequeue()
	assert.Equal(t, ok, true)
	assert.Equal(t, item, 2)
	assert.Equal(t, queue.Len(), 0)
	assert.Equal(t, queue.IsEmpty(), true)

	item, ok = queue.Dequeue()
	assert.Equal(t, ok, false)
	assert.Equal(t, item, 0) // zero value for int
}

func TestAtomicQueue_Concurrent(t *testing.T) {
	queue := atomic_queue.NewAtomicQueue[int]()
	queued := make(chan bool)
	emptied := make(chan bool)

	// Dequeue in a separate goroutine
	go func() {
		defer func() {
			emptied <- true
		}()
		var done bool
		for {
			queue.Dequeue()

			select {
			case done = <-queued:
				// Enqueuing is complete
			default:
				// Enqueuing still in progress, continue dequeuing
			}

			if done && queue.IsEmpty() {
				break
			}
		}
	}()

	// Enqueue in a separate goroutine
	go func() {
		for i := range 1000 {
			queue.Enqueue(i)
		}
		queued <- true
	}()

	<-emptied

	close(queued)
	close(emptied)

	assert.Equal(t, 0, queue.Len())
	assert.Equal(t, true, queue.IsEmpty())
}

type TestStruct struct {
	ID   int
	Name string
}

func TestAtomicQueue_StructConcurrent(t *testing.T) {
	queue := atomic_queue.NewAtomicQueue[TestStruct]()
	queued := make(chan bool)
	emptied := make(chan bool)

	// Dequeue in a separate goroutine
	go func() {
		defer func() {
			emptied <- true
		}()
		var done bool
		for {
			queue.Dequeue()

			select {
			case done = <-queued:
				// Enqueuing is complete
			default:
				// Enqueuing still in progress, continue dequeuing
			}

			if done && queue.IsEmpty() {
				break
			}
		}
	}()

	// Enqueue in a separate goroutine
	go func() {
		for i := range 1000 {
			queue.Enqueue(TestStruct{ID: i, Name: fmt.Sprintf("Item %d", i)})
		}
		queued <- true
	}()

	<-emptied

	close(queued)
	close(emptied)

	assert.Equal(t, 0, queue.Len())
	assert.Equal(t, true, queue.IsEmpty())
}
