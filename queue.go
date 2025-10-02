package atomic_queue

import "sync"

// Queue represents a generic queue interface.
type Queue[T any] interface {
	Enqueue(item T)     // Add an item to the queue
	Dequeue() (T, bool) // Remove and return an item from the queue
	Peek() (T, bool)    // Peek at the front item without removing it
	Len() int           // Return the number of items in the queue
	IsEmpty() bool      // Check if the queue is empty
	Clear()             // Clear all items from the queue
	ToSlice() []T       // Return a slice copy of the queue's items
}

// AtomicQueue is a thread-safe FIFO queue.
// T: Type of items stored in the queue
type AtomicQueue[T any] struct {
	items []T
	m     *sync.RWMutex
}

// NewAtomicQueue creates a new empty AtomicQueue.
// T: Type of items stored in the queue
func NewAtomicQueue[T any]() AtomicQueue[T] {
	return AtomicQueue[T]{m: &sync.RWMutex{}}
}

// Enqueue adds an item to the end of the queue.
func (q *AtomicQueue[T]) Enqueue(item T) {
	q.m.Lock()
	defer q.m.Unlock()
	q.items = append(q.items, item)
}

// Dequeue removes and returns the item at the front of the queue.
// Returns the item and true if successful, or zero value and false if the queue is empty.
func (q *AtomicQueue[T]) Dequeue() (T, bool) {
	var zero T
	q.m.Lock()
	defer q.m.Unlock()
	if len(q.items) == 0 {
		return zero, false
	}
	item := q.items[0]
	q.items = q.items[1:]
	return item, true
}

// Peek returns the item at the front of the queue without removing it.
// Returns the item and true if successful, or zero value and false if the queue is empty.
func (q *AtomicQueue[T]) Peek() (T, bool) {
	var zero T
	q.m.RLock()
	defer q.m.RUnlock()
	if len(q.items) == 0 {
		return zero, false
	}
	return q.items[0], true
}

// AtomicQueueFromSlice creates a new AtomicQueue initialized with the given items.
func AtomicQueueFromSlice[T any](items []T) AtomicQueue[T] {
	return AtomicQueue[T]{items: items, m: &sync.RWMutex{}}
}

// ToSlice returns a copy of the queue's items as a slice.
func (q *AtomicQueue[T]) ToSlice() []T {
	q.m.RLock()
	defer q.m.RUnlock()
	copied := make([]T, len(q.items))
	copy(copied, q.items)
	return copied
}

// Len returns the number of items in the queue.
func (q *AtomicQueue[T]) Len() int {
	q.m.RLock()
	defer q.m.RUnlock()
	return len(q.items)
}

// IsEmpty checks if the queue is empty.
func (q *AtomicQueue[T]) IsEmpty() bool {
	return q.Len() == 0
}

// Clear removes all items from the queue.
func (q *AtomicQueue[T]) Clear() {
	q.m.Lock()
	defer q.m.Unlock()
	q.items = nil
}
