package pkg

import "sync"

type Queue[T any] interface {
	Enqueue(item T)
	Dequeue() (T, bool)
	Peek() (T, bool)
	Len() int
	IsEmpty() bool
	Clear()
	ToSlice() []T
}

type AtomicQueue[T any] struct {
	items []T
	m     *sync.RWMutex
}

func NewAtomicQueue[T any]() AtomicQueue[T] {
	return AtomicQueue[T]{m: &sync.RWMutex{}}
}

func (q *AtomicQueue[T]) Enqueue(item T) {
	q.m.Lock()
	defer q.m.Unlock()
	q.items = append(q.items, item)
}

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

func (q *AtomicQueue[T]) Peek() (T, bool) {
	var zero T
	q.m.RLock()
	defer q.m.RUnlock()
	if len(q.items) == 0 {
		return zero, false
	}
	return q.items[0], true
}

func AtomicQueueFromSlice[T any](items []T) AtomicQueue[T] {
	return AtomicQueue[T]{items: items, m: &sync.RWMutex{}}
}

func (q *AtomicQueue[T]) ToSlice() []T {
	q.m.RLock()
	defer q.m.RUnlock()
	copied := make([]T, len(q.items))
	copy(copied, q.items)
	return copied
}

func (q *AtomicQueue[T]) Len() int {
	q.m.RLock()
	defer q.m.RUnlock()
	return len(q.items)
}

func (q *AtomicQueue[T]) IsEmpty() bool {
	return q.Len() == 0
}

func (q *AtomicQueue[T]) Clear() {
	q.m.Lock()
	defer q.m.Unlock()
	q.items = nil
}
