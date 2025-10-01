package main

import (
	"fmt"
	"sync/atomic"
	"time"

	"bitbucket.org/justdaile/atomic_queue/pkg/atomicq"
)

type Animal[T any] struct {
	Order int
	Name  string
	Age   int
	Data  T
}

type AnimalTask struct {
	Animal Animal[string]
}

type Event struct {
	Message string
}

type Resource struct {
	StartTime time.Time
	Peers     *atomic.Int64
}

func (at AnimalTask) Dispatch(ctx atomicq.ResourceContext[Resource]) chan Event {
	out := make(chan Event, 1)
	go func() {
		ctx.Resource.Peers.Add(1)
		defer ctx.Resource.Peers.Add(-1)

		// Simulate processing
		now := time.Now().UnixNano()
		select {
		case <-time.After(time.Duration(500) * time.Millisecond):
			out <- Event{Message: fmt.Sprintf("%v %s => %s started with %d peers after %s and took %s", at.Animal.Order, at.Animal.Name, at.Animal.Data, ctx.Resource.Peers.Load(), time.Since(ctx.Resource.StartTime).String(), time.Since(time.Unix(0, now)).String())}
		case <-ctx.Context.Done():
			out <- Event{Message: fmt.Sprintf("cancelled %v", at.Animal.Order)}
		}
		close(out)
	}()
	return out
}

func main() {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[Resource, Event]]()
	dispatcher := atomicq.NewAtomicDispatcher(
		&queue,
		Resource{StartTime: time.Now(), Peers: &atomic.Int64{}},
		10,
	)

	outputChan := make(chan Event, 1)
	dispatcher.Listen(outputChan)

	// Create some animal tasks
	animals := []Animal[string]{}
	for i := 1; i <= 50; i++ {
		animals = append(animals, RandomAnimal(i))
	}

	// Enqueue animal tasks
	for _, animal := range animals {
		task := AnimalTask{Animal: animal}
		queue.Enqueue(task)
		println("Enqueued:", animal.Name)
	}

	// Listen for results
	go func() {
		for event := range outputChan {
			fmt.Printf("Result: %s with %v inflight events\n", event.Message, dispatcher.GetInflight())
		}
	}()

	// Let tasks process
	time.Sleep(1 * time.Second)
	println("Stopping dispatcher...")
	dispatcher.ForceStop()

	// Wait a bit more to see final results
	for dispatcher.GetInflight() > 0 {
		time.Sleep(10 * time.Millisecond)
	}
	time.Sleep(50 * time.Millisecond) // Ensure all output is printed
	println("Demo complete!")
}
