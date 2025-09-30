package main

import (
	"fmt"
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
}

func (at AnimalTask) Dispatch(ctx atomicq.ResourceContext[Resource]) chan Event {
	out := make(chan Event, 1)
	go func() {
		// Simulate processing
		now := time.Now().UnixNano()
		select {
		case <-time.After(time.Duration(500) * time.Millisecond):
			out <- Event{Message: fmt.Sprintf("%v %s => %s started after %s and took %s", at.Animal.Order, at.Animal.Name, at.Animal.Data, time.Since(ctx.Resource.StartTime).String(), time.Since(time.Unix(0, now)).String())}
		case <-ctx.Context.Done():
			out <- Event{Message: "cancelled"}
		}
		close(out)
	}()
	return out
}

func main() {
	queue := atomicq.NewAtomicQueue[atomicq.Dispatchable[Resource, Event]]()
	dispatcher := atomicq.NewAtomicDispatcher(&queue, Resource{StartTime: time.Now()}, 2) // 0 for sequential processing

	outputChan := make(chan Event, 100)
	dispatcher.Listen(outputChan)

	// Create some animal tasks
	animals := []Animal[string]{
		{Order: 1, Name: "Leo the Lion", Age: 5, Data: "King of the jungle"},
		{Order: 2, Name: "Ellie the Elephant", Age: 12, Data: "Never forgets"},
		{Order: 3, Name: "Benny the Bear", Age: 8, Data: "Loves honey"},
		{Order: 4, Name: "Zara the Zebra", Age: 3, Data: "Striped beauty"},
		{Order: 5, Name: "Ollie the Owl", Age: 2, Data: "Night hunter"},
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
			println("Result:", event.Message)
		}
	}()

	// Let tasks process
	time.Sleep(2 * time.Second)
	println("Stopping dispatcher...")
	dispatcher.Stop()

	// Wait a bit more to see final results
	time.Sleep(1 * time.Second)
	println("Demo complete!")
}
