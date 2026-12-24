package service

import (
	"context"
	"fmt"

	"github.com/govengers/livewire"
)

// announcedFeed is a change feed for what a service keeps in memory: the changes of inner, and one
// of table, which is no table of the record, at each announcement. Every callback runs on the
// goroutine that called Run, as livewire.ChangeFeed asks.
type announcedFeed struct {
	inner     livewire.ChangeFeed
	table     string
	announced <-chan struct{}
}

func (f announcedFeed) Run(ctx context.Context, onChange func(livewire.Change), onResync func()) error {
	feeding, cancel := context.WithCancel(ctx)
	defer cancel()
	callbacks := make(chan func())
	forward := func(callback func()) {
		select {
		case callbacks <- callback:
		case <-feeding.Done():
		}
	}
	ended := make(chan error, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil { // CON-001
				ended <- fmt.Errorf("the change feed panicked: %v", recovered)
			}
		}()
		ended <- f.inner.Run(feeding,
			func(change livewire.Change) { forward(func() { onChange(change) }) },
			func() { forward(onResync) })
	}()
	for {
		select {
		case callback := <-callbacks:
			callback()
		case <-f.announced:
			onChange(livewire.Change{Table: f.table, Operation: livewire.ChangeUpdate})
		case err := <-ended:
			return err
		}
	}
}
