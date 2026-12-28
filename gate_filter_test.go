//go:build windows || (darwin && !ios && cgo)

package fswatcher

import (
	"sync"
	"testing"
)

// gateFilter holds the first path it is asked about until release is called.
type gateFilter struct {
	once    sync.Once
	entered chan struct{}
	gate    chan struct{}
	release func()
}

func newGateFilter(t *testing.T) *gateFilter {
	f := &gateFilter{entered: make(chan struct{}), gate: make(chan struct{})}
	f.release = sync.OnceFunc(func() { close(f.gate) })
	t.Cleanup(f.release)
	return f
}

func (f *gateFilter) ShouldInclude(string) bool {
	f.once.Do(func() {
		close(f.entered)
		<-f.gate
	})
	return true
}
