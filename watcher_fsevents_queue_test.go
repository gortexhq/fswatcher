//go:build darwin && !ios && cgo

package fswatcher

import (
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

const (
	fileModified = FSEventStreamEventFlagItemModified | FSEventStreamEventFlagItemIsFile
	dirModified  = FSEventStreamEventFlagItemInodeMetaMod | FSEventStreamEventFlagItemIsDir
)

// holdScans makes queueScan only collect directories, and pendingScans returns
// what it has collected.
func holdScans(w *watcher) {
	w.scanMu.Lock()
	defer w.scanMu.Unlock()
	w.scanWorker = true
}

func pendingScans(w *watcher) []string {
	w.scanMu.Lock()
	defer w.scanMu.Unlock()
	dirs := []string{}
	for dir := range w.scanPending {
		dirs = append(dirs, dir)
	}
	slices.Sort(dirs)
	return dirs
}

func TestFSEventsCallbackDoesNotWaitForFilter(t *testing.T) {
	root := canonicalTempDir(t)
	filter := newGateFilter(t)
	w := newScanWatcher(t, WithPath(root, WithPathFilter(filter)))
	stopping := make(chan struct{})
	f := newFSEvents(w, stopping)

	want := []string{}
	for i := range 100 {
		path := filepath.Join(root, fmt.Sprintf("%03d", i))
		want = append(want, path)
		f.enqueue(fsEvent{path: path, flags: fileModified, time: time.Now()})
		if i == 0 {
			<-filter.entered
		}
	}
	filter.release()
	require.Eventually(t, func() bool {
		w.aggregator.mu.Lock()
		defer w.aggregator.mu.Unlock()
		return len(w.aggregator.events) == len(want)
	}, 5*time.Second, time.Millisecond)
	close(stopping)
	<-f.stopped
	require.Equal(t, want, deliveredPaths(w))
}

func TestFSEventsFullQueueLosesNothing(t *testing.T) {
	root := canonicalTempDir(t)
	w := newScanWatcher(t, WithPath(root))
	holdScans(w)
	stopping := make(chan struct{})
	f := &fsEvents{w: w, queue: make(chan fsEvent, 1), stopping: stopping, stopped: make(chan struct{})}
	f.enqueue(fsEvent{path: filepath.Join(root, "queued"), flags: fileModified})

	// A scan finds changed entries, so these must not wait.
	f.enqueue(fsEvent{path: filepath.Join(root, "a", "file"), flags: fileModified})
	f.enqueue(fsEvent{path: filepath.Join(root, "b", "dir"), flags: dirModified})
	require.Equal(t, []string{filepath.Join(root, "a"), filepath.Join(root, "b", "dir")}, pendingScans(w))
	f.enqueue(fsEvent{path: root, flags: dirModified})
	require.Equal(t, []string{root}, pendingScans(w), "a scan must not start above the watched root")

	// A scan does not find these.
	waiting := map[string]uint32{
		"removed": FSEventStreamEventFlagItemRemoved,
		"renamed": FSEventStreamEventFlagItemRenamed,
		"both":    FSEventStreamEventFlagItemCreated | FSEventStreamEventFlagItemRemoved,
		"dropped": FSEventStreamEventFlagMustScanSubDirs,
	}
	want := []string{filepath.Join(root, "queued")}
	accepted := make(chan struct{}, len(waiting))
	for name, flags := range waiting {
		want = append(want, filepath.Join(root, name))
		go func() {
			f.enqueue(fsEvent{path: filepath.Join(root, name), flags: flags})
			accepted <- struct{}{}
		}()
	}
	select {
	case <-accepted:
		t.Fatal("an event that only the queue can deliver did not wait for space")
	case <-time.After(50 * time.Millisecond):
	}
	require.Equal(t, []string{root}, pendingScans(w))
	go f.run()
	for range waiting {
		<-accepted
	}
	require.Eventually(t, func() bool {
		w.aggregator.mu.Lock()
		defer w.aggregator.mu.Unlock()
		return len(w.aggregator.events) == len(want)
	}, 5*time.Second, time.Millisecond)
	close(stopping)
	<-f.stopped
	slices.Sort(want)
	require.Equal(t, want, deliveredPaths(w))
}

func TestFSEventsWaitingRemovalEndsWithTheWatcher(t *testing.T) {
	w := newScanWatcher(t, WithPath(canonicalTempDir(t)))
	stopping := make(chan struct{})
	f := &fsEvents{w: w, queue: make(chan fsEvent), stopping: stopping}
	returned := make(chan struct{})
	go func() {
		f.enqueue(fsEvent{path: "/gone", flags: FSEventStreamEventFlagItemRemoved})
		close(returned)
	}()
	close(stopping)
	select {
	case <-returned:
	case <-time.After(5 * time.Second):
		t.Fatal("a waiting event blocks the shutdown")
	}
}

func TestQueueScanBoundsPendingDirectories(t *testing.T) {
	root := canonicalTempDir(t)
	outside := filepath.Join(filepath.Dir(root), "outside")
	for _, tc := range []struct {
		name string
		dir  func(i int) string
		want []string
	}{
		{"siblings become their parent", func(i int) string {
			return filepath.Join(root, ".git", "objects", fmt.Sprintf("%02x", i))
		}, []string{filepath.Join(root, ".git", "objects")}},
		{"unrelated directories become the watched root", func(i int) string {
			return filepath.Join(root, fmt.Sprintf("dir%03d", i), "sub", "leaf")
		}, []string{root}},
		{"directories outside a watched root stay", func(i int) string {
			return filepath.Join(outside, fmt.Sprintf("dir%03d", i))
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newScanWatcher(t, WithPath(root))
			holdScans(w)
			want := tc.want
			for i := range maxPendingScans + 16 {
				w.queueScan(tc.dir(i))
				if tc.want == nil {
					want = append(want, tc.dir(i))
				}
			}
			require.Equal(t, want, pendingScans(w))
		})
	}
}

// Changes made while the filter is busy arrive once it returns.
func TestFSEventsSlowFilterEndToEnd(t *testing.T) {
	root := canonicalTempDir(t)
	filter := newGateFilter(t)
	ready := make(chan struct{})
	wi, err := New(WithPath(root, WithPathFilter(filter)), WithReadyChannel(ready), WithCooldown(0), WithSeverity(SeverityNone))
	require.NoError(t, err)
	stopped := make(chan error, 1)
	go func() { stopped <- wi.Watch(t.Context()) }()
	<-ready
	writeTreeFile(t, filepath.Join(root, "first"))
	<-filter.entered
	want := make(map[string]EventType)
	for i := range 50 {
		path := filepath.Join(root, fmt.Sprintf("file%02d", i))
		writeTreeFile(t, path)
		want[path] = EventCreate
	}
	gone := filepath.Join(root, "file00")
	require.NoError(t, os.Remove(gone))
	want[gone] = EventRemove
	filter.release()
	timeout := time.After(10 * time.Second)
	for len(want) > 0 {
		select {
		case event := <-wi.Events():
			if kind, ok := want[event.Path]; ok && slices.Contains(event.Types, kind) {
				delete(want, event.Path)
			}
		case <-timeout:
			t.Fatalf("missing events: %v", want)
		}
	}
	wi.Close()
	require.NoError(t, <-stopped)
}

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
