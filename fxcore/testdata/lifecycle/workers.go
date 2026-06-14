package lifecycle

import (
	"context"
	"sync"
	"sync/atomic"
)

// TrackingWorker is a worker that records when it starts and stops via the tracker.
// It runs a simple loop that exits when the context is cancelled.
type TrackingWorker struct {
	tracker *LifecycleEventTracker
	running atomic.Bool
}

// NewTrackingWorker returns a new [TrackingWorker].
func NewTrackingWorker(tracker *LifecycleEventTracker) *TrackingWorker {
	return &TrackingWorker{
		tracker: tracker,
	}
}

// Name returns the worker name.
func (w *TrackingWorker) Name() string {
	return "tracking-worker"
}

// Run starts the worker loop, recording start/stop events.
func (w *TrackingWorker) Run(ctx context.Context) error {
	w.tracker.Record("worker:tracking", "running")
	w.running.Store(true)

	defer func() {
		w.running.Store(false)
		w.tracker.Record("worker:tracking", "exited")
	}()

	<-ctx.Done()

	return nil
}

// IsRunning returns true if the worker is currently running.
func (w *TrackingWorker) IsRunning() bool {
	return w.running.Load()
}

// BlockingWorker is a worker that intentionally ignores context cancellation
// to test shutdown timeout behavior.
type BlockingWorker struct {
	tracker   *LifecycleEventTracker
	blockCh   chan struct{}
	startOnce sync.Once
}

// NewBlockingWorker returns a new [BlockingWorker].
func NewBlockingWorker(tracker *LifecycleEventTracker) *BlockingWorker {
	return &BlockingWorker{
		tracker: tracker,
		blockCh: make(chan struct{}),
	}
}

// Name returns the worker name.
func (w *BlockingWorker) Name() string {
	return "blocking-worker"
}

// Run starts the worker and blocks until Unblock() is called, ignoring context cancellation.
// This simulates a misbehaving worker that doesn't respect shutdown signals.
func (w *BlockingWorker) Run(ctx context.Context) error {
	w.startOnce.Do(func() {
		w.tracker.Record("worker:blocking", "running")
	})

	// Block until explicitly unblocked, ignoring ctx.Done()
	<-w.blockCh

	w.tracker.Record("worker:blocking", "exited")

	return nil
}

// Unblock releases the blocking worker.
func (w *BlockingWorker) Unblock() {
	close(w.blockCh)
}
