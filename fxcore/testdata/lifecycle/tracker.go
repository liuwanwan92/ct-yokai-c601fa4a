package lifecycle

import (
	"sync"
)

// LifecycleEvent represents a single lifecycle event (start or stop) for a component.
type LifecycleEvent struct {
	Component string
	Phase     string // "start" or "stop"
}

// LifecycleEventTracker records lifecycle events in a thread-safe manner,
// allowing tests to assert on the order and occurrence of start/stop events.
type LifecycleEventTracker struct {
	mu     sync.Mutex
	events []LifecycleEvent
}

// NewLifecycleEventTracker returns a new [LifecycleEventTracker].
func NewLifecycleEventTracker() *LifecycleEventTracker {
	return &LifecycleEventTracker{
		events: []LifecycleEvent{},
	}
}

// Record records a lifecycle event for the given component and phase.
func (t *LifecycleEventTracker) Record(component string, phase string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.events = append(t.events, LifecycleEvent{
		Component: component,
		Phase:     phase,
	})
}

// Events returns a copy of all recorded events.
func (t *LifecycleEventTracker) Events() []LifecycleEvent {
	t.mu.Lock()
	defer t.mu.Unlock()

	result := make([]LifecycleEvent, len(t.events))
	copy(result, t.events)

	return result
}

// StartedComponents returns the names of all components that have had their OnStart called.
func (t *LifecycleEventTracker) StartedComponents() []string {
	t.mu.Lock()
	defer t.mu.Unlock()

	var components []string

	for _, e := range t.events {
		if e.Phase == "start" {
			components = append(components, e.Component)
		}
	}

	return components
}

// StoppedComponents returns the names of all components that have had their OnStop called.
func (t *LifecycleEventTracker) StoppedComponents() []string {
	t.mu.Lock()
	defer t.mu.Unlock()

	var components []string

	for _, e := range t.events {
		if e.Phase == "stop" {
			components = append(components, e.Component)
		}
	}

	return components
}

// HasStarted returns true if the given component has had its OnStart called.
func (t *LifecycleEventTracker) HasStarted(component string) bool {
	for _, c := range t.StartedComponents() {
		if c == component {
			return true
		}
	}

	return false
}

// HasStopped returns true if the given component has had its OnStop called.
func (t *LifecycleEventTracker) HasStopped(component string) bool {
	for _, c := range t.StoppedComponents() {
		if c == component {
			return true
		}
	}

	return false
}

// StopOrder returns the component names in the order their OnStop was called.
func (t *LifecycleEventTracker) StopOrder() []string {
	return t.StoppedComponents()
}

// StartOrder returns the component names in the order their OnStart was called.
func (t *LifecycleEventTracker) StartOrder() []string {
	return t.StartedComponents()
}

// Reset clears all recorded events.
func (t *LifecycleEventTracker) Reset() {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.events = []LifecycleEvent{}
}
