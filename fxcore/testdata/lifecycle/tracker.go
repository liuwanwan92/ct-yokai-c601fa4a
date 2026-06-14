package lifecycle

import "sync"

type Event struct {
	Component string
	Action    string
}

type Tracker struct {
	mu     sync.Mutex
	events []Event
}

func NewTracker() *Tracker {
	return &Tracker{}
}

func (t *Tracker) Record(component, action string) {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.events = append(t.events, Event{Component: component, Action: action})
}

func (t *Tracker) Events() []Event {
	t.mu.Lock()
	defer t.mu.Unlock()

	out := make([]Event, len(t.events))
	copy(out, t.events)

	return out
}

func (t *Tracker) HasEvent(component, action string) bool {
	return t.EventIndex(component, action) >= 0
}

func (t *Tracker) EventIndex(component, action string) int {
	t.mu.Lock()
	defer t.mu.Unlock()

	for i, e := range t.events {
		if e.Component == component && e.Action == action {
			return i
		}
	}

	return -1
}
