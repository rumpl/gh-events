package mcpevents

import "time"

// Inspector provides in-process access to a source's streams and event history.
type Inspector interface {
	SourceName() string
	ListLiveSubscriptions() []SubscriptionSnapshot
	RecentEventLogs(limit int) []EventLogEntry
	CancelLiveSubscription(id string) bool
}

// SubscriptionSnapshot describes one live SEP-3415 event stream on an MCP server.
type SubscriptionSnapshot struct {
	ID          string         `json:"id"`
	EventName   string         `json:"event_name"`
	Arguments   map[string]any `json:"arguments,omitempty"`
	Target      string         `json:"target"`
	Detail      string         `json:"detail,omitempty"`
	CreatedAt   time.Time      `json:"created_at"`
	LastPolled  time.Time      `json:"last_polled"`
	LastEventAt time.Time      `json:"last_event_at"`
	Delivered   int            `json:"delivered"`
	Cancellable bool           `json:"cancellable"`
}

// EventLogEntry records a recently pushed SEP-3415 event.
type EventLogEntry struct {
	ID        string         `json:"id"`
	EventName string         `json:"event_name"`
	Target    string         `json:"target"`
	Timestamp time.Time      `json:"timestamp"`
	Delivered int            `json:"delivered"`
	Data      map[string]any `json:"data,omitempty"`
}

// maxLoggedEvents is how many recent events an EventLog keeps.
const maxLoggedEvents = 200

// EventLog keeps the most recently pushed events of a server.
// It is not safe for concurrent use: guard it with its owner's lock.
type EventLog struct {
	entries []EventLogEntry
}

func (l *EventLog) Record(entry EventLogEntry) {
	l.entries = append(l.entries, entry)
	if len(l.entries) > maxLoggedEvents {
		l.entries = l.entries[len(l.entries)-maxLoggedEvents:]
	}
}

// Recent returns up to limit entries, newest first; limit <= 0 returns them all.
func (l *EventLog) Recent(limit int) []EventLogEntry {
	n := len(l.entries)
	if limit <= 0 || limit > n {
		limit = n
	}
	out := make([]EventLogEntry, 0, limit)
	for i := n - 1; i >= n-limit; i-- {
		out = append(out, l.entries[i])
	}
	return out
}
