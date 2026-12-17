package monitor

import (
	"errors"
	"time"

	"github.com/rumpl/gh-events/github/api"
	"github.com/rumpl/gh-events/github/pr"
)

const (
	statusTTL     = 2 * time.Minute
	errorTTL      = 5 * time.Minute
	maxCachedPRs  = 512
	maxPendingPRs = 64
)

// Status reports open, draft, closed, merged, loading or unknown.
type Status struct {
	URL                string `json:"url"`
	State              string `json:"state"`
	Title              string `json:"title,omitempty"`
	OpenedAt           string `json:"opened_at,omitempty"`
	Conflicts          bool   `json:"conflicts,omitempty"`
	MergeQueue         bool   `json:"merge_queue,omitempty"`
	MergeQueuePosition int    `json:"merge_queue_position,omitempty"`
}

// StatusFromSnapshot projects a FetchNow result onto the same UI fields as Statuses.
func StatusFromSnapshot(key pr.Key, snap *api.Snapshot) Status {
	s := Status{URL: key.URL(), State: snapshotState(snap)}
	if snap == nil {
		return s
	}
	s.Title, s.OpenedAt = snap.Title, snap.CreatedAt
	if s.State == "open" || s.State == "draft" {
		s.Conflicts = snap.Conflicts
		if mq := snap.MergeQueue; mq != nil && mq.Queued {
			s.MergeQueue, s.MergeQueuePosition = true, mq.Position
		}
	}
	return s
}

// Keep the raw mergeability for merge-status events. Only the display and
// queue-merge attribution use the last known conditions across failed reads.
func (w *watchedPR) updateSnapshot(raw *api.Snapshot, full bool) {
	s := *raw
	prev := w.lastSnap
	if !full {
		s.Missing = api.MissingParts{CI: true, Reviews: true, Comments: true, IssueComments: true}
	}
	if prev != nil {
		inheritMissing(&s, prev)
	}
	if s.HTMLURL == "" {
		s.HTMLURL = w.key.URL()
	}
	w.queueKnown = s.MergeQueue != nil
	w.lastSnap = &s
	w.lastFull = full
	if s.State != "open" || s.Merged {
		s.Conflicts, s.MergeQueue = false, nil
		return
	}
	s.Conflicts = s.MergeableState == "dirty"
	if prev == nil {
		return
	}
	if !isKnownMergeableState(s.MergeableState) {
		s.Conflicts = prev.Conflicts
	}
	if !w.queueKnown {
		s.MergeQueue = prev.MergeQueue
	}
}

func snapshotState(s *api.Snapshot) string {
	if s == nil {
		return "unknown"
	}
	if s.Merged {
		return "merged"
	}
	if s.State == "closed" {
		return "closed"
	}
	if s.State == "open" {
		if s.Draft {
			return "draft"
		}
		return "open"
	}
	return "unknown"
}

func (p *Poller) touchLocked(w *watchedPR) {
	p.access++
	w.lastUsed = p.access
}

// Active watches and in-flight requests are pinned. Recency is based on
// access rather than the last refresh, so cache hits also count.
func (p *Poller) watchLocked(key pr.Key) (*watchedPR, error) {
	if w := p.watches[key]; w != nil {
		p.touchLocked(w)
		return w, nil
	}
	if len(p.watches) >= maxCachedPRs {
		var oldest *watchedPR
		for _, entry := range p.watches {
			if len(entry.subs) > 0 || entry.refresh != nil || entry.fetching {
				continue
			}
			if oldest == nil || entry.lastUsed < oldest.lastUsed {
				oldest = entry
			}
		}
		if oldest == nil {
			return nil, errors.New("GitHub cache busy")
		}
		delete(p.watches, oldest.key)
	}
	w := &watchedPR{
		key:   key,
		cache: api.NewResponseCache(),
		subs:  make(map[string]*subscriber),
	}
	p.touchLocked(w)
	p.watches[key] = w
	return w, nil
}

// A shared refresh can be upgraded to a full fetch even while a status-only
// request is in flight. Closing done publishes this refresh's result to waiters.
type refresh struct {
	full bool
	done chan struct{}
	snap *api.Snapshot
	err  error
}

func (w *watchedPR) fresh(requireFull bool) bool {
	if w.lastSnap == nil || w.lastErr != nil || (requireFull && !w.lastFull) {
		return false
	}
	return time.Since(w.lastPolled) < statusTTL
}

// demandLocked returns a cache hit, joins a refresh, or queues one. Only
// FetchNow waits for completion; Statuses reads the display cache directly.
func (p *Poller) demandLocked(key pr.Key, full bool) (*watchedPR, error) {
	w := p.watches[key]
	if w != nil {
		p.touchLocked(w)
		if w.fresh(full) {
			return w, nil
		}
		if w.lastErr != nil && time.Since(w.lastPolled) < errorTTL {
			return w, w.lastErr
		}
		if w.refresh != nil {
			w.refresh.full = w.refresh.full || full
			return w, nil
		}
	}
	if p.pending >= maxPendingPRs {
		return w, errors.New("GitHub queue busy")
	}
	if w == nil {
		var err error
		w, err = p.watchLocked(key)
		if err != nil {
			return nil, err
		}
	}
	p.pending++
	w.refresh = &refresh{full: full, done: make(chan struct{})}
	p.signal()
	return w, nil
}

// Statuses returns cached states for valid keys among the first 64 entries.
// Only the first fetch shows "loading". A refresh keeps the last result
// visible, and on failure retains the title and opening time.
func (p *Poller) Statuses(keys []pr.Key) []Status {
	if len(keys) > 64 {
		keys = keys[:64]
	}
	out := make([]Status, 0, len(keys))
	p.mu.Lock()
	defer p.mu.Unlock()
	for _, key := range keys {
		key, err := pr.New(key.Owner, key.Repo, key.Number)
		if err != nil {
			continue
		}
		w, _ := p.demandLocked(key, false)
		s := Status{URL: key.URL(), State: "unknown"}
		if w != nil {
			switch {
			case w.lastSnap == nil && w.refresh != nil:
				s.State = "loading"
			case w.lastErr == nil:
				s = StatusFromSnapshot(key, w.lastSnap)
			case w.lastSnap != nil:
				s.Title, s.OpenedAt = w.lastSnap.Title, w.lastSnap.CreatedAt
			}
		}
		out = append(out, s)
	}
	return out
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
