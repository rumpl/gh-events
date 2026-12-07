package monitor

import (
	"errors"
	"time"

	"github.com/rumpl/gh-events/internal/github/api"
	"github.com/rumpl/gh-events/internal/github/pr"
)

const (
	statusTTL     = 2 * time.Minute
	errorTTL      = 5 * time.Minute
	maxCachedPRs  = 512
	maxPendingPRs = 64
)

// Status is deliberately transport-free: failures and inaccessible resources are unknown.
type Status struct {
	URL   string `json:"url"`
	State string `json:"state"`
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

// demandLocked coalesces all callers into one slot. Display demand never creates a follow.
func (p *Poller) demandLocked(key pr.Key, full bool) (*watchedPR, error) {
	w := p.watches[key]
	if w != nil {
		ttl := statusTTL
		at := w.statusAt
		if full {
			at = w.fullAt
		}
		if w.lastErr != nil {
			ttl, at = errorTTL, w.statusAt
		}
		if time.Since(at) < ttl {
			return w, nil
		}
		if w.requested {
			w.full = w.full || (full && !w.fetchingFull)
			return w, nil
		}
	}
	pending := 0
	for _, entry := range p.watches {
		if entry.requested {
			pending++
		}
	}
	if pending >= maxPendingPRs {
		return nil, errors.New("GitHub queue busy")
	}
	if w == nil {
		if len(p.watches) >= maxCachedPRs {
			var oldest *watchedPR
			for _, entry := range p.watches {
				if len(entry.subs) == 0 && !entry.requested && !entry.fetching && (oldest == nil || entry.statusAt.Before(oldest.statusAt)) {
					oldest = entry
				}
			}
			if oldest == nil {
				return nil, errors.New("GitHub cache busy")
			}
			delete(p.watches, oldest.key)
		}
		w = &watchedPR{
			key:   key,
			cache: api.NewResponseCache(),
			subs:  make(map[string]*subscriber),
		}
		p.watches[key] = w
	}
	w.requested, w.full, w.done = true, full, make(chan struct{})
	return w, nil
}

// Statuses enqueues a bounded batch without blocking callers on GitHub.
// A subsequent lazy read obtains the completed cached result.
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
		state := "unknown"
		w, err := p.demandLocked(key, false)
		if err == nil {
			if w.lastErr == nil {
				state = snapshotState(w.lastSnap)
			}
			if w.requested {
				state = "loading"
			}
		}
		out = append(out, Status{
			URL:   key.URL(),
			State: state,
		})
	}
	p.signal()
	return out
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
