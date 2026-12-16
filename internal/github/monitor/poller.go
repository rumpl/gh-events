package monitor

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/rumpl/gh-events/internal/github/api"
	"github.com/rumpl/gh-events/internal/github/pr"
	"github.com/rumpl/gh-events/internal/mcpevents"
)

const (
	EventPRCIStatus      = "github.pr.ci_status"
	EventPRReviewComment = "github.pr.review_comment"
	EventPRComment       = "github.pr.comment"
	EventPRReview        = "github.pr.review"
	EventPRHeadCommit    = "github.pr.head_commit"
	EventPRMergeStatus   = "github.pr.merge_status"
	EventPRState         = "github.pr.state"
)

// inheritMissing fills the parts of s that could not be fetched this time
// with what prev knew, so a transient failure neither erases known state nor
// makes it look new on the next successful poll.
func inheritMissing(s, prev *api.Snapshot) {
	if s.Missing.CI && !prev.Missing.CI {
		s.Missing.CI = false
		if s.HeadSHA == prev.HeadSHA {
			s.CIStatus, s.CISummary = prev.CIStatus, prev.CISummary
			s.CheckRuns = prev.CheckRuns
		} else {
			// A new commit restarts CI; its outcome is reported once it can be fetched.
			s.CIStatus, s.CISummary = "pending", ""
		}
	}
	if s.Missing.Reviews && !prev.Missing.Reviews {
		s.Missing.Reviews = false
		s.Reviews = prev.Reviews
	}
	if s.Missing.Comments && !prev.Missing.Comments {
		s.Missing.Comments = false
		s.Comments = prev.Comments
	}
	if s.Missing.IssueComments && !prev.Missing.IssueComments {
		s.Missing.IssueComments = false
		s.IssueComments = prev.IssueComments
	}
}

// Fetcher abstracts GitHub REST API calls for testability.
type Fetcher interface {
	// FetchPR returns the PR's current snapshot. cache carries conditional-request
	// state between successive fetches of the same PR and may be nil. A positive
	// retryAfter asks the caller to pause all requests for that long.
	FetchPR(ctx context.Context, key pr.Key, cache *api.ResponseCache) (snap *api.Snapshot, retryAfter time.Duration, err error)
}

type subscriber struct {
	id          string
	eventName   string
	key         pr.Key
	arguments   map[string]any
	ch          chan mcpevents.Event
	createdAt   time.Time
	lastEventAt time.Time
	delivered   int
	closeOnce   sync.Once
}

func (s *subscriber) closeCh() {
	s.closeOnce.Do(func() {
		close(s.ch)
	})
}

type watchedPR struct {
	key                     pr.Key
	cache                   *api.ResponseCache
	lastSnap                *api.Snapshot
	lastPolled              time.Time
	subs                    map[string]*subscriber
	requested               bool
	full                    bool
	done                    chan struct{}
	lastErr                 error
	statusAt                time.Time
	fullAt                  time.Time
	eventSnap               *api.Snapshot
	lastKnownMergeableState string
	fetchingFull            bool
	fetching                bool
	mergedNotified          bool
}

type Config struct {
	RequestSpacing  time.Duration // minimum global delay between ANY two GitHub API calls
	MinPollInterval time.Duration // minimum delay before re-polling the same PR
	Fetcher         Fetcher
}

// Poller polls every watched PR in turn, at a single shared, rate-limited pace.
// Multiple subscribers watching the same PR share one poll slot and one ETag cache.
type Poller struct {
	cfg Config

	mu          sync.Mutex
	watches     map[pr.Key]*watchedPR
	backoffTill time.Time
	history     mcpevents.EventLog
	onPRMerged  func(context.Context, pr.Key)
	wakeup      chan struct{}
	stopOnce    sync.Once
	cancel      context.CancelFunc
	startOnce   sync.Once
	ctx         context.Context
	done        chan struct{}
	callbacks   sync.WaitGroup
}

// SetOnPRMerged registers a callback invoked whenever a polled snapshot reports
// a merged PR. It is invoked outside the poller mutex so the callback may safely
// stop listeners or update storage.
func (p *Poller) SetOnPRMerged(fn func(context.Context, pr.Key)) {
	p.mu.Lock()
	p.onPRMerged = fn
	p.mu.Unlock()
}

// New constructs a poller. Nothing is fetched until Start.
func New(ctx context.Context, cfg Config) *Poller {
	if cfg.RequestSpacing <= 0 {
		cfg.RequestSpacing = 1500 * time.Millisecond
	}
	if cfg.MinPollInterval <= 0 {
		cfg.MinPollInterval = 30 * time.Second
	}
	if cfg.Fetcher == nil {
		cfg.Fetcher = api.NewClient(ctx, cfg.RequestSpacing)
	}
	loopCtx, cancel := context.WithCancel(ctx)
	p := &Poller{
		cfg:     cfg,
		watches: make(map[pr.Key]*watchedPR),
		wakeup:  make(chan struct{}, 1),
		cancel:  cancel,
		ctx:     loopCtx,
		done:    make(chan struct{}),
	}
	return p
}

func (p *Poller) Start() { p.startOnce.Do(func() { go p.loop(p.ctx) }) }

func (p *Poller) Close() {
	p.stopOnce.Do(func() {
		p.cancel()
		p.startOnce.Do(func() { close(p.done) })
		<-p.done
		p.callbacks.Wait()
	})
}

// Subscribe watches key for eventName. arguments are the raw subscription
// arguments key was parsed from, kept only so the subscription can be inspected.
func (p *Poller) Subscribe(eventName string, key pr.Key, arguments map[string]any) (<-chan mcpevents.Event, func(), error) {
	key, err := pr.New(key.Owner, key.Repo, key.Number)
	if err != nil {
		return nil, nil, err
	}
	sub := &subscriber{
		id:        uuid.New().String(),
		eventName: eventName,
		key:       key,
		arguments: arguments,
		ch:        make(chan mcpevents.Event, 32),
		createdAt: time.Now().UTC(),
	}

	p.mu.Lock()
	w := p.watches[key]
	if w == nil {
		w = &watchedPR{
			key:   key,
			cache: api.NewResponseCache(),
			subs:  make(map[string]*subscriber),
		}
		p.watches[key] = w
	}
	w.subs[sub.id] = sub
	p.mu.Unlock()

	p.signal()

	unsub := func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if cur := p.watches[key]; cur != nil {
			if existing, ok := cur.subs[sub.id]; ok {
				delete(cur.subs, sub.id)
				existing.closeCh()
			}
		}
	}
	return sub.ch, unsub, nil
}

// ListSubscriptions returns a snapshot of all active GitHub PR event subscriptions.
func (p *Poller) ListSubscriptions() []mcpevents.SubscriptionSnapshot {
	p.mu.Lock()
	defer p.mu.Unlock()

	var out []mcpevents.SubscriptionSnapshot
	for _, w := range p.watches {
		for _, sub := range w.subs {
			out = append(out, mcpevents.SubscriptionSnapshot{
				ID:          sub.id,
				EventName:   sub.eventName,
				Arguments:   sub.arguments,
				Target:      sub.key.String(),
				CreatedAt:   sub.createdAt,
				LastPolled:  w.lastPolled,
				LastEventAt: sub.lastEventAt,
				Delivered:   sub.delivered,
				Cancellable: true,
			})
		}
	}
	return out
}

// CancelSubscription terminates an active subscription by ID.
func (p *Poller) CancelSubscription(id string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	for _, w := range p.watches {
		if sub, ok := w.subs[id]; ok {
			delete(w.subs, id)
			sub.closeCh()
			return true
		}
	}
	return false
}

// RecentEvents returns up to limit most recently pushed GitHub MCP events (newest first).
func (p *Poller) RecentEvents(limit int) []mcpevents.EventLogEntry {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.history.Recent(limit)
}

// FetchNow uses the same bounded serial scheduler as follows and display demand.
func (p *Poller) FetchNow(ctx context.Context, key pr.Key) (*api.Snapshot, error) {
	key, err := pr.New(key.Owner, key.Repo, key.Number)
	if err != nil {
		return nil, err
	}
	p.mu.Lock()
	w, err := p.demandLocked(key, true)
	if err != nil {
		p.mu.Unlock()
		return nil, err
	}
	done := w.done
	if done == nil {
		snap, err := w.lastSnap, w.lastErr
		p.mu.Unlock()
		return snap, err
	}
	p.mu.Unlock()
	p.signal()
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.done:
		return nil, errors.New("GitHub scheduler stopped")
	case <-done:
		p.mu.Lock()
		defer p.mu.Unlock()
		return w.lastSnap, w.lastErr
	}
}

func (p *Poller) signal() {
	select {
	case p.wakeup <- struct{}{}:
	default:
	}
}

func (p *Poller) loop(ctx context.Context) {
	defer close(p.done)
	for {
		if ctx.Err() != nil {
			return
		}
		key, wait := p.nextDue()
		if wait > 0 {
			timer := time.NewTimer(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
				return
			case <-p.wakeup:
				timer.Stop()
				continue
			case <-timer.C:
				continue
			}
		}
		if key == nil {
			select {
			case <-ctx.Done():
				return
			case <-p.wakeup:
				continue
			}
		}

		p.pollOne(ctx, *key)

		// Enforce global inter-request spacing so we never burst GitHub's API.
		timer := time.NewTimer(p.cfg.RequestSpacing)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

// nextDue picks the PR to poll now: the least recently polled one, which
// gives every watched PR its turn. When that PR was polled too recently, no
// other is due either, and nextDue returns how long to wait instead.
func (p *Poller) nextDue() (*pr.Key, time.Duration) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if wait := time.Until(p.backoffTill); wait > 0 {
		return nil, wait
	}

	var next *watchedPR
	var due time.Time
	for _, w := range p.watches {
		if !w.requested && len(w.subs) == 0 {
			continue
		}
		at := w.lastPolled.Add(p.cfg.MinPollInterval)
		if w.requested {
			at = w.lastPolled
		}
		if next == nil || at.Before(due) {
			next, due = w, at
		}
	}
	if next == nil {
		return nil, 0
	}
	if wait := time.Until(due); wait > 0 {
		return nil, wait
	}
	return &next.key, 0
}

func (p *Poller) pollOne(ctx context.Context, key pr.Key) {
	p.mu.Lock()
	w := p.watches[key]
	if w == nil || (!w.requested && len(w.subs) == 0) {
		p.mu.Unlock()
		return
	}
	cache := w.cache
	prev := w.lastSnap
	full := len(w.subs) > 0 || w.full
	if _, ok := p.cfg.Fetcher.(interface {
		FetchStatus(context.Context, pr.Key, *api.ResponseCache) (*api.Snapshot, time.Duration, error)
	}); !ok {
		full = true
	}
	w.fetching = true
	w.fetchingFull = full
	w.full = false
	p.mu.Unlock()

	fetchCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	var snap *api.Snapshot
	var retryAfter time.Duration
	var err error
	if f, ok := p.cfg.Fetcher.(interface {
		FetchStatus(context.Context, pr.Key, *api.ResponseCache) (*api.Snapshot, time.Duration, error)
	}); ok && !full {
		snap, retryAfter, err = f.FetchStatus(fetchCtx, key, cache)
	} else {
		snap, retryAfter, err = p.cfg.Fetcher.FetchPR(fetchCtx, key, cache)
	}
	cancel()

	notifyMerged, onMerged := p.applyPollResult(key, prev, full, snap, retryAfter, err)
	if notifyMerged && onMerged != nil && p.ctx.Err() == nil {
		p.callbacks.Add(1)
		go func() {
			defer p.callbacks.Done()
			mergeCtx, cancel := context.WithTimeout(p.ctx, 15*time.Second)
			defer cancel()
			onMerged(mergeCtx, key)
		}()
	}
}

func (p *Poller) applyPollResult(key pr.Key, prev *api.Snapshot, full bool, snap *api.Snapshot, retryAfter time.Duration, err error) (bool, func(context.Context, pr.Key)) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if retryAfter > 0 {
		p.backoffTill = maxTime(p.backoffTill, time.Now().Add(retryAfter))
	}
	w := p.watches[key]
	if w == nil {
		return false, nil
	}
	w.fetching = false
	w.fetchingFull = false
	w.lastPolled = time.Now()
	w.statusAt = time.Now()
	w.lastErr = err
	if full {
		w.fullAt = w.statusAt
	}
	if full || !w.full || err != nil {
		if w.done != nil {
			close(w.done)
			w.done = nil
		}
		w.requested = false
	}
	if err != nil {
		// Failure cooldown applies to follows as well as demand.
		w.lastPolled = time.Now().Add(errorTTL - p.cfg.MinPollInterval)
		slog.Warn("GitHub poller error", "pr", key.String(), "error", err)
		return false, nil
	}
	if snap == nil {
		return false, nil
	}
	ciFetched := !snap.Missing.CI
	if prev != nil {
		inheritMissing(snap, prev)
	}

	if !full && prev != nil {
		copy := *prev
		copy.State, copy.Merged, copy.Draft = snap.State, snap.Merged, snap.Draft
		snap = &copy
	}
	w.lastSnap = snap
	notifyMerged := false
	var onMerged func(context.Context, pr.Key)
	if snap.Merged && !w.mergedNotified && p.onPRMerged != nil {
		w.mergedNotified = true
		notifyMerged = true
		onMerged = p.onPRMerged
	}
	if !full || len(w.subs) == 0 {
		return notifyMerged, onMerged
	}

	prev = w.eventSnap
	w.eventSnap = snap
	prevKnownMergeable := w.lastKnownMergeableState
	if isKnownMergeableState(snap.MergeableState) {
		w.lastKnownMergeableState = snap.MergeableState
	}
	if prev == nil {
		// Baseline snapshot captured. If the PR is ALREADY merged/closed when subscribed,
		// emit immediately so "ping me when PR #X is merged" doesn't hang forever.
		if snap.Merged || snap.State == "closed" {
			p.fanOutLocked(w, EventPRState, map[string]any{
				"owner":     key.Owner,
				"repo":      key.Repo,
				"pr_number": key.Number,
				"pr_url":    snap.HTMLURL,
				"state":     snap.State,
				"merged":    snap.Merged,
				"draft":     snap.Draft,
				"title":     snap.Title,
			})
		}
		return notifyMerged, onMerged
	}

	// Diff previous vs current snapshot and emit only meaningful PR state transitions:
	// open/closed, merged, draft toggled, or entering a merge conflict ("dirty") from a known non-dirty state.
	// Use the last known non-unknown mergeable state so transient GitHub "unknown"
	// recomputations never trigger spurious state-change events.
	conflictIntroduced := snap.MergeableState == "dirty" &&
		prevKnownMergeable != "" &&
		prevKnownMergeable != "dirty"
	if snap.State != prev.State || snap.Merged != prev.Merged || snap.Draft != prev.Draft || conflictIntroduced {
		stateMergeable := snap.MergeableState
		if !isKnownMergeableState(stateMergeable) && prevKnownMergeable != "" {
			stateMergeable = prevKnownMergeable
		}
		p.fanOutLocked(w, EventPRState, map[string]any{
			"owner":           key.Owner,
			"repo":            key.Repo,
			"pr_number":       key.Number,
			"pr_url":          snap.HTMLURL,
			"state":           snap.State,
			"merged":          snap.Merged,
			"draft":           snap.Draft,
			"mergeable_state": stateMergeable,
			"title":           snap.Title,
		})
	}

	if hasMergeStatus(snap) && hasMergeStatus(prev) &&
		(snap.MergeableState != prev.MergeableState || !boolPtrEqual(snap.Mergeable, prev.Mergeable)) {
		p.fanOutLocked(w, EventPRMergeStatus, map[string]any{
			"owner":                    key.Owner,
			"repo":                     key.Repo,
			"pr_number":                key.Number,
			"pr_url":                   snap.HTMLURL,
			"head_sha":                 snap.HeadSHA,
			"mergeable":                boolPtrAny(snap.Mergeable),
			"previous_mergeable":       boolPtrAny(prev.Mergeable),
			"mergeable_state":          snap.MergeableState,
			"previous_mergeable_state": prev.MergeableState,
		})
	}

	if snap.HeadSHA != "" && prev.HeadSHA != "" && snap.HeadSHA != prev.HeadSHA {
		p.fanOutLocked(w, EventPRHeadCommit, map[string]any{
			"owner":             key.Owner,
			"repo":              key.Repo,
			"pr_number":         key.Number,
			"pr_url":            snap.HTMLURL,
			"head_sha":          snap.HeadSHA,
			"previous_head_sha": prev.HeadSHA,
			"head_ref":          snap.HeadRef,
		})
	}

	// Execution status is meaningful even on the same commit and before a
	// conclusion exists. Compare stable check snapshots so unchanged polls stay quiet.
	ciComparable := ciFetched && !snap.Missing.CI && !prev.Missing.CI
	if ciComparable && (snap.CIStatus != prev.CIStatus || snap.HeadSHA != prev.HeadSHA ||
		snap.CISummary != prev.CISummary || !slices.Equal(snap.CheckRuns, prev.CheckRuns)) {
		p.fanOutLocked(w, EventPRCIStatus, map[string]any{
			"owner":      key.Owner,
			"repo":       key.Repo,
			"pr_number":  key.Number,
			"pr_url":     snap.HTMLURL,
			"head_sha":   snap.HeadSHA,
			"ci_status":  snap.CIStatus,
			"ci_summary": snap.CISummary,
			"check_runs": snap.CheckRuns,
		})
	}

	prevReviews := make(map[int64]bool, len(prev.Reviews))
	for _, r := range prev.Reviews {
		prevReviews[r.ID] = true
	}
	for _, r := range snap.Reviews {
		if !prevReviews[r.ID] && !prev.Missing.Reviews {
			p.fanOutLocked(w, EventPRReview, map[string]any{
				"owner":     key.Owner,
				"repo":      key.Repo,
				"pr_number": key.Number,
				"pr_url":    snap.HTMLURL,
				"review_id": r.ID,
				"user":      r.User,
				"state":     r.State,
				"body":      r.Body,
			})
		}
	}

	prevComments := make(map[int64]bool, len(prev.Comments))
	for _, c := range prev.Comments {
		prevComments[c.ID] = true
	}
	for _, c := range snap.Comments {
		if !prevComments[c.ID] && !prev.Missing.Comments {
			p.fanOutLocked(w, EventPRReviewComment, map[string]any{
				"owner":      key.Owner,
				"repo":       key.Repo,
				"pr_number":  key.Number,
				"pr_url":     snap.HTMLURL,
				"comment_id": c.ID,
				"user":       c.User,
				"path":       c.Path,
				"body":       c.Body,
			})
		}
	}

	prevIssueComments := make(map[int64]bool, len(prev.IssueComments))
	for _, c := range prev.IssueComments {
		prevIssueComments[c.ID] = true
	}
	for _, c := range snap.IssueComments {
		if !prevIssueComments[c.ID] && !prev.Missing.IssueComments {
			p.fanOutLocked(w, EventPRComment, map[string]any{
				"owner":      key.Owner,
				"repo":       key.Repo,
				"pr_number":  key.Number,
				"pr_url":     snap.HTMLURL,
				"comment_id": c.ID,
				"user":       c.User,
				"body":       c.Body,
			})
		}
	}
	return notifyMerged, onMerged
}

func isKnownMergeableState(state string) bool {
	return state != "" && state != "unknown"
}

func hasMergeStatus(s *api.Snapshot) bool {
	return s.MergeableState != "" || s.Mergeable != nil
}

func boolPtrEqual(a, b *bool) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func boolPtrAny(b *bool) any {
	if b == nil {
		return nil
	}
	return *b
}

func (p *Poller) fanOutLocked(w *watchedPR, eventName string, data map[string]any) {
	now := time.Now().UTC()
	clean, err := normalizedEventData(data)
	if err != nil {
		// Never lose an actionable finding if content conversion fails.
		slog.Warn("GitHub event content normalization failed", "event", eventName, "error", err)
		clean = data
	}
	ev := mcpevents.Event{
		ID:        uuid.New().String(),
		Name:      eventName,
		Timestamp: now,
		Data:      clean,
	}
	delivered := 0
	for _, sub := range w.subs {
		if sub.eventName != eventName {
			continue
		}
		select {
		case sub.ch <- ev:
			sub.delivered++
			sub.lastEventAt = now
			delivered++
		default:
			slog.Warn("Dropping GitHub MCP event for slow subscriber", "sub", sub.id, "event", eventName)
		}
	}
	p.history.Record(mcpevents.EventLogEntry{
		ID:        ev.ID,
		EventName: eventName,
		Target:    w.key.String(),
		Timestamp: now,
		Delivered: delivered,
		Data:      data,
	})
}
