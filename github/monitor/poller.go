// Package monitor polls GitHub pull requests and shares updates across subscribers.
package monitor

import (
	"cmp"
	"context"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/rumpl/gh-events/github/api"
	"github.com/rumpl/gh-events/github/pr"
	"github.com/rumpl/gh-events/mcpevents"
)

const (
	EventPRCIStatus      = "github.pr.ci_status"
	EventPRCIResult      = "github.pr.ci_result"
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

// Fetcher supplies snapshots to the poller. A fetcher that also implements
// api.Client.FetchStatus can serve Statuses without fetching reviews and checks.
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
	stopCancel  func() bool
	options     SubscribeOptions
	seenState   bool
}

type watchedPR struct {
	key            pr.Key
	cache          *api.ResponseCache
	lastSnap       *api.Snapshot
	lastPolled     time.Time
	subs           map[string]*subscriber
	refresh        *refresh
	lastErr        error
	lastFull       bool
	eventSnap      *api.Snapshot
	ci             ciRun
	queueKnown     bool
	lastUsed       uint64
	fetching       bool
	mergedNotified bool
}

// Config controls polling and the built-in GitHub API client. See api.Config
// for client defaults and api.NewClient for token resolution.
type Config struct {
	Token           string
	BaseURL         string
	HTTPClient      *http.Client
	UserAgent       string
	Logger          *slog.Logger  // shared by the poller, built-in client and MCP server
	RequestSpacing  time.Duration // defaults to 1.5s between requests
	MinPollInterval time.Duration // defaults to 30s between polls of one PR
	Fetcher         Fetcher       // replaces the built-in client when set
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
	effects     []func(context.Context)
	access      uint64
	pending     int
}

// SetOnPRMerged registers an asynchronous callback for the first observation
// of a merge per cached PR. Close cancels and waits for running callbacks.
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
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	if cfg.Fetcher == nil {
		cfg.Fetcher = api.NewClient(ctx, api.Config{
			Token:          cfg.Token,
			BaseURL:        cfg.BaseURL,
			HTTPClient:     cfg.HTTPClient,
			UserAgent:      cfg.UserAgent,
			Logger:         cfg.Logger,
			RequestSpacing: cfg.RequestSpacing,
		})
	}
	loopCtx, cancel := context.WithCancel(ctx)
	return &Poller{
		cfg:     cfg,
		watches: make(map[pr.Key]*watchedPR),
		wakeup:  make(chan struct{}, 1),
		cancel:  cancel,
		ctx:     loopCtx,
		done:    make(chan struct{}),
	}
}

func (p *Poller) Logger() *slog.Logger { return p.cfg.Logger }

func (p *Poller) Start() { p.startOnce.Do(func() { go p.loop(p.ctx) }) }

func (p *Poller) Close() {
	p.stopOnce.Do(func() {
		p.cancel()
		p.startOnce.Do(func() { close(p.done) })
		<-p.done
		p.mu.Lock()
		for _, w := range p.watches {
			for id := range w.subs {
				w.unsubscribe(id)
			}
		}
		p.mu.Unlock()
		p.callbacks.Wait()
	})
}

// Subscribe watches key until ctx is canceled, unsubscribe is called, or the
// poller is closed. The stream context belongs to this subscriber, not to the
// shared GitHub requests. Arguments are retained for inspection only.
func (p *Poller) Subscribe(ctx context.Context, eventName string, key pr.Key, arguments map[string]any) (<-chan mcpevents.Event, func(), error) {
	return p.SubscribeWithOptions(ctx, eventName, key, arguments, SubscribeOptions{})
}

// SubscribeWithOptions seeds per-subscriber condition memory independently of
// the inspectable arguments. Only EventPRState uses options.
func (p *Poller) SubscribeWithOptions(ctx context.Context, eventName string, key pr.Key, arguments map[string]any, options SubscribeOptions) (<-chan mcpevents.Event, func(), error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, err
	}
	key, err := pr.New(key.Owner, key.Repo, key.Number)
	if err != nil {
		return nil, nil, err
	}
	sub := &subscriber{
		id:        uuid.New().String(),
		eventName: eventName,
		key:       key,
		arguments: maps.Clone(arguments),
		ch:        make(chan mcpevents.Event, 32),
		createdAt: time.Now().UTC(),
	}

	if eventName == EventPRState {
		sub.options = options
		sub.options.Reported = make(map[string]bool)
		maps.Copy(sub.options.Reported, options.Reported)
	}

	p.mu.Lock()
	defer p.mu.Unlock()
	if err := p.ctx.Err(); err != nil {
		return nil, nil, err
	}
	w, err := p.watchLocked(key)
	if err != nil {
		return nil, nil, err
	}
	unsub := func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		w.unsubscribe(sub.id)
	}
	sub.stopCancel = context.AfterFunc(ctx, unsub)
	w.subs[sub.id] = sub
	if eventName == EventPRState && w.fresh(false) {
		p.reportStateLocked(w, nil, slices.Values([]*subscriber{sub}))
	}
	p.signal()
	return sub.ch, unsub, nil
}

// The poller lock serializes cancellation, explicit unsubscribe and delivery.
func (w *watchedPR) unsubscribe(id string) bool {
	sub, ok := w.subs[id]
	if ok {
		delete(w.subs, id)
		sub.stopCancel()
		close(sub.ch)
	}
	return ok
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
		if w.unsubscribe(id) {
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

// FetchNow reuses a full snapshot for two minutes. Otherwise it waits for a
// shared full refresh or returns an error. Canceling one caller does not stop
// the refresh. The returned snapshot is shared and must be treated as read-only.
func (p *Poller) FetchNow(ctx context.Context, key pr.Key) (*api.Snapshot, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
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
	r := w.refresh
	snap := w.lastSnap
	p.mu.Unlock()
	if r == nil {
		return snap, nil
	}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-p.done:
		return nil, errors.New("GitHub scheduler stopped")
	case <-r.done:
		return r.snap, r.err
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
		if w.refresh == nil && len(w.subs) == 0 {
			continue
		}
		at := w.lastPolled.Add(p.cfg.MinPollInterval)
		if w.lastErr != nil {
			at = w.lastPolled.Add(errorTTL)
		} else if w.refresh != nil {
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
	if w == nil || (w.refresh == nil && len(w.subs) == 0) {
		p.mu.Unlock()
		return
	}
	cache := w.cache
	status, canFetchStatus := p.cfg.Fetcher.(interface {
		FetchStatus(context.Context, pr.Key, *api.ResponseCache) (*api.Snapshot, time.Duration, error)
	})
	full := len(w.subs) > 0 || !canFetchStatus || (w.refresh != nil && w.refresh.full)
	w.fetching = true
	p.mu.Unlock()

	fetchCtx, cancel := context.WithTimeout(ctx, 45*time.Second)
	var snap *api.Snapshot
	var retryAfter time.Duration
	var err error
	if full {
		snap, retryAfter, err = p.cfg.Fetcher.FetchPR(fetchCtx, key, cache)
	} else {
		snap, retryAfter, err = status.FetchStatus(fetchCtx, key, cache)
	}
	cancel()

	p.applyPollResult(key, full, snap, retryAfter, err)
}

func (p *Poller) applyPollResult(key pr.Key, full bool, snap *api.Snapshot, retryAfter time.Duration, err error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if retryAfter > 0 {
		p.backoffTill = maxTime(p.backoffTill, time.Now().Add(retryAfter))
	}
	w := p.watches[key]
	if w == nil {
		return
	}
	w.fetching = false
	w.lastPolled = time.Now()
	if err == nil && snap == nil {
		err = errors.New("GitHub fetch returned no snapshot")
	}
	w.lastErr = err
	ciFetched := err == nil && full && !snap.Missing.CI
	prev := w.lastSnap
	if err == nil {
		w.updateSnapshot(snap, full)
	}
	if r := w.refresh; r != nil && (err != nil || full || !r.full) {
		r.err = err
		if err == nil {
			r.snap = w.lastSnap
		}
		close(r.done)
		w.refresh = nil
		p.pending--
	}
	if err != nil {
		p.cfg.Logger.Warn("GitHub poller error", "pr", key.String(), "error", err)
		return
	}
	if onMerged := p.onPRMerged; snap.Merged && !w.mergedNotified && onMerged != nil {
		w.mergedNotified = true
		p.enqueueLocked(func(ctx context.Context) { onMerged(ctx, key) })
	}
	if len(w.subs) == 0 {
		return
	}
	p.reportStateLocked(w, prev, maps.Values(w.subs))
	if full {
		if w.eventSnap != nil {
			p.diffLocked(w, w.eventSnap, ciFetched)
		}
		if ciFetched && snap.HeadSHA != "" {
			p.reportCIResultLocked(w, snap.CheckRuns)
		}
		w.eventSnap = w.lastSnap
	}
}

func (p *Poller) diffLocked(w *watchedPR, prev *api.Snapshot, ciFetched bool) {
	key, snap := w.key, w.lastSnap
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
	var targets []*subscriber
	for _, sub := range w.subs {
		if sub.eventName == eventName {
			targets = append(targets, sub)
		}
	}
	p.publishLocked(w, eventName, data, targets)
}

func (p *Poller) publishLocked(w *watchedPR, eventName string, data map[string]any, targets []*subscriber) []*subscriber {
	now := time.Now().UTC()
	clean, err := normalizedEventData(data)
	if err != nil {
		// Never lose an actionable finding if content conversion fails.
		p.cfg.Logger.Warn("GitHub event content normalization failed", "event", eventName, "error", err)
		clean = data
	}
	ev := mcpevents.Event{
		ID:        uuid.New().String(),
		Name:      eventName,
		Timestamp: now,
		Data:      clean,
	}
	delivered := targets[:0]
	for _, sub := range targets {
		select {
		case sub.ch <- ev:
			sub.delivered++
			sub.lastEventAt = now
			delivered = append(delivered, sub)
		default:
			p.cfg.Logger.Warn("Dropping GitHub MCP event for slow subscriber", "sub", sub.id, "event", eventName)
		}
	}
	p.history.Record(mcpevents.EventLogEntry{
		ID:        ev.ID,
		EventName: eventName,
		Target:    w.key.String(),
		Timestamp: now,
		Delivered: len(delivered),
		Data:      data,
	})
	return delivered
}
