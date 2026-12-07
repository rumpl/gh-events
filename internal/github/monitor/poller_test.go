package monitor_test

import (
	"context"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rumpl/gh-events/internal/github/api"
	"github.com/rumpl/gh-events/internal/github/monitor"
	"github.com/rumpl/gh-events/internal/github/pr"
	"github.com/rumpl/gh-events/internal/mcpevents"
)

type fakeFetcher struct {
	mu      sync.Mutex
	snap    *api.Snapshot
	calls   atomic.Int32
	etagSeq int
	fetched chan struct{}
	polled  []pr.Key
}

func newFakeFetcher(initial *api.Snapshot) *fakeFetcher {
	return &fakeFetcher{
		snap:    initial,
		fetched: make(chan struct{}, 64),
	}
}

func (f *fakeFetcher) SetSnapshot(s *api.Snapshot) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.snap = s
	f.etagSeq++
}

func (f *fakeFetcher) FetchPR(_ context.Context, key pr.Key, _ *api.ResponseCache) (*api.Snapshot, time.Duration, error) {
	f.calls.Add(1)
	f.mu.Lock()
	copySnap := *f.snap
	f.polled = append(f.polled, key)
	f.mu.Unlock()
	if f.fetched != nil {
		select {
		case f.fetched <- struct{}{}:
		default:
		}
	}
	return &copySnap, 0, nil
}

func (f *fakeFetcher) waitForFetch(t *testing.T) {
	t.Helper()
	select {
	case <-f.fetched:
	case <-time.After(time.Minute):
		require.Fail(t, "timed out waiting for poller fetch")
	}
}

func TestPollerIgnoresMergeableStateFlicker(t *testing.T) {
	t.Parallel()

	t.Run("flicker and conflict", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			fetcher := newFakeFetcher(&api.Snapshot{
				Number:         42,
				Title:          "Flicker test",
				State:          "open",
				Merged:         false,
				MergeableState: "blocked",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/42",
			})

			poller := monitor.New(ctx, monitor.Config{
				Fetcher:         fetcher,
				MinPollInterval: 30 * time.Second,
				RequestSpacing:  1500 * time.Millisecond,
			})
			poller.Start()
			defer poller.Close()

			evCh, unsub := mustSubscribe(t, poller, monitor.EventPRState, pr.Key{
				Owner:  "docker",
				Repo:   "sandboxes",
				Number: 42,
			})
			defer unsub()

			fetcher.waitForFetch(t)
			synctest.Wait()

			// Simulate transient GitHub "unknown" -> "blocked" flicker.
			fetcher.SetSnapshot(&api.Snapshot{
				Number:         42,
				Title:          "Flicker test",
				State:          "open",
				Merged:         false,
				MergeableState: "unknown",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/42",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			fetcher.SetSnapshot(&api.Snapshot{
				Number:         42,
				Title:          "Flicker test",
				State:          "open",
				Merged:         false,
				MergeableState: "blocked",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/42",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			select {
			case ev := <-evCh:
				require.Failf(t, "unexpected event on blocked->unknown->blocked flicker", "%+v", ev)
			default:
			}

			// Real merge conflict ("dirty") MUST emit once.
			fetcher.SetSnapshot(&api.Snapshot{
				Number:         42,
				Title:          "Flicker test",
				State:          "open",
				Merged:         false,
				MergeableState: "dirty",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/42",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			select {
			case ev := <-evCh:
				assert.Equal(t, "dirty", ev.Data["mergeable_state"])
			default:
				require.Fail(t, "expected merge conflict event")
			}

			// Subsequent dirty -> unknown -> dirty flicker must NOT re-emit.
			fetcher.SetSnapshot(&api.Snapshot{
				Number:         42,
				Title:          "Flicker test",
				State:          "open",
				Merged:         false,
				MergeableState: "unknown",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/42",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			fetcher.SetSnapshot(&api.Snapshot{
				Number:         42,
				Title:          "Flicker test",
				State:          "open",
				Merged:         false,
				MergeableState: "dirty",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/42",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			select {
			case ev := <-evCh:
				require.Failf(t, "unexpected duplicate event on dirty->unknown->dirty flicker", "%+v", ev)
			default:
			}
		})
	})

	t.Run("startup unknown baseline to dirty", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			fetcher := newFakeFetcher(&api.Snapshot{
				Number:         43,
				Title:          "Startup unknown baseline",
				State:          "open",
				Merged:         false,
				MergeableState: "unknown",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/43",
			})

			poller := monitor.New(ctx, monitor.Config{
				Fetcher:         fetcher,
				MinPollInterval: 30 * time.Second,
				RequestSpacing:  1500 * time.Millisecond,
			})
			poller.Start()
			defer poller.Close()

			evCh, unsub := mustSubscribe(t, poller, monitor.EventPRState, pr.Key{
				Owner:  "docker",
				Repo:   "sandboxes",
				Number: 43,
			})
			defer unsub()

			fetcher.waitForFetch(t)
			synctest.Wait()

			fetcher.SetSnapshot(&api.Snapshot{
				Number:         43,
				Title:          "Startup unknown baseline",
				State:          "open",
				Merged:         false,
				MergeableState: "dirty",
				HTMLURL:        "https://github.com/docker/sandboxes/pull/43",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			select {
			case ev := <-evCh:
				require.Failf(t, "unexpected event on initial unknown->dirty baseline", "%+v", ev)
			default:
			}
		})
	})
}

func TestPollerDoesNotReplayEventsAfterATransientFetchFailure(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		key := pr.Key{
			Owner:  "docker",
			Repo:   "sandboxes",
			Number: 44,
		}
		full := func(comments ...int64) *api.Snapshot {
			snap := &api.Snapshot{
				Number:    44,
				State:     "open",
				HeadSHA:   "abc123",
				CIStatus:  "success",
				CISummary: "all 2 checks passed",
				Reviews: []api.Review{
					{
						ID:    1,
						State: "APPROVED",
					},
				},
			}
			for _, id := range comments {
				snap.Comments = append(snap.Comments, api.Comment{
					ID: id,
				})
			}
			return snap
		}
		fetcher := newFakeFetcher(full(10, 11))

		poller := monitor.New(ctx, monitor.Config{
			Fetcher:         fetcher,
			MinPollInterval: 30 * time.Second,
			RequestSpacing:  1500 * time.Millisecond,
		})
		poller.Start()
		defer poller.Close()

		var (
			eventsMu sync.Mutex
			events   []mcpevents.Event
		)
		received := func() []mcpevents.Event {
			eventsMu.Lock()
			defer eventsMu.Unlock()
			return slices.Clone(events)
		}
		for _, name := range []string{
			monitor.EventPRCIStatus,
			monitor.EventPRReview,
			monitor.EventPRReviewComment,
		} {
			evCh, unsub := mustSubscribe(t, poller, name, key)
			defer unsub()
			go func() {
				for ev := range evCh {
					eventsMu.Lock()
					events = append(events, ev)
					eventsMu.Unlock()
				}
			}()
		}
		poll := func(snap *api.Snapshot) {
			fetcher.SetSnapshot(snap)
			fetcher.waitForFetch(t)
			synctest.Wait()
		}

		fetcher.waitForFetch(t)
		synctest.Wait()

		// GitHub briefly fails to return check runs, reviews and comments.
		poll(&api.Snapshot{
			Number:   44,
			State:    "open",
			HeadSHA:  "abc123",
			CIStatus: "unknown",
			Missing: api.MissingParts{
				CI:       true,
				Reviews:  true,
				Comments: true,
			},
		})
		assert.Empty(t, received())

		// They come back with one comment posted during the outage: only that
		// comment is new, not everything that reappeared.
		poll(full(10, 11, 12))
		poll(full(10, 11, 12))
		got := received()
		require.Len(t, got, 1)
		assert.Equal(t, monitor.EventPRReviewComment, got[0].Name)
		assert.EqualValues(t, 12, got[0].Data["comment_id"])
	})
}

func TestPollerGivesEveryWatchedPRItsTurn(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		fetcher := newFakeFetcher(&api.Snapshot{
			State: "open",
		})
		poller := monitor.New(t.Context(), monitor.Config{
			Fetcher:         fetcher,
			MinPollInterval: 30 * time.Second,
			RequestSpacing:  1500 * time.Millisecond,
		})
		poller.Start()
		defer poller.Close()

		const watched = 3
		for number := 1; number <= watched; number++ {
			_, unsub := mustSubscribe(t, poller, monitor.EventPRState, pr.Key{
				Owner:  "docker",
				Repo:   "sandboxes",
				Number: number,
			})
			defer unsub()
		}

		const rounds = 4
		for range watched * rounds {
			fetcher.waitForFetch(t)
			synctest.Wait()
		}

		fetcher.mu.Lock()
		polled := slices.Clone(fetcher.polled)
		fetcher.mu.Unlock()
		require.Len(t, polled, watched*rounds)
		// Each round polls every PR exactly once.
		for round := range rounds {
			seen := make(map[int]bool)
			for _, key := range polled[round*watched : (round+1)*watched] {
				seen[key.Number] = true
			}
			assert.Len(t, seen, watched, "round %d polled %v", round, polled[round*watched:(round+1)*watched])
		}
	})
}

func mustSubscribe(t *testing.T, p *monitor.Poller, event string, key pr.Key) (<-chan mcpevents.Event, func()) {
	t.Helper()
	ch, unsub, err := p.Subscribe(event, key, nil)
	require.NoError(t, err)
	return ch, unsub
}

func TestPollerFollowsCheckExecutionTransitions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		key := pr.Key{
			Owner:  "docker",
			Repo:   "sluck",
			Number: 7,
		}
		snapshot := func(status, conclusion string) *api.Snapshot {
			ci := status
			if status == "completed" {
				ci = conclusion
			}
			return &api.Snapshot{
				Number:   7,
				State:    "open",
				HeadSHA:  "abc123",
				CIStatus: ci,
				HTMLURL:  "https://github.com/docker/sluck/pull/7",
				CheckRuns: []api.CheckRun{
					{
						ID:         12,
						Name:       "build",
						Status:     status,
						Conclusion: conclusion,
						HTMLURL:    "https://github.com/docker/sluck/actions/runs/12",
					},
				},
			}
		}
		fetcher := newFakeFetcher(snapshot("queued", ""))
		poller := monitor.New(t.Context(), monitor.Config{
			Fetcher: fetcher,
		})
		events, unsub := mustSubscribe(t, poller, monitor.EventPRCIStatus, key)
		defer unsub()
		poller.Start()
		defer poller.Close()
		fetcher.waitForFetch(t)
		synctest.Wait()
		assert.Empty(t, events, "initial queued snapshot is only a baseline")
		for _, state := range []struct{ status, conclusion string }{
			{
				"in_progress",
				"",
			},
			{
				"queued",
				"",
			},
			{
				"completed",
				"failure",
			},
			{
				"queued",
				"",
			},
			{
				"pending",
				"",
			},
			{
				"completed",
				"success",
			},
			{
				"queued",
				"",
			},
		} {
			snap := snapshot(state.status, state.conclusion)
			fetcher.SetSnapshot(snap)
			fetcher.waitForFetch(t)
			synctest.Wait()
			require.Len(t, events, 1)
			ev := <-events
			assert.Equal(t, snap.CIStatus, ev.Data["ci_status"])
			assert.Equal(t, snap.CheckRuns, ev.Data["check_runs"])
			assert.Equal(t, snap.HTMLURL, ev.Data["pr_url"])
			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, events, "unchanged check status must not repeat")
		}
	})
}
