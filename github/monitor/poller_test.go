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

	"github.com/rumpl/gh-events/github/api"
	"github.com/rumpl/gh-events/github/monitor"
	"github.com/rumpl/gh-events/github/pr"
	"github.com/rumpl/gh-events/mcpevents"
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

func TestStateConditionsPerSubscriber(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key, err := pr.New("docker", "go-chat", 89)
		require.NoError(t, err)
		queued := func(position int) *api.Snapshot {
			return &api.Snapshot{
				State: "open", MergeableState: "dirty",
				MergeQueue: &api.MergeQueue{Queued: true, Position: position, State: "QUEUED"},
			}
		}
		fetcher := newFakeFetcher(queued(2))
		p := monitor.New(t.Context(), monitor.Config{Fetcher: fetcher})
		defer p.Close()
		var effects []string
		p.SetOnPRMerged(func(context.Context, pr.Key) { effects = append(effects, "merged") })
		events, unsub, err := p.SubscribeWithOptions(t.Context(), monitor.EventPRState, key, nil, monitor.SubscribeOptions{
			Reported: map[string]bool{monitor.ConditionConflicts: true},
			Save: func(_ context.Context, reported map[string]bool) error {
				if reported[monitor.ConditionMergeQueue] {
					effects = append(effects, "queued")
				} else {
					effects = append(effects, "removed")
				}
				return nil
			},
		})
		require.NoError(t, err)
		defer unsub()
		p.Start()
		fetcher.waitForFetch(t)
		synctest.Wait()
		require.Len(t, events, 1)
		added := (<-events).Data
		assert.Equal(t, true, added["merge_queue"])
		assert.Equal(t, "QUEUED", added["merge_queue_state"])
		assert.Equal(t, 2, added["merge_queue_position"])

		late, stop := mustSubscribe(t, p, monitor.EventPRState, key)
		defer stop()
		require.Len(t, late, 2)
		assert.Equal(t, true, (<-late).Data["merge_conflicts"])
		assert.Equal(t, added, (<-late).Data)

		poll := func(s *api.Snapshot) {
			fetcher.SetSnapshot(s)
			fetcher.waitForFetch(t)
			synctest.Wait()
		}
		poll(queued(1))
		poll(&api.Snapshot{State: "open", MergeableState: "unknown"})
		assert.Empty(t, events)
		assert.Empty(t, late)
		poll(&api.Snapshot{
			State: "open", MergeableState: "clean",
			MergeQueue: &api.MergeQueue{RemovalReason: "Checks failed", RemovedBy: "bot"},
		})
		for _, ch := range []<-chan mcpevents.Event{events, late} {
			require.Len(t, ch, 2)
			assert.Equal(t, false, (<-ch).Data["merge_conflicts"])
			removed := (<-ch).Data
			assert.Equal(t, false, removed["merge_queue"])
			assert.Equal(t, "Checks failed", removed["merge_queue_removal_reason"])
			assert.Equal(t, "bot", removed["merge_queue_removed_by"])
			assert.NotEmpty(t, removed["summary"])
		}
		poll(queued(1))
		poll(&api.Snapshot{State: "closed", Merged: true})
		require.Len(t, events, 3)
		assert.Equal(t, true, (<-events).Data["merge_conflicts"])
		assert.Equal(t, true, (<-events).Data["merge_queue"])
		assert.Equal(t, true, (<-events).Data["merged_via_queue"])
		assert.Equal(t, []string{"queued", "removed", "queued", "merged"}, effects)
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
		full := func(comments, issueComments []int64) *api.Snapshot {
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
			for _, id := range issueComments {
				snap.IssueComments = append(snap.IssueComments, api.Comment{
					ID: id,
				})
			}
			return snap
		}
		fetcher := newFakeFetcher(full([]int64{10, 11}, []int64{20, 21}))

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
			monitor.EventPRComment,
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

		// GitHub briefly fails to return check runs, reviews and both comment streams.
		poll(&api.Snapshot{
			Number:   44,
			State:    "open",
			HeadSHA:  "abc123",
			CIStatus: "unknown",
			Missing: api.MissingParts{
				CI:            true,
				Reviews:       true,
				Comments:      true,
				IssueComments: true,
			},
		})
		assert.Empty(t, received())

		// They come back with one inline comment and one conversation comment posted
		// during the outage: only those two comments are new, not everything that reappeared.
		poll(full([]int64{10, 11, 12}, []int64{20, 21, 22}))
		poll(full([]int64{10, 11, 12}, []int64{20, 21, 22}))
		got := received()
		require.Len(t, got, 2)
		byName := map[string]mcpevents.Event{}
		for _, ev := range got {
			byName[ev.Name] = ev
		}
		require.Contains(t, byName, monitor.EventPRReviewComment)
		assert.EqualValues(t, 12, byName[monitor.EventPRReviewComment].Data["comment_id"])
		require.Contains(t, byName, monitor.EventPRComment)
		assert.EqualValues(t, 22, byName[monitor.EventPRComment].Data["comment_id"])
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
	ch, unsub, err := p.Subscribe(t.Context(), event, key, nil)
	require.NoError(t, err)
	return ch, unsub
}

func TestPollerReportsCIResults(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		key := pr.Key{Owner: "docker", Repo: "go-chat", Number: 89}
		build := api.CheckRun{Name: "build", Status: "queued"}
		lint := api.CheckRun{Name: "lint", Status: "queued", HTMLURL: "https://github.com/docker/go-chat/actions/runs/12"}
		snapshot := func() *api.Snapshot {
			return &api.Snapshot{HeadSHA: "abc123", CheckRuns: []api.CheckRun{build, lint}}
		}
		fetcher := newFakeFetcher(snapshot())
		p := monitor.New(t.Context(), monitor.Config{Fetcher: fetcher})
		defer p.Close()
		events, stop := mustSubscribe(t, p, monitor.EventPRCIResult, key)
		defer stop()
		p.Start()
		fetcher.waitForFetch(t)
		poll := func() {
			fetcher.SetSnapshot(snapshot())
			fetcher.waitForFetch(t)
			synctest.Wait()
		}

		build.Status = "in_progress"
		poll()
		assert.Empty(t, events)

		lint.Status, lint.Conclusion = "completed", "failure"
		poll()
		require.Len(t, events, 1)
		early := (<-events).Data
		assert.Equal(t, "failing", early["phase"])
		assert.Equal(t, monitor.CICounts{Total: 2, Failed: 1, Pending: 1}, early["counts"])
		assert.Equal(t, []monitor.FailedCheck{{Name: "lint", Conclusion: "failure", HTMLURL: lint.HTMLURL}}, early["failed_checks"])

		build.Status, build.Conclusion = "completed", "success"
		poll()
		require.Len(t, events, 1)
		done := (<-events).Data
		assert.Equal(t, "completed", done["phase"])
		assert.Equal(t, "failure", done["result"])
		assert.Equal(t, monitor.CICounts{Total: 2, Passed: 1, Failed: 1}, done["counts"])
	})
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

func TestPollerEmitsHeadCommitTransitions(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		key := pr.Key{
			Owner:  "docker",
			Repo:   "sluck",
			Number: 71,
		}
		snapshot := func(sha string) *api.Snapshot {
			return &api.Snapshot{
				Number:  71,
				State:   "open",
				HTMLURL: "https://github.com/docker/sluck/pull/71",
				HeadSHA: sha,
				HeadRef: "feat/events",
			}
		}
		fetcher := newFakeFetcher(snapshot("aaa111"))
		poller := monitor.New(t.Context(), monitor.Config{
			Fetcher: fetcher,
		})
		events, unsub := mustSubscribe(t, poller, monitor.EventPRHeadCommit, key)
		defer unsub()
		poller.Start()
		defer poller.Close()

		// Baseline and unchanged poll stay quiet.
		fetcher.waitForFetch(t)
		synctest.Wait()
		assert.Empty(t, events)
		fetcher.waitForFetch(t)
		synctest.Wait()
		assert.Empty(t, events)

		for _, step := range []struct{ prev, next string }{
			{"aaa111", "bbb222"},
			{"bbb222", "ccc333"},
		} {
			fetcher.SetSnapshot(snapshot(step.next))
			fetcher.waitForFetch(t)
			synctest.Wait()
			require.Len(t, events, 1)
			ev := <-events
			assert.Equal(t, monitor.EventPRHeadCommit, ev.Name)
			assert.Equal(t, step.next, ev.Data["head_sha"])
			assert.Equal(t, step.prev, ev.Data["previous_head_sha"])
			assert.Equal(t, "feat/events", ev.Data["head_ref"])
			assert.Equal(t, "https://github.com/docker/sluck/pull/71", ev.Data["pr_url"])

			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, events, "unchanged head commit must not repeat")
		}
	})
}

func TestPollerEmitsGeneralPRCommentsSeparatelyFromReviewComments(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		key := pr.Key{
			Owner:  "docker",
			Repo:   "sluck",
			Number: 72,
		}
		fetcher := newFakeFetcher(&api.Snapshot{
			Number:  72,
			State:   "open",
			HTMLURL: "https://github.com/docker/sluck/pull/72",
			Comments: []api.Comment{
				{ID: 10, User: "alice", Path: "main.go", Body: "inline baseline"},
			},
			IssueComments: []api.Comment{
				{ID: 20, User: "bob", Body: "conversation baseline"},
			},
		})
		poller := monitor.New(t.Context(), monitor.Config{
			Fetcher: fetcher,
		})
		commentEvents, unsubComment := mustSubscribe(t, poller, monitor.EventPRComment, key)
		defer unsubComment()
		reviewCommentEvents, unsubReview := mustSubscribe(t, poller, monitor.EventPRReviewComment, key)
		defer unsubReview()
		poller.Start()
		defer poller.Close()

		// Baseline and unchanged poll stay quiet.
		fetcher.waitForFetch(t)
		synctest.Wait()
		assert.Empty(t, commentEvents)
		assert.Empty(t, reviewCommentEvents)

		// New general conversation comment emits only github.pr.comment (with normalized body).
		fetcher.SetSnapshot(&api.Snapshot{
			Number:  72,
			State:   "open",
			HTMLURL: "https://github.com/docker/sluck/pull/72",
			Comments: []api.Comment{
				{ID: 10, User: "alice", Path: "main.go", Body: "inline baseline"},
			},
			IssueComments: []api.Comment{
				{ID: 20, User: "bob", Body: "conversation baseline"},
				{ID: 21, User: "carol", Body: "<details><summary>Note</summary>Please rebase</details>"},
			},
		})
		fetcher.waitForFetch(t)
		synctest.Wait()
		require.Len(t, commentEvents, 1)
		assert.Empty(t, reviewCommentEvents)
		ev := <-commentEvents
		assert.Equal(t, monitor.EventPRComment, ev.Name)
		assert.EqualValues(t, 21, ev.Data["comment_id"])
		assert.Equal(t, "carol", ev.Data["user"])
		assert.Contains(t, ev.Data["body"], "Please rebase")
		assert.NotContains(t, ev.Data["body"], "<details>")
		assert.NotContains(t, ev.Data, "path")

		// Unchanged poll must not repeat.
		fetcher.waitForFetch(t)
		synctest.Wait()
		assert.Empty(t, commentEvents)
		assert.Empty(t, reviewCommentEvents)

		// New inline review comment emits only github.pr.review_comment.
		fetcher.SetSnapshot(&api.Snapshot{
			Number:  72,
			State:   "open",
			HTMLURL: "https://github.com/docker/sluck/pull/72",
			Comments: []api.Comment{
				{ID: 10, User: "alice", Path: "main.go", Body: "inline baseline"},
				{ID: 11, User: "alice", Path: "main.go", Body: "nit"},
			},
			IssueComments: []api.Comment{
				{ID: 20, User: "bob", Body: "conversation baseline"},
				{ID: 21, User: "carol", Body: "<details><summary>Note</summary>Please rebase</details>"},
			},
		})
		fetcher.waitForFetch(t)
		synctest.Wait()
		assert.Empty(t, commentEvents)
		require.Len(t, reviewCommentEvents, 1)
		revEv := <-reviewCommentEvents
		assert.EqualValues(t, 11, revEv.Data["comment_id"])
		assert.Equal(t, "main.go", revEv.Data["path"])
	})
}

func TestPollerEmitsMergeStatusTransitions(t *testing.T) {
	t.Parallel()

	boolPtr := func(v bool) *bool { return &v }

	t.Run("clean behind dirty unknown clean", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			key := pr.Key{
				Owner:  "docker",
				Repo:   "sluck",
				Number: 73,
			}
			snapshot := func(mergeable *bool, state string) *api.Snapshot {
				return &api.Snapshot{
					Number:         73,
					State:          "open",
					HTMLURL:        "https://github.com/docker/sluck/pull/73",
					HeadSHA:        "abc123",
					Mergeable:      mergeable,
					MergeableState: state,
				}
			}
			fetcher := newFakeFetcher(snapshot(boolPtr(true), "clean"))
			poller := monitor.New(t.Context(), monitor.Config{
				Fetcher: fetcher,
			})
			mergeEvents, unsubMerge := mustSubscribe(t, poller, monitor.EventPRMergeStatus, key)
			defer unsubMerge()
			stateEvents, unsubState := mustSubscribe(t, poller, monitor.EventPRState, key)
			defer unsubState()
			poller.Start()
			defer poller.Close()

			// Baseline and unchanged poll stay quiet.
			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, mergeEvents)
			assert.Empty(t, stateEvents)
			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, mergeEvents)

			steps := []struct {
				mergeable     *bool
				state         string
				prevMergeable any
				wantMergeable any
				prevState     string
				expectPRState bool
			}{
				{boolPtr(true), "behind", true, true, "clean", false},
				{boolPtr(false), "dirty", true, false, "behind", true},
				{nil, "unknown", false, nil, "dirty", false},
				{boolPtr(true), "clean", nil, true, "unknown", true},
			}
			for _, step := range steps {
				fetcher.SetSnapshot(snapshot(step.mergeable, step.state))
				fetcher.waitForFetch(t)
				synctest.Wait()

				require.Len(t, mergeEvents, 1)
				ev := <-mergeEvents
				assert.Equal(t, monitor.EventPRMergeStatus, ev.Name)
				assert.Equal(t, step.state, ev.Data["mergeable_state"])
				assert.Equal(t, step.prevState, ev.Data["previous_mergeable_state"])
				assert.Equal(t, step.wantMergeable, ev.Data["mergeable"])
				assert.Equal(t, step.prevMergeable, ev.Data["previous_mergeable"])
				assert.Equal(t, "abc123", ev.Data["head_sha"])

				if step.expectPRState {
					require.Len(t, stateEvents, 1)
					stEv := <-stateEvents
					assert.Equal(t, step.state, stEv.Data["mergeable_state"])
					assert.Equal(t, step.state == "dirty", stEv.Data["merge_conflicts"])
				} else {
					assert.Empty(t, stateEvents)
				}

				// Unchanged poll must not repeat.
				fetcher.waitForFetch(t)
				synctest.Wait()
				assert.Empty(t, mergeEvents)
				assert.Empty(t, stateEvents)
			}
		})
	})

	t.Run("startup unknown to dirty reports the first known conflict", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			key := pr.Key{
				Owner:  "docker",
				Repo:   "sluck",
				Number: 74,
			}
			fetcher := newFakeFetcher(&api.Snapshot{
				Number:         74,
				State:          "open",
				HTMLURL:        "https://github.com/docker/sluck/pull/74",
				HeadSHA:        "abc123",
				MergeableState: "unknown",
			})
			poller := monitor.New(t.Context(), monitor.Config{
				Fetcher: fetcher,
			})
			mergeEvents, unsubMerge := mustSubscribe(t, poller, monitor.EventPRMergeStatus, key)
			defer unsubMerge()
			stateEvents, unsubState := mustSubscribe(t, poller, monitor.EventPRState, key)
			defer unsubState()
			poller.Start()
			defer poller.Close()

			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, mergeEvents)
			assert.Empty(t, stateEvents)

			fetcher.SetSnapshot(&api.Snapshot{
				Number:         74,
				State:          "open",
				HTMLURL:        "https://github.com/docker/sluck/pull/74",
				HeadSHA:        "abc123",
				Mergeable:      boolPtr(false),
				MergeableState: "dirty",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			require.Len(t, mergeEvents, 1)
			ev := <-mergeEvents
			assert.Equal(t, "unknown", ev.Data["previous_mergeable_state"])
			assert.Equal(t, "dirty", ev.Data["mergeable_state"])
			assert.Nil(t, ev.Data["previous_mergeable"])
			assert.Equal(t, false, ev.Data["mergeable"])
			require.Len(t, stateEvents, 1)
			assert.Equal(t, true, (<-stateEvents).Data["merge_conflicts"])
		})
	})

	t.Run("mergeable boolean flip without mergeable_state change", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			key := pr.Key{
				Owner:  "docker",
				Repo:   "sluck",
				Number: 75,
			}
			fetcher := newFakeFetcher(&api.Snapshot{
				Number:         75,
				State:          "open",
				Draft:          true,
				HTMLURL:        "https://github.com/docker/sluck/pull/75",
				HeadSHA:        "abc123",
				Mergeable:      boolPtr(true),
				MergeableState: "draft",
			})
			poller := monitor.New(t.Context(), monitor.Config{
				Fetcher: fetcher,
			})
			mergeEvents, unsubMerge := mustSubscribe(t, poller, monitor.EventPRMergeStatus, key)
			defer unsubMerge()
			poller.Start()
			defer poller.Close()

			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, mergeEvents)

			fetcher.SetSnapshot(&api.Snapshot{
				Number:         75,
				State:          "open",
				Draft:          true,
				HTMLURL:        "https://github.com/docker/sluck/pull/75",
				HeadSHA:        "abc123",
				Mergeable:      boolPtr(false),
				MergeableState: "draft",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			require.Len(t, mergeEvents, 1)
			ev := <-mergeEvents
			assert.Equal(t, true, ev.Data["previous_mergeable"])
			assert.Equal(t, false, ev.Data["mergeable"])
			assert.Equal(t, "draft", ev.Data["mergeable_state"])

			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, mergeEvents)
		})
	})

	t.Run("warm cache clean then unknown baseline then dirty", func(t *testing.T) {
		t.Parallel()
		synctest.Test(t, func(t *testing.T) {
			ctx := t.Context()
			key := pr.Key{
				Owner:  "docker",
				Repo:   "sluck",
				Number: 76,
			}
			fetcher := newFakeFetcher(&api.Snapshot{
				Number:         76,
				Title:          "Warm cache conflict",
				State:          "open",
				HTMLURL:        "https://github.com/docker/sluck/pull/76",
				HeadSHA:        "abc123",
				Mergeable:      boolPtr(true),
				MergeableState: "clean",
			})
			poller := monitor.New(ctx, monitor.Config{
				Fetcher:         fetcher,
				MinPollInterval: 30 * time.Second,
				RequestSpacing:  1500 * time.Millisecond,
			})
			poller.Start()
			defer poller.Close()

			// Tool-only fetch records "clean" before any subscription exists.
			snap, err := poller.FetchNow(ctx, key)
			require.NoError(t, err)
			assert.Equal(t, "clean", snap.MergeableState)
			fetcher.waitForFetch(t)
			synctest.Wait()

			// Subscribe while GitHub transiently reports "unknown" on the baseline poll.
			fetcher.SetSnapshot(&api.Snapshot{
				Number:         76,
				Title:          "Warm cache conflict",
				State:          "open",
				HTMLURL:        "https://github.com/docker/sluck/pull/76",
				HeadSHA:        "abc123",
				MergeableState: "unknown",
			})
			stateEvents, unsubState := mustSubscribe(t, poller, monitor.EventPRState, key)
			defer unsubState()
			mergeEvents, unsubMerge := mustSubscribe(t, poller, monitor.EventPRMergeStatus, key)
			defer unsubMerge()

			fetcher.waitForFetch(t)
			synctest.Wait()
			assert.Empty(t, stateEvents)
			assert.Empty(t, mergeEvents)

			// Real merge conflict ("dirty") must notify both github.pr.state (using
			// the remembered "clean" state) and github.pr.merge_status (from raw "unknown").
			fetcher.SetSnapshot(&api.Snapshot{
				Number:         76,
				Title:          "Warm cache conflict",
				State:          "open",
				HTMLURL:        "https://github.com/docker/sluck/pull/76",
				HeadSHA:        "abc123",
				Mergeable:      boolPtr(false),
				MergeableState: "dirty",
			})
			fetcher.waitForFetch(t)
			synctest.Wait()

			require.Len(t, stateEvents, 1)
			stEv := <-stateEvents
			assert.Equal(t, "dirty", stEv.Data["mergeable_state"])

			require.Len(t, mergeEvents, 1)
			mEv := <-mergeEvents
			assert.Equal(t, "unknown", mEv.Data["previous_mergeable_state"])
			assert.Equal(t, "dirty", mEv.Data["mergeable_state"])
			assert.Nil(t, mEv.Data["previous_mergeable"])
			assert.Equal(t, false, mEv.Data["mergeable"])
		})
	})
}
