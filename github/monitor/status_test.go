package monitor

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/rumpl/gh-events/github/api"
	"github.com/rumpl/gh-events/github/pr"
)

type statusFetcher struct {
	mu     sync.Mutex
	calls  int
	active int
	peak   int
	snap   api.Snapshot
}

func (f *statusFetcher) FetchPR(ctx context.Context, _ pr.Key, _ *api.ResponseCache) (*api.Snapshot, time.Duration, error) {
	f.calls++
	f.active++
	f.peak = max(f.peak, f.active)
	select {
	case <-ctx.Done():
		f.active--
		return nil, 0, ctx.Err()
	case <-time.After(time.Second):
	}
	f.active--
	f.mu.Lock()
	snap := f.snap
	f.mu.Unlock()
	return &snap, 0, nil
}

func TestSharedStatusDemandAndFollow(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &statusFetcher{
			snap: api.Snapshot{
				State:          "open",
				Draft:          true,
				Title:          "Add configuration",
				CreatedAt:      "2026-01-02T03:04:05Z",
				MergeableState: "dirty",
				MergeQueue:     &api.MergeQueue{Queued: true, Position: 3},
			},
		}
		p := New(t.Context(), Config{
			Fetcher:         f,
			RequestSpacing:  time.Second,
			MinPollInterval: 30 * time.Second,
		})
		p.Start()
		defer p.Close()
		key := pr.Key{
			Owner:  "Docker",
			Repo:   "Go-Chat",
			Number: 7,
		}
		require.Equal(t, "loading", p.Statuses([]pr.Key{
			key,
		})[0].State)
		var wg sync.WaitGroup
		for range 8 {
			wg.Go(func() { _, err := p.FetchNow(t.Context(), key); require.NoError(t, err) })
		}
		wg.Wait()
		require.Equal(t, 1, f.calls)
		require.Equal(t, Status{
			URL: "https://github.com/docker/go-chat/pull/7", State: "draft",
			Title: "Add configuration", OpenedAt: "2026-01-02T03:04:05Z",
			Conflicts: true, MergeQueue: true, MergeQueuePosition: 3,
		}, p.Statuses([]pr.Key{key})[0])
		streamCtx, cancel := context.WithCancel(t.Context())
		defer cancel()
		_, unsub, err := p.Subscribe(streamCtx, EventPRState, key, nil)
		require.NoError(t, err)
		defer unsub()
		synctest.Wait()
		f.mu.Lock()
		f.snap = api.Snapshot{
			State:  "closed",
			Merged: true,
			Draft:  true,
		}
		f.mu.Unlock()
		time.Sleep(32 * time.Second)
		synctest.Wait()
		require.Equal(t, "merged", p.Statuses([]pr.Key{
			key,
		})[0].State)
		require.Equal(t, 1, f.peak)
		cancel()
		synctest.Wait()
		require.Empty(t, p.ListSubscriptions())
	})
}

func TestStatusCacheLifetimeAndQueueBound(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &statusFetcher{
			snap: api.Snapshot{
				State: "open",
			},
		}
		p := New(t.Context(), Config{
			Fetcher:        f,
			RequestSpacing: time.Second,
		})
		p.Start()
		defer p.Close()
		key := pr.Key{
			Owner:  "docker",
			Repo:   "sluck",
			Number: 1,
		}
		p.Statuses([]pr.Key{
			key,
		})
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, "open", p.Statuses([]pr.Key{
			key,
		})[0].State)
		require.Equal(t, 1, f.calls)
		time.Sleep(statusTTL)
		require.Equal(t, "open", p.Statuses([]pr.Key{key})[0].State)
		time.Sleep(2 * time.Second)
		synctest.Wait()
		require.Equal(t, 2, f.calls)
		p.mu.Lock()
		for i := 2; i < 66; i++ {
			_, err := p.demandLocked(pr.Key{
				Owner:  "docker",
				Repo:   "sluck",
				Number: i,
			}, false)
			require.NoError(t, err)
		}
		_, err := p.demandLocked(pr.Key{
			Owner:  "docker",
			Repo:   "sluck",
			Number: 100,
		}, false)
		p.mu.Unlock()
		require.Error(t, err)
	})
}

func TestPollerOnPRMergedCallback(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := &statusFetcher{
			snap: api.Snapshot{
				State:  "closed",
				Merged: false,
			},
		}
		p := New(t.Context(), Config{
			Fetcher:         f,
			RequestSpacing:  time.Second,
			MinPollInterval: 30 * time.Second,
		})
		p.Start()
		defer p.Close()

		var mergedKeys []pr.Key
		var mu sync.Mutex
		p.SetOnPRMerged(func(_ context.Context, key pr.Key) {
			mu.Lock()
			mergedKeys = append(mergedKeys, key)
			mu.Unlock()
		})

		closedKey, err := pr.New("Docker", "Sluck", 10)
		require.NoError(t, err)
		p.Statuses([]pr.Key{
			closedKey,
		})
		time.Sleep(2 * time.Second)
		synctest.Wait()

		mu.Lock()
		require.Empty(t, mergedKeys)
		mu.Unlock()

		f.mu.Lock()
		f.snap = api.Snapshot{
			State:  "closed",
			Merged: true,
		}
		f.mu.Unlock()

		mergedKey, err := pr.New("Docker", "Sluck", 11)
		require.NoError(t, err)
		p.Statuses([]pr.Key{
			mergedKey,
		})
		time.Sleep(2 * time.Second)
		synctest.Wait()

		mu.Lock()
		require.Equal(t, []pr.Key{
			{
				Owner:  "docker",
				Repo:   "sluck",
				Number: 11,
			},
		}, mergedKeys)
		mu.Unlock()
	})
}

func TestPollerOnPRMergedAsyncAndClose(t *testing.T) {
	ctx := t.Context()
	f := &statusFetcher{
		snap: api.Snapshot{
			State:  "closed",
			Merged: true,
		},
	}
	p := New(ctx, Config{
		Fetcher:         f,
		RequestSpacing:  time.Millisecond,
		MinPollInterval: time.Millisecond,
	})
	p.Start()

	started := make(chan pr.Key, 4)
	release := make(chan struct{})
	callbackDone := make(chan struct{})
	var calls int
	var mu sync.Mutex

	p.SetOnPRMerged(func(cbCtx context.Context, key pr.Key) {
		mu.Lock()
		calls++
		mu.Unlock()
		started <- key
		select {
		case <-release:
		case <-cbCtx.Done():
		}
		close(callbackDone)
	})

	mergedKey := pr.Key{
		Owner:  "docker",
		Repo:   "sluck",
		Number: 11,
	}
	p.Statuses([]pr.Key{
		mergedKey,
	})

	select {
	case got := <-started:
		require.Equal(t, mergedKey, got)
	case <-time.After(3 * time.Second):
		t.Fatal("expected async onPRMerged callback to start")
	}

	// While onPRMerged is still blocked, FetchNow for another PR must not block.
	otherKey := pr.Key{
		Owner:  "docker",
		Repo:   "sluck",
		Number: 12,
	}
	f.mu.Lock()
	f.snap = api.Snapshot{
		State:  "open",
		Merged: false,
	}
	f.mu.Unlock()

	fetchCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	snap, err := p.FetchNow(fetchCtx, otherKey)
	require.NoError(t, err)
	require.Equal(t, "open", snap.State)

	// Re-polling the already-merged PR must not trigger onPRMerged a second time.
	f.mu.Lock()
	f.snap = api.Snapshot{
		State:  "closed",
		Merged: true,
	}
	f.mu.Unlock()
	_, err = p.FetchNow(fetchCtx, mergedKey)
	require.NoError(t, err)
	mu.Lock()
	require.Equal(t, 1, calls)
	mu.Unlock()

	// Close() cancels the callback context and waits for the in-flight callback to exit.
	closed := make(chan struct{})
	go func() {
		p.Close()
		close(closed)
	}()

	select {
	case <-callbackDone:
	case <-time.After(3 * time.Second):
		t.Fatal("expected Close() to cancel in-flight onPRMerged callback")
	}
	select {
	case <-closed:
	case <-time.After(3 * time.Second):
		t.Fatal("expected Close() to return after callback completed")
	}
}
