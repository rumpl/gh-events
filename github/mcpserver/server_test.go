package mcpserver_test

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rumpl/gh-events/github/api"
	"github.com/rumpl/gh-events/github/mcpserver"
	"github.com/rumpl/gh-events/github/monitor"
	"github.com/rumpl/gh-events/github/pr"
	"github.com/rumpl/gh-events/mcpevents"
)

type fakeFetcher struct {
	mu      sync.Mutex
	snap    *api.Snapshot
	calls   atomic.Int32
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

func (f *fakeFetcher) waitForFetch(t *testing.T, timeout time.Duration) {
	t.Helper()
	select {
	case <-f.fetched:
	case <-time.After(timeout):
		require.Fail(t, "timed out waiting for poller fetch")
	}
}

func rpcCall(t *testing.T, ctx context.Context, url string, id int, method string, params any) map[string]any {
	t.Helper()
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  method,
	}
	if params != nil {
		payload["params"] = params
	}
	raw, err := json.Marshal(payload)
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	require.Equal(t, http.StatusOK, resp.StatusCode)

	var out map[string]any
	require.NoError(t, json.NewDecoder(resp.Body).Decode(&out))
	return out
}

type sseNotification struct {
	Method string         `json:"method"`
	Params map[string]any `json:"params"`
}

func openEventStream(t *testing.T, ctx context.Context, url string, id int, eventName string, args map[string]any) <-chan sseNotification {
	t.Helper()
	raw, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"method":  "events/stream",
		"params": map[string]any{
			"name":      eventName,
			"arguments": args,
		},
	})
	require.NoError(t, err)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(raw))
	require.NoError(t, err)
	req.Header.Set("Content-Type", "application/json")

	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode)
	require.Equal(t, "text/event-stream", resp.Header.Get("Content-Type"))

	ch := make(chan sseNotification, 16)
	go func() {
		defer close(ch)
		defer func() { _ = resp.Body.Close() }()
		scanner := bufio.NewScanner(resp.Body)
		for scanner.Scan() {
			line := scanner.Text()
			if !strings.HasPrefix(line, "data: ") {
				continue
			}
			var n sseNotification
			if json.Unmarshal([]byte(strings.TrimPrefix(line, "data: ")), &n) == nil {
				ch <- n
			}
		}
	}()
	return ch
}

func TestGitHubEventsMCPServerEndToEnd(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	mergeable := true
	fetcher := newFakeFetcher(&api.Snapshot{
		Number:         89,
		Title:          "Update Go deps",
		State:          "open",
		Merged:         false,
		Mergeable:      &mergeable,
		MergeableState: "clean",
		HTMLURL:        "https://github.com/docker/go-chat/pull/89",
		HeadSHA:        "abc123",
		HeadRef:        "deps/go",
		CIStatus:       "pending",
		Reviews: []api.Review{
			{
				ID:    1,
				User:  "alice",
				State: "COMMENTED",
				Body:  "<details><summary>Summary</summary>Looks good</details>",
			},
		},
		IssueComments: []api.Comment{
			{
				ID:   10,
				User: "bob",
				Body: "<details><summary>Context</summary>Initial note</details>",
			},
		},
	})

	poller := monitor.New(ctx, monitor.Config{
		RequestSpacing:  20 * time.Millisecond,
		MinPollInterval: 40 * time.Millisecond,
		Fetcher:         fetcher,
	})
	poller.Start()
	defer poller.Close()

	srv, err := mcpserver.Listen("", poller)
	require.NoError(t, err)
	type listenerID struct{}
	srv.SetStreamGuard(func(r *http.Request, _ string, _ map[string]any) (context.Context, func(), func(), error) {
		return context.WithValue(r.Context(), listenerID{}, "listener"), func() {}, func() {}, nil
	})
	srv.SetSubscribeOptions(func(ctx context.Context, event string, key pr.Key) (monitor.SubscribeOptions, error) {
		if event == monitor.EventPRState && ctx.Value(listenerID{}) == "listener" && key.Number == 89 {
			return monitor.SubscribeOptions{Reported: map[string]bool{monitor.ConditionConflicts: true}}, nil
		}
		return monitor.SubscribeOptions{}, nil
	})
	require.NoError(t, srv.Start())
	defer func() { _ = srv.Close(ctx) }()

	// 1. initialize
	initResp := rpcCall(t, ctx, srv.URL(), 1, "initialize", map[string]any{})
	result := initResp["result"].(map[string]any)
	assert.Equal(t, "2026-07-28", result["protocolVersion"])
	caps := result["capabilities"].(map[string]any)
	exts := caps["extensions"].(map[string]any)
	assert.Contains(t, exts, "io.modelcontextprotocol/events")

	// 2. events/list
	eventsResp := rpcCall(t, ctx, srv.URL(), 2, "events/list", nil)
	eventsList := eventsResp["result"].(map[string]any)["events"].([]any)
	require.Len(t, eventsList, 8)
	advertised := make([]string, 0, len(eventsList))
	for _, raw := range eventsList {
		advertised = append(advertised, raw.(map[string]any)["name"].(string))
	}
	assert.ElementsMatch(t, []string{
		monitor.EventPRCIStatus,
		monitor.EventPRCIResult,
		monitor.EventPRReviewComment,
		monitor.EventPRComment,
		monitor.EventPRReview,
		monitor.EventPRHeadCommit,
		monitor.EventPRMergeStatus,
		monitor.EventPRState,
	}, advertised)

	// 3. tools/list & tools/call (github_pr_status)
	toolsResp := rpcCall(t, ctx, srv.URL(), 3, "tools/list", nil)
	toolsList := toolsResp["result"].(map[string]any)["tools"].([]any)
	require.Len(t, toolsList, 1)

	callResp := rpcCall(t, ctx, srv.URL(), 4, "tools/call", map[string]any{
		"name": "github_pr_status",
		"arguments": map[string]any{
			"owner":     "docker",
			"repo":      "go-chat",
			"pr_number": 89,
		},
	})
	content := callResp["result"].(map[string]any)["content"].([]any)
	text := content[0].(map[string]any)["text"].(string)
	assert.Contains(t, text, `"title":"Update Go deps"`)
	assert.Contains(t, text, "Looks good")
	assert.Contains(t, text, "Initial note")
	assert.NotContains(t, text, "<details>")

	// Drain the fetch notification from the github_pr_status call above.
	fetcher.waitForFetch(t, 2*time.Second)

	// 4. Subscribe to existing and newly added events for PR #89 via SSE.
	args := map[string]any{
		"owner":     "docker",
		"repo":      "go-chat",
		"pr_number": 89,
	}
	ciStream := openEventStream(t, ctx, srv.URL(), 5, monitor.EventPRCIStatus, args)
	stateStream := openEventStream(t, ctx, srv.URL(), 6, monitor.EventPRState, args)
	headStream := openEventStream(t, ctx, srv.URL(), 7, monitor.EventPRHeadCommit, args)
	commentStream := openEventStream(t, ctx, srv.URL(), 8, monitor.EventPRComment, args)
	mergeStream := openEventStream(t, ctx, srv.URL(), 9, monitor.EventPRMergeStatus, args)

	// All streams must first send notifications/events/active.
	assert.Equal(t, "notifications/events/active", (<-ciStream).Method)
	assert.Equal(t, "notifications/events/active", (<-stateStream).Method)
	assert.Equal(t, "notifications/events/active", (<-headStream).Method)
	assert.Equal(t, "notifications/events/active", (<-commentStream).Method)
	assert.Equal(t, "notifications/events/active", (<-mergeStream).Method)

	// Wait for the baseline poll.
	fetcher.waitForFetch(t, 2*time.Second)

	// Push a new head commit, post a general comment, move merge status to behind,
	// transition CI to success, and merge the PR.
	fetcher.SetSnapshot(&api.Snapshot{
		Number:         89,
		Title:          "Update Go deps",
		State:          "closed",
		Merged:         true,
		Mergeable:      &mergeable,
		MergeableState: "behind",
		HTMLURL:        "https://github.com/docker/go-chat/pull/89",
		HeadSHA:        "def456",
		HeadRef:        "deps/go",
		CIStatus:       "success",
		CISummary:      "all 3 checks passed",
		IssueComments: []api.Comment{
			{
				ID:   10,
				User: "bob",
				Body: "<details><summary>Context</summary>Initial note</details>",
			},
			{
				ID:   11,
				User: "carol",
				Body: "Merged!",
			},
		},
	})

	awaitEvent := func(ch <-chan sseNotification, label string) sseNotification {
		t.Helper()
		select {
		case ev := <-ch:
			return ev
		case <-time.After(3 * time.Second):
			require.Fail(t, "timed out waiting for "+label+" event")
			return sseNotification{}
		}
	}

	ciEvent := awaitEvent(ciStream, "ci_status")
	resolved := awaitEvent(stateStream, "resolved conflict")
	assert.Equal(t, false, resolved.Params["data"].(map[string]any)["merge_conflicts"])
	stateEvent := awaitEvent(stateStream, "state")
	headEvent := awaitEvent(headStream, "head_commit")
	commentEvent := awaitEvent(commentStream, "comment")
	mergeEvent := awaitEvent(mergeStream, "merge_status")

	assert.Equal(t, "notifications/events/event", ciEvent.Method)
	assert.Equal(t, monitor.EventPRCIStatus, ciEvent.Params["name"])
	assert.Equal(t, "success", ciEvent.Params["data"].(map[string]any)["ci_status"])

	assert.Equal(t, "notifications/events/event", stateEvent.Method)
	assert.Equal(t, monitor.EventPRState, stateEvent.Params["name"])
	assert.Equal(t, true, stateEvent.Params["data"].(map[string]any)["merged"])

	assert.Equal(t, "notifications/events/event", headEvent.Method)
	assert.Equal(t, monitor.EventPRHeadCommit, headEvent.Params["name"])
	headData := headEvent.Params["data"].(map[string]any)
	assert.Equal(t, "def456", headData["head_sha"])
	assert.Equal(t, "abc123", headData["previous_head_sha"])
	assert.Equal(t, "deps/go", headData["head_ref"])

	assert.Equal(t, "notifications/events/event", commentEvent.Method)
	assert.Equal(t, monitor.EventPRComment, commentEvent.Params["name"])
	commentData := commentEvent.Params["data"].(map[string]any)
	assert.Equal(t, float64(11), commentData["comment_id"])
	assert.Equal(t, "carol", commentData["user"])
	assert.Equal(t, "Merged!", commentData["body"])

	assert.Equal(t, "notifications/events/event", mergeEvent.Method)
	assert.Equal(t, monitor.EventPRMergeStatus, mergeEvent.Params["name"])
	mergeData := mergeEvent.Params["data"].(map[string]any)
	assert.Equal(t, "behind", mergeData["mergeable_state"])
	assert.Equal(t, "clean", mergeData["previous_mergeable_state"])
	assert.Equal(t, true, mergeData["mergeable"])
	assert.Equal(t, true, mergeData["previous_mergeable"])

	var inspector mcpevents.Inspector = srv
	assert.Equal(t, mcpserver.Name, inspector.SourceName())
	subs := inspector.ListLiveSubscriptions()
	require.Len(t, subs, 5)
	assert.NotEmpty(t, inspector.RecentEventLogs(1))
	assert.True(t, inspector.CancelLiveSubscription(subs[0].ID))
	assert.Len(t, inspector.ListLiveSubscriptions(), 4)
}

func TestGitHubEventsMCPServerStdioEndToEnd(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()

	fetcher := newFakeFetcher(&api.Snapshot{
		Number:   89,
		Title:    "Update Go deps",
		State:    "open",
		Merged:   false,
		HTMLURL:  "https://github.com/docker/go-chat/pull/89",
		HeadSHA:  "abc123",
		CIStatus: "pending",
	})

	poller := monitor.New(ctx, monitor.Config{
		RequestSpacing:  20 * time.Millisecond,
		MinPollInterval: 40 * time.Millisecond,
		Fetcher:         fetcher,
	})
	poller.Start()
	defer poller.Close()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	done := make(chan error, 1)
	go func() {
		done <- mcpserver.ServeStdio(ctx, poller, inR, outW)
		_ = outW.Close()
	}()

	msgs := make(chan map[string]any, 16)
	go func() {
		defer close(msgs)
		scanner := bufio.NewScanner(outR)
		for scanner.Scan() {
			var m map[string]any
			if json.Unmarshal(scanner.Bytes(), &m) == nil {
				msgs <- m
			}
		}
	}()

	send := func(msg map[string]any) {
		raw, err := json.Marshal(msg)
		require.NoError(t, err)
		_, err = inW.Write(append(raw, '\n'))
		require.NoError(t, err)
	}
	next := func() map[string]any {
		t.Helper()
		select {
		case m, ok := <-msgs:
			require.True(t, ok, "stdout closed unexpectedly")
			return m
		case <-time.After(3 * time.Second):
			require.Fail(t, "timed out waiting for stdio message")
			return nil
		}
	}

	// initialize
	send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}})
	initMsg := next()
	assert.Equal(t, "2026-07-28", initMsg["result"].(map[string]any)["protocolVersion"])

	// subscribe to ci_status
	send(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "events/stream",
		"params": map[string]any{
			"name": monitor.EventPRCIStatus,
			"arguments": map[string]any{
				"owner":     "docker",
				"repo":      "go-chat",
				"pr_number": 89,
			},
		},
	})
	active := next()
	assert.Equal(t, "notifications/events/active", active["method"])

	// wait for baseline poll
	fetcher.waitForFetch(t, 2*time.Second)

	// transition CI to success
	fetcher.SetSnapshot(&api.Snapshot{
		Number:    89,
		Title:     "Update Go deps",
		State:     "open",
		Merged:    false,
		HTMLURL:   "https://github.com/docker/go-chat/pull/89",
		HeadSHA:   "abc123",
		CIStatus:  "success",
		CISummary: "all 3 checks passed",
	})

	ev := next()
	assert.Equal(t, "notifications/events/event", ev["method"])
	params := ev["params"].(map[string]any)
	assert.Equal(t, monitor.EventPRCIStatus, params["name"])
	assert.Equal(t, "success", params["data"].(map[string]any)["ci_status"])

	require.NoError(t, inW.Close())
	require.NoError(t, <-done)
}
