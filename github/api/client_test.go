package api

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/rumpl/gh-events/github/pr"
)

// fakeGitHub serves one pull request and answers conditional requests with
// 304 Not Modified, as api.github.com does.
type fakeGitHub struct {
	mu                    sync.Mutex
	headSHA               string
	headRef               string
	mergeable             *bool
	mergeableState        string
	checkRuns             []CheckRun
	comments              int
	issueComments         int
	failComments          bool
	failIssueComments     bool
	failIssueCommentsPage int
	requests              []string
	notModified           int
}

func (g *fakeGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requests = append(g.requests, r.URL.RequestURI())

	headSHA := g.headSHA
	if headSHA == "" {
		headSHA = "abc123"
	}
	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	var payload any
	switch {
	case r.URL.Path == "/repos/docker/sluck/pulls/7":
		head := map[string]any{
			"sha": headSHA,
		}
		if g.headRef != "" {
			head["ref"] = g.headRef
		}
		prPayload := map[string]any{
			"number":     7,
			"created_at": "2026-01-02T03:04:05Z",
			"state":      "open",
			"head":       head,
		}
		if g.mergeable != nil {
			prPayload["mergeable"] = *g.mergeable
		}
		if g.mergeableState != "" {
			prPayload["mergeable_state"] = g.mergeableState
		}
		payload = prPayload
	case strings.HasSuffix(r.URL.Path, "/commits/"+headSHA+"/check-runs"):
		payload = map[string]any{
			"check_runs": pageOf(g.checkRuns, page),
		}
	case strings.HasSuffix(r.URL.Path, "/pulls/7/reviews"):
		payload = []any{}
	case strings.HasSuffix(r.URL.Path, "/pulls/7/comments"):
		if g.failComments {
			http.Error(w, "boom", http.StatusBadGateway)
			return
		}
		all := make([]map[string]any, g.comments)
		for i := range all {
			all[i] = map[string]any{
				"id": i + 1,
			}
		}
		payload = pageOf(all, page)
	case strings.HasSuffix(r.URL.Path, "/issues/7/comments"):
		if g.failIssueComments || (g.failIssueCommentsPage > 0 && page == g.failIssueCommentsPage) {
			http.Error(w, "boom", http.StatusBadGateway)
			return
		}
		all := make([]map[string]any, g.issueComments)
		for i := range all {
			all[i] = map[string]any{
				"id":   i + 1001,
				"body": fmt.Sprintf("conversation comment %d", i+1),
				"user": map[string]any{
					"login": "alice",
				},
			}
		}
		payload = pageOf(all, page)
	default:
		http.NotFound(w, r)
		return
	}

	body, _ := json.Marshal(payload)
	etag := fmt.Sprintf(`"%x"`, body)
	if r.Header.Get("If-None-Match") == etag {
		g.notModified++
		w.WriteHeader(http.StatusNotModified)
		return
	}
	w.Header().Set("ETag", etag)
	_, _ = w.Write(body)
}

func pageOf[T any](items []T, page int) []T {
	start := min((page-1)*listPageSize, len(items))
	end := min(start+listPageSize, len(items))
	return items[start:end]
}

func newTestClient(t *testing.T, gh *fakeGitHub) *Client {
	t.Helper()
	srv := httptest.NewServer(gh)
	t.Cleanup(srv.Close)
	return NewClient(t.Context(), Config{
		BaseURL:    srv.URL,
		HTTPClient: srv.Client(),
	})
}

var testPR = pr.Key{
	Owner:  "docker",
	Repo:   "sluck",
	Number: 7,
}

func TestFetchPRTracksCheckExecutionOnUnchangedPR(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	client := newTestClient(t, gh)
	cache := NewResponseCache()
	for _, state := range []struct{ status, conclusion, summary string }{
		{
			"queued",
			"",
			"queued",
		},
		{
			"in_progress",
			"",
			"in_progress",
		},
		{
			"completed",
			"failure",
			"failure",
		},
		{
			"queued",
			"",
			"queued",
		},
		{
			"completed",
			"success",
			"success",
		},
	} {
		gh.mu.Lock()
		gh.checkRuns = []CheckRun{
			{
				ID:         12,
				Name:       "build",
				Status:     state.status,
				Conclusion: state.conclusion,
				HTMLURL:    "https://github.com/docker/sluck/actions/runs/12",
			},
		}
		gh.mu.Unlock()
		snap, _, err := client.FetchPR(t.Context(), testPR, cache)
		require.NoError(t, err)
		assert.Equal(t, state.summary, snap.CIStatus)
		require.Len(t, snap.CheckRuns, 1)
		assert.Equal(t, state.status, snap.CheckRuns[0].Status)
		assert.Equal(t, state.conclusion, snap.CheckRuns[0].Conclusion)
		assert.Equal(t, gh.checkRuns[0].HTMLURL, snap.CheckRuns[0].HTMLURL)
		assert.Equal(t, "abc123", snap.HeadSHA)
	}
	assert.Equal(t, 16, gh.notModified, "PR, reviews, review comments and issue comments are revalidated on each later fetch")
}

func TestFetchPRReadsEveryPageOfReviewComments(t *testing.T) {
	t.Parallel()

	gh := &fakeGitHub{
		comments: listPageSize + 50,
	}
	client := newTestClient(t, gh)

	snap, _, err := client.FetchPR(t.Context(), testPR, nil)
	require.NoError(t, err)
	require.Len(t, snap.Comments, listPageSize+50)
	assert.Equal(t, int64(listPageSize+50), snap.Comments[len(snap.Comments)-1].ID)
	assert.Equal(t, MissingParts{}, snap.Missing)
}

func TestFetchPRReadsIssueCommentsAndMergeMetadata(t *testing.T) {
	t.Parallel()

	mergeable := true
	gh := &fakeGitHub{
		headSHA:        "def456",
		headRef:        "feat/merge-events",
		mergeable:      &mergeable,
		mergeableState: "behind",
		issueComments:  listPageSize + 25,
	}
	client := newTestClient(t, gh)

	snap, _, err := client.FetchPR(t.Context(), testPR, nil)
	require.NoError(t, err)
	assert.Equal(t, "def456", snap.HeadSHA)
	assert.Equal(t, "feat/merge-events", snap.HeadRef)
	require.NotNil(t, snap.Mergeable)
	assert.True(t, *snap.Mergeable)
	assert.Equal(t, "behind", snap.MergeableState)
	require.Len(t, snap.IssueComments, listPageSize+25)
	assert.Equal(t, int64(1001), snap.IssueComments[0].ID)
	assert.Equal(t, "alice", snap.IssueComments[0].User)
	assert.Empty(t, snap.IssueComments[0].Path)
	assert.Equal(t, "conversation comment 1", snap.IssueComments[0].Body)
	assert.Equal(t, int64(1000+listPageSize+25), snap.IssueComments[len(snap.IssueComments)-1].ID)
	assert.Equal(t, MissingParts{}, snap.Missing)
}

func TestFetchPRFlagsAPartItCannotRead(t *testing.T) {
	t.Parallel()

	t.Run("review comments", func(t *testing.T) {
		t.Parallel()
		gh := &fakeGitHub{
			comments:     3,
			failComments: true,
		}
		client := newTestClient(t, gh)

		snap, _, err := client.FetchPR(t.Context(), testPR, nil)
		require.NoError(t, err, "only the PR itself is required")
		assert.Equal(t, MissingParts{
			Comments: true,
		}, snap.Missing)
		assert.Empty(t, snap.Comments)
	})

	t.Run("issue comments", func(t *testing.T) {
		t.Parallel()
		gh := &fakeGitHub{
			issueComments:     2,
			failIssueComments: true,
		}
		client := newTestClient(t, gh)

		snap, _, err := client.FetchPR(t.Context(), testPR, nil)
		require.NoError(t, err, "only the PR itself is required")
		assert.Equal(t, MissingParts{
			IssueComments: true,
		}, snap.Missing)
		assert.Empty(t, snap.IssueComments)
	})

	t.Run("incomplete issue comment pagination is treated as missing", func(t *testing.T) {
		t.Parallel()
		gh := &fakeGitHub{
			issueComments:         1001,
			failIssueCommentsPage: 11,
		}
		client := newTestClient(t, gh)

		snap, _, err := client.FetchPR(t.Context(), testPR, nil)
		require.NoError(t, err, "only the PR itself is required")
		assert.Equal(t, MissingParts{
			IssueComments: true,
		}, snap.Missing)
		assert.Empty(t, snap.IssueComments)
	})
}

func TestFetchPRIssueCommentPaginationBoundaries(t *testing.T) {
	t.Parallel()

	for _, count := range []int{999, 1000, 1001} {
		t.Run(strconv.Itoa(count), func(t *testing.T) {
			t.Parallel()
			gh := &fakeGitHub{
				issueComments: count,
			}
			client := newTestClient(t, gh)

			snap, _, err := client.FetchPR(t.Context(), testPR, nil)
			require.NoError(t, err)
			require.Len(t, snap.IssueComments, count)
			assert.Equal(t, int64(1000+count), snap.IssueComments[count-1].ID)
			assert.Equal(t, MissingParts{}, snap.Missing)
		})
	}
}

func TestAuthenticatedMergeQueue(t *testing.T) {
	t.Parallel()
	gh := &fakeGitHub{}
	responses := make(chan string, 2)
	responses <- `{"isInMergeQueue":true,"mergeQueueEntry":{"state":"QUEUED","position":3}}`
	responses <- `{"isInMergeQueue":false,"timelineItems":{"nodes":[{"__typename":"RemovedFromMergeQueueEvent","reason":"Checks failed","actor":{"login":"bot"}}]}}`
	close(responses)
	mux := http.NewServeMux()
	mux.Handle("/repos/", gh)
	mux.HandleFunc("POST /graphql", func(w http.ResponseWriter, r *http.Request) {
		assert.Equal(t, "Bearer sample", r.Header.Get("Authorization"))
		assert.Equal(t, "consumer", r.UserAgent())
		var req struct{ Variables map[string]any }
		assert.NoError(t, json.NewDecoder(r.Body).Decode(&req))
		assert.Equal(t, map[string]any{"owner": testPR.Owner, "repo": testPR.Repo, "number": float64(testPR.Number)}, req.Variables)
		_, _ = fmt.Fprintf(w, `{"data":{"repository":{"pullRequest":%s}}}`, <-responses)
	})
	srv := httptest.NewTLSServer(mux)
	defer srv.Close()
	client := NewClient(t.Context(), Config{BaseURL: srv.URL, HTTPClient: srv.Client(), Token: "sample", UserAgent: "consumer"})
	cache := NewResponseCache()
	snap, _, err := client.FetchStatus(t.Context(), testPR, cache)
	require.NoError(t, err)
	assert.Equal(t, "2026-01-02T03:04:05Z", snap.CreatedAt)
	assert.Equal(t, &MergeQueue{Queued: true, State: "QUEUED", Position: 3}, snap.MergeQueue)
	snap, _, err = client.FetchPR(t.Context(), testPR, cache)
	require.NoError(t, err)
	assert.Equal(t, &MergeQueue{RemovalReason: "Checks failed", RemovedBy: "bot"}, snap.MergeQueue)
}
