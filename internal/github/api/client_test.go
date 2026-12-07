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

	"github.com/rumpl/gh-events/internal/github/pr"
)

// fakeGitHub serves one pull request and answers conditional requests with
// 304 Not Modified, as api.github.com does.
type fakeGitHub struct {
	mu           sync.Mutex
	checkRuns    []CheckRun
	comments     int
	failComments bool
	requests     []string
	notModified  int
}

func (g *fakeGitHub) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.requests = append(g.requests, r.URL.RequestURI())

	page, _ := strconv.Atoi(r.URL.Query().Get("page"))
	var payload any
	switch {
	case r.URL.Path == "/repos/docker/sluck/pulls/7":
		payload = map[string]any{
			"number": 7,
			"state":  "open",
			"head": map[string]any{
				"sha": "abc123",
			},
		}
	case strings.HasSuffix(r.URL.Path, "/commits/abc123/check-runs"):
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
	return &Client{
		baseURL: srv.URL,
		client:  srv.Client(),
	}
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
	assert.Equal(t, 12, gh.notModified, "PR, reviews and comments are revalidated on each later fetch")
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

func TestFetchPRFlagsAPartItCannotRead(t *testing.T) {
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
}
