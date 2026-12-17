// Package api reads pull request snapshots from GitHub REST and GraphQL.
package api

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/rumpl/gh-events/github/pr"
)

const (
	// listPageSize is GitHub's maximum page size for list endpoints.
	listPageSize = 100
)

// ResponseCache remembers the ETag and body of the GitHub responses that make
// up one PR snapshot, so unchanged resources are revalidated with conditional
// requests, which do not count against the rate limit. It is not safe for
// concurrent use.
type ResponseCache struct {
	entries map[string]cachedResponse
	touched map[string]bool
}

type cachedResponse struct {
	etag string
	body []byte
}

func NewResponseCache() *ResponseCache {
	return &ResponseCache{
		entries: make(map[string]cachedResponse),
	}
}

// begin starts a fetch; prune then drops every entry the fetch did not ask
// for (older pages, check runs of a previous head commit).
func (c *ResponseCache) begin() {
	if c != nil {
		c.touched = make(map[string]bool)
	}
}

func (c *ResponseCache) prune() {
	if c == nil {
		return
	}
	for path := range c.entries {
		if !c.touched[path] {
			delete(c.entries, path)
		}
	}
}

func (c *ResponseCache) lookup(path string) (cachedResponse, bool) {
	if c == nil {
		return cachedResponse{}, false
	}
	c.touched[path] = true
	entry, ok := c.entries[path]
	return entry, ok
}

func (c *ResponseCache) store(path, etag string, body []byte) {
	if c != nil && etag != "" {
		c.entries[path] = cachedResponse{
			etag: etag,
			body: body,
		}
	}
}

// Config sets the API endpoint, credentials and request policy.
type Config struct {
	Token          string
	BaseURL        string        // defaults to https://api.github.com
	HTTPClient     *http.Client  // nil uses a client with a 20s timeout
	UserAgent      string        // defaults to gh-events-mcp
	Logger         *slog.Logger  // nil uses slog.Default()
	RequestSpacing time.Duration // minimum delay between request starts
}

// Client shares rate-limit and pacing state across requests. Use it serially.
type Client struct {
	cfg         Config
	nextRequest time.Time
}

// NewClient resolves an empty token once for api.github.com, using GITHUB_TOKEN,
// GH_TOKEN, then `gh auth token`. Other endpoints skip automatic token lookup.
func NewClient(ctx context.Context, cfg Config) *Client {
	const githubURL = "https://api.github.com"
	cfg.BaseURL = strings.TrimRight(cmp.Or(cfg.BaseURL, githubURL), "/")
	cfg.Token = strings.TrimSpace(cfg.Token)
	if cfg.Token == "" && cfg.BaseURL == githubURL {
		cfg.Token = resolveGitHubToken(ctx)
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = &http.Client{Timeout: 20 * time.Second}
	}
	cfg.UserAgent = cmp.Or(cfg.UserAgent, "gh-events-mcp")
	cfg.Logger = cmp.Or(cfg.Logger, slog.Default())
	return &Client{cfg: cfg}
}

func resolveGitHubToken(ctx context.Context) string {
	for _, envKey := range []string{
		"GITHUB_TOKEN",
		"GH_TOKEN",
	} {
		if v := strings.TrimSpace(os.Getenv(envKey)); v != "" {
			return v
		}
	}
	cmdCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	if out, err := exec.CommandContext(cmdCtx, "gh", "auth", "token").Output(); err == nil {
		return strings.TrimSpace(string(out))
	}
	return ""
}

// get returns the body of a GitHub resource, revalidating the cached copy when
// there is one. retryAfter is reported even when the request fails.
func (f *Client) get(ctx context.Context, path string, cache *ResponseCache) (body []byte, retryAfter time.Duration, err error) {
	return f.do(ctx, http.MethodGet, path, nil, cache)
}

// REST and GraphQL share request pacing and backoff.
func (f *Client) do(ctx context.Context, method, path string, payload []byte, cache *ResponseCache) (body []byte, retryAfter time.Duration, err error) {
	if wait := time.Until(f.nextRequest); wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case <-ctx.Done():
			return nil, 0, ctx.Err()
		case <-timer.C:
		}
	}
	f.nextRequest = time.Now().Add(f.cfg.RequestSpacing)
	req, err := http.NewRequestWithContext(ctx, method, f.cfg.BaseURL+path, bytes.NewReader(payload))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Accept", "application/vnd.github+json")
	req.Header.Set("User-Agent", f.cfg.UserAgent)
	if f.cfg.Token != "" {
		req.Header.Set("Authorization", "Bearer "+f.cfg.Token)
	}
	if method == http.MethodPost {
		req.Header.Set("Content-Type", "application/json")
	}
	cached, hasCached := cache.lookup(path)
	if hasCached {
		req.Header.Set("If-None-Match", cached.etag)
	}

	resp, err := f.cfg.HTTPClient.Do(req)
	if err != nil {
		return nil, 0, err
	}
	defer func() { _ = resp.Body.Close() }()

	retryAfter = parseRateLimitBackoff(resp.Header)
	if (resp.StatusCode == 403 || resp.StatusCode == 429) && retryAfter == 0 {
		retryAfter = time.Minute
	}
	if retryAfter > 0 {
		f.nextRequest = time.Now().Add(retryAfter)
	}
	if resp.StatusCode == http.StatusNotModified && hasCached {
		return cached.body, retryAfter, nil
	}
	body, err = io.ReadAll(io.LimitReader(resp.Body, 2*1024*1024))
	if err != nil {
		return nil, retryAfter, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, retryAfter, fmt.Errorf("github API %s returned %d: %s", path, resp.StatusCode, strings.TrimSpace(string(body)))
	}
	cache.store(path, resp.Header.Get("ETag"), body)
	return body, retryAfter, nil
}

// getList reads every page of a list endpoint until a short final page is
// reached. decodePage receives each page body and reports how many items it
// held. Incomplete reads (errors, context cancellation, or rate-limit backoff
// before the final page) return an error so the caller marks the part missing
// instead of treating a truncated list as complete.
func (f *Client) getList(ctx context.Context, path string, cache *ResponseCache, decodePage func(body []byte) (int, error)) (time.Duration, error) {
	var retryAfter time.Duration
	for page := 1; ; page++ {
		body, pageRetry, err := f.get(ctx, fmt.Sprintf("%s?per_page=%d&page=%d", path, listPageSize, page), cache)
		retryAfter = max(retryAfter, pageRetry)
		if err != nil {
			return retryAfter, err
		}
		n, err := decodePage(body)
		if err != nil {
			return retryAfter, err
		}
		if n < listPageSize {
			return retryAfter, nil
		}
		if retryAfter > 0 {
			return retryAfter, fmt.Errorf("github API %s rate-limited before page %d", path, page+1)
		}
	}
}

// FetchPR reads the PR and its queue, checks, reviews and comments, even
// when the PR itself is unchanged. Only the PR is required. Missing flags
// unavailable REST lists; a nil MergeQueue means unknown.
func (f *Client) FetchPR(ctx context.Context, key pr.Key, cache *ResponseCache) (*Snapshot, time.Duration, error) {
	return f.fetch(ctx, key, cache, true)
}

// FetchStatus reads the PR and its merge queue without fetching checks or discussions.
func (f *Client) FetchStatus(ctx context.Context, key pr.Key, cache *ResponseCache) (*Snapshot, time.Duration, error) {
	return f.fetch(ctx, key, cache, false)
}

func (f *Client) fetch(ctx context.Context, key pr.Key, cache *ResponseCache, full bool) (*Snapshot, time.Duration, error) {
	cache.begin()
	if full {
		defer cache.prune()
	}

	prPath := fmt.Sprintf("/repos/%s/%s/pulls/%d", key.Owner, key.Repo, key.Number)
	body, retryAfter, err := f.get(ctx, prPath, cache)
	if err != nil {
		return nil, retryAfter, err
	}

	var prResp struct {
		Number         int    `json:"number"`
		Title          string `json:"title"`
		CreatedAt      string `json:"created_at"`
		State          string `json:"state"`
		Merged         bool   `json:"merged"`
		Draft          bool   `json:"draft"`
		Mergeable      *bool  `json:"mergeable"`
		MergeableState string `json:"mergeable_state"`
		HTMLURL        string `json:"html_url"`
		Head           struct {
			SHA string `json:"sha"`
			Ref string `json:"ref"`
		} `json:"head"`
	}
	if err := json.Unmarshal(body, &prResp); err != nil {
		return nil, retryAfter, err
	}

	snap := &Snapshot{
		Number:         prResp.Number,
		Title:          prResp.Title,
		CreatedAt:      prResp.CreatedAt,
		State:          prResp.State,
		Merged:         prResp.Merged,
		Draft:          prResp.Draft,
		Mergeable:      prResp.Mergeable,
		MergeableState: prResp.MergeableState,
		HTMLURL:        prResp.HTMLURL,
		HeadSHA:        prResp.Head.SHA,
		HeadRef:        prResp.Head.Ref,
		CIStatus:       "pending",
	}

	// part records the outcome of one best-effort fetch and reports whether it failed.
	part := func(name string, partRetry time.Duration, err error) bool {
		retryAfter = max(retryAfter, partRetry)
		if err != nil {
			f.cfg.Logger.DebugContext(ctx, "GitHub PR snapshot is missing a part", "pr", key.String(), "part", name, "error", err)
		}
		return err != nil
	}

	if snap.State == "open" && !snap.Merged {
		snap.Conflicts = snap.MergeableState == "dirty"
		if retryAfter == 0 && f.cfg.Token != "" {
			queue, retry, err := f.fetchMergeQueue(ctx, key)
			part("merge queue", retry, err)
			snap.MergeQueue = queue
		}
	}

	if !full || retryAfter > 0 {
		if full {
			snap.Missing = MissingParts{
				CI:            true,
				Reviews:       true,
				Comments:      true,
				IssueComments: true,
			}
		}
		return snap, retryAfter, nil
	}

	if snap.HeadSHA != "" {
		runs, partRetry, err := f.fetchCheckRuns(ctx, key, snap.HeadSHA, cache)
		if part("check runs", partRetry, err) {
			snap.Missing.CI = true
			snap.CIStatus = "unknown"
		} else {
			snap.CheckRuns = runs
			snap.CIStatus, snap.CISummary = summarizeCheckRuns(runs)
		}
	}

	if retryAfter > 0 {
		snap.Missing.Reviews, snap.Missing.Comments, snap.Missing.IssueComments = true, true, true
		return snap, retryAfter, nil
	}
	reviews, partRetry, err := f.fetchReviews(ctx, key, cache)
	snap.Reviews = reviews
	snap.Missing.Reviews = part("reviews", partRetry, err)

	if retryAfter > 0 {
		snap.Missing.Comments, snap.Missing.IssueComments = true, true
		return snap, retryAfter, nil
	}
	comments, partRetry, err := f.fetchComments(ctx, fmt.Sprintf("/repos/%s/%s/pulls/%d/comments", key.Owner, key.Repo, key.Number), cache)
	snap.Comments = comments
	snap.Missing.Comments = part("review comments", partRetry, err)

	if retryAfter > 0 {
		snap.Missing.IssueComments = true
		return snap, retryAfter, nil
	}
	issueComments, partRetry, err := f.fetchComments(ctx, fmt.Sprintf("/repos/%s/%s/issues/%d/comments", key.Owner, key.Repo, key.Number), cache)
	snap.IssueComments = issueComments
	snap.Missing.IssueComments = part("issue comments", partRetry, err)

	return snap, retryAfter, nil
}

func (f *Client) fetchCheckRuns(ctx context.Context, key pr.Key, headSHA string, cache *ResponseCache) ([]CheckRun, time.Duration, error) {
	var runs []CheckRun
	path := fmt.Sprintf("/repos/%s/%s/commits/%s/check-runs", key.Owner, key.Repo, headSHA)
	retryAfter, err := f.getList(ctx, path, cache, func(body []byte) (int, error) {
		var page struct {
			CheckRuns []CheckRun `json:"check_runs"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return 0, err
		}
		runs = append(runs, page.CheckRuns...)
		return len(page.CheckRuns), nil
	})
	if err != nil {
		return nil, retryAfter, err
	}
	// API ordering may change between polls; compare checks by stable identity.
	slices.SortFunc(runs, func(a, b CheckRun) int {
		return cmp.Or(cmp.Compare(a.ID, b.ID), cmp.Compare(a.Name, b.Name))
	})
	return runs, retryAfter, nil
}

func (f *Client) fetchReviews(ctx context.Context, key pr.Key, cache *ResponseCache) ([]Review, time.Duration, error) {
	var reviews []Review
	path := fmt.Sprintf("/repos/%s/%s/pulls/%d/reviews", key.Owner, key.Repo, key.Number)
	retryAfter, err := f.getList(ctx, path, cache, func(body []byte) (int, error) {
		var page []struct {
			ID    int64  `json:"id"`
			State string `json:"state"`
			Body  string `json:"body"`
			User  struct {
				Login string `json:"login"`
			} `json:"user"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return 0, err
		}
		for _, r := range page {
			reviews = append(reviews, Review{
				ID:    r.ID,
				User:  r.User.Login,
				State: r.State,
				Body:  r.Body,
			})
		}
		return len(page), nil
	})
	if err != nil {
		return nil, retryAfter, err
	}
	return reviews, retryAfter, nil
}

func (f *Client) fetchComments(ctx context.Context, path string, cache *ResponseCache) ([]Comment, time.Duration, error) {
	var comments []Comment
	retryAfter, err := f.getList(ctx, path, cache, func(body []byte) (int, error) {
		var page []struct {
			ID   int64  `json:"id"`
			Path string `json:"path"`
			Body string `json:"body"`
			User struct {
				Login string `json:"login"`
			} `json:"user"`
		}
		if err := json.Unmarshal(body, &page); err != nil {
			return 0, err
		}
		for _, c := range page {
			comments = append(comments, Comment{
				ID:   c.ID,
				User: c.User.Login,
				Path: c.Path,
				Body: c.Body,
			})
		}
		return len(page), nil
	})
	if err != nil {
		return nil, retryAfter, err
	}
	return comments, retryAfter, nil
}

func summarizeCheckRuns(runs []CheckRun) (string, string) {
	if len(runs) == 0 {
		return "neutral", "no check runs"
	}

	var failed, pending []string
	status := "pending"
	for _, run := range runs {
		if run.Status != "completed" {
			pending = append(pending, fmt.Sprintf("%s (%s)", run.Name, run.Status))
			switch run.Status {
			case "in_progress":
				status = "in_progress"
			case "queued":
				if status != "in_progress" {
					status = "queued"
				}
			}
			continue
		}
		switch run.Conclusion {
		case "success", "skipped", "neutral":
		default:
			failed = append(failed, fmt.Sprintf("%s (%s)", run.Name, run.Conclusion))
		}
	}
	if len(failed) > 0 {
		summary := "failed: " + strings.Join(failed, ", ")
		if len(pending) > 0 {
			summary += "; checks: " + strings.Join(pending, ", ")
		}
		return "failure", summary
	}
	if len(pending) > 0 {
		return status, "checks: " + strings.Join(pending, ", ")
	}
	return "success", fmt.Sprintf("all %d checks passed", len(runs))
}

func parseRateLimitBackoff(h http.Header) time.Duration {
	if ra := h.Get("Retry-After"); ra != "" {
		if secs, err := strconv.Atoi(ra); err == nil && secs > 0 {
			return time.Duration(secs) * time.Second
		}
	}
	if remStr := h.Get("X-RateLimit-Remaining"); remStr != "" {
		if rem, err := strconv.Atoi(remStr); err == nil && rem < 20 {
			if resetStr := h.Get("X-RateLimit-Reset"); resetStr != "" {
				if unixSec, err := strconv.ParseInt(resetStr, 10, 64); err == nil {
					if wait := time.Until(time.Unix(unixSec, 0)); wait > 0 {
						return wait
					}
				}
			}
			return 60 * time.Second
		}
	}
	return 0
}
