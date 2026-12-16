// Package mcpserver exposes the GitHub PR monitor as a SEP-3415 MCP events server.
package mcpserver

import (
	"context"
	"encoding/json"
	"io"

	"github.com/rumpl/gh-events/internal/github/monitor"
	"github.com/rumpl/gh-events/internal/github/pr"
	"github.com/rumpl/gh-events/internal/mcpevents"
)

// Name is the MCP server name reported during initialization.
const Name = "gh-events"

// Server exposes the PR monitor as an MCP events server. It does not own the
// monitor's lifecycle.
type Server struct {
	*mcpevents.Server

	monitor *monitor.Poller
}

// Listen reserves addr without serving; see Start. If addr is empty, an
// ephemeral loopback address is chosen.
func Listen(addr string, m *monitor.Poller) (*Server, error) {
	s := &Server{
		monitor: m,
	}
	srv, err := mcpevents.Listen(addr, Name, s)
	if err != nil {
		return nil, err
	}
	s.Server = srv
	return s, nil
}

// ServeStdio serves the PR monitor as a SEP-3415 MCP server over newline-delimited
// JSON-RPC on r and w (typically os.Stdin and os.Stdout).
func ServeStdio(ctx context.Context, m *monitor.Poller, r io.Reader, w io.Writer) error {
	s := &Server{
		monitor: m,
	}
	return mcpevents.ServeStdio(ctx, Name, s, r, w)
}

// Events, Tools and Subscribe implement mcpevents.Source.

func (*Server) Events() []mcpevents.EventDescriptor {
	schema := prInputSchema()
	return []mcpevents.EventDescriptor{
		{
			Name:        monitor.EventPRCIStatus,
			Description: "Push event fired when CI check runs on a GitHub PR change execution status (including queued, in_progress and pending) or conclusion. Includes check identities and links; unchanged polls do not fire.",
			InputSchema: schema,
		},
		{
			Name:        monitor.EventPRReviewComment,
			Description: "Push event fired when a new inline review comment is posted on a GitHub PR.",
			InputSchema: schema,
		},
		{
			Name:        monitor.EventPRComment,
			Description: "Push event fired when a new general conversation comment (not an inline review comment) is posted on a GitHub PR.",
			InputSchema: schema,
		},
		{
			Name:        monitor.EventPRReview,
			Description: "Push event fired when a new PR review (APPROVED, CHANGES_REQUESTED, COMMENTED) is submitted.",
			InputSchema: schema,
		},
		{
			Name:        monitor.EventPRHeadCommit,
			Description: "Push event fired when a GitHub PR moves to a new head commit (head_sha changes via push, force-push, rebase, or merge). Unchanged polls do not fire.",
			InputSchema: schema,
		},
		{
			Name:        monitor.EventPRMergeStatus,
			Description: "Push event fired when a GitHub PR's mergeability or mergeable_state changes (such as clean, dirty, behind, blocked, unstable, draft, has_hooks, or unknown). GitHub only reports behind when the base branch requires branches to be up to date; unchanged polls do not fire.",
			InputSchema: schema,
		},
		{
			Name:        monitor.EventPRState,
			Description: "Push event fired when a GitHub PR is merged, closed, reopened, or hits merge conflicts.",
			InputSchema: schema,
		},
	}
}

func (s *Server) Tools() []mcpevents.Tool {
	return []mcpevents.Tool{
		{
			Name:        "github_pr_status",
			Description: "Fetch the current state, mergeability, CI check runs, reviews, review comments, and conversation comments for a GitHub pull request.",
			InputSchema: prInputSchema(),
			Call: func(ctx context.Context, arguments map[string]any) (string, error) {
				key, err := pr.FromArguments(arguments)
				if err != nil {
					return "", err
				}
				snap, err := s.monitor.FetchNow(ctx, key)
				if err != nil {
					return "", err
				}
				clean, err := monitor.ReadableSnapshot(snap)
				if err != nil {
					return "", err
				}
				raw, err := json.Marshal(clean)
				return string(raw), err
			},
		},
	}
}

func (s *Server) Subscribe(eventName string, arguments map[string]any) (<-chan mcpevents.Event, func(), error) {
	key, err := pr.FromArguments(arguments)
	if err != nil {
		return nil, nil, err
	}
	return s.monitor.Subscribe(eventName, key, arguments)
}

func (s *Server) ListLiveSubscriptions() []mcpevents.SubscriptionSnapshot {
	return s.monitor.ListSubscriptions()
}

func (s *Server) RecentEventLogs(limit int) []mcpevents.EventLogEntry {
	return s.monitor.RecentEvents(limit)
}

func (s *Server) CancelLiveSubscription(id string) bool {
	return s.monitor.CancelSubscription(id)
}

func prInputSchema() map[string]any {
	return map[string]any{
		"type": "object",
		"properties": map[string]any{
			"owner": map[string]any{
				"type":        "string",
				"description": "GitHub repository owner/org (e.g. 'docker').",
			},
			"repo": map[string]any{
				"type":        "string",
				"description": "GitHub repository name (e.g. 'go-chat').",
			},
			"pr_number": map[string]any{
				"type":        "integer",
				"description": "Pull request number.",
			},
		},
		"required": []string{
			"owner",
			"repo",
			"pr_number",
		},
	}
}
