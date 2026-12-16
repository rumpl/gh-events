package monitor

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rumpl/gh-events/internal/github/api"
	"github.com/rumpl/gh-events/internal/github/pr"
	"github.com/rumpl/gh-events/internal/mcpevents"
)

func TestGitHubEventContent(t *testing.T) {
	body := "<picture><source srcset=\"https://tracker.invalid/badge\"><img src=\"https://tracker.invalid/pixel\" alt=\"Badge\"></picture><strong>Keep staging on the store filesystem</strong>\n\n" +
		"<details open><summary>2 findings</summary><p>Assert staging inside <code>copyWithCommit</code>. <a href=\"https://github.com/docker/sluck/pull/7#discussion_r1\">Review finding</a></p>\n\n**What to check:**\n\nKeep the rollback assertion.\n\n```go\nif a < b {\n  check(\"<img>\")\n}\n```\n\n</details>\n<!-- hidden-metadata:BASE64 -->"
	clean, err := readableBody(body)
	require.NoError(t, err)
	for _, prose := range []string{
		"Keep staging",
		"2 findings",
		"copyWithCommit",
		"https://github.com/docker/sluck/pull/7#discussion_r1",
		"What to check",
		"Keep the rollback assertion",
		`check("<img>")`,
		"if a < b",
	} {
		require.Contains(t, clean, prose)
	}
	for _, noise := range []string{
		"tracker.invalid",
		"BASE64",
		"<details",
		"<picture",
	} {
		require.NotContains(t, clean, noise)
	}
	for _, name := range []string{
		EventPRReviewComment,
		EventPRComment,
		EventPRReview,
		EventPRHeadCommit,
		EventPRMergeStatus,
		EventPRCIStatus,
		EventPRState,
	} {
		t.Run(name, func(t *testing.T) {
			raw := map[string]any{
				"owner":     "docker",
				"repo":      "sluck",
				"pr_number": 7,
				"state":     "CHANGES_REQUESTED",
				"custom":    42,
			}
			if strings.Contains(name, "review") || name == EventPRComment {
				raw["body"] = body
			}
			sub := &subscriber{
				eventName: name,
				ch:        make(chan mcpevents.Event, 1),
			}
			w := &watchedPR{
				key: pr.Key{
					Owner:  "docker",
					Repo:   "sluck",
					Number: 7,
				},
				subs: map[string]*subscriber{
					"test": sub,
				},
			}
			p := &Poller{}
			p.fanOutLocked(w, name, raw)
			delivered := <-sub.ch
			require.Equal(t, 42, delivered.Data["custom"])
			require.Equal(t, "CHANGES_REQUESTED", delivered.Data["state"])
			if value, ok := raw["body"]; ok {
				require.Equal(t, clean, delivered.Data["body"])
				require.Equal(t, body, value)
			}
			history := p.history.Recent(1)
			require.Len(t, history, 1)
			require.Equal(t, raw, history[0].Data)
			require.Equal(t, delivered.ID, history[0].ID)
		})
	}
	snapshot := &api.Snapshot{
		Reviews: []api.Review{
			{
				Body: body,
			},
		},
		Comments: []api.Comment{
			{
				Body: body,
			},
		},
		IssueComments: []api.Comment{
			{
				Body: body,
			},
		},
	}
	normalized, err := ReadableSnapshot(snapshot)
	require.NoError(t, err)
	require.Equal(t, clean, normalized.Reviews[0].Body)
	require.Equal(t, clean, normalized.Comments[0].Body)
	require.Equal(t, clean, normalized.IssueComments[0].Body)
	require.Equal(t, body, snapshot.Reviews[0].Body)
	require.Equal(t, body, snapshot.IssueComments[0].Body)
}
