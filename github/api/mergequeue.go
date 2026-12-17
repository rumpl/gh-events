package api

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"time"

	"github.com/rumpl/gh-events/github/pr"
)

// Include additions in the timeline filter so a later addition supersedes
// an earlier removal, even when the entry itself is no longer available.
const mergeQueueQuery = `query($owner: String!, $repo: String!, $number: Int!) {
  repository(owner: $owner, name: $repo) {
    pullRequest(number: $number) {
      isInMergeQueue
      mergeQueueEntry { state position }
      timelineItems(last: 1, itemTypes: [ADDED_TO_MERGE_QUEUE_EVENT, REMOVED_FROM_MERGE_QUEUE_EVENT]) {
        nodes {
          __typename
          ... on RemovedFromMergeQueueEvent { reason actor { login } }
        }
      }
    }
  }
}`

type queueResponse struct {
	IsInMergeQueue  *bool `json:"isInMergeQueue"`
	MergeQueueEntry *struct {
		State    string `json:"state"`
		Position int    `json:"position"`
	} `json:"mergeQueueEntry"`
	TimelineItems struct {
		Nodes []struct {
			Type   string `json:"__typename"`
			Reason string `json:"reason"`
			Actor  struct {
				Login string `json:"login"`
			} `json:"actor"`
		} `json:"nodes"`
	} `json:"timelineItems"`
}

func (f *Client) fetchMergeQueue(ctx context.Context, key pr.Key) (*MergeQueue, time.Duration, error) {
	payload, err := json.Marshal(map[string]any{
		"query":     mergeQueueQuery,
		"variables": map[string]any{"owner": key.Owner, "repo": key.Repo, "number": key.Number},
	})
	if err != nil {
		return nil, 0, err
	}
	body, retry, err := f.do(ctx, http.MethodPost, "/graphql", payload, nil)
	if err != nil {
		return nil, retry, err
	}
	var resp struct {
		Data struct {
			Repository struct {
				PullRequest queueResponse `json:"pullRequest"`
			} `json:"repository"`
		} `json:"data"`
		Errors []struct {
			Type    string `json:"type"`
			Message string `json:"message"`
		} `json:"errors"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, retry, err
	}
	if len(resp.Errors) > 0 {
		for _, e := range resp.Errors {
			if e.Type == "RATE_LIMITED" && retry == 0 {
				retry = time.Minute
				f.nextRequest = time.Now().Add(retry)
			}
		}
		return nil, retry, fmt.Errorf("GitHub GraphQL: %s", resp.Errors[0].Message)
	}
	pull := resp.Data.Repository.PullRequest
	if entry := pull.MergeQueueEntry; entry != nil {
		return &MergeQueue{Queued: true, State: entry.State, Position: entry.Position}, retry, nil
	}
	if pull.IsInMergeQueue == nil {
		return nil, retry, errors.New("GitHub GraphQL: missing merge queue membership")
	}
	mq := &MergeQueue{Queued: *pull.IsInMergeQueue}
	if nodes := pull.TimelineItems.Nodes; !mq.Queued && len(nodes) == 1 && nodes[0].Type == "RemovedFromMergeQueueEvent" {
		mq.RemovalReason = nodes[0].Reason
		mq.RemovedBy = nodes[0].Actor.Login
	}
	return mq, retry, nil
}
