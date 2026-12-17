package monitor

import (
	"context"
	"fmt"
	"iter"
	"maps"
	"time"

	"github.com/rumpl/gh-events/github/api"
)

// Keys in SubscribeOptions.Reported. A missing key means false.
const (
	ConditionConflicts  = "conflicts"
	ConditionMergeQueue = "merge_queue"
)

// SubscribeOptions belongs to one logical state subscription. Reported is copied
// on subscribe. Save receives a private snapshot after one or more condition
// changes reach the subscriber channel. Neither field comes from MCP arguments.
type SubscribeOptions struct {
	Reported map[string]bool
	Save     func(context.Context, map[string]bool) error
}

func (w *watchedPR) stateData() map[string]any {
	s := w.lastSnap
	return map[string]any{
		"owner":           w.key.Owner,
		"repo":            w.key.Repo,
		"pr_number":       w.key.Number,
		"pr_url":          s.HTMLURL,
		"state":           s.State,
		"merged":          s.Merged,
		"draft":           s.Draft,
		"mergeable_state": s.MergeableState,
		"title":           s.Title,
	}
}

// A late subscriber sees the same baseline as a new watch, without replaying
// lifecycle events to existing subscribers.
func (p *Poller) reportStateLocked(w *watchedPR, prev *api.Snapshot, subs iter.Seq[*subscriber]) {
	s := w.lastSnap
	changed := prev != nil && (s.State != prev.State || s.Merged != prev.Merged || s.Draft != prev.Draft)
	var targets []*subscriber
	for sub := range subs {
		if sub.eventName != EventPRState {
			continue
		}
		if sub.seenState && changed || !sub.seenState && (s.Merged || s.State == "closed") {
			targets = append(targets, sub)
		}
		sub.seenState = true
	}
	if len(targets) > 0 {
		data := w.stateData()
		if s.Merged && prev != nil && prev.MergeQueue != nil && prev.MergeQueue.Queued {
			data["merged_via_queue"] = true
		}
		p.publishLocked(w, EventPRState, data, targets)
	}
	if s.State != "open" || s.Merged {
		return
	}
	p.reportConditionsLocked(w, subs)
}

// A failed reading can retain the last known display value but never advances
// a subscriber's reported state.
func (p *Poller) reportConditionsLocked(w *watchedPR, subs iter.Seq[*subscriber]) {
	s := w.lastSnap
	changed := make(map[*subscriber]bool)
	report := func(name string, on bool) {
		var targets []*subscriber
		for sub := range subs {
			if sub.eventName == EventPRState && sub.options.Reported[name] != on {
				targets = append(targets, sub)
			}
		}
		if len(targets) == 0 {
			return
		}
		data := w.stateData()
		switch name {
		case ConditionConflicts:
			data["merge_conflicts"] = on
			data["summary"] = "Merge conflicts resolved: the PR merges cleanly into its base branch again."
			if on {
				data["summary"] = "Merge conflicts appeared: the PR no longer merges cleanly into its base branch."
			}
		case ConditionMergeQueue:
			addQueueFields(data, s.MergeQueue)
		}
		for _, sub := range p.publishLocked(w, EventPRState, data, targets) {
			sub.options.Reported[name] = on
			changed[sub] = true
		}
	}
	if isKnownMergeableState(s.MergeableState) {
		report(ConditionConflicts, s.Conflicts)
	}
	if w.queueKnown {
		report(ConditionMergeQueue, s.MergeQueue.Queued)
	}
	for sub := range changed {
		save := sub.options.Save
		if save == nil {
			continue
		}
		reported := maps.Clone(sub.options.Reported)
		p.enqueueLocked(func(ctx context.Context) {
			if err := save(ctx, reported); err != nil {
				p.cfg.Logger.WarnContext(ctx, "Could not save reported PR conditions", "pr", w.key.String(), "error", err)
			}
		})
	}
}

func addQueueFields(data map[string]any, mq *api.MergeQueue) {
	data["merge_queue"] = mq.Queued
	if mq.Queued {
		data["merge_queue_state"] = mq.State
		data["merge_queue_position"] = mq.Position
		data["summary"] = fmt.Sprintf("Added to the merge queue (position %d).", mq.Position)
		return
	}
	summary := "Removed from the merge queue"
	if mq.RemovalReason != "" {
		data["merge_queue_removal_reason"] = mq.RemovalReason
		summary += ": " + mq.RemovalReason
	}
	if mq.RemovedBy != "" {
		data["merge_queue_removed_by"] = mq.RemovedBy
		summary += " (by " + mq.RemovedBy + ")"
	}
	data["summary"] = summary + "."
}

// Keep the running effect at the head until it finishes. Only the first enqueue
// starts a worker, so saves and merge callbacks stay ordered across polls.
func (p *Poller) enqueueLocked(effect func(context.Context)) {
	p.effects = append(p.effects, effect)
	if len(p.effects) == 1 {
		p.callbacks.Go(p.runEffects)
	}
}

func (p *Poller) runEffects() {
	p.mu.Lock()
	for len(p.effects) > 0 {
		effect := p.effects[0]
		p.mu.Unlock()
		ctx, cancel := context.WithTimeout(p.ctx, 15*time.Second)
		effect(ctx)
		cancel()
		p.mu.Lock()
		p.effects[0] = nil
		p.effects = p.effects[1:]
	}
	p.mu.Unlock()
}
