package monitor

import (
	"fmt"
	"maps"

	"github.com/rumpl/gh-events/github/api"
)

// CICounts groups neutral and skipped checks together in EventPRCIResult.
type CICounts struct {
	Total   int `json:"total"`
	Passed  int `json:"passed"`
	Failed  int `json:"failed"`
	Skipped int `json:"skipped"`
	Pending int `json:"pending"`
}

type FailedCheck struct {
	Name       string `json:"name"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}

func summarizeCI(runs []api.CheckRun) (string, CICounts, []FailedCheck) {
	counts := CICounts{Total: len(runs)}
	failed := []FailedCheck{}
	for _, run := range runs {
		if run.Status != "completed" {
			counts.Pending++
			continue
		}
		switch run.Conclusion {
		case "success":
			counts.Passed++
		case "failure", "timed_out", "cancelled", "action_required", "startup_failure":
			failed = append(failed, FailedCheck{Name: run.Name, Conclusion: run.Conclusion, HTMLURL: run.HTMLURL})
		default:
			counts.Skipped++
		}
	}
	counts.Failed = len(failed)
	result := "neutral"
	if counts.Failed > 0 {
		result = "failure"
	} else if counts.Passed > 0 {
		result = "success"
	}
	return result, counts, failed
}

// The first failure and the last completed outcome are independent: a late
// check can reopen a completed run without changing its outcome.
type ciRun struct {
	headSHA     string
	seenFailure bool
	completed   string
	failedNames map[string]bool
}

func (r *ciRun) advance(result string, counts CICounts, failed []FailedCheck) string {
	firstFailure := counts.Failed > 0 && !r.seenFailure
	r.seenFailure = r.seenFailure || counts.Failed > 0
	if counts.Pending > 0 {
		if firstFailure {
			return "failing"
		}
		return ""
	}

	names := make(map[string]bool, len(failed))
	for _, check := range failed {
		names[check.Name] = true
	}
	if result == r.completed && maps.Equal(names, r.failedNames) {
		return ""
	}
	r.completed, r.failedNames = result, names
	return "completed"
}

func (p *Poller) reportCIResultLocked(w *watchedPR, runs []api.CheckRun) {
	sha := w.lastSnap.HeadSHA
	baseline := w.ci.headSHA == ""
	if w.ci.headSHA != sha {
		w.ci = ciRun{headSHA: sha}
	}
	if len(runs) == 0 {
		return
	}
	result, counts, failed := summarizeCI(runs)
	phase := w.ci.advance(result, counts, failed)
	if baseline || phase == "" {
		return
	}
	p.fanOutLocked(w, EventPRCIResult, map[string]any{
		"owner":         w.key.Owner,
		"repo":          w.key.Repo,
		"pr_number":     w.key.Number,
		"pr_url":        w.lastSnap.HTMLURL,
		"head_sha":      sha,
		"phase":         phase,
		"result":        result,
		"counts":        counts,
		"failed_checks": failed,
		"summary":       fmt.Sprintf("CI %s: %d passed, %d failed, %d skipped, %d pending.", phase, counts.Passed, counts.Failed, counts.Skipped, counts.Pending),
	})
}
