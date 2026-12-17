package api

// Snapshot combines the REST pull request with its optional GraphQL queue entry.
type Snapshot struct {
	Number         int          `json:"number"`
	Title          string       `json:"title"`
	CreatedAt      string       `json:"created_at,omitempty"`
	State          string       `json:"state"` // open | closed
	Draft          bool         `json:"draft"`
	Merged         bool         `json:"merged"`
	Mergeable      *bool        `json:"mergeable,omitempty"`
	MergeableState string       `json:"mergeable_state"` // clean | dirty | behind | blocked | unstable | draft | has_hooks | unknown
	Conflicts      bool         `json:"conflicts,omitempty"`
	MergeQueue     *MergeQueue  `json:"merge_queue,omitempty"` // nil if unknown
	HTMLURL        string       `json:"html_url"`
	HeadSHA        string       `json:"head_sha"`
	HeadRef        string       `json:"head_ref"`
	CIStatus       string       `json:"ci_status"` // queued | in_progress | pending | success | failure | neutral | unknown
	CISummary      string       `json:"ci_summary,omitempty"`
	CheckRuns      []CheckRun   `json:"check_runs,omitempty"`
	Reviews        []Review     `json:"reviews,omitempty"`
	Comments       []Comment    `json:"comments,omitempty"`
	IssueComments  []Comment    `json:"issue_comments,omitempty"`
	Missing        MissingParts `json:"missing,omitzero"`
}

// MergeQueue describes membership, or the most recent removal if GitHub reports one.
type MergeQueue struct {
	Queued        bool   `json:"queued"`
	State         string `json:"state,omitempty"`
	Position      int    `json:"position,omitempty"`
	RemovalReason string `json:"removal_reason,omitempty"`
	RemovedBy     string `json:"removed_by,omitempty"`
}

// MissingParts flags the best-effort parts of a snapshot that could not be
// fetched. A missing part says nothing about the PR, so it is never compared
// with a fetched one: doing so would report everything that reappears as new.
type MissingParts struct {
	CI            bool `json:"ci,omitempty"`
	Reviews       bool `json:"reviews,omitempty"`
	Comments      bool `json:"comments,omitempty"`
	IssueComments bool `json:"issue_comments,omitempty"`
}

type Review struct {
	ID    int64  `json:"id"`
	User  string `json:"user"`
	State string `json:"state"` // APPROVED | CHANGES_REQUESTED | COMMENTED
	Body  string `json:"body"`
}

type Comment struct {
	ID   int64  `json:"id"`
	User string `json:"user"`
	Path string `json:"path,omitempty"`
	Body string `json:"body"`
}

// CheckRun preserves GitHub's check identity and execution status independently
// of its conclusion, which is unset until the check completes.
type CheckRun struct {
	ID         int64  `json:"id"`
	Name       string `json:"name"`
	Status     string `json:"status"`
	Conclusion string `json:"conclusion"`
	HTMLURL    string `json:"html_url"`
}
