// Package pr defines the canonical identity of a GitHub pull request. It is a
// leaf package: no network, storage, or model SDK dependency.
package pr

import (
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"regexp"
	"strconv"
	"strings"
)

var (
	ownerPattern = regexp.MustCompile(`^[A-Za-z0-9][A-Za-z0-9-]{0,38}$`)
	repoPattern  = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,100}$`)
	pathPattern  = regexp.MustCompile(`^/([^/]+)/([^/]+)/pull/([0-9]+)/?$`)
)

// Key is a canonical (lowercase owner/repository, positive 32-bit number)
// pull request identity. Construct it with New, ParseURL, or FromArguments.
type Key struct {
	Owner  string
	Repo   string
	Number int
}

// New validates and canonicalizes an identity.
func New(owner, repo string, number int) (Key, error) {
	if !ownerPattern.MatchString(owner) {
		return Key{}, fmt.Errorf("invalid GitHub owner %q", owner)
	}
	if !repoPattern.MatchString(repo) || repo == "." || repo == ".." {
		return Key{}, fmt.Errorf("invalid GitHub repository %q", repo)
	}
	if number <= 0 || number > math.MaxInt32 {
		return Key{}, fmt.Errorf("pull request number must be a positive 32-bit integer")
	}
	return Key{
		Owner:  strings.ToLower(owner),
		Repo:   strings.ToLower(repo),
		Number: number,
	}, nil
}

// ParseURL accepts only an exact https://github.com/owner/repo/pull/N reference.
// It never fetches the URL.
func ParseURL(raw string) (Key, error) {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || u.Scheme != "https" || u.Host != "github.com" || u.User != nil || u.Opaque != "" {
		return Key{}, fmt.Errorf("expected https://github.com/owner/repo/pull/number")
	}
	parts := pathPattern.FindStringSubmatch(u.EscapedPath())
	if parts == nil {
		return Key{}, fmt.Errorf("expected a GitHub pull request URL")
	}
	n, err := strconv.ParseInt(parts[3], 10, 64)
	if err != nil || n > math.MaxInt32 {
		return Key{}, fmt.Errorf("pull request number must be a positive 32-bit integer")
	}
	return New(parts[1], parts[2], int(n))
}

// FromArguments reads the structured {owner, repo, pr_number} identity used
// by GitHub event subscriptions. pr_number may be a JSON number or numeric string.
func FromArguments(args map[string]any) (Key, error) {
	owner, _ := args["owner"].(string)
	repo, _ := args["repo"].(string)
	raw, err := json.Marshal(args["pr_number"])
	if err != nil {
		return Key{}, fmt.Errorf("invalid PR number")
	}
	var number json.Number
	if err := json.Unmarshal(raw, &number); err != nil {
		return Key{}, fmt.Errorf("invalid PR number")
	}
	n, err := number.Int64()
	if err != nil || n <= 0 || n > math.MaxInt32 {
		return Key{}, fmt.Errorf("invalid PR number")
	}
	return New(strings.TrimSpace(owner), strings.TrimSpace(repo), int(n))
}

// URL is the canonical web URL.
func (k Key) URL() string {
	return fmt.Sprintf("https://github.com/%s/%s/pull/%d", k.Owner, k.Repo, k.Number)
}

// String is the short owner/repo#N form.
func (k Key) String() string {
	return fmt.Sprintf("%s/%s#%d", k.Owner, k.Repo, k.Number)
}
