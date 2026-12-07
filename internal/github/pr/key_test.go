package pr_test

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/rumpl/gh-events/internal/github/pr"
)

func TestParseURL(t *testing.T) {
	for raw, want := range map[string]string{
		"https://github.com/Docker/Sluck/pull/7":          "https://github.com/docker/sluck/pull/7",
		"https://github.com/docker/sluck/pull/7/":         "https://github.com/docker/sluck/pull/7",
		"https://github.com/a/b.c_d-e/pull/1":             "https://github.com/a/b.c_d-e/pull/1",
		"http://github.com/docker/sluck/pull/7":           "",
		"https://gitlab.com/docker/sluck/pull/7":          "",
		"https://x@github.com/docker/sluck/pull/7":        "",
		"https://github.com/docker/sluck/issues/7":        "",
		"https://github.com/docker/sluck/pull/0":          "",
		"https://github.com/docker/../pull/7":             "",
		"https://github.com/-docker/sluck/pull/7":         "",
		"https://github.com/docker/sluck/pull/2147483648": "",
	} {
		key, err := pr.ParseURL(raw)
		if want == "" {
			require.Error(t, err, raw)
			continue
		}
		require.NoError(t, err, raw)
		require.Equal(t, want, key.URL(), raw)
	}
}

func TestFromArguments(t *testing.T) {
	want := pr.Key{
		Owner:  "docker",
		Repo:   "sluck",
		Number: 7,
	}
	for _, number := range []any{
		7,
		7.0,
		int64(7),
		"7",
	} {
		key, err := pr.FromArguments(map[string]any{
			"owner":     " Docker ",
			"repo":      "Sluck",
			"pr_number": number,
		})
		require.NoError(t, err, number)
		require.Equal(t, want, key)
	}
	for _, number := range []any{
		nil,
		0,
		-1,
		7.5,
		"seven",
		1 << 31,
	} {
		_, err := pr.FromArguments(map[string]any{
			"owner":     "docker",
			"repo":      "sluck",
			"pr_number": number,
		})
		require.Error(t, err, number)
	}
}
