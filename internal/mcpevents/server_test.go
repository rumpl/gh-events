package mcpevents

import (
	"bytes"
	"context"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type stubSource struct {
	tools []Tool
}

func (s *stubSource) Events() []EventDescriptor { return nil }
func (s *stubSource) Tools() []Tool             { return s.tools }
func (s *stubSource) Subscribe(string, map[string]any) (<-chan Event, func(), error) {
	return nil, func() {}, nil
}

func TestServerCloseForcesLingeringSocket(t *testing.T) {
	srv, err := Serve("", "test-events", &stubSource{})
	require.NoError(t, err)

	u, err := url.Parse(srv.URL())
	require.NoError(t, err)

	// Open a TCP connection without sending request headers so net/http keeps it
	// in StateNew for ReadHeaderTimeout (10s).
	conn, err := net.Dial("tcp", u.Host)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	// Give the server's accept loop a moment to register the connection.
	time.Sleep(20 * time.Millisecond)

	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Second)
	defer cancel()

	start := time.Now()
	err = srv.Close(ctx)
	require.NoError(t, err)
	require.Less(t, time.Since(start), time.Second)
}

func TestServerCloseRespectsContextForStuckHandler(t *testing.T) {
	entered := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })

	srv, err := Serve("", "test-events", &stubSource{
		tools: []Tool{
			{
				Name: "hang",
				Call: func(context.Context, map[string]any) (string, error) {
					close(entered)
					<-release
					return "ok", nil
				},
			},
		},
	})
	require.NoError(t, err)

	reqDone := make(chan struct{})
	go func() {
		defer close(reqDone)
		body := bytes.NewBufferString(`{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"hang","arguments":{}}}`)
		resp, err := http.Post(srv.URL(), "application/json", body)
		if err == nil {
			_ = resp.Body.Close()
		}
	}()
	<-entered

	ctx, cancel := context.WithTimeout(t.Context(), 400*time.Millisecond)
	defer cancel()

	err = srv.Close(ctx)
	require.ErrorIs(t, err, context.DeadlineExceeded)
}
