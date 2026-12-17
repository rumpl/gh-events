package mcpevents

import (
	"bytes"
	"context"
	"io"
	"net"
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

type stubSource struct {
	events       []EventDescriptor
	tools        []Tool
	ch           chan Event
	subscribed   chan context.Context
	unsubscribed chan struct{}
}

func (s *stubSource) Events() []EventDescriptor { return s.events }
func (s *stubSource) Tools() []Tool             { return s.tools }
func (s *stubSource) Subscribe(ctx context.Context, _ string, _ map[string]any) (<-chan Event, func(), error) {
	s.subscribed <- ctx
	return s.ch, func() { close(s.unsubscribed) }, nil
}

func TestHTTPGuardContext(t *testing.T) {
	src := &stubSource{
		events:       []EventDescriptor{{Name: "test.event"}},
		subscribed:   make(chan context.Context, 1),
		unsubscribed: make(chan struct{}),
	}
	srv, err := Listen("", "test-events", src)
	require.NoError(t, err)
	defer func() { _ = srv.Close(t.Context()) }()

	type key struct{}
	srv.SetStreamGuard(func(r *http.Request, _ string, _ map[string]any) (context.Context, func(), func(), error) {
		ctx, cancel := context.WithCancel(context.WithValue(r.Context(), key{}, "guard"))
		return ctx, cancel, cancel, nil
	})
	require.NoError(t, srv.Start())
	client := &http.Client{Timeout: 5 * time.Second}
	body := bytes.NewBufferString(`{"jsonrpc":"2.0","id":1,"method":"events/stream","params":{"name":"test.event"}}`)
	resp, err := client.Post(srv.URL(), "application/json", body)
	require.NoError(t, err)
	defer func() { _ = resp.Body.Close() }()
	data, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Contains(t, string(data), "notifications/events/active")
	streamCtx := <-src.subscribed
	require.Equal(t, "guard", streamCtx.Value(key{}))
	require.ErrorIs(t, streamCtx.Err(), context.Canceled)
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
