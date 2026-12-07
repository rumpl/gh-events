package mcpevents

import (
	"bufio"
	"context"
	"encoding/json"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

type streamSource struct {
	mu           sync.Mutex
	events       []EventDescriptor
	tools        []Tool
	ch           chan Event
	unsubscribed chan struct{}
}

func (s *streamSource) Events() []EventDescriptor { return s.events }
func (s *streamSource) Tools() []Tool             { return s.tools }
func (s *streamSource) Subscribe(_ string, _ map[string]any) (<-chan Event, func(), error) {
	s.mu.Lock()
	ch := s.ch
	unsubCh := s.unsubscribed
	s.mu.Unlock()
	var once sync.Once
	return ch, func() {
		once.Do(func() {
			if unsubCh != nil {
				close(unsubCh)
			}
		})
	}, nil
}

func TestServeStdioLifecycleAndCancellation(t *testing.T) {
	t.Parallel()

	inR, inW := io.Pipe()
	outR, outW := io.Pipe()

	evCh := make(chan Event, 4)
	unsubCh := make(chan struct{})
	src := &streamSource{
		events: []EventDescriptor{
			{Name: "test.event", Description: "test", InputSchema: map[string]any{"type": "object"}},
		},
		tools: []Tool{
			{
				Name: "echo",
				Call: func(_ context.Context, args map[string]any) (string, error) {
					return args["msg"].(string), nil
				},
			},
		},
		ch:           evCh,
		unsubscribed: unsubCh,
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		done <- ServeStdio(ctx, "test-stdio", src, inR, outW)
		_ = outW.Close()
	}()

	messages := make(chan map[string]any, 16)
	go func() {
		defer close(messages)
		scanner := bufio.NewScanner(outR)
		for scanner.Scan() {
			var m map[string]any
			if json.Unmarshal(scanner.Bytes(), &m) == nil {
				messages <- m
			}
		}
	}()

	send := func(msg map[string]any) {
		raw, err := json.Marshal(msg)
		require.NoError(t, err)
		_, err = inW.Write(append(raw, '\n'))
		require.NoError(t, err)
	}
	next := func() map[string]any {
		t.Helper()
		select {
		case m, ok := <-messages:
			require.True(t, ok, "stdout closed unexpectedly")
			return m
		case <-time.After(2 * time.Second):
			require.Fail(t, "timed out waiting for stdio message")
			return nil
		}
	}

	// initialize
	send(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": map[string]any{}})
	initMsg := next()
	assert.Equal(t, float64(1), initMsg["id"])
	assert.Equal(t, protocolVersion, initMsg["result"].(map[string]any)["protocolVersion"])

	// open events/stream
	send(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "events/stream",
		"params":  map[string]any{"name": "test.event", "arguments": map[string]any{}},
	})
	activeMsg := next()
	assert.Equal(t, "notifications/events/active", activeMsg["method"])
	meta := activeMsg["params"].(map[string]any)["_meta"].(map[string]any)
	assert.Equal(t, float64(2), meta[subscriptionIDMeta])

	// tools/call works concurrently while events/stream is active
	send(map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "echo", "arguments": map[string]any{"msg": "hello"}},
	})
	toolMsg := next()
	assert.Equal(t, float64(3), toolMsg["id"])
	content := toolMsg["result"].(map[string]any)["content"].([]any)
	assert.Equal(t, "hello", content[0].(map[string]any)["text"])

	// push an event
	evCh <- Event{
		ID:        "ev-1",
		Name:      "test.event",
		Timestamp: time.Now().UTC(),
		Data:      map[string]any{"k": "v"},
	}
	evMsg := next()
	assert.Equal(t, "notifications/events/event", evMsg["method"])
	assert.Equal(t, "ev-1", evMsg["params"].(map[string]any)["eventId"])

	// cancel subscription via notifications/cancelled
	send(map[string]any{
		"jsonrpc": "2.0",
		"method":  "notifications/cancelled",
		"params":  map[string]any{"requestId": 2},
	})

	select {
	case <-unsubCh:
	case <-time.After(2 * time.Second):
		require.Fail(t, "expected unsubscribe after notifications/cancelled")
	}

	completeMsg := next()
	assert.Equal(t, float64(2), completeMsg["id"])
	assert.Equal(t, "complete", completeMsg["result"].(map[string]any)["resultType"])

	// EOF on stdin shuts down cleanly
	require.NoError(t, inW.Close())
	require.NoError(t, <-done)
}
