// Package mcpevents serves MCP tools and SEP-3415 event streams over HTTP and stdio.
package mcpevents

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"slices"
	"time"
)

const (
	eventsExtension    = "io.modelcontextprotocol/events"
	subscriptionIDMeta = "io.modelcontextprotocol/subscriptionId"
	protocolVersion    = "2026-07-28"

	heartbeatInterval = 25 * time.Second
	shutdownGrace     = 250 * time.Millisecond
)

// Event is one push event delivered on a subscription stream.
type Event struct {
	ID        string         `json:"event_id"`
	Name      string         `json:"name"`
	Timestamp time.Time      `json:"timestamp"`
	Data      map[string]any `json:"data"`
}

// EventDescriptor advertises an event type clients may subscribe to.
type EventDescriptor struct {
	Name        string
	Description string
	// InputSchema is the JSON schema of the subscription arguments.
	InputSchema map[string]any
}

// Tool is a regular MCP tool served next to the events.
type Tool struct {
	Name        string
	Description string
	InputSchema map[string]any
	// Call returns the tool's text result; an error is reported to the client
	// as a failed tool call.
	Call func(ctx context.Context, arguments map[string]any) (string, error)
}

// Source is what a Server exposes: the events it can push and, optionally, tools.
// Sources can supply a transport logger by implementing Logger() *slog.Logger.
type Source interface {
	// Events lists the event types clients may subscribe to.
	Events() []EventDescriptor
	// Tools lists the regular MCP tools served next to the events.
	Tools() []Tool
	// Subscribe opens a stream of eventName events for the given arguments.
	// ctx is the stream context, including values from the HTTP stream guard.
	// Both transports call unsubscribe when the stream ends.
	Subscribe(ctx context.Context, eventName string, arguments map[string]any) (events <-chan Event, unsubscribe func(), err error)
}

type rpcRequest struct {
	ID     json.RawMessage `json:"id"`
	Method string          `json:"method"`
	Params json.RawMessage `json:"params"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// callParams is the shape shared by tools/call and events/stream.
type callParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

// protocol implements the transport-agnostic SEP-3415 MCP methods shared by
// Streamable HTTP and stdio servers.
type protocol struct {
	name   string
	source Source
	logger *slog.Logger
}

func newProtocol(name string, source Source) protocol {
	var logger *slog.Logger
	if s, ok := source.(interface{ Logger() *slog.Logger }); ok {
		logger = s.Logger()
	}
	return protocol{name: name, source: source, logger: cmp.Or(logger, slog.Default())}
}

func (p protocol) capabilities() map[string]any {
	return map[string]any{
		"tools": map[string]any{},
		"extensions": map[string]any{
			eventsExtension: map[string]any{},
		},
	}
}

func (p protocol) initializeResult() map[string]any {
	return map[string]any{
		"protocolVersion": protocolVersion,
		"capabilities":    p.capabilities(),
		"serverInfo": map[string]any{
			"name":    p.name,
			"version": "1.0.0",
		},
	}
}

func (p protocol) discoverResult() map[string]any {
	return map[string]any{
		"resultType": "complete",
		"supportedVersions": []string{
			protocolVersion,
		},
		"capabilities": p.capabilities(),
	}
}

func (p protocol) toolList() []map[string]any {
	out := make([]map[string]any, 0, len(p.source.Tools()))
	for _, tool := range p.source.Tools() {
		out = append(out, map[string]any{
			"name":        tool.Name,
			"description": tool.Description,
			"inputSchema": tool.InputSchema,
		})
	}
	return out
}

func (p protocol) eventList() []map[string]any {
	out := make([]map[string]any, 0, len(p.source.Events()))
	for _, ev := range p.source.Events() {
		out = append(out, map[string]any{
			"name":        ev.Name,
			"description": ev.Description,
			"delivery": []string{
				"push",
			},
			"inputSchema": ev.InputSchema,
			"payloadSchema": map[string]any{
				"type": "object",
			},
		})
	}
	return out
}

func (p protocol) callTool(ctx context.Context, params json.RawMessage) (map[string]any, *rpcError) {
	var cp callParams
	if err := json.Unmarshal(params, &cp); err != nil {
		return nil, &rpcError{Code: -32602, Message: "invalid tool call params"}
	}
	tools := p.source.Tools()
	i := slices.IndexFunc(tools, func(t Tool) bool { return t.Name == cp.Name })
	if i < 0 {
		return nil, &rpcError{Code: -32601, Message: fmt.Sprintf("unknown tool %q", cp.Name)}
	}

	text, err := tools[i].Call(ctx, cp.Arguments)
	result := map[string]any{
		"content": []map[string]any{
			{
				"type": "text",
				"text": text,
			},
		},
	}
	if err != nil {
		result["isError"] = true
		result["content"] = []map[string]any{
			{
				"type": "text",
				"text": err.Error(),
			},
		}
	}
	return result, nil
}

func (p protocol) parseStreamParams(params json.RawMessage) (callParams, *rpcError) {
	var cp callParams
	if err := json.Unmarshal(params, &cp); err != nil {
		return callParams{}, &rpcError{Code: -32602, Message: "invalid events/stream params"}
	}
	if !slices.ContainsFunc(p.source.Events(), func(ev EventDescriptor) bool { return ev.Name == cp.Name }) {
		return callParams{}, &rpcError{Code: -32602, Message: fmt.Sprintf("unknown event %q", cp.Name)}
	}
	return cp, nil
}

func marshalEventNotification(subID json.RawMessage, method string, values map[string]any) []byte {
	values["_meta"] = map[string]any{
		subscriptionIDMeta: subID,
	}
	data, _ := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"method":  method,
		"params":  values,
	})
	return data
}

func eventNotificationValues(ev Event) map[string]any {
	return map[string]any{
		"eventId":   ev.ID,
		"name":      ev.Name,
		"timestamp": ev.Timestamp.UTC().Format(time.RFC3339Nano),
		"data":      ev.Data,
	}
}
