package mcpevents

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"io"
	"sync"
	"time"
)

// ServeStdio serves the SEP-3415 MCP protocol over newline-delimited JSON-RPC
// on r (typically os.Stdin) and w (typically os.Stdout). It returns when ctx is
// cancelled or r reaches EOF, after waiting for in-flight handlers and active
// event streams to finish.
func ServeStdio(ctx context.Context, name string, source Source, r io.Reader, w io.Writer) error {
	runCtx, cancelAll := context.WithCancel(ctx)
	defer cancelAll()

	st := &stdioServer{
		proto:    newProtocol(name, source),
		w:        w,
		inflight: make(map[string]context.CancelFunc),
	}

	// Read lines in a goroutine so ctx cancellation unblocks ServeStdio promptly
	// even if r is a blocking stdin pipe.
	type lineMsg struct {
		data []byte
		err  error
	}
	lines := make(chan lineMsg, 1)
	go func() {
		defer close(lines)
		scanner := bufio.NewScanner(r)
		// Allow large JSON-RPC payloads (up to 4 MiB).
		scanner.Buffer(make([]byte, 0, 64*1024), 4*1024*1024)
		for scanner.Scan() {
			raw := bytes.TrimSpace(scanner.Bytes())
			if len(raw) == 0 {
				continue
			}
			cp := append([]byte(nil), raw...)
			select {
			case lines <- lineMsg{data: cp}:
			case <-runCtx.Done():
				return
			}
		}
		if err := scanner.Err(); err != nil {
			select {
			case lines <- lineMsg{err: err}:
			case <-runCtx.Done():
			}
		}
	}()

	var readErr error
	for {
		select {
		case <-runCtx.Done():
			goto shutdown
		case msg, ok := <-lines:
			if !ok {
				goto shutdown
			}
			if msg.err != nil {
				readErr = msg.err
				goto shutdown
			}
			st.handleLine(runCtx, msg.data)
		}
	}

shutdown:
	cancelAll()
	st.wg.Wait()
	return readErr
}

type stdioServer struct {
	proto protocol

	writeMu sync.Mutex
	w       io.Writer

	mu       sync.Mutex
	inflight map[string]context.CancelFunc
	wg       sync.WaitGroup
}

func (s *stdioServer) writeRaw(line []byte) error {
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if _, err := s.w.Write(line); err != nil {
		return err
	}
	_, err := s.w.Write([]byte{'\n'})
	return err
}

func (s *stdioServer) writeResponse(id json.RawMessage, key string, value any) {
	data, err := json.Marshal(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		key:       value,
	})
	if err != nil {
		return
	}
	if err := s.writeRaw(data); err != nil {
		s.proto.logger.Debug("stdio write failed", "error", err)
	}
}

func (s *stdioServer) writeResult(id json.RawMessage, result any) {
	s.writeResponse(id, "result", result)
}

func (s *stdioServer) writeError(id json.RawMessage, e *rpcError) {
	s.writeResponse(id, "error", e)
}

func canonicalID(raw json.RawMessage) string {
	var compacted bytes.Buffer
	if err := json.Compact(&compacted, raw); err != nil {
		return string(bytes.TrimSpace(raw))
	}
	return compacted.String()
}

func (s *stdioServer) trackRequest(id json.RawMessage, cancel context.CancelFunc) string {
	key := canonicalID(id)
	s.mu.Lock()
	s.inflight[key] = cancel
	s.mu.Unlock()
	return key
}

func (s *stdioServer) untrackRequest(key string) {
	s.mu.Lock()
	delete(s.inflight, key)
	s.mu.Unlock()
}

func (s *stdioServer) cancelRequest(id json.RawMessage) {
	key := canonicalID(id)
	s.mu.Lock()
	cancel := s.inflight[key]
	s.mu.Unlock()
	if cancel != nil {
		cancel()
	}
}

func (s *stdioServer) handleLine(ctx context.Context, line []byte) {
	var req rpcRequest
	if err := json.Unmarshal(line, &req); err != nil {
		s.proto.logger.Debug("ignoring malformed stdio JSON-RPC message", "error", err)
		return
	}

	// JSON-RPC notifications (no ID).
	if len(req.ID) == 0 || string(req.ID) == "null" {
		if req.Method == "notifications/cancelled" {
			var p struct {
				RequestID json.RawMessage `json:"requestId"`
			}
			if json.Unmarshal(req.Params, &p) == nil && len(p.RequestID) > 0 {
				s.cancelRequest(p.RequestID)
			}
		}
		return
	}

	switch req.Method {
	case "initialize":
		s.writeResult(req.ID, s.proto.initializeResult())
	case "server/discover":
		s.writeResult(req.ID, s.proto.discoverResult())
	case "ping":
		s.writeResult(req.ID, map[string]any{})
	case "tools/list":
		s.writeResult(req.ID, map[string]any{
			"resultType": "complete",
			"tools":      s.proto.toolList(),
		})
	case "tools/call":
		s.startToolCall(ctx, req.ID, req.Params)
	case "events/list":
		s.writeResult(req.ID, map[string]any{
			"resultType": "complete",
			"events":     s.proto.eventList(),
		})
	case "events/stream":
		s.startEventsStream(ctx, req.ID, req.Params)
	default:
		s.writeResult(req.ID, map[string]any{
			"resultType": "complete",
		})
	}
}

func (s *stdioServer) startToolCall(ctx context.Context, id json.RawMessage, params json.RawMessage) {
	callCtx, cancel := context.WithCancel(ctx)
	key := s.trackRequest(id, cancel)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		defer s.untrackRequest(key)

		res, rpcErr := s.proto.callTool(callCtx, params)
		if rpcErr != nil {
			s.writeError(id, rpcErr)
			return
		}
		s.writeResult(id, res)
	}()
}

func (s *stdioServer) startEventsStream(ctx context.Context, id json.RawMessage, params json.RawMessage) {
	cp, rpcErr := s.proto.parseStreamParams(params)
	if rpcErr != nil {
		s.writeError(id, rpcErr)
		return
	}
	streamCtx, cancel := context.WithCancel(ctx)
	events, unsubscribe, err := s.proto.source.Subscribe(streamCtx, cp.Name, cp.Arguments)
	if err != nil {
		cancel()
		s.writeError(id, &rpcError{Code: -32602, Message: err.Error()})
		return
	}

	key := s.trackRequest(id, cancel)
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		defer cancel()
		defer s.untrackRequest(key)
		defer unsubscribe()

		notify := func(method string, values map[string]any) bool {
			data := marshalEventNotification(id, method, values)
			return s.writeRaw(data) == nil
		}

		if !notify("notifications/events/active", map[string]any{
			"cursor": nil,
		}) {
			return
		}

		heartbeat := time.NewTicker(heartbeatInterval)
		defer heartbeat.Stop()

		for {
			select {
			case <-streamCtx.Done():
				// If the parent server context is still alive (i.e. this stream
				// was cancelled individually), close out the RPC cleanly.
				if ctx.Err() == nil {
					s.writeResult(id, map[string]any{
						"resultType": "complete",
					})
				}
				return
			case <-heartbeat.C:
				if !notify("notifications/events/heartbeat", map[string]any{
					"cursor": nil,
				}) {
					return
				}
			case ev, ok := <-events:
				if !ok {
					if ctx.Err() == nil {
						s.writeResult(id, map[string]any{
							"resultType": "complete",
						})
					}
					return
				}
				if !notify("notifications/events/event", eventNotificationValues(ev)) {
					return
				}
			}
		}
	}()
}
