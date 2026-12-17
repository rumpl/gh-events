package mcpevents

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync"
	"time"
)

// Server is a SEP-3415 Streamable HTTP MCP server. It speaks the protocol; a
// Source provides the events and tools.
type Server struct {
	proto       protocol
	httpSrv     *http.Server
	url         string
	streamGuard func(*http.Request, string, map[string]any) (context.Context, func(), func(), error)
	listener    net.Listener
	cancel      context.CancelFunc
	mu          sync.Mutex
	started     bool
	closed      bool
	done        chan struct{}
	errors      chan error
	handlers    sync.WaitGroup
}

// Serve starts a Server on addr for source. name is reported to clients as the
// MCP server name. If addr is empty, an ephemeral loopback address is chosen.
func Serve(addr, name string, source Source) (*Server, error) {
	s, err := Listen(addr, name, source)
	if err != nil {
		return nil, err
	}
	if err := s.Start(); err != nil {
		_ = s.Close(context.Background()) //rubocop:disable Lint/ContextConnectivity // convenience API has no caller context
		return nil, err
	}
	return s, nil
}

// Listen reserves the endpoint without accepting requests or launching work.
// If addr is empty, "127.0.0.1:0" is used.
func Listen(addr, name string, source Source) (*Server, error) {
	if addr == "" {
		addr = "127.0.0.1:0"
	}
	ln, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, fmt.Errorf("listening for %s MCP server on %s: %w", name, addr, err)
	}

	lifetime, cancel := context.WithCancel(context.Background())
	s := &Server{
		proto:    newProtocol(name, source),
		listener: ln,
		cancel:   cancel,
		done:     make(chan struct{}),
		errors:   make(chan error, 1),
		url:      "http://" + ln.Addr().String() + "/mcp",
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/mcp", s.handleMCP)
	s.httpSrv = &http.Server{
		Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			s.mu.Lock()
			if s.closed {
				s.mu.Unlock()
				http.Error(w, "shutting down", http.StatusServiceUnavailable)
				return
			}
			s.handlers.Add(1)
			s.mu.Unlock()
			defer s.handlers.Done()
			mux.ServeHTTP(w, r)
		}),
		ErrorLog:          slog.NewLogLogger(s.proto.logger.Handler(), slog.LevelError),
		BaseContext:       func(net.Listener) context.Context { return lifetime },
		ReadHeaderTimeout: 10 * time.Second,
	}
	return s, nil
}

// Start begins serving after guards and consumers have been wired.
func (s *Server) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.started {
		return fmt.Errorf("MCP server already started or closed")
	}
	s.started = true
	go func() {
		defer close(s.done)
		err := s.httpSrv.Serve(s.listener)
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			s.proto.logger.Error("MCP server stopped", "server", s.proto.name, "error", err)
			s.errors <- fmt.Errorf("%s: %w", s.proto.name, err)
		}
	}()
	return nil
}

// Errors reports unexpected serving failures; normal shutdown sends no error.
func (s *Server) Errors() <-chan error { return s.errors }

// SetStreamGuard installs an HTTP stream admission check before Start. On
// success the guard returns a context derived from r.Context(), a callback
// after the active notification, and a cleanup callback. Errors deny access.
func (s *Server) SetStreamGuard(guard func(*http.Request, string, map[string]any) (context.Context, func(), func(), error)) {
	s.streamGuard = guard
}

func (s *Server) URL() string {
	return s.url
}

func (s *Server) Close(ctx context.Context) error {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.cancel() // Cancel active streams before waiting for HTTP handlers.
		if !s.started {
			_ = s.listener.Close()
			close(s.done)
		}
	}
	s.mu.Unlock()
	// Give active handlers a brief graceful window to flush responses, then force
	// close lingering sockets (such as StateNew/keep-alive peers) so Shutdown
	// does not consume the caller's entire shutdown budget.
	graceCtx, cancelGrace := context.WithTimeout(ctx, shutdownGrace)
	err := s.httpSrv.Shutdown(graceCtx)
	cancelGrace()
	if err != nil {
		if closeErr := s.httpSrv.Close(); closeErr != nil {
			err = closeErr
		} else if ctx.Err() == nil {
			// Only the brief grace window expired, not the caller's deadline;
			// active handlers are still joined below.
			err = nil
		}
	}
	<-s.done
	handlersDone := make(chan struct{})
	go func() {
		defer close(handlersDone)
		s.handlers.Wait()
	}()
	select {
	case <-handlersDone:
		return err
	case <-ctx.Done():
		return errors.Join(err, ctx.Err())
	}
}

// rpcReply writes the JSON-RPC response to one HTTP request.
type rpcReply struct {
	w  http.ResponseWriter
	id json.RawMessage
}

func (r rpcReply) write(key string, value any) {
	r.w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(r.w).Encode(map[string]any{
		"jsonrpc": "2.0",
		"id":      r.id,
		key:       value,
	})
}

func (r rpcReply) result(result any) {
	r.write("result", result)
}

func (r rpcReply) err(e *rpcError) {
	r.write("error", e)
}

func (s *Server) handleMCP(w http.ResponseWriter, r *http.Request) {
	switch r.Method {
	case http.MethodGet:
		// Standalone SSE stream: keep it open until the client disconnects.
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.WriteHeader(http.StatusOK)
		_ = http.NewResponseController(w).Flush()
		<-r.Context().Done()
		return
	case http.MethodDelete:
		w.WriteHeader(http.StatusNoContent)
		return
	case http.MethodPost:
	default:
		w.WriteHeader(http.StatusMethodNotAllowed)
		return
	}

	var req rpcRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	// JSON-RPC notifications (no ID) receive 202 Accepted.
	if len(req.ID) == 0 || string(req.ID) == "null" {
		w.WriteHeader(http.StatusAccepted)
		return
	}
	reply := rpcReply{
		w:  w,
		id: req.ID,
	}

	switch req.Method {
	case "initialize":
		reply.result(s.proto.initializeResult())
	case "server/discover":
		reply.result(s.proto.discoverResult())
	case "ping":
		reply.result(map[string]any{})
	case "tools/list":
		reply.result(map[string]any{
			"resultType": "complete",
			"tools":      s.proto.toolList(),
		})
	case "tools/call":
		res, rpcErr := s.proto.callTool(r.Context(), req.Params)
		if rpcErr != nil {
			reply.err(rpcErr)
			return
		}
		reply.result(res)
	case "events/list":
		reply.result(map[string]any{
			"resultType": "complete",
			"events":     s.proto.eventList(),
		})
	case "events/stream":
		s.handleEventsStream(w, r, req.Params, reply)
	default:
		reply.result(map[string]any{
			"resultType": "complete",
		})
	}
}

func (s *Server) handleEventsStream(w http.ResponseWriter, r *http.Request, params json.RawMessage, reply rpcReply) {
	cp, rpcErr := s.proto.parseStreamParams(params)
	if rpcErr != nil {
		reply.err(rpcErr)
		return
	}
	streamCtx := r.Context()
	ready := func() {}
	if s.streamGuard != nil {
		guarded, activated, done, err := s.streamGuard(r, cp.Name, cp.Arguments)
		if err != nil {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		streamCtx = guarded
		ready = activated
		defer done()
	}
	events, unsubscribe, err := s.proto.source.Subscribe(streamCtx, cp.Name, cp.Arguments)
	if err != nil {
		reply.err(&rpcError{Code: -32602, Message: err.Error()})
		return
	}
	defer unsubscribe()

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.WriteHeader(http.StatusOK)

	notify := func(method string, values map[string]any) bool {
		data := marshalEventNotification(reply.id, method, values)
		if _, err := fmt.Fprintf(w, "event: message\r\ndata: %s\r\n\r\n", data); err != nil {
			return false
		}
		return http.NewResponseController(w).Flush() == nil
	}

	if !notify("notifications/events/active", map[string]any{
		"cursor": nil,
	}) {
		return
	}

	ready()
	heartbeat := time.NewTicker(heartbeatInterval)
	defer heartbeat.Stop()

	for {
		select {
		case <-streamCtx.Done():
			if r.Context().Err() == nil {
				for {
					select {
					case ev, ok := <-events:
						if !ok {
							return
						}
						if !notify("notifications/events/event", eventNotificationValues(ev)) {
							return
						}
					default:
						return
					}
				}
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
				return
			}
			if !notify("notifications/events/event", eventNotificationValues(ev)) {
				return
			}
		}
	}
}
