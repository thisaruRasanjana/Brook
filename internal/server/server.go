// Package server implements the TCP transport listener, connection management, and request dispatch loop.
package server

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"sync"
	"time"

	"github.com/brook/internal/api"
	"github.com/brook/internal/wire/native"
)

// RequestObserver observes handled RPC completions.
type RequestObserver interface {
	ObserveRequest(apiName, status string, d time.Duration)
}

// Codec translates wire protocol frames to and from internal api structs.
type Codec interface {
	DecodeRequest(frame []byte) (api.RequestHeader, api.Request, error)
	WriteResponse(dst io.Writer, hdr api.RequestHeader, req api.Request, resp api.Response) error
}

type nativeCodec struct{}

func (nativeCodec) DecodeRequest(frame []byte) (api.RequestHeader, api.Request, error) {
	return native.DecodeRequest(frame)
}

func (nativeCodec) WriteResponse(dst io.Writer, hdr api.RequestHeader, _ api.Request, resp api.Response) error {
	return native.WriteResponse(dst, hdr.CorrelationID, resp)
}

// Config configures the TCP server transport.
type Config struct {
	ListenAddr     string
	MaxFrameSize   int32
	IdleTimeout    time.Duration
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	MaxConnections int
	Observer       RequestObserver
	Codec          Codec
}

// DefaultConfig returns sensible server defaults.
func DefaultConfig() Config {
	return Config{
		ListenAddr:     ":9092",
		MaxFrameSize:   native.DefaultMaxFrameSize,
		IdleTimeout:    5 * time.Minute,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   30 * time.Second,
		MaxConnections: 1024,
	}
}

func (c Config) withDefaults() Config {
	d := DefaultConfig()
	if c.ListenAddr == "" {
		c.ListenAddr = d.ListenAddr
	}
	if c.MaxFrameSize <= 0 {
		c.MaxFrameSize = d.MaxFrameSize
	}
	if c.IdleTimeout <= 0 {
		c.IdleTimeout = d.IdleTimeout
	}
	if c.ReadTimeout <= 0 {
		c.ReadTimeout = d.ReadTimeout
	}
	if c.WriteTimeout <= 0 {
		c.WriteTimeout = d.WriteTimeout
	}
	if c.MaxConnections <= 0 {
		c.MaxConnections = d.MaxConnections
	}
	if c.Codec == nil {
		c.Codec = nativeCodec{}
	}
	return c
}

// Server accepts TCP connections and dispatches decoded native-protocol requests to an api.Handler.
type Server struct {
	cfg     Config
	handler api.Handler
	logger  *slog.Logger

	mu     sync.Mutex
	ln     net.Listener
	closed bool
	conns  map[net.Conn]struct{}
	sem    chan struct{}
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// New constructs a Server with cfg, handler, and logger.
func New(cfg Config, handler api.Handler, logger *slog.Logger) *Server {
	cfg = cfg.withDefaults()
	if logger == nil {
		logger = slog.Default()
	}
	return &Server{
		cfg:     cfg,
		handler: handler,
		logger:  logger,
		conns:   make(map[net.Conn]struct{}),
		sem:     make(chan struct{}, cfg.MaxConnections),
	}
}

// Start binds cfg.ListenAddr and serves connections until ctx is cancelled or Shutdown is called.
func (s *Server) Start(ctx context.Context) error {
	ln, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return fmt.Errorf("server: listen %s: %w", s.cfg.ListenAddr, err)
	}
	return s.Serve(ctx, ln)
}

// Serve accepts connections on ln until ctx is cancelled or Shutdown is called.
func (s *Server) Serve(ctx context.Context, ln net.Listener) error {
	srvCtx, cancel := context.WithCancel(ctx)

	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		cancel()
		_ = ln.Close()
		return errors.New("server: already closed")
	}
	s.ln = ln
	s.cancel = cancel
	s.mu.Unlock()

	go func() {
		<-srvCtx.Done()
		_ = ln.Close()
	}()

	for {
		conn, err := ln.Accept()
		if err != nil {
			select {
			case <-srvCtx.Done():
				return nil
			default:
			}
			if errors.Is(err, net.ErrClosed) {
				return nil
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				continue
			}
			return fmt.Errorf("server: accept: %w", err)
		}

		select {
		case s.sem <- struct{}{}:
		default:
			s.logger.Warn("connection rejected: max connections reached", "remote_addr", conn.RemoteAddr().String())
			_ = conn.Close()
			continue
		}

		s.mu.Lock()
		if s.closed {
			s.mu.Unlock()
			<-s.sem
			_ = conn.Close()
			return nil
		}
		s.conns[conn] = struct{}{}
		s.mu.Unlock()

		s.wg.Add(1)
		go func(c net.Conn) {
			defer s.wg.Done()
			defer func() { <-s.sem }()
			s.handleConn(srvCtx, c)
		}(conn)
	}
}

// Addr returns the bound listener address, or nil if the server has not started.
func (s *Server) Addr() net.Addr {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.ln == nil {
		return nil
	}
	return s.ln.Addr()
}

// Shutdown stops accepting connections, closes active connections, and waits for handlers to finish.
func (s *Server) Shutdown(ctx context.Context) error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	if s.cancel != nil {
		s.cancel()
	}
	if s.ln != nil {
		_ = s.ln.Close()
	}
	for c := range s.conns {
		_ = c.Close()
	}
	s.mu.Unlock()

	done := make(chan struct{})
	go func() {
		s.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (s *Server) handleConn(ctx context.Context, conn net.Conn) {
	defer func() {
		s.mu.Lock()
		delete(s.conns, conn)
		s.mu.Unlock()
		_ = conn.Close()
	}()

	remote := conn.RemoteAddr().String()

	for {
		frame, err := s.readFrame(conn)
		if err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, net.ErrClosed) || ctx.Err() != nil {
				return
			}
			var netErr net.Error
			if errors.As(err, &netErr) && netErr.Timeout() {
				s.logger.Debug("closing idle/timed-out connection", "remote_addr", remote)
				return
			}
			s.logger.Warn("closing connection due to malformed frame", "remote_addr", remote, "err", err)
			return
		}

		hdr, req, err := s.cfg.Codec.DecodeRequest(frame)
		if err != nil {
			if hdr.APIKey == api.APIApiVersions && hdr.CorrelationID != 0 {
				_ = conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout))
				if wErr := s.cfg.Codec.WriteResponse(conn, hdr, nil, &api.ApiVersionsResponse{
					ErrorCode: api.ErrUnsupportedVersion,
				}); wErr != nil {
					return
				}
				continue
			}
			s.logger.Warn("closing connection due to invalid request", "remote_addr", remote, "err", err)
			return
		}

		reqStart := time.Now()
		resp, err := s.handler.Handle(ctx, hdr, req)
		if err != nil {
			if s.cfg.Observer != nil {
				s.cfg.Observer.ObserveRequest(hdr.APIKey.String(), "error", time.Since(reqStart))
			}
			if ctx.Err() != nil {
				return
			}
			s.logger.Error("handler error", "remote_addr", remote, "api_key", hdr.APIKey.String(), "err", err)
			return
		}
		if resp == nil {
			if s.cfg.Observer != nil {
				s.cfg.Observer.ObserveRequest(hdr.APIKey.String(), "ok", time.Since(reqStart))
			}
			continue
		}

		if err := conn.SetWriteDeadline(time.Now().Add(s.cfg.WriteTimeout)); err != nil {
			if s.cfg.Observer != nil {
				s.cfg.Observer.ObserveRequest(hdr.APIKey.String(), "error", time.Since(reqStart))
			}
			return
		}
		if err := s.cfg.Codec.WriteResponse(conn, hdr, req, resp); err != nil {
			if s.cfg.Observer != nil {
				s.cfg.Observer.ObserveRequest(hdr.APIKey.String(), "error", time.Since(reqStart))
			}
			s.logger.Debug("write response failed", "remote_addr", remote, "err", err)
			return
		}
		if s.cfg.Observer != nil {
			s.cfg.Observer.ObserveRequest(hdr.APIKey.String(), "ok", time.Since(reqStart))
		}
	}
}

func (s *Server) readFrame(conn net.Conn) ([]byte, error) {
	if err := conn.SetReadDeadline(time.Now().Add(s.cfg.IdleTimeout)); err != nil {
		return nil, err
	}
	var lenBuf [4]byte
	if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
		return nil, err
	}

	size := int32(binary.BigEndian.Uint32(lenBuf[:]))
	if size <= 0 {
		return nil, fmt.Errorf("%w: non-positive frame size %d", native.ErrInvalidFrame, size)
	}
	if size > s.cfg.MaxFrameSize {
		return nil, fmt.Errorf("%w: size %d > max %d", native.ErrFrameTooLarge, size, s.cfg.MaxFrameSize)
	}

	if err := conn.SetReadDeadline(time.Now().Add(s.cfg.ReadTimeout)); err != nil {
		return nil, err
	}
	buf := make([]byte, size)
	if _, err := io.ReadFull(conn, buf); err != nil {
		return nil, err
	}
	return buf, nil
}
