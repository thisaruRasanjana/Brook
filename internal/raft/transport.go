package raft

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"time"
)

const maxRaftFrameSize = 16 * 1024 * 1024

// TCPTransport sends and receives Raft RPCs over persistent per-peer TCP connections.
type TCPTransport struct {
	localID   int32
	peerAddrs map[int32]string

	mu      sync.RWMutex
	handler func(Message)
	closed  bool

	ln     net.Listener
	queues map[int32]chan Message
	ctx    context.Context
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

// NewTCPTransport binds listenAddr and starts peer writer workers for peerAddrs.
func NewTCPTransport(localID int32, listenAddr string, peerAddrs map[int32]string) (*TCPTransport, error) {
	ln, err := net.Listen("tcp", listenAddr)
	if err != nil {
		return nil, fmt.Errorf("raft: listen %s: %w", listenAddr, err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	t := &TCPTransport{
		localID:   localID,
		peerAddrs: make(map[int32]string, len(peerAddrs)),
		ln:        ln,
		queues:    make(map[int32]chan Message, len(peerAddrs)),
		ctx:       ctx,
		cancel:    cancel,
	}
	for id, addr := range peerAddrs {
		t.peerAddrs[id] = addr
		if id == localID {
			continue
		}
		q := make(chan Message, 64)
		t.queues[id] = q
		t.wg.Add(1)
		go t.peerSendLoop(id, addr, q)
	}

	t.wg.Add(1)
	go t.acceptLoop()

	return t, nil
}

// Addr returns the bound listener address.
func (t *TCPTransport) Addr() net.Addr {
	return t.ln.Addr()
}

func (t *TCPTransport) SetHandler(fn func(Message)) {
	t.mu.Lock()
	t.handler = fn
	t.mu.Unlock()
}

func (t *TCPTransport) Send(msg Message) {
	t.mu.RLock()
	if t.closed {
		t.mu.RUnlock()
		return
	}
	q := t.queues[msg.To]
	t.mu.RUnlock()
	if q == nil {
		return
	}
	select {
	case q <- msg:
	default:
		// Drop when peer queue is full; Raft retries via heartbeats/election timers.
	}
}

func (t *TCPTransport) Close() error {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return nil
	}
	t.closed = true
	t.mu.Unlock()

	t.cancel()
	err := t.ln.Close()
	t.wg.Wait()
	return err
}

func (t *TCPTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			if t.ctx.Err() != nil || errors.Is(err, net.ErrClosed) {
				return
			}
			continue
		}
		t.wg.Add(1)
		go t.readConn(conn)
	}
}

func (t *TCPTransport) readConn(conn net.Conn) {
	defer t.wg.Done()
	defer conn.Close()

	go func() {
		<-t.ctx.Done()
		_ = conn.Close()
	}()

	var lenBuf [4]byte
	for {
		_ = conn.SetReadDeadline(time.Now().Add(30 * time.Second))
		if _, err := io.ReadFull(conn, lenBuf[:]); err != nil {
			return
		}
		size := binary.BigEndian.Uint32(lenBuf[:])
		if size == 0 || size > maxRaftFrameSize {
			return
		}
		buf := make([]byte, size)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		msg, err := decodeMessage(buf)
		if err != nil {
			return
		}
		t.mu.RLock()
		h := t.handler
		t.mu.RUnlock()
		if h != nil {
			h(msg)
		}
	}
}

func (t *TCPTransport) peerSendLoop(peerID int32, addr string, q <-chan Message) {
	defer t.wg.Done()
	var conn net.Conn
	defer func() {
		if conn != nil {
			_ = conn.Close()
		}
	}()

	dialer := net.Dialer{Timeout: 500 * time.Millisecond}

	for {
		select {
		case <-t.ctx.Done():
			return
		case msg := <-q:
			if conn == nil {
				c, err := dialer.DialContext(t.ctx, "tcp", addr)
				if err != nil {
					continue
				}
				conn = c
			}

			payload := encodeMessage(msg)
			var frame [4]byte
			binary.BigEndian.PutUint32(frame[:], uint32(len(payload)))
			_ = conn.SetWriteDeadline(time.Now().Add(500 * time.Millisecond))
			if _, err := conn.Write(frame[:]); err != nil {
				_ = conn.Close()
				conn = nil
				continue
			}
			if _, err := conn.Write(payload); err != nil {
				_ = conn.Close()
				conn = nil
				continue
			}
		}
	}
}

func encodeMessage(m Message) []byte {
	var b []byte
	b = append(b, byte(m.Type))
	b = binary.BigEndian.AppendUint32(b, uint32(m.From))
	b = binary.BigEndian.AppendUint32(b, uint32(m.To))
	b = binary.BigEndian.AppendUint64(b, m.Term)
	b = binary.BigEndian.AppendUint32(b, uint32(m.CandidateID))
	b = binary.BigEndian.AppendUint64(b, m.LastLogIndex)
	b = binary.BigEndian.AppendUint64(b, m.LastLogTerm)
	if m.VoteGranted {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = binary.BigEndian.AppendUint32(b, uint32(m.LeaderID))
	b = binary.BigEndian.AppendUint64(b, m.PrevLogIndex)
	b = binary.BigEndian.AppendUint64(b, m.PrevLogTerm)
	b = binary.BigEndian.AppendUint64(b, m.LeaderCommit)
	if m.Success {
		b = append(b, 1)
	} else {
		b = append(b, 0)
	}
	b = binary.BigEndian.AppendUint64(b, m.MatchIndex)
	b = binary.BigEndian.AppendUint64(b, m.ConflictTerm)
	b = binary.BigEndian.AppendUint64(b, m.ConflictIndex)
	b = binary.BigEndian.AppendUint32(b, uint32(len(m.Entries)))
	for _, e := range m.Entries {
		b = binary.BigEndian.AppendUint64(b, e.Index)
		b = binary.BigEndian.AppendUint64(b, e.Term)
		b = binary.BigEndian.AppendUint32(b, uint32(len(e.Data)))
		b = append(b, e.Data...)
	}
	return b
}

func decodeMessage(b []byte) (Message, error) {
	const fixedHeaderSize = 1 + 4 + 4 + 8 + 4 + 8 + 8 + 1 + 4 + 8 + 8 + 8 + 1 + 8 + 8 + 8 + 4
	if len(b) < fixedHeaderSize {
		return Message{}, errors.New("raft: truncated message header")
	}
	pos := 0
	m := Message{Type: MessageType(b[pos])}
	pos++
	m.From = int32(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	m.To = int32(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	m.Term = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.CandidateID = int32(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	m.LastLogIndex = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.LastLogTerm = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.VoteGranted = b[pos] != 0
	pos++
	m.LeaderID = int32(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4
	m.PrevLogIndex = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.PrevLogTerm = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.LeaderCommit = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.Success = b[pos] != 0
	pos++
	m.MatchIndex = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.ConflictTerm = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	m.ConflictIndex = binary.BigEndian.Uint64(b[pos : pos+8])
	pos += 8
	count := int(binary.BigEndian.Uint32(b[pos : pos+4]))
	pos += 4

	if count < 0 || count*20 > len(b)-pos {
		return Message{}, errors.New("raft: invalid entry count")
	}
	if count > 0 {
		m.Entries = make([]LogEntry, count)
		for i := 0; i < count; i++ {
			if pos+20 > len(b) {
				return Message{}, errors.New("raft: truncated log entry header")
			}
			idx := binary.BigEndian.Uint64(b[pos : pos+8])
			pos += 8
			term := binary.BigEndian.Uint64(b[pos : pos+8])
			pos += 8
			dLen := int(binary.BigEndian.Uint32(b[pos : pos+4]))
			pos += 4
			if dLen < 0 || pos+dLen > len(b) {
				return Message{}, errors.New("raft: truncated log entry data")
			}
			var data []byte
			if dLen > 0 {
				data = make([]byte, dLen)
				copy(data, b[pos:pos+dLen])
			}
			pos += dLen
			m.Entries[i] = LogEntry{Index: idx, Term: term, Data: data}
		}
	}
	return m, nil
}
