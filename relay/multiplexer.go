package relay

import (
	"encoding/json"
	"errors"
	"sync"
	"time"
)

// ErrConnClosed is what a waiter gets when its socket closes before the response arrives.
var ErrConnClosed = errors.New("relay: connection closed before the response arrived")

// Response is one correlated answer from the far end of a relay socket.
type Response struct {
	Body   json.RawMessage
	Status int   // HTTP status the connector reported; 0 when it sent none
	Err    error // set when no answer will come (the socket closed)
}

// pendingCall holds the waiter for one request id. Exactly one of raw and resp is set: raw for callers of the
// original Register/Wait API, resp for RegisterResponse/WaitResponse.
type pendingCall struct {
	raw  chan json.RawMessage
	resp chan Response
}

// RequestMultiplexer correlates JSON-RPC-style id fields on one socket.
type RequestMultiplexer struct {
	mu      sync.Mutex
	pending map[string]pendingCall
	closed  error // set by FailAll; later registrations fail at once
	timeout time.Duration
}

func NewRequestMultiplexer(timeout time.Duration) *RequestMultiplexer {
	if timeout <= 0 {
		timeout = 120 * time.Second
	}
	return &RequestMultiplexer{
		pending: make(map[string]pendingCall),
		timeout: timeout,
	}
}

// Register waits for the body of the response to id. On a closed socket the channel closes without a value.
func (m *RequestMultiplexer) Register(id string) <-chan json.RawMessage {
	ch := make(chan json.RawMessage, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		close(ch)
		return ch
	}
	m.pending[id] = pendingCall{raw: ch}
	return ch
}

// RegisterResponse waits for the full response to id, status included. On a closed socket the channel receives
// a Response with Err set.
func (m *RequestMultiplexer) RegisterResponse(id string) <-chan Response {
	ch := make(chan Response, 1)
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed != nil {
		ch <- Response{Err: m.closed}
		close(ch)
		return ch
	}
	m.pending[id] = pendingCall{resp: ch}
	return ch
}

func (m *RequestMultiplexer) take(id string) (pendingCall, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.pending[id]
	if ok {
		delete(m.pending, id)
	}
	return p, ok
}

// Complete delivers body for id with no status (read as 200).
func (m *RequestMultiplexer) Complete(id string, body json.RawMessage) bool {
	return m.CompleteWithStatus(id, 0, body)
}

// CompleteWithStatus delivers body and the connector's HTTP status for id.
func (m *RequestMultiplexer) CompleteWithStatus(id string, status int, body json.RawMessage) bool {
	p, ok := m.take(id)
	if !ok {
		return false
	}
	p.deliver(Response{Body: body, Status: status})
	return true
}

func (p pendingCall) deliver(r Response) {
	if p.raw != nil {
		if r.Err == nil {
			p.raw <- r.Body
		}
		close(p.raw)
		return
	}
	if p.resp != nil {
		p.resp <- r
		close(p.resp)
	}
}

// FailAll wakes every waiter with err (ErrConnClosed when nil) and makes later registrations fail at once.
// Call it when the socket behind this multiplexer is gone.
func (m *RequestMultiplexer) FailAll(err error) {
	if err == nil {
		err = ErrConnClosed
	}
	m.mu.Lock()
	if m.closed == nil {
		m.closed = err
	}
	pending := m.pending
	m.pending = make(map[string]pendingCall)
	m.mu.Unlock()
	for _, p := range pending {
		p.deliver(Response{Err: err})
	}
}

func (m *RequestMultiplexer) Wait(ch <-chan json.RawMessage) (json.RawMessage, bool) {
	timer := time.NewTimer(m.timeout)
	defer timer.Stop()
	select {
	case body, ok := <-ch:
		return body, ok
	case <-timer.C:
		return nil, false
	}
}

// WaitResponse waits for the response on ch. timedOut is true when the multiplexer's timeout passed first.
func (m *RequestMultiplexer) WaitResponse(ch <-chan Response) (resp Response, timedOut bool) {
	timer := time.NewTimer(m.timeout)
	defer timer.Stop()
	select {
	case r, ok := <-ch:
		if !ok {
			return Response{Err: ErrConnClosed}, false
		}
		return r, false
	case <-timer.C:
		return Response{}, true
	}
}

func (m *RequestMultiplexer) Cancel(id string) {
	p, ok := m.take(id)
	if !ok {
		return
	}
	if p.raw != nil {
		close(p.raw)
	}
	if p.resp != nil {
		close(p.resp)
	}
}
