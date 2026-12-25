package agentruntimemcp

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptrace"
	"sync/atomic"
)

// What a failed forward says about the call it carried.
//
// The bridge, the Composio adapter and the proxy answer their caller with a JSON-RPC error when their own request to the
// real server fails. The caller has to know whether the tool may have run: a write that may have run must not simply be
// sent again. The error's data says so, next to a message that is only text:
//
//	{"code": -32603, "message": "...", "data": {"outcome": "unknown"}}
//
// Errors raised before anything was forwarded (control refused the call, no upstream URL, no credential) carry
// "not_sent" too.
const (
	// OutcomeUnknown: the request was sent, or may have been, and no usable answer came back (a timeout, a broken
	// connection, HTTP 502, 503 or 504, a body that is not an answer). The tool may have run.
	OutcomeUnknown = "unknown"
	// OutcomeNotSent: the request never left. The tool did not run.
	OutcomeNotSent = "not_sent"
	// OutcomeAnswered: the server answered with an error of its own.
	OutcomeAnswered = "answered"
)

// rpcError is a JSON-RPC error object.
type rpcError struct {
	Code    int            `json:"code"`
	Message string         `json:"message"`
	Data    map[string]any `json:"data,omitempty"`
}

func jsonRPCErr(code int, msg string) *rpcError { return &rpcError{Code: code, Message: msg} }

// notSentErr is an error raised before the call was forwarded.
func notSentErr(msg string) *rpcError {
	return &rpcError{Code: -32603, Message: msg, Data: map[string]any{"outcome": OutcomeNotSent}}
}

// forwardErr is the JSON-RPC error of a failed forward.
func forwardErr(err error) *rpcError {
	outcome := OutcomeNotSent
	var fe *forwardError
	if errors.As(err, &fe) {
		outcome = fe.outcome
	}
	return &rpcError{Code: -32603, Message: err.Error(), Data: map[string]any{"outcome": outcome}}
}

// forwardError is a failed forward with its outcome. An error without one was raised before the request was made.
type forwardError struct {
	outcome string
	err     error
}

func (e *forwardError) Error() string { return e.err.Error() }
func (e *forwardError) Unwrap() error { return e.err }

// withOutcome gives wrapped the outcome of err, the error it was made from.
func withOutcome(err, wrapped error) error {
	var fe *forwardError
	if errors.As(err, &fe) {
		return &forwardError{outcome: fe.outcome, err: wrapped}
	}
	return wrapped
}

// doForward sends req. A failure is "not_sent" when no connection to the server was ever made (refused, unknown host, a
// failed TLS handshake), else "unknown".
func doForward(client *http.Client, req *http.Request) (*http.Response, error) {
	var connected atomic.Bool
	trace := &httptrace.ClientTrace{GotConn: func(httptrace.GotConnInfo) { connected.Store(true) }}
	resp, err := client.Do(req.WithContext(httptrace.WithClientTrace(req.Context(), trace)))
	if err == nil {
		return resp, nil
	}
	if connected.Load() {
		return nil, &forwardError{outcome: OutcomeUnknown, err: err}
	}
	return nil, &forwardError{outcome: OutcomeNotSent, err: err}
}

// statusOutcome is the outcome behind a non-success HTTP status: a gateway that gave up says nothing about the call.
func statusOutcome(status int) string {
	switch status {
	case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout, 520, 524:
		return OutcomeUnknown
	}
	return OutcomeAnswered
}

// forwardJSONRPC sends req to an MCP server and reads its JSON-RPC answer. Every error is ErrProxyTarget with an outcome.
func forwardJSONRPC(req *http.Request) (map[string]any, error) {
	resp, err := doForward(&http.Client{}, req)
	if err != nil {
		return nil, withOutcome(err, fmt.Errorf("%w: %v", ErrProxyTarget, err))
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		b, _ := io.ReadAll(resp.Body)
		return nil, &forwardError{outcome: statusOutcome(resp.StatusCode),
			err: fmt.Errorf("%w: target returned %d: %s", ErrProxyTarget, resp.StatusCode, string(b))}
	}
	var result map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, &forwardError{outcome: OutcomeUnknown, err: fmt.Errorf("%w: %v", ErrProxyTarget, err)}
	}
	return result, nil
}

// writeForwarded answers id with the server's answer res: its result, or its own JSON-RPC error as it is. An answer
// with neither says nothing about the call.
func writeForwarded(w http.ResponseWriter, id any, res map[string]any) {
	if e, ok := res["error"]; ok && e != nil {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": id, "error": e})
		return
	}
	result, ok := res["result"].(map[string]any)
	if !ok {
		writeJSONRPCResponse(w, id, nil, &rpcError{Code: -32603, Message: "the MCP server answered without a result",
			Data: map[string]any{"outcome": OutcomeUnknown}})
		return
	}
	writeJSONRPCResponse(w, id, result, nil)
}
