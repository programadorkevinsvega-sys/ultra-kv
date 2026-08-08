// Package ultrakv is a Redis-compatible client for UltraKV (hot engine).
//
// It is a pure-Go TCP client that speaks the native v2 binary protocol,
// mirroring the semantics of the Rust SDK: bounded connection pool,
// acquire timeout, and lazy reconnection of broken connections.
package ultrakv

import (
	"errors"
	"fmt"
	"time"
)

var (
	// ErrClosed is returned when an operation runs on a closed client.
	ErrClosed = errors.New("ultrakv: client is closed")
	// ErrNotConnected is returned when an operation runs before Connect.
	ErrNotConnected = errors.New("ultrakv: not connected; call Connect first")
)

// PoolSaturatedError is returned when no pool connection could be acquired
// within the configured acquire timeout.
type PoolSaturatedError struct {
	Timeout time.Duration
}

func (e *PoolSaturatedError) Error() string {
	return fmt.Sprintf("ultrakv: pool saturated after %s", e.Timeout)
}

// RemoteError is a typed error returned by an engine over the wire.
type RemoteError struct {
	Code    uint16
	Message string
}

func (e *RemoteError) Error() string {
	return fmt.Sprintf("ultrakv: remote engine error %d: %s", e.Code, e.Message)
}

// ProtocolError indicates a malformed or unexpected native v2 frame.
type ProtocolError struct {
	Message string
}

func (e *ProtocolError) Error() string {
	return "ultrakv: protocol error: " + e.Message
}

func protocolError(format string, args ...any) error {
	return &ProtocolError{Message: fmt.Sprintf(format, args...)}
}
