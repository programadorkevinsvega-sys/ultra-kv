package ultrakv

import (
	"context"
	"fmt"
	"net"
	"strconv"
	"sync/atomic"
	"time"
)

// Options configures an UltraKV client.
type Options struct {
	// Host of the UltraKV server (default "127.0.0.1").
	Host string
	// Port of the UltraKV server (default 7777).
	Port int
	// PoolSize is the bounded connection pool size (default 16).
	PoolSize int
	// ConnectTimeout bounds dialing and the Connect handshake (default 5s).
	ConnectTimeout time.Duration
	// AcquireTimeout bounds waiting for a pool connection (default 5s).
	AcquireTimeout time.Duration
}

// Client is a Redis-compatible UltraKV client (hot engine).
type Client struct {
	pool      *pool
	connected atomic.Bool
}

// NewClient builds a client from opts without connecting.
func NewClient(opts Options) *Client {
	host := opts.Host
	if host == "" {
		host = "127.0.0.1"
	}
	port := opts.Port
	if port == 0 {
		port = 7777
	}
	poolSize := opts.PoolSize
	if poolSize <= 0 {
		poolSize = 16
	}
	connectTimeout := opts.ConnectTimeout
	if connectTimeout <= 0 {
		connectTimeout = 5 * time.Second
	}
	acquireTimeout := opts.AcquireTimeout
	if acquireTimeout <= 0 {
		acquireTimeout = 5 * time.Second
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	dialer := &net.Dialer{Timeout: connectTimeout}
	dialFn := func(ctx context.Context) (net.Conn, error) {
		return dialer.DialContext(ctx, "tcp", addr)
	}
	return &Client{pool: newPool(poolSize, acquireTimeout, dialFn)}
}

// Connect dials the pool and verifies reachability with a ping.
func (c *Client) Connect(ctx context.Context) error {
	if err := c.pool.prewarm(ctx); err != nil {
		return err
	}
	if err := c.ping(ctx); err != nil {
		return err
	}
	c.connected.Store(true)
	return nil
}

// Ping verifies connectivity; returns nil on PONG.
func (c *Client) Ping(ctx context.Context) error {
	if err := c.requireConnected(); err != nil {
		return err
	}
	return c.ping(ctx)
}

func (c *Client) ping(ctx context.Context) error {
	req, err := encodeEmptyRequest(opcodePing)
	if err != nil {
		return err
	}
	return c.execute(ctx, req, func(st status, payload []byte) error {
		switch st {
		case statusOk:
			if len(payload) != 0 {
				return protocolError("unexpected PING payload")
			}
			return nil
		case statusError:
			return decodeErrorPayload(payload)
		default:
			return protocolError("unexpected PING response status")
		}
	})
}

// Set writes a key to a binary-safe value with an optional TTL in
// milliseconds (nil ttlMs means no expiry).
func (c *Client) Set(ctx context.Context, key string, value []byte, ttlMs *uint32) error {
	if err := c.requireConnected(); err != nil {
		return err
	}
	req, err := encodeSetRequest(key, value, ttlMs)
	if err != nil {
		return err
	}
	return c.execute(ctx, req, func(st status, payload []byte) error {
		switch st {
		case statusOk:
			if len(payload) != 0 {
				return protocolError("unexpected SET payload")
			}
			return nil
		case statusError:
			return decodeErrorPayload(payload)
		default:
			return protocolError("unexpected SET response status")
		}
	})
}

// Get reads a key; returns nil when the key does not exist.
func (c *Client) Get(ctx context.Context, key string) ([]byte, error) {
	if err := c.requireConnected(); err != nil {
		return nil, err
	}
	req, err := encodeKeyRequest(opcodeGet, key)
	if err != nil {
		return nil, err
	}
	var value []byte
	err = c.execute(ctx, req, func(st status, payload []byte) error {
		switch st {
		case statusNotFound:
			if len(payload) != 0 {
				return protocolError("unexpected GET not-found payload")
			}
			value = nil
			return nil
		case statusValue:
			value = payload
			return nil
		case statusError:
			return decodeErrorPayload(payload)
		default:
			return protocolError("unexpected GET response status")
		}
	})
	return value, err
}

// Del removes a key; reports whether the key existed.
func (c *Client) Del(ctx context.Context, key string) (bool, error) {
	if err := c.requireConnected(); err != nil {
		return false, err
	}
	req, err := encodeKeyRequest(opcodeDel, key)
	if err != nil {
		return false, err
	}
	var deleted bool
	err = c.execute(ctx, req, func(st status, payload []byte) error {
		switch st {
		case statusTrue:
			if len(payload) != 0 {
				return protocolError("unexpected DEL payload")
			}
			deleted = true
			return nil
		case statusFalse:
			if len(payload) != 0 {
				return protocolError("unexpected DEL payload")
			}
			deleted = false
			return nil
		case statusError:
			return decodeErrorPayload(payload)
		default:
			return protocolError("unexpected DEL response status")
		}
	})
	return deleted, err
}

// Exists reports whether a key exists.
func (c *Client) Exists(ctx context.Context, key string) (bool, error) {
	if err := c.requireConnected(); err != nil {
		return false, err
	}
	req, err := encodeKeyRequest(opcodeExists, key)
	if err != nil {
		return false, err
	}
	var exists bool
	err = c.execute(ctx, req, func(st status, payload []byte) error {
		switch st {
		case statusTrue:
			if len(payload) != 0 {
				return protocolError("unexpected EXISTS payload")
			}
			exists = true
			return nil
		case statusFalse:
			if len(payload) != 0 {
				return protocolError("unexpected EXISTS payload")
			}
			exists = false
			return nil
		case statusError:
			return decodeErrorPayload(payload)
		default:
			return protocolError("unexpected EXISTS response status")
		}
	})
	return exists, err
}

// Close closes the pool. Operations after Close return ErrClosed.
func (c *Client) Close() error {
	c.connected.Store(false)
	c.pool.close()
	return nil
}

func (c *Client) requireConnected() error {
	if !c.connected.Load() {
		return ErrNotConnected
	}
	return nil
}

// execute acquires a connection, sends req, reads one response and runs
// parse. Broken connections are released for reconnection.
func (c *Client) execute(ctx context.Context, req []byte, parse func(st status, payload []byte) error) error {
	conn, err := c.pool.acquire(ctx)
	if err != nil {
		return err
	}
	usable := true
	defer func() {
		c.pool.release(conn, usable)
	}()

	if deadline, ok := ctx.Deadline(); ok {
		_ = conn.SetDeadline(deadline)
	}
	if _, err := conn.Write(req); err != nil {
		usable = false
		return fmt.Errorf("ultrakv: write failed: %w", err)
	}
	st, payload, err := readResponse(conn.reader)
	if err != nil {
		usable = false
		return fmt.Errorf("ultrakv: read failed: %w", err)
	}
	return parse(st, payload)
}
