package ultrakv

import (
	"bufio"
	"context"
	"net"
	"sync"
	"time"
)

// pooledConn wraps a TCP connection with its buffered reader.
type pooledConn struct {
	net.Conn
	reader *bufio.Reader
}

// pool is a bounded set of connections. Acquisition waits up to
// acquireTimeout; broken connections are closed and recreated lazily,
// mirroring the Rust SDK pool semantics.
type pool struct {
	dialFn         func(ctx context.Context) (net.Conn, error)
	sem            chan struct{}
	acquireTimeout time.Duration

	mu   sync.Mutex
	idle []*pooledConn

	closed   bool
	closedCh chan struct{}
}

func newPool(size int, acquireTimeout time.Duration, dialFn func(ctx context.Context) (net.Conn, error)) *pool {
	return &pool{
		dialFn:         dialFn,
		sem:            make(chan struct{}, size),
		acquireTimeout: acquireTimeout,
		closedCh:       make(chan struct{}),
	}
}

func (p *pool) size() int {
	return cap(p.sem)
}

// prewarm dials one connection per slot so Connect can verify reachability
// up front, matching the eager slot creation of the Rust SDK.
func (p *pool) prewarm(ctx context.Context) error {
	conns := make([]*pooledConn, 0, p.size())
	for i := 0; i < p.size(); i++ {
		conn, err := p.dialFn(ctx)
		if err != nil {
			for _, c := range conns {
				c.Close()
			}
			return err
		}
		conns = append(conns, &pooledConn{Conn: conn, reader: bufio.NewReader(conn)})
	}
	p.mu.Lock()
	p.idle = append(p.idle, conns...)
	p.mu.Unlock()
	return nil
}

func (p *pool) acquire(ctx context.Context) (*pooledConn, error) {
	select {
	case <-p.closedCh:
		return nil, ErrClosed
	default:
	}
	timer := time.NewTimer(p.acquireTimeout)
	defer timer.Stop()
	select {
	case p.sem <- struct{}{}:
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-timer.C:
		return nil, &PoolSaturatedError{Timeout: p.acquireTimeout}
	}
	select {
	case <-p.closedCh:
		<-p.sem
		return nil, ErrClosed
	default:
	}

	p.mu.Lock()
	if last := len(p.idle) - 1; last >= 0 {
		conn := p.idle[last]
		p.idle = p.idle[:last]
		p.mu.Unlock()
		return conn, nil
	}
	p.mu.Unlock()

	conn, err := p.dialFn(ctx)
	if err != nil {
		<-p.sem
		return nil, err
	}
	return &pooledConn{Conn: conn, reader: bufio.NewReader(conn)}, nil
}

func (p *pool) release(conn *pooledConn, usable bool) {
	if usable {
		p.mu.Lock()
		p.idle = append(p.idle, conn)
		p.mu.Unlock()
	} else {
		conn.Close()
	}
	<-p.sem
}

func (p *pool) close() {
	p.mu.Lock()
	if p.closed {
		p.mu.Unlock()
		return
	}
	p.closed = true
	close(p.closedCh)
	idle := p.idle
	p.idle = nil
	p.mu.Unlock()
	for _, conn := range idle {
		conn.Close()
	}
}
