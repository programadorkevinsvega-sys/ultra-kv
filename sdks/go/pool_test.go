package ultrakv

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"
)

func TestPoolAcquireReleaseReusesConnection(t *testing.T) {
	var dials atomic.Int32
	dialFn := func(ctx context.Context) (net.Conn, error) {
		dials.Add(1)
		return fakeConn{}, nil
	}
	p := newPool(2, 100*time.Millisecond, dialFn)

	conn1, err := p.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	p.release(conn1, true)

	conn2, err := p.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	p.release(conn2, true)

	if dials.Load() != 1 {
		t.Fatalf("dials = %d, want 1 (reuse)", dials.Load())
	}
}

func TestPoolSaturationTimesOut(t *testing.T) {
	dialFn := func(ctx context.Context) (net.Conn, error) { return fakeConn{}, nil }
	p := newPool(1, 30*time.Millisecond, dialFn)

	conn, err := p.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}

	_, err = p.acquire(context.Background())
	var saturated *PoolSaturatedError
	if !errors.As(err, &saturated) {
		t.Fatalf("err = %v, want *PoolSaturatedError", err)
	}

	p.release(conn, true)

	conn2, err := p.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire after release: %v", err)
	}
	p.release(conn2, true)
}

func TestPoolBrokenConnectionIsReplaced(t *testing.T) {
	var dials atomic.Int32
	dialFn := func(ctx context.Context) (net.Conn, error) {
		dials.Add(1)
		return fakeConn{}, nil
	}
	p := newPool(1, 100*time.Millisecond, dialFn)

	conn, err := p.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	p.release(conn, false)

	conn2, err := p.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	p.release(conn2, true)

	if dials.Load() != 2 {
		t.Fatalf("dials = %d, want 2 (reconnect)", dials.Load())
	}
}

func TestPoolClosedRejectsAcquire(t *testing.T) {
	p := newPool(1, 100*time.Millisecond, func(ctx context.Context) (net.Conn, error) {
		return fakeConn{}, nil
	})
	p.close()
	if _, err := p.acquire(context.Background()); !errors.Is(err, ErrClosed) {
		t.Fatalf("err = %v, want ErrClosed", err)
	}
}

func TestPoolContextCancellation(t *testing.T) {
	p := newPool(1, time.Second, func(ctx context.Context) (net.Conn, error) {
		return fakeConn{}, nil
	})
	conn, err := p.acquire(context.Background())
	if err != nil {
		t.Fatalf("acquire: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := p.acquire(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("err = %v, want context.Canceled", err)
	}
	p.release(conn, true)
}

// fakeConn is a no-op net.Conn used by pool tests.
type fakeConn struct{}

func (fakeConn) Read([]byte) (int, error)         { return 0, errors.New("not implemented") }
func (fakeConn) Write([]byte) (int, error)        { return 0, errors.New("not implemented") }
func (fakeConn) Close() error                     { return nil }
func (fakeConn) LocalAddr() net.Addr              { return dummyAddr{} }
func (fakeConn) RemoteAddr() net.Addr             { return dummyAddr{} }
func (fakeConn) SetDeadline(time.Time) error      { return nil }
func (fakeConn) SetReadDeadline(time.Time) error  { return nil }
func (fakeConn) SetWriteDeadline(time.Time) error { return nil }

type dummyAddr struct{}

func (dummyAddr) Network() string { return "tcp" }
func (dummyAddr) String() string  { return "fake" }
