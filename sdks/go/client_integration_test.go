package ultrakv

import (
	"bytes"
	"context"
	"net"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"
)

// TestIntegration exercises the client against a live UltraKV server.
// It is skipped unless ULTRA_KV_ADDR is set, e.g.:
//
//	ULTRA_KV_ADDR=127.0.0.1:6380 go test -run Integration -v ./...
func TestIntegration(t *testing.T) {
	addr := os.Getenv("ULTRA_KV_ADDR")
	if addr == "" {
		t.Skip("set ULTRA_KV_ADDR to run against a live UltraKV server")
	}
	host, portStr, err := net.SplitHostPort(addr)
	if err != nil {
		t.Fatalf("invalid ULTRA_KV_ADDR %q: %v", addr, err)
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		t.Fatalf("invalid port %q: %v", portStr, err)
	}

	client := NewClient(Options{
		Host:           host,
		Port:           port,
		PoolSize:       4,
		ConnectTimeout: 3 * time.Second,
		AcquireTimeout: 3 * time.Second,
	})
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if err := client.Connect(ctx); err != nil {
		t.Fatalf("connect: %v", err)
	}
	t.Cleanup(func() { _ = client.Close() })

	if err := client.Ping(ctx); err != nil {
		t.Fatalf("ping: %v", err)
	}

	stats, err := client.Stats(ctx)
	if err != nil {
		t.Fatalf("stats: %v", err)
	}
	if stats == nil {
		t.Fatal("stats = nil")
	}

	detailed, err := client.DetailedStats(ctx)
	if err != nil {
		t.Fatalf("detailed stats: %v", err)
	}
	if detailed == nil || detailed.Hits != stats.Hits {
		t.Fatalf("detailed = %+v, stats = %+v", detailed, stats)
	}

	key := "go:sdk:" + strconv.FormatInt(time.Now().UnixNano(), 36)
	value := []byte("Kevin desde Go")

	if err := client.Set(ctx, key, value, nil); err != nil {
		t.Fatalf("set: %v", err)
	}
	got, err := client.Get(ctx, key)
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if !bytes.Equal(got, value) {
		t.Fatalf("get = %q, want %q", got, value)
	}

	exists, err := client.Exists(ctx, key)
	if err != nil {
		t.Fatalf("exists: %v", err)
	}
	if !exists {
		t.Fatal("exists = false, want true")
	}

	deleted, err := client.Del(ctx, key)
	if err != nil {
		t.Fatalf("del: %v", err)
	}
	if !deleted {
		t.Fatal("del = false, want true")
	}

	got, err = client.Get(ctx, key)
	if err != nil {
		t.Fatalf("get after del: %v", err)
	}
	if got != nil {
		t.Fatalf("get after del = %q, want nil", got)
	}

	deleted, err = client.Del(ctx, key)
	if err != nil {
		t.Fatalf("del missing: %v", err)
	}
	if deleted {
		t.Fatal("del on missing key = true, want false")
	}

	withTTL := key + ":ttl"
	ttl := uint32(1_000)
	if err := client.Set(ctx, withTTL, []byte("v"), &ttl); err != nil {
		t.Fatalf("set with ttl: %v", err)
	}
	time.Sleep(1_300 * time.Millisecond)
	got, err = client.Get(ctx, withTTL)
	if err != nil {
		t.Fatalf("get expired: %v", err)
	}
	if got != nil {
		t.Fatalf("get after ttl = %q, want nil", got)
	}

	empty := key + ":empty"
	if err := client.Set(ctx, empty, []byte{}, nil); err != nil {
		t.Fatalf("set empty value: %v", err)
	}
	got, err = client.Get(ctx, empty)
	if err != nil {
		t.Fatalf("get empty: %v", err)
	}
	if len(got) != 0 {
		t.Fatalf("empty value = %q, want zero length", got)
	}
	if _, err := client.Del(ctx, empty); err != nil {
		t.Fatalf("del empty: %v", err)
	}
	if _, err := client.Del(ctx, withTTL); err != nil {
		t.Fatalf("cleanup ttl key: %v", err)
	}
}

func TestIntegrationNotConnected(t *testing.T) {
	client := NewClient(Options{})
	if err := client.Ping(context.Background()); err == nil {
		t.Fatal("expected ErrNotConnected before Connect")
	} else if !strings.Contains(err.Error(), "not connected") {
		t.Fatalf("err = %v, want ErrNotConnected", err)
	}
}
