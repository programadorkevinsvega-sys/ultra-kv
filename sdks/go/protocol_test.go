package ultrakv

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"testing"
)

func TestEncodeKeyRequest(t *testing.T) {
	frame, err := encodeKeyRequest(opcodeGet, "key")
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	want := []byte{0x01, 3, 0, 0, 0, 'k', 'e', 'y'}
	if !bytes.Equal(frame, want) {
		t.Fatalf("frame = %v, want %v", frame, want)
	}

	frame, err = encodeKeyRequest(opcodeDel, "a")
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if frame[0] != 0x03 || frame[1] != 1 || frame[5] != 'a' {
		t.Fatalf("unexpected DEL frame: %v", frame)
	}
}

func TestEncodeSetRequest(t *testing.T) {
	ttl := uint32(42_000)
	frame, err := encodeSetRequest("k", []byte("v"), &ttl)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if frame[0] != 0x02 {
		t.Fatalf("opcode = %d, want 0x02", frame[0])
	}
	if got := binary.LittleEndian.Uint32(frame[1:5]); got != 15 {
		t.Fatalf("payload len = %d, want 15", got)
	}
	if got := binary.LittleEndian.Uint32(frame[5:9]); got != 1 {
		t.Fatalf("key len = %d, want 1", got)
	}
	if frame[9] != 1 {
		t.Fatalf("ttl flag = %d, want 1", frame[9])
	}
	if got := binary.LittleEndian.Uint64(frame[10:18]); got != 42_000 {
		t.Fatalf("ttl = %d, want 42000", got)
	}
	if !bytes.Equal(frame[18:], []byte("kv")) {
		t.Fatalf("key/value = %q, want kv", frame[18:])
	}

	frame, err = encodeSetRequest("k", nil, nil)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	if frame[9] != 0 || binary.LittleEndian.Uint64(frame[10:18]) != 0 {
		t.Fatalf("expected no-TTL set, got %v", frame)
	}
	if !bytes.Equal(frame[18:], []byte("k")) {
		t.Fatalf("no-TTL key/value = %q, want k", frame[18:])
	}
}

func TestEncodeSetRequestOversized(t *testing.T) {
	big := make([]byte, maxProtocolFrameBytes)
	if _, err := encodeSetRequest("k", big, nil); err == nil {
		t.Fatal("expected error for oversized SET")
	}
	if _, err := encodeKeyRequest(opcodeGet, string(big)); err == nil {
		t.Fatal("expected error for oversized GET")
	}
}

func TestReadResponse(t *testing.T) {
	value := []byte{0x02, 5, 0, 0, 0, 'h', 'e', 'l', 'l', 'o'}
	reader := bufio.NewReader(bytes.NewReader(value))
	st, payload, err := readResponse(reader)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if st != statusValue || !bytes.Equal(payload, []byte("hello")) {
		t.Fatalf("got (%d, %q)", st, payload)
	}

	message := "engine is unavailable"
	errorFrame := []byte{0xff}
	errorFrame = binary.LittleEndian.AppendUint32(errorFrame, uint32(2+len(message)))
	errorFrame = binary.LittleEndian.AppendUint16(errorFrame, 2)
	errorFrame = append(errorFrame, message...)
	reader = bufio.NewReader(bytes.NewReader(errorFrame))
	st, payload, err = readResponse(reader)
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if st != statusError {
		t.Fatalf("status = %d, want 0xff", st)
	}
	err = decodeErrorPayload(payload)
	remote, ok := err.(*RemoteError)
	if !ok {
		t.Fatalf("err = %T, want *RemoteError", err)
	}
	if remote.Code != 2 || remote.Message != "engine is unavailable" {
		t.Fatalf("remote = %+v", remote)
	}
}

func TestReadResponseTruncated(t *testing.T) {
	reader := bufio.NewReader(bytes.NewReader([]byte{0x02, 5, 0, 0, 0, 'h', 'e'}))
	if _, _, err := readResponse(reader); err == nil {
		t.Fatal("expected error for truncated payload")
	}
}

func TestReadResponseUnknownStatus(t *testing.T) {
	reader := bufio.NewReader(bytes.NewReader([]byte{0x80, 0, 0, 0, 0}))
	if _, _, err := readResponse(reader); err == nil {
		t.Fatal("expected error for unknown status")
	}
}

func TestReadResponseOversized(t *testing.T) {
	header := make([]byte, responseHeaderBytes)
	header[0] = byte(statusValue)
	binary.LittleEndian.PutUint32(header[1:5], maxProtocolFrameBytes)
	reader := bufio.NewReader(bytes.NewReader(header))
	if _, _, err := readResponse(reader); err == nil {
		t.Fatal("expected error for oversized payload")
	}
}

func TestDecodeErrorPayloadTooShort(t *testing.T) {
	if err := decodeErrorPayload([]byte{1}); err == nil {
		t.Fatal("expected error for short payload")
	}
}

func TestDecodeStatsPayload(t *testing.T) {
	payload := make([]byte, statsPayloadBytes)
	binary.LittleEndian.PutUint64(payload[0:8], 10)
	binary.LittleEndian.PutUint64(payload[8:16], 4)
	binary.LittleEndian.PutUint64(payload[16:24], 3)
	stats, err := decodeStatsPayload(payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if stats.Hits != 10 || stats.Misses != 4 || stats.Items != 3 {
		t.Fatalf("stats = %+v", stats)
	}
	if _, err := decodeStatsPayload(payload[:23]); err == nil {
		t.Fatal("expected error for wrong stats payload length")
	}
}

func TestDecodeDetailedStatsPayload(t *testing.T) {
	payload := make([]byte, detailedStatsPayloadBytes)
	for i := 0; i < 32; i++ {
		binary.LittleEndian.PutUint64(payload[i*8:(i+1)*8], uint64(i+1))
	}
	stats, err := decodeDetailedStatsPayload(payload)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if stats.Hits != 1 || stats.Misses != 2 || stats.Items != 32 || stats.CacheItems != 30 {
		t.Fatalf("detailed = %+v", stats)
	}
	if stats.Evictions != 3 || stats.WALFlushCount != 13 || stats.SegmentTotalBytes != 23 {
		t.Fatalf("detailed = %+v", stats)
	}
	if _, err := decodeDetailedStatsPayload(payload[:256]); err != nil {
		t.Fatal("expected ok for exact 256-byte payload")
	}
	if _, err := decodeDetailedStatsPayload(payload[:255]); err == nil {
		t.Fatal("expected error for wrong detailed stats payload length")
	}
}
