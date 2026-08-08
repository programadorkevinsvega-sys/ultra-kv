package ultrakv

import (
	"bufio"
	"encoding/binary"
	"io"
)

// Native v2 wire format (direct mode, no gateway target byte):
//
//	request  header: opcode (u8) + payload_len (u32 LE)
//	response header: status  (u8) + payload_len (u32 LE)
//	SET payload: key_len (u32 LE) + ttl_flag (u8) + ttl_ms (u64 LE) + key + value
//	error payload: code (u16 LE) + message (UTF-8)
const (
	directRequestHeaderBytes = 5
	responseHeaderBytes      = 5
	setPrefixBytes           = 13
	maxProtocolFrameBytes    = 8 * 1024 * 1024
	maxPayloadBytes          = maxProtocolFrameBytes - responseHeaderBytes
)

type opcode byte

const (
	opcodeGet           opcode = 0x01
	opcodeSet           opcode = 0x02
	opcodeDel           opcode = 0x03
	opcodeExists        opcode = 0x04
	opcodePing          opcode = 0x05
	opcodeStats         opcode = 0x06
	opcodeDetailedStats opcode = 0x07
)

type status byte

const (
	statusOk           status = 0x00
	statusNotFound     status = 0x01
	statusValue        status = 0x02
	statusFalse        status = 0x03
	statusTrue         status = 0x04
	statusStats        status = 0x05
	statusDetailedStat status = 0x06
	statusError        status = 0xff
)

func statusFromWire(value byte) (status, bool) {
	switch status(value) {
	case statusOk, statusNotFound, statusValue, statusFalse, statusTrue,
		statusStats, statusDetailedStat, statusError:
		return status(value), true
	default:
		return 0, false
	}
}

func encodeEmptyRequest(op opcode) ([]byte, error) {
	return encodeKeyRequest(op, "")
}

func encodeKeyRequest(op opcode, key string) ([]byte, error) {
	if len(key) > maxProtocolFrameBytes-directRequestHeaderBytes {
		return nil, protocolError("request payload exceeds maximum frame size")
	}
	frame := make([]byte, directRequestHeaderBytes+len(key))
	frame[0] = byte(op)
	binary.LittleEndian.PutUint32(frame[1:5], uint32(len(key)))
	copy(frame[5:], key)
	return frame, nil
}

func encodeSetRequest(key string, value []byte, ttlMs *uint32) ([]byte, error) {
	payloadLen := setPrefixBytes + len(key) + len(value)
	if payloadLen > maxProtocolFrameBytes-directRequestHeaderBytes {
		return nil, protocolError("request payload exceeds maximum frame size")
	}
	frame := make([]byte, directRequestHeaderBytes+payloadLen)
	frame[0] = byte(opcodeSet)
	binary.LittleEndian.PutUint32(frame[1:5], uint32(payloadLen))
	binary.LittleEndian.PutUint32(frame[5:9], uint32(len(key)))
	if ttlMs != nil {
		frame[9] = 1
		binary.LittleEndian.PutUint64(frame[10:18], uint64(*ttlMs))
	}
	copy(frame[18:], key)
	copy(frame[18+len(key):], value)
	return frame, nil
}

func readResponse(reader *bufio.Reader) (status, []byte, error) {
	var header [responseHeaderBytes]byte
	if _, err := io.ReadFull(reader, header[:]); err != nil {
		return 0, nil, err
	}
	st, ok := statusFromWire(header[0])
	if !ok {
		return 0, nil, protocolError("unknown response status 0x%02x", header[0])
	}
	payloadLen := binary.LittleEndian.Uint32(header[1:5])
	if uint64(payloadLen) > maxPayloadBytes {
		return 0, nil, protocolError("response payload %d exceeds maximum frame size", payloadLen)
	}
	payload := make([]byte, int(payloadLen))
	if _, err := io.ReadFull(reader, payload); err != nil {
		return 0, nil, err
	}
	return st, payload, nil
}

func decodeErrorPayload(payload []byte) error {
	if len(payload) < 2 {
		return protocolError("error payload is too short")
	}
	return &RemoteError{
		Code:    binary.LittleEndian.Uint16(payload[:2]),
		Message: string(payload[2:]),
	}
}

// statsPayloadBytes is the fixed native v2 STATS payload length
// (hits, misses, items as u64 LE).
const statsPayloadBytes = 24

func decodeStatsPayload(payload []byte) (*Stats, error) {
	if len(payload) != statsPayloadBytes {
		return nil, protocolError("invalid stats payload length %d", len(payload))
	}
	return &Stats{
		Hits:   binary.LittleEndian.Uint64(payload[0:8]),
		Misses: binary.LittleEndian.Uint64(payload[8:16]),
		Items:  binary.LittleEndian.Uint64(payload[16:24]),
	}, nil
}

// detailedStatsPayloadBytes is the fixed native v2 DETAILED_STATS payload
// length (32 u64 LE fields).
const detailedStatsPayloadBytes = 32 * 8

func decodeDetailedStatsPayload(payload []byte) (*DetailedStats, error) {
	if len(payload) != detailedStatsPayloadBytes {
		return nil, protocolError("invalid detailed stats payload length %d", len(payload))
	}
	stats := &DetailedStats{}
	offset := 0
	stats.Hits = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.Misses = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.Evictions = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.Promotions = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.EvictionFailures = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.PromotionFailures = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.TTLSweepRemovals = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.DiskReads = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.DiskWrites = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.BytesRead = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.BytesWritten = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.DiskQueueDepthMax = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.WALFlushCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.WALFlushTimeTotalUs = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.WALFlushTimeMaxUs = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.WALPendingWrites = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.DurableWriteCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.WALSyncFailureCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.RecoveryTruncationCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.CompactionCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.CompactionFailureCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.SegmentCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.SegmentTotalBytes = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.PromotionLatencyCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.PromotionLatencyTotalUs = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.PromotionLatencyMaxUs = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.EvictionLatencyCount = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.EvictionLatencyTotalUs = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.EvictionLatencyMaxUs = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.CacheItems = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.DiskItems = binary.LittleEndian.Uint64(payload[offset : offset+8])
	offset += 8
	stats.Items = binary.LittleEndian.Uint64(payload[offset : offset+8])
	return stats, nil
}
