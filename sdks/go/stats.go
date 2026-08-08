package ultrakv

import "context"

// Stats is the engine counters exposed by the native v2 STATS opcode.
type Stats struct {
	Hits   uint64
	Misses uint64
	Items  uint64
}

// DetailedStats mirrors DetailedEngineStats in the Rust SDK (32 fields).
type DetailedStats struct {
	Hits                    uint64
	Misses                  uint64
	Evictions               uint64
	Promotions              uint64
	EvictionFailures        uint64
	PromotionFailures       uint64
	TTLSweepRemovals        uint64
	DiskReads               uint64
	DiskWrites              uint64
	BytesRead               uint64
	BytesWritten            uint64
	DiskQueueDepthMax       uint64
	WALFlushCount           uint64
	WALFlushTimeTotalUs     uint64
	WALFlushTimeMaxUs       uint64
	WALPendingWrites        uint64
	DurableWriteCount       uint64
	WALSyncFailureCount     uint64
	RecoveryTruncationCount uint64
	CompactionCount         uint64
	CompactionFailureCount  uint64
	SegmentCount            uint64
	SegmentTotalBytes       uint64
	PromotionLatencyCount   uint64
	PromotionLatencyTotalUs uint64
	PromotionLatencyMaxUs   uint64
	EvictionLatencyCount    uint64
	EvictionLatencyTotalUs  uint64
	EvictionLatencyMaxUs    uint64
	CacheItems              uint64
	DiskItems               uint64
	Items                   uint64
}

// Stats fetches the engine counters (hits, misses, items).
func (c *Client) Stats(ctx context.Context) (*Stats, error) {
	if err := c.requireConnected(); err != nil {
		return nil, err
	}
	req, err := encodeEmptyRequest(opcodeStats)
	if err != nil {
		return nil, err
	}
	var stats *Stats
	err = c.execute(ctx, req, func(st status, payload []byte) error {
		switch st {
		case statusStats:
			stats, err = decodeStatsPayload(payload)
			return err
		case statusError:
			return decodeErrorPayload(payload)
		default:
			return protocolError("unexpected STATS response status")
		}
	})
	return stats, err
}

// DetailedStats fetches the full engine counters (32 fields).
func (c *Client) DetailedStats(ctx context.Context) (*DetailedStats, error) {
	if err := c.requireConnected(); err != nil {
		return nil, err
	}
	req, err := encodeEmptyRequest(opcodeDetailedStats)
	if err != nil {
		return nil, err
	}
	var stats *DetailedStats
	err = c.execute(ctx, req, func(st status, payload []byte) error {
		switch st {
		case statusDetailedStat:
			stats, err = decodeDetailedStatsPayload(payload)
			return err
		case statusError:
			return decodeErrorPayload(payload)
		default:
			return protocolError("unexpected DETAILED_STATS response status")
		}
	})
	return stats, err
}
