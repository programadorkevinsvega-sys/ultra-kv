// UltraKV Node.js SDK - Redis-compatible API
// Native bindings are built by napi-rs into dist/ (index.js, index.d.ts, ultra-kv-sdk.node)
import {
  UltraKvClient as NativeClient,
  ConnectionConfig as NativeConfig,
  createClient as createNativeClient,
  VERSION,
} from '../dist/index';

export { VERSION };

/**
 * Connection options for UltraKV client.
 */
export interface ConnectionOptions {
  /** Host to connect to (default: "127.0.0.1") */
  host?: string;
  /** Port to connect to (default: 7777) */
  port?: number;
  /** Routing mode: "direct" or "unified" (default: "direct") */
  routingMode?: 'direct' | 'unified';
  /** Connection pool size (default: 16) */
  poolSize?: number;
  /** Connection acquire timeout in milliseconds (default: 5000) */
  connectTimeout?: number;
}

/**
 * Set options.
 */
export interface SetOptions {
  /** Time to live in milliseconds */
  ttlMs?: number;
}

/**
 * Engine counters exposed by the native v2 STATS opcode.
 */
export interface Stats {
  hits: number;
  misses: number;
  items: number;
}

/**
 * Full engine counters, mirroring `DetailedEngineStats` in the Rust SDK.
 */
export interface DetailedStats {
  hits: number;
  misses: number;
  evictions: number;
  promotions: number;
  evictionFailures: number;
  promotionFailures: number;
  ttlSweepRemovals: number;
  diskReads: number;
  diskWrites: number;
  bytesRead: number;
  bytesWritten: number;
  diskQueueDepthMax: number;
  walFlushCount: number;
  walFlushTimeTotalUs: number;
  walFlushTimeMaxUs: number;
  walPendingWrites: number;
  durableWriteCount: number;
  walSyncFailureCount: number;
  recoveryTruncationCount: number;
  compactionCount: number;
  compactionFailureCount: number;
  segmentCount: number;
  segmentTotalBytes: number;
  promotionLatencyCount: number;
  promotionLatencyTotalUs: number;
  promotionLatencyMaxUs: number;
  evictionLatencyCount: number;
  evictionLatencyTotalUs: number;
  evictionLatencyMaxUs: number;
  cacheItems: number;
  diskItems: number;
  items: number;
}

/**
 * UltraKV Client - Redis-compatible API.
 *
 * @example
 * ```typescript
 * import { UltraKV } from '@ultrakv/client';
 *
 * const client = new UltraKV({ host: '127.0.0.1', port: 7777 });
 * await client.connect();
 *
 * await client.set('user:1', JSON.stringify(user));
 * const value = await client.get('user:1');
 * await client.del('user:1');
 * await client.close();
 * ```
 */
export class UltraKV {
  private native: NativeClient;
  private nativeConfig: NativeConfig;
  private options: Required<ConnectionOptions>;
  private connected: boolean = false;
  private connecting: Promise<void> | null = null;

  constructor(options: ConnectionOptions = {}) {
    this.options = {
      host: options.host ?? '127.0.0.1',
      port: options.port ?? 7777,
      routingMode: options.routingMode ?? 'direct',
      poolSize: options.poolSize ?? 16,
      connectTimeout: options.connectTimeout ?? 5000,
    };

    const nativeConfig: NativeConfig = {
      host: this.options.host,
      port: this.options.port,
      routingMode: this.options.routingMode,
      poolSize: this.options.poolSize,
      connectTimeoutMs: this.options.connectTimeout,
    };
    this.nativeConfig = nativeConfig;

    this.native = createNativeClient(nativeConfig);
  }

  /**
   * Connect to the UltraKV server.
   */
  async connect(): Promise<void> {
    if (this.connected) return;
    if (this.connecting) return this.connecting;

    this.connecting = this.doConnect();
    try {
      await this.connecting;
    } finally {
      this.connecting = null;
    }
  }

  private async doConnect(): Promise<void> {
    await this.native.connect(this.nativeConfig);
    this.connected = true;
  }

  private async ensureConnected(): Promise<void> {
    if (!this.connected) {
      throw new Error('Not connected. Call connect() first.');
    }
  }

  // ============ Core commands ============

  /**
   * Set a key to a value with an optional TTL in milliseconds.
   * Objects are serialized with JSON.stringify.
   */
  async set(
    key: string,
    value: string | number | object | Buffer,
    options?: SetOptions,
  ): Promise<'OK'> {
    await this.ensureConnected();
    const text = typeof value === 'string' ? value : JSON.stringify(value);
    await this.native.set(key, Buffer.from(text, 'utf8'), options?.ttlMs);
    return 'OK';
  }

  /**
   * Get a key; resolves to `null` when the key does not exist.
   */
  async get(key: string): Promise<string | null> {
    await this.ensureConnected();
    const value = await this.native.get(key);
    return value === null ? null : value.toString('utf8');
  }

  /**
   * Delete a key; resolves to `true` when the key existed.
   */
  async del(key: string): Promise<boolean> {
    await this.ensureConnected();
    return this.native.del(key);
  }

  /**
   * Check whether a key exists.
   */
  async exists(key: string): Promise<boolean> {
    await this.ensureConnected();
    return this.native.exists(key);
  }

  /**
   * Ping the server; resolves when a PONG is received.
   */
  async ping(): Promise<void> {
    await this.ensureConnected();
    await this.native.ping();
  }

  // ============ Stats ============

  /**
   * Fetch the engine counters (hits, misses, items).
   */
  async stats(): Promise<Stats> {
    await this.ensureConnected();
    return this.native.stats();
  }

  /**
   * Fetch the full engine counters (32 fields).
   */
  async detailedStats(): Promise<DetailedStats> {
    await this.ensureConnected();
    return this.native.detailedStats();
  }

  // ============ Connection management ============

  /**
   * Close the connection pool.
   */
  async close(): Promise<void> {
    if (this.connected) {
      await this.native.close();
      this.connected = false;
    }
  }
}

/**
 * Create a new UltraKV client.
 */
export function createClient(options?: ConnectionOptions): UltraKV {
  return new UltraKV(options);
}

/**
 * Default export for convenience.
 */
export default UltraKV;
