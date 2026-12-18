import winston from 'winston';

export interface QueuedMessage {
  message: any;
  event: any;
  tableName: string;
  messageIndex: number;
  retryCount: number;
  addedAt: number;
  // Set on the first failed write (or failed table check). The retry window is
  // counted from here, not from when the event was received (#55).
  firstFailedAt?: number;
  // Earliest time the next attempt may run. Unset for messages never tried.
  nextAttemptAt?: number;
}

export interface RequeueResult {
  requeued: QueuedMessage[];
  dropped: QueuedMessage[];
}

const parseEnvInt = (name: string): number | null => {
  const raw = process.env[name];
  if (raw === undefined || raw.trim() === '') return null;
  const value = parseInt(raw);
  return Number.isFinite(value) ? value : null;
};

/**
 * In-memory buffer between the queue consumer and the database writer.
 *
 * Three kinds of messages take up room:
 *  - ready: received, never tried yet (FIFO, `queue` + `headIndex`);
 *  - waiting: a write failed, waiting for their retry time (`waiting`);
 *  - in flight: handed out by getBatch() and not yet completed or requeued.
 *
 * All three count towards `maxQueueSize`, so a failed batch always has room to
 * come back (requeue never drops a message it handed out) and, when the buffer
 * is full, the worker stops reading and the rest stays in the source queue.
 */
export default class InternalQueue {
  private logger: winston.Logger;
  private instanceId: string;
  private queue: QueuedMessage[] = [];
  private headIndex = 0;
  private waiting: QueuedMessage[] = [];
  private inFlight = 0;
  private batchSize: number;
  private processingInterval: number;
  // null = no count limit; give up on time only (the default since #55).
  private maxRetries: number | null;
  public maxQueueSize: number;
  public retryWindowMs: number;
  public retryBaseDelayMs: number;
  public retryMaxDelayMs: number;
  private isProcessing = false;

  constructor(logger: winston.Logger, instanceId: string) {
    this.logger = logger;
    this.instanceId = instanceId;
    this.batchSize = parseEnvInt('INTERNAL_QUEUE_BATCH_SIZE') ?? 50;
    this.processingInterval = parseEnvInt('INTERNAL_QUEUE_INTERVAL') ?? 1000;
    this.maxRetries = parseEnvInt('INTERNAL_QUEUE_MAX_RETRIES');
    this.maxQueueSize = parseEnvInt('INTERNAL_QUEUE_MAX_SIZE') ?? 1000;
    this.retryWindowMs = parseEnvInt('WRITE_RETRY_WINDOW_MS') ?? 300000;
    this.retryBaseDelayMs = parseEnvInt('WRITE_RETRY_BASE_DELAY_MS') ?? 1000;
    this.retryMaxDelayMs = parseEnvInt('WRITE_RETRY_MAX_DELAY_MS') ?? 30000;
  }

  public add(message: any, event: any, tableName: string, messageIndex: number): boolean {
    if (this.occupied >= this.maxQueueSize) {
      this.logger.warn(`[${this.instanceId}]: Internal queue is full (${this.maxQueueSize}). Cannot add message.`);
      return false;
    }

    this.queue.push({
      message,
      event,
      tableName,
      messageIndex,
      retryCount: 0,
      addedAt: Date.now()
    });
    this.logger.debug(`[${this.instanceId}]: Added message to internal queue. Queue size: ${this.size}`);
    return true;
  }

  private get readyCount(): number {
    return this.queue.length - this.headIndex;
  }

  /** Messages held in the queue: ready plus waiting for a retry. */
  private get size(): number {
    return this.readyCount + this.waiting.length;
  }

  /** Room taken: held messages plus those handed out and not yet returned. */
  private get occupied(): number {
    return this.size + this.inFlight;
  }

  /**
   * Compact the internal array when the consumed portion exceeds half
   * the total array length. This keeps memory bounded while avoiding
   * O(n) shifts on every getBatch() call.
   */
  private compact(): void {
    if (this.headIndex > 0 && this.headIndex > this.queue.length / 2) {
      this.queue = this.queue.slice(this.headIndex);
      this.headIndex = 0;
    }
  }

  public hasCapacity(count = 1): boolean {
    return (this.occupied + count) <= this.maxQueueSize;
  }

  public getAvailableCapacity(): number {
    return Math.max(0, this.maxQueueSize - this.occupied);
  }

  /** Messages held (ready + waiting). In-flight messages are not included. */
  public getQueueSize(): number {
    return this.size;
  }

  public getWaitingCount(): number {
    return this.waiting.length;
  }

  public getInFlightCount(): number {
    return this.inFlight;
  }

  /** True when getBatch(now) would return at least one message. */
  public hasDue(now = Date.now()): boolean {
    return this.readyCount > 0 || this.waiting.some(m => (m.nextAttemptAt ?? 0) <= now);
  }

  /**
   * Hand out up to batchSize messages: waiting messages whose retry time has
   * come first (oldest first), then ready ones. Waiting messages that are not
   * due stay put, so one failing table never holds back another.
   * Every message handed out must come back through complete() or requeue().
   */
  public getBatch(now = Date.now()): QueuedMessage[] {
    const batch: QueuedMessage[] = [];

    if (this.waiting.length > 0) {
      const stillWaiting: QueuedMessage[] = [];
      for (const msg of this.waiting) {
        if (batch.length < this.batchSize && (msg.nextAttemptAt ?? 0) <= now) {
          batch.push(msg);
        } else {
          stillWaiting.push(msg);
        }
      }
      this.waiting = stillWaiting;
    }

    const take = Math.min(this.batchSize - batch.length, this.readyCount);
    if (take > 0) {
      const end = this.headIndex + take;
      batch.push(...this.queue.slice(this.headIndex, end));
      this.headIndex = end;
      this.compact();
    }

    this.inFlight += batch.length;
    if (batch.length > 0) {
      this.logger.debug(`[${this.instanceId}]: Retrieved batch of ${batch.length} messages. Remaining: ${this.size}`);
    }
    return batch;
  }

  /** Release room for handed-out messages that were written or discarded. */
  public complete(count: number): void {
    this.inFlight = Math.max(0, this.inFlight - count);
  }

  /** Delay before retry number `retryCount` (1-based): base * 2^(n-1), capped, +-20% jitter. */
  public retryDelayMs(retryCount: number): number {
    const exp = Math.min(this.retryMaxDelayMs, this.retryBaseDelayMs * Math.pow(2, Math.max(0, retryCount - 1)));
    const jitter = 0.8 + Math.random() * 0.4;
    return Math.round(exp * jitter);
  }

  /**
   * Put back handed-out messages whose write (or table check) failed. Each one
   * waits for a growing delay and is given up only when its retry window has
   * passed since its first failure, or when INTERNAL_QUEUE_MAX_RETRIES is set
   * and exceeded. Returns what was kept and what was dropped; the caller logs
   * and counts the drops.
   */
  public requeue(messages: QueuedMessage[], now = Date.now()): RequeueResult {
    this.complete(messages.length);

    const requeued: QueuedMessage[] = [];
    const dropped: QueuedMessage[] = [];

    for (const msg of messages) {
      if (msg.firstFailedAt === undefined) {
        msg.firstFailedAt = now;
      }
      msg.retryCount++;
      const overCount = this.maxRetries !== null && msg.retryCount > this.maxRetries;
      const overTime = now - msg.firstFailedAt >= this.retryWindowMs;
      if (overCount || overTime) {
        dropped.push(msg);
        continue;
      }
      // Never schedule past the end of the window: the last attempt happens
      // right when it closes rather than being skipped.
      const windowEnd = msg.firstFailedAt + this.retryWindowMs;
      msg.nextAttemptAt = Math.min(now + this.retryDelayMs(msg.retryCount), windowEnd);
      requeued.push(msg);
    }

    // Messages handed out by getBatch() always fit, because their room was kept
    // while they were in flight. This only trims messages that never came from
    // getBatch(), so the bound holds whatever a caller passes in.
    const available = this.getAvailableCapacity();
    if (requeued.length > available) {
      const excess = requeued.splice(0, requeued.length - available);
      dropped.push(...excess);
      this.logger.error(`[${this.instanceId}]: Internal queue is full (${this.maxQueueSize}), dropping ${excess.length} oldest requeue candidate(s)`);
    }

    this.waiting.push(...requeued);
    this.logger.debug(`[${this.instanceId}]: Requeued ${requeued.length} messages, dropped ${dropped.length}`);
    return { requeued, dropped };
  }

  /** Hand out every held message regardless of retry time (graceful shutdown). */
  public drainAll(): QueuedMessage[] {
    const all = [...this.waiting, ...this.queue.slice(this.headIndex)];
    this.waiting = [];
    this.queue = [];
    this.headIndex = 0;
    this.inFlight += all.length;
    return all;
  }

  public groupByTable(batch: QueuedMessage[]): { [tableName: string]: QueuedMessage[] } {
    const grouped: { [tableName: string]: QueuedMessage[] } = {};

    for (const queuedMessage of batch) {
      if (!grouped[queuedMessage.tableName]) {
        grouped[queuedMessage.tableName] = [];
      }
      grouped[queuedMessage.tableName].push(queuedMessage);
    }

    return grouped;
  }

  public isEmpty(): boolean {
    return this.size === 0;
  }

  public clear(): void {
    this.queue = [];
    this.headIndex = 0;
    this.waiting = [];
    this.inFlight = 0;
    this.logger.debug(`[${this.instanceId}]: Internal queue cleared`);
  }

  public getStats(): { size: number, waiting: number, inFlight: number, oldestMessage: number | null } {
    if (this.size === 0) {
      return { size: 0, waiting: 0, inFlight: this.inFlight, oldestMessage: null };
    }

    let oldest = Infinity;
    for (let i = this.headIndex; i < this.queue.length; i++) oldest = Math.min(oldest, this.queue[i].addedAt);
    for (const msg of this.waiting) oldest = Math.min(oldest, msg.addedAt);
    return {
      size: this.size,
      waiting: this.waiting.length,
      inFlight: this.inFlight,
      oldestMessage: Date.now() - oldest
    };
  }
}
