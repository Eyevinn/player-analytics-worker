import winston from 'winston';

interface QueuedMessage {
  message: any;
  event: any;
  tableName: string;
  messageIndex: number;
  retryCount: number;
  addedAt: number;
  // Wall-clock time of this message's first failed write/table-check attempt.
  // The retry window is measured from here, NOT from addedAt, so a message that
  // flows through cleanly for a while and only later hits an outage still gets a
  // full window. Undefined until the first failure.
  firstFailedAt?: number;
  // Earliest wall-clock time this message may be retried again. Enforces the
  // exponential backoff: a message pulled in a batch before this time is
  // deferred (put back untouched) rather than retried. Undefined => retry now.
  nextRetryAt?: number;
}

export default class InternalQueue {
  private logger: winston.Logger;
  private instanceId: string;
  private queue: QueuedMessage[] = [];
  private headIndex = 0;
  private batchSize: number;
  private processingInterval: number;
  private maxRetries: number;
  private maxRetriesExplicit: boolean;
  private writeRetryWindowMs: number;
  private backoffBaseMs: number;
  private backoffCapMs: number;
  private backoffJitter: number;
  public maxQueueSize: number;
  private isProcessing = false;

  constructor(logger: winston.Logger, instanceId: string) {
    this.logger = logger;
    this.instanceId = instanceId;
    this.batchSize = process.env.INTERNAL_QUEUE_BATCH_SIZE ?
      parseInt(process.env.INTERNAL_QUEUE_BATCH_SIZE) : 50;
    this.processingInterval = process.env.INTERNAL_QUEUE_INTERVAL ?
      parseInt(process.env.INTERNAL_QUEUE_INTERVAL) : 1000;
    // INTERNAL_QUEUE_MAX_RETRIES is now OPT-IN for the drop decision. When unset
    // the retry policy is purely time-window based (see classifyFailures); when
    // an operator sets it, the historical count cap still applies on top.
    this.maxRetriesExplicit = process.env.INTERNAL_QUEUE_MAX_RETRIES !== undefined;
    this.maxRetries = process.env.INTERNAL_QUEUE_MAX_RETRIES ?
      parseInt(process.env.INTERNAL_QUEUE_MAX_RETRIES) : 3;
    this.maxQueueSize = process.env.INTERNAL_QUEUE_MAX_SIZE ?
      parseInt(process.env.INTERNAL_QUEUE_MAX_SIZE) : 1000;
    // How long (from the first failed attempt) a message keeps being retried
    // before it is given up on and counted as lost. Default 5 minutes.
    this.writeRetryWindowMs = process.env.WRITE_RETRY_WINDOW_MS ?
      parseInt(process.env.WRITE_RETRY_WINDOW_MS) : 300000;
    // Exponential backoff between retries: base * 2^(attempt-1), capped, + jitter.
    this.backoffBaseMs = process.env.WRITE_RETRY_BACKOFF_BASE_MS ?
      parseInt(process.env.WRITE_RETRY_BACKOFF_BASE_MS) : 1000;
    this.backoffCapMs = process.env.WRITE_RETRY_BACKOFF_CAP_MS ?
      parseInt(process.env.WRITE_RETRY_BACKOFF_CAP_MS) : 30000;
    // Fraction of the computed delay added as random jitter (0 => deterministic).
    this.backoffJitter = process.env.WRITE_RETRY_BACKOFF_JITTER !== undefined ?
      parseFloat(process.env.WRITE_RETRY_BACKOFF_JITTER) : 0.2;
  }

  public add(message: any, event: any, tableName: string, messageIndex: number): boolean {
    // Use active size (head-index aware) to stay consistent with hasCapacity().
    // Otherwise hasCapacity() could report free space while add() rejects,
    // causing the worker to repeatedly re-fetch the same messages.
    if (this.size >= this.maxQueueSize) {
      this.logger.warn(`[${this.instanceId}]: Internal queue is full (${this.maxQueueSize}). Cannot add message.`);
      return false;
    }

    const queuedMessage: QueuedMessage = {
      message,
      event,
      tableName,
      messageIndex,
      retryCount: 0,
      addedAt: Date.now()
    };

    this.queue.push(queuedMessage);
    this.logger.debug(`[${this.instanceId}]: Added message to internal queue. Queue size: ${this.size}`);
    return true;
  }

  private get size(): number {
    return this.queue.length - this.headIndex;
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
    return (this.size + count) <= this.maxQueueSize;
  }

  public getAvailableCapacity(): number {
    return Math.max(0, this.maxQueueSize - this.size);
  }

  public getQueueSize(): number {
    return this.size;
  }

  public getBatch(): QueuedMessage[] {
    if (this.size === 0) {
      return [];
    }

    const batchEnd = this.headIndex + Math.min(this.batchSize, this.size);
    const batch = this.queue.slice(this.headIndex, batchEnd);
    this.headIndex = batchEnd;

    this.compact();

    this.logger.debug(`[${this.instanceId}]: Retrieved batch of ${batch.length} messages. Remaining: ${this.size}`);
    return batch;
  }

  public requeue(messages: QueuedMessage[]): void {
    const requeueableMessages = messages.filter(msg => {
      if (msg.retryCount >= this.maxRetries) {
        this.logger.error(`[${this.instanceId}]: Message exceeded max retries (${this.maxRetries}), dropping`);
        return false;
      }
      msg.retryCount++;
      return true;
    });

    // Enforce the same maxQueueSize bound add() enforces. Requeued messages are
    // prepended (they become the head), so drop the oldest requeue candidates —
    // those at the front — until they fit within the remaining capacity.
    const availableCapacity = this.getAvailableCapacity();
    if (requeueableMessages.length > availableCapacity) {
      const dropCount = requeueableMessages.length - availableCapacity;
      requeueableMessages.splice(0, dropCount);
      this.logger.error(`[${this.instanceId}]: Internal queue is full (${this.maxQueueSize}), dropping ${dropCount} oldest requeue candidate(s)`);
    }

    this.prepend(requeueableMessages);
    this.logger.debug(`[${this.instanceId}]: Requeued ${requeueableMessages.length} messages`);
  }

  /**
   * Put messages that were just taken by getBatch() back at the head WITHOUT
   * touching their retry metadata and WITHOUT any capacity drop. Because these
   * messages were only just removed from the active window by getBatch(), they
   * are guaranteed to fit, so restoring them can never drop an event. This is
   * the path for both deferred (not-yet-due) messages and messages scheduled
   * for a later retry — their count/window bookkeeping is done by the caller
   * (via classifyFailures) before they are handed here.
   */
  public restore(messages: QueuedMessage[]): void {
    if (!messages || messages.length === 0) {
      return;
    }
    this.prepend(messages);
    this.logger.debug(`[${this.instanceId}]: Restored ${messages.length} messages to head`);
  }

  /**
   * Prepend messages before the head, preserving their order. Shared by
   * requeue() and restore().
   */
  private prepend(messages: QueuedMessage[]): void {
    if (messages.length === 0) {
      return;
    }
    if (this.headIndex >= messages.length) {
      // Space before head — fill it in
      for (let i = messages.length - 1; i >= 0; i--) {
        this.queue[--this.headIndex] = messages[i];
      }
    } else {
      // No space — compact first, then unshift
      this.queue = this.queue.slice(this.headIndex);
      this.headIndex = 0;
      this.queue.unshift(...messages);
    }
  }

  /**
   * Compute the backoff delay (ms) before the given attempt may run. Attempt is
   * 1-based: attempt 1 => base, 2 => 2*base, 3 => 4*base ... capped at
   * backoffCapMs, plus up to backoffJitter * delay of random jitter.
   */
  public computeBackoffMs(attempt: number): number {
    const exponent = Math.max(0, attempt - 1);
    const capped = Math.min(this.backoffCapMs, this.backoffBaseMs * Math.pow(2, exponent));
    const jitter = capped * this.backoffJitter * Math.random();
    return capped + jitter;
  }

  /**
   * Split a batch into messages that are due for a (re)try now and messages
   * still waiting out their backoff delay. Not-due messages must be put back
   * untouched via restore() so no retry is sent before its delay has passed.
   */
  public splitByReadiness(
    batch: QueuedMessage[],
    now: number = Date.now()
  ): { due: QueuedMessage[]; notDue: QueuedMessage[] } {
    const due: QueuedMessage[] = [];
    const notDue: QueuedMessage[] = [];
    for (const msg of batch) {
      if (msg.nextRetryAt === undefined || msg.nextRetryAt <= now) {
        due.push(msg);
      } else {
        notDue.push(msg);
      }
    }
    return { due, notDue };
  }

  /**
   * Record a failed write/table-check attempt for each message and decide,
   * per message, whether to keep retrying or give up. The give-up decision is
   * time-based (writeRetryWindowMs measured from the first failure) and, only
   * when INTERNAL_QUEUE_MAX_RETRIES was explicitly set, also count-based.
   * Messages kept for retry get their retryCount incremented and a fresh
   * nextRetryAt set from the exponential backoff. Mutates the messages in place.
   */
  public classifyFailures(
    messages: QueuedMessage[],
    now: number = Date.now()
  ): { toRetry: QueuedMessage[]; toDrop: QueuedMessage[] } {
    const toRetry: QueuedMessage[] = [];
    const toDrop: QueuedMessage[] = [];
    for (const msg of messages) {
      if (msg.firstFailedAt === undefined) {
        msg.firstFailedAt = now;
      }
      const windowExceeded = now - msg.firstFailedAt >= this.writeRetryWindowMs;
      const retriesExceeded = this.maxRetriesExplicit && msg.retryCount >= this.maxRetries;
      if (windowExceeded || retriesExceeded) {
        toDrop.push(msg);
      } else {
        msg.retryCount++;
        msg.nextRetryAt = now + this.computeBackoffMs(msg.retryCount);
        toRetry.push(msg);
      }
    }
    return { toRetry, toDrop };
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
    this.logger.debug(`[${this.instanceId}]: Internal queue cleared`);
  }

  public getStats(): { size: number, oldestMessage: number | null } {
    if (this.size === 0) {
      return { size: 0, oldestMessage: null };
    }

    const activeQueue = this.queue.slice(this.headIndex);
    const oldestMessage = Math.min(...activeQueue.map(msg => msg.addedAt));
    return {
      size: this.size,
      oldestMessage: Date.now() - oldestMessage
    };
  }
}
