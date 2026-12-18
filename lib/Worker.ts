import winston from 'winston';
import EventDB from './EventDB';
import Queue from './Queue';
import InternalQueue, { QueuedMessage } from './InternalQueue';
import { TABLE_PREFIX } from '@eyevinn/player-analytics-shared';
import { v4 as uuidv4 } from 'uuid';

require('dotenv').config();

const delay = (ms: number) => new Promise((res) => setTimeout(res, ms));

export interface IWorkerOptions {
  logger: winston.Logger;
}

export enum WorkerState {
  IDLE = 'idle',
  ACTIVE = 'active',
  INACTIVE = 'inactive'
}

interface PendingRemoval {
  message: any;
  retryCount: number;
}

export class Worker {
  logger: winston.Logger;
  queue: any;
  db: any;
  internalQueue: InternalQueue;
  state: string;
  workerId: string;
  tablePrefix: string;
  iterations: number;
  queueIterations: number;
  maxAge: number;
  queuePullInterval: number;
  dbProcessInterval: number;
  isPaused: boolean;
  pauseDuration: number;
  startupJitterMs: number;
  queueConcurrentReceives: number;
  private pausedAt: number;
  private batchRemoveFailures: number;
  private useBatchRemove: boolean;
  private pendingRemovals: PendingRemoval[];
  private maxRemovalRetries: number;
  private allowedDomains: string[] | null;
  private startPromise: Promise<void> | null;
  private discardedEventCount: number;
  private droppedEventCount: number;
  // Events for a table that is not found are discarded after MAX_AGE when it is
  // set explicitly. Otherwise they get the full retry window, because the
  // adapters report an unreachable database as a missing table (#55) — unless
  // another write has succeeded since the event's own first failure: then the
  // database is up, the table really is missing, and the pre-#55 limits apply
  // (MAX_AGE, or 3 tries). This keeps events for tables that will never exist
  // from filling the internal queue while the database is up.
  private maxAgeExplicit: boolean;
  private lastWriteSuccessAt: number;
  private static readonly MISSING_TABLE_MAX_TRIES = 3;

  constructor(opts: IWorkerOptions) {
    this.logger = opts.logger;
    this.iterations = -1;
    this.queueIterations = -1;
    this.tablePrefix = TABLE_PREFIX;
    this.workerId = uuidv4();
    this.state = WorkerState.IDLE;
    this.queue = new Queue(opts.logger, this.workerId);
    this.db = new EventDB(opts.logger, this.workerId);
    this.internalQueue = new InternalQueue(opts.logger, this.workerId);
    this.maxAge = process.env.MAX_AGE ? parseInt(process.env.MAX_AGE) : 60000;
    this.maxAgeExplicit = Boolean(process.env.MAX_AGE);
    this.lastWriteSuccessAt = 0;
    this.queuePullInterval = this.getEnvWithDeprecation('QUEUE_PULL_INTERVAL', 'SQS_PULL_INTERVAL', 1000);
    this.dbProcessInterval = process.env.DB_PROCESS_INTERVAL ? parseInt(process.env.DB_PROCESS_INTERVAL) : 2000;
    this.isPaused = false;
    this.pausedAt = 0;
    this.pauseDuration = process.env.PAUSE_DURATION ? parseInt(process.env.PAUSE_DURATION) : 300000; // 5 minutes default
    this.startupJitterMs = process.env.STARTUP_JITTER_MS ? parseInt(process.env.STARTUP_JITTER_MS) : 5000; // 5 seconds default
    this.queueConcurrentReceives = this.getEnvWithDeprecation('QUEUE_CONCURRENT_RECEIVES', 'SQS_CONCURRENT_RECEIVES', 5);
    this.batchRemoveFailures = 0;
    this.useBatchRemove = true;
    this.pendingRemovals = [];
    this.maxRemovalRetries = 3;
    // Parse ALLOWED_DOMAINS. If the env var is empty or contains only
    // whitespace/commas (e.g. "", " ", ",,"), treat as "no filter" rather
    // than an empty allowlist (which would drop all events).
    if (process.env.ALLOWED_DOMAINS) {
      const parsed = process.env.ALLOWED_DOMAINS
        .split(',')
        .map((d) => d.trim())
        .filter(Boolean);
      this.allowedDomains = parsed.length > 0 ? parsed : null;
    } else {
      this.allowedDomains = null;
    }
    this.startPromise = null;
    this.discardedEventCount = 0;
    this.droppedEventCount = 0;

    if (this.allowedDomains) {
      this.logger.info(`[${this.workerId}]: Domain filtering enabled. Allowed: ${this.allowedDomains.join(', ')}`);
    }
  }

  // Cumulative worker metrics surfaced outside the internal logger.
  // discardedEventCount: expired events for a missing table (explicit MAX_AGE).
  // droppedEventCount: events given up after the write retry window (#55).
  getStats(): { discardedEventCount: number; droppedEventCount: number } {
    return {
      discardedEventCount: this.discardedEventCount,
      droppedEventCount: this.droppedEventCount
    };
  }

  private getEnvWithDeprecation(newName: string, deprecatedName: string, defaultValue: number): number {
    if (process.env[newName]) {
      return parseInt(process.env[newName] as string);
    }
    if (process.env[deprecatedName]) {
      this.logger.warn(`[${this.workerId}]: Environment variable ${deprecatedName} is deprecated, use ${newName} instead`);
      return parseInt(process.env[deprecatedName] as string);
    }
    return defaultValue;
  }

  resume() {
    if (this.isPaused) {
      this.logger.info(`[${this.workerId}]: Resuming worker from paused state`);
      this.isPaused = false;
      this.pausedAt = 0;
    }
  }

  pause() {
    if (!this.isPaused) {
      this.logger.info(`[${this.workerId}]: Pausing worker`);
      this.isPaused = true;
      this.pausedAt = Date.now();
    }
  }

  // For unit tests only
  setLoopIterations(iterations: number) {
    this.logger.warn(`[${this.workerId}]: Setting worker iterations to: ${iterations}`);
    this.iterations = iterations;
    this.queueIterations = iterations;
  }

  // For unit tests only - set faster intervals for testing
  setTestIntervals(queueInterval = 100, dbInterval = 200) {
    this.queuePullInterval = queueInterval;
    this.dbProcessInterval = dbInterval;
    this.queueConcurrentReceives = 1; // Use single receive for predictable test behavior
    this.logger.warn(`[${this.workerId}]: Test mode - Queue interval: ${queueInterval}ms, DB interval: ${dbInterval}ms`);
  }

  private async removeFromQueue(message: any, index: number): Promise<boolean> {
    const startTime = Date.now();
    this.logger.debug(`[${this.workerId}]: Queue remove #${index + 1} starting`);
    try {
      await this.queue.remove(message);
      this.logger.debug(`[${this.workerId}]: Queue remove #${index + 1} completed in ${Date.now() - startTime}ms`);
      return true;
    } catch (err) {
      this.logger.error(`[${this.workerId}]: Queue remove #${index + 1} failed after ${Date.now() - startTime}ms: ${err}`);
      return false;
    }
  }

  private async removeMessagesIndividually(messages: any[]): Promise<{ successful: any[]; failed: any[] }> {
    const results = await Promise.all(
      messages.map(async (msg, idx) => ({
        message: msg,
        success: await this.removeFromQueue(msg, idx)
      }))
    );
    const successful = results.filter(r => r.success).map(r => r.message);
    const failed = results.filter(r => !r.success).map(r => r.message);
    return { successful, failed };
  }

  private async processPendingRemovals(): Promise<void> {
    if (this.pendingRemovals.length === 0) {
      return;
    }

    this.logger.debug(`[${this.workerId}]: Retrying ${this.pendingRemovals.length} pending removals`);

    const messages = this.pendingRemovals.map(p => p.message);
    const result = await this.removeMessagesIndividually(messages);

    // Update pending removals - remove successful ones, increment retry count for failed
    const failedSet = new Set(result.failed);
    const newPendingRemovals: PendingRemoval[] = [];

    for (const pending of this.pendingRemovals) {
      if (failedSet.has(pending.message)) {
        pending.retryCount++;
        if (pending.retryCount < this.maxRemovalRetries) {
          newPendingRemovals.push(pending);
        } else {
          this.logger.error(`[${this.workerId}]: Message removal failed after ${this.maxRemovalRetries} retries, giving up`);
        }
      }
    }

    this.pendingRemovals = newPendingRemovals;

    if (result.successful.length > 0) {
      this.logger.debug(`[${this.workerId}]: Successfully removed ${result.successful.length} previously failed messages`);
    }
    if (newPendingRemovals.length > 0) {
      this.logger.debug(`[${this.workerId}]: ${newPendingRemovals.length} messages still pending removal`);
    }
  }

  /**
   * Map a queue adapter's batch-remove result entries back to the original
   * message objects. Resolution is adapter-agnostic because the three shared
   * queue adapters report entries in two different shapes:
   *
   *  - SQS (SqsQueueAdapter): AWS DeleteMessageBatch entries keyed by an
   *    uppercase `Id` which is the *stringified index* of the message within the
   *    array passed to removeBatch (failure entries carry no `ReceiptHandle`).
   *  - Redis/Beanstalkd (RedisAdapter/BeanstalkdAdapter): entries keyed by a
   *    lowercase `id` which is the message's own job id (`message.id`), NOT an
   *    array index.
   *
   * We first try to resolve an entry against a message by identity (matching a
   * message's own id/ReceiptHandle), and only fall back to treating an uppercase
   * `Id` as an array index for the SQS shape. Resolving to the real message
   * matters because subsequent individual delete/retry needs the identifying
   * field (SQS `ReceiptHandle`, Redis/Beanstalkd `id`) that batch failure
   * entries don't carry. Entries that cannot be resolved are skipped rather than
   * passed through in the wrong shape.
   */
  private mapBatchEntriesToMessages(entries: any[] | undefined, messages: any[]): any[] {
    if (!entries || entries.length === 0) {
      return [];
    }
    const mapped: any[] = [];
    for (const entry of entries) {
      const resolved = this.resolveEntryToMessage(entry, messages);
      if (resolved !== undefined) {
        mapped.push(resolved);
      } else {
        this.logger.warn(`[${this.workerId}]: Could not map batch result entry '${JSON.stringify(entry)}' back to an original message`);
      }
    }
    return mapped;
  }

  /**
   * Resolve a single batch-remove result entry to its original message across
   * all adapter shapes. Returns the matched message, or undefined if the entry
   * cannot be resolved.
   */
  private resolveEntryToMessage(entry: any, messages: any[]): any | undefined {
    if (entry == null) {
      return undefined;
    }

    // 1. Identity match on the lowercase `id` (Redis/Beanstalkd shape, where the
    //    entry carries the message's own job id).
    if (entry.id !== undefined && entry.id !== null) {
      const byId = messages.find((msg) => msg?.id === entry.id);
      if (byId !== undefined) {
        return byId;
      }
    }

    // 2. Identity match on the uppercase `Id` against a message's own id or
    //    ReceiptHandle, in case an adapter ever reports the identifier directly
    //    rather than an index.
    if (entry.Id !== undefined && entry.Id !== null) {
      const byUpperId = messages.find(
        (msg) => msg?.id === entry.Id || msg?.MessageId === entry.Id || msg?.ReceiptHandle === entry.Id
      );
      if (byUpperId !== undefined) {
        return byUpperId;
      }

      // 3. Fall back to the SQS shape: uppercase `Id` is the stringified index
      //    of the message within the array passed to removeBatch.
      const index = Number(entry.Id);
      if (Number.isInteger(index) && index >= 0 && index < messages.length) {
        return messages[index];
      }
    }

    return undefined;
  }

  private async removeMessagesFromQueue(messages: any[]): Promise<void> {
    // First, process any pending removals from previous failures
    await this.processPendingRemovals();

    if (messages.length === 0) {
      return;
    }

    const removeStartTime = Date.now();
    this.logger.debug(`[${this.workerId}]: Removing ${messages.length} messages from queue`);

    let successfulMessages: any[] = [];
    let failedMessages: any[] = [];

    if (this.useBatchRemove) {
      let batchFailed = false;
      try {
        const result: any = await this.queue.removeBatch(messages);
        const successCount = result.successful?.length || 0;
        const failCount = result.failed?.length || 0;

        // If all messages failed, treat as batch removal not supported
        if (failCount === messages.length && successCount === 0) {
          batchFailed = true;
          failedMessages = messages;
          this.logger.warn(`[${this.workerId}]: Batch remove returned all ${failCount} messages as failed`);
        } else {
          // Queue adapters return result entries, NOT the original messages,
          // and the entry shape differs per backend (SQS keys by an index-based
          // uppercase `Id`; Redis/Beanstalkd key by the message's own lowercase
          // `id`). Map those entries back to the original message objects so that
          // both success accounting and (crucially) retries of failed deletes
          // still have the identifying field (SQS `ReceiptHandle`,
          // Redis/Beanstalkd `id`) they need to succeed.
          successfulMessages = this.mapBatchEntriesToMessages(result.successful, messages);
          failedMessages = this.mapBatchEntriesToMessages(result.failed, messages);
          if (failCount > 0) {
            this.logger.error(`[${this.workerId}]: Failed to remove ${failCount} messages from queue`);
          }
        }
      } catch (err) {
        batchFailed = true;
        failedMessages = messages;
        this.logger.warn(`[${this.workerId}]: Batch remove threw error: ${err}`);
      }

      if (batchFailed) {
        this.batchRemoveFailures++;
        this.logger.warn(`[${this.workerId}]: Batch remove failed (attempt ${this.batchRemoveFailures}/3), falling back to individual removes`);

        if (this.batchRemoveFailures >= 3) {
          this.logger.warn(`[${this.workerId}]: Batch remove failed 3 times, permanently disabling batch removal`);
          this.useBatchRemove = false;
        }

        // Fall back to individual removes
        const fallbackResult = await this.removeMessagesIndividually(messages);
        successfulMessages = fallbackResult.successful;
        failedMessages = fallbackResult.failed;
      }
    } else {
      // Batch remove is disabled, use individual removes
      const result = await this.removeMessagesIndividually(messages);
      successfulMessages = result.successful;
      failedMessages = result.failed;
    }

    // Track failed messages for retry
    if (failedMessages.length > 0) {
      for (const msg of failedMessages) {
        this.pendingRemovals.push({ message: msg, retryCount: 1 });
      }
      this.logger.warn(`[${this.workerId}]: Added ${failedMessages.length} messages to pending removals for retry`);
    }

    const removeDuration = Date.now() - removeStartTime;
    this.logger.debug(`[${this.workerId}]: Removed ${successfulMessages.length} messages from queue in ${removeDuration}ms${failedMessages.length > 0 ? ` (${failedMessages.length} failed, will retry)` : ''}`);
  }

  private async processQueueMessages() {
    try {
      // Check if internal queue has capacity before consuming from queue
      if (!this.internalQueue.hasCapacity(1)) {
        this.logger.debug(`[${this.workerId}]: Internal queue is full (${this.internalQueue.getQueueSize()}/${this.internalQueue.maxQueueSize}). Skipping queue consumption.`);
        return;
      }

      // Make concurrent receive calls to improve throughput
      const receiveStartTime = Date.now();
      const receivePromises = Array(this.queueConcurrentReceives)
        .fill(null)
        .map((_, idx) => {
          const startTime = Date.now();
          this.logger.debug(`[${this.workerId}]: Queue receive #${idx + 1} starting`);
          return this.queue.receive().then((result) => {
            this.logger.debug(`[${this.workerId}]: Queue receive #${idx + 1} completed in ${Date.now() - startTime}ms`);
            return result;
          });
        });

      const results = await Promise.all(receivePromises);
      const receiveDuration = Date.now() - receiveStartTime;
      const collectedMessages: any[] = results
        .filter(Array.isArray)
        .flat();

      if (collectedMessages.length === 0) {
        this.logger.debug(`[${this.workerId}]: No messages received from queue (${receiveDuration}ms)`);
        return;
      }

      this.logger.debug(`[${this.workerId}]: Retrieved ${collectedMessages.length} messages from queue in ${receiveDuration}ms (${this.queueConcurrentReceives} concurrent receives, ${(collectedMessages.length / (receiveDuration / 1000)).toFixed(1)} msgs/sec)`);

      const allEvents: any[] = this.queue.getEventJSONsFromMessages(collectedMessages);
      const messagesToRemove: any[] = [];
      let skippedCount = 0;

      // Add messages to internal queue
      // Table existence check is deferred to the DB consumer for true decoupling
      for (let i = 0; i < allEvents.length; i++) {
        if (!this.internalQueue.hasCapacity(1)) {
          skippedCount++;
          this.logger.warn(`[${this.workerId}]: Internal queue capacity exceeded. Skipping remaining ${allEvents.length - i} messages.`);
          break;
        }

        const eventJson = allEvents[i];
        const shardId = eventJson.shardId ? eventJson.shardId : (eventJson.host ? eventJson.host : 'default');

        // Domain filtering: skip events from non-allowed domains
        if (this.allowedDomains && !this.allowedDomains.includes(shardId)) {
          this.logger.debug(`[${this.workerId}]: Filtering out event from domain '${shardId}' (not in ALLOWED_DOMAINS)`);
          messagesToRemove.push(collectedMessages[i]);
          skippedCount++;
          continue;
        }

        const tableName: string = this.tablePrefix + shardId;

        const added = this.internalQueue.add(collectedMessages[i], eventJson, tableName, i);
        if (added) {
          messagesToRemove.push(collectedMessages[i]);
        } else {
          skippedCount++;
          this.logger.error(`[${this.workerId}]: Failed to add message to internal queue despite capacity check`);
        }
      }

      // Remove messages from queue
      if (messagesToRemove.length > 0) {
        await this.removeMessagesFromQueue(messagesToRemove);
      }

      if (skippedCount > 0) {
        this.logger.warn(`[${this.workerId}]: Could not process ${skippedCount} messages due to internal queue capacity. Messages remain in queue for retry.`);
      }

      this.logger.debug(`[${this.workerId}]: Added ${messagesToRemove.length} messages to internal queue and removed from queue. Queue size: ${this.internalQueue.getQueueSize()}`);
    } catch (err) {
      this.logger.error(`[${this.workerId}]: Error processing queue messages: ${err}`);
    }
  }

  /**
   * Requeue failed messages with backoff and log/count any given up: one error
   * line per table, with the count (#55).
   */
  private requeueFailed(messages: QueuedMessage[], reason: string, now = Date.now()): void {
    if (messages.length === 0) return;
    const { dropped } = this.internalQueue.requeue(messages, now);
    if (dropped.length === 0) return;
    this.droppedEventCount += dropped.length;
    const byTable = this.internalQueue.groupByTable(dropped);
    for (const [tableName, msgs] of Object.entries(byTable)) {
      const firstFailedAt = Math.min(...msgs.map(m => m.firstFailedAt ?? now));
      this.logger.error(`[${this.workerId}]: Dropped ${msgs.length} event(s) for table '${tableName}' after retrying for ${Math.round((now - firstFailedAt) / 1000)}s (${reason}). Total dropped: ${this.droppedEventCount}`);
    }
  }

  /**
   * Write one batch. Every message comes back to the internal queue as written
   * (complete), discarded (complete) or failed (requeue with backoff); nothing
   * handed out by getBatch() is lost to an exception.
   */
  private async writeBatch(batch: QueuedMessage[], opts: { allowRetry: boolean } = { allowRetry: true }): Promise<void> {
    const groupedByTable = this.internalQueue.groupByTable(batch);
    const eventsByTable: { [tableName: string]: any[] } = {};
    const notReady: QueuedMessage[] = [];
    let discarded = 0;

    for (const [tableName, queuedMessages] of Object.entries(groupedByTable)) {
      let tableExists = false;
      try {
        tableExists = await this.db.TableExists(tableName);
      } catch (err) {
        this.logger.error(`[${this.workerId}]: Table check for '${tableName}' failed: ${err}`);
      }

      if (tableExists) {
        eventsByTable[tableName] = queuedMessages.map(qm => qm.event);
        continue;
      }

      this.logger.warn(`[${this.workerId}]: No Table named:'${tableName}' was found (or the database could not be reached)`);
      for (const qm of queuedMessages) {
        const dbUpSinceFailure = qm.firstFailedAt !== undefined && this.lastWriteSuccessAt > qm.firstFailedAt;
        const expired = Date.now() - qm.event.timestamp > this.maxAge;
        const triedEnough = dbUpSinceFailure && qm.retryCount >= Worker.MISSING_TABLE_MAX_TRIES;
        if (((this.maxAgeExplicit || dbUpSinceFailure) && expired) || triedEnough) {
          this.logger.warn(`[${this.workerId}]: Event has expired. Discarding.`);
          discarded++;
          this.discardedEventCount++;
        } else {
          notReady.push(qm);
        }
      }
    }

    let successCount = 0;
    const failedWrites: QueuedMessage[] = [];

    if (Object.keys(eventsByTable).length > 0) {
      let writeResults: { success: boolean; tableName: string; error?: any }[];
      try {
        writeResults = await this.db.batchWriteByTable(eventsByTable);
      } catch (err) {
        this.logger.error(`[${this.workerId}]: Batch write failed: ${err}`);
        writeResults = Object.keys(eventsByTable).map(tableName => ({ success: false, tableName, error: err }));
      }
      for (const result of writeResults) {
        const tableMessages = groupedByTable[result.tableName];
        if (result.success) {
          successCount += tableMessages.length;
          this.lastWriteSuccessAt = Date.now();
        } else {
          this.logger.error(`[${this.workerId}]: Failed to write to table ${result.tableName}:`, result.error);
          failedWrites.push(...tableMessages);
        }
      }
    }

    this.internalQueue.complete(successCount + discarded);

    if (opts.allowRetry) {
      this.requeueFailed(notReady, 'table not available');
      this.requeueFailed(failedWrites, 'write failed');
    } else {
      const lost = [...notReady, ...failedWrites];
      this.internalQueue.complete(lost.length);
      if (lost.length > 0) {
        this.droppedEventCount += lost.length;
        for (const [tableName, msgs] of Object.entries(this.internalQueue.groupByTable(lost))) {
          this.logger.error(`[${this.workerId}]: Dropped ${msgs.length} event(s) for table '${tableName}' on shutdown (last write attempt failed). Total dropped: ${this.droppedEventCount}`);
        }
      }
    }

    this.logger.debug(`[${this.workerId}]: Processed batch: ${successCount} successful, ${failedWrites.length} failed, ${discarded} discarded, ${notReady.length} waiting for table (total discarded: ${this.discardedEventCount}, total dropped: ${this.droppedEventCount})`);
  }

  private async processInternalQueue() {
    if (!this.internalQueue.hasDue()) {
      return;
    }

    let batch: QueuedMessage[] = [];
    try {
      batch = this.internalQueue.getBatch();
      if (batch.length === 0) {
        return;
      }
      this.logger.debug(`[${this.workerId}]: Processing batch of ${batch.length} messages from internal queue`);
      await this.writeBatch(batch);
    } catch (err) {
      // writeBatch handles its own failures; this is a last resort so a bug
      // can never leak room or lose the batch silently.
      this.logger.error(`[${this.workerId}]: Error processing internal queue batch: ${err}`);
      this.requeueFailed(batch, 'unexpected error');
    }
  }

  /** On graceful shutdown: one last write attempt for everything held. */
  private async flushOnStop(): Promise<void> {
    const pending = this.internalQueue.drainAll();
    if (pending.length === 0) return;
    this.logger.info(`[${this.workerId}]: Final write attempt for ${pending.length} held event(s)`);
    try {
      await this.writeBatch(pending, { allowRetry: false });
    } catch (err) {
      this.internalQueue.complete(pending.length);
      this.droppedEventCount += pending.length;
      this.logger.error(`[${this.workerId}]: Final write attempt failed, dropped ${pending.length} event(s): ${err}`);
    }
  }

  private async runQueueProducerLoop(): Promise<void> {
    this.logger.info(`[${this.workerId}]: Queue producer loop started - interval: ${this.queuePullInterval}ms`);

    let failedIterations = 0;
    let errorBackoffMs = 1000;
    const maxErrorBackoffMs = 20000;

    while (this.state === WorkerState.ACTIVE) {
      if (this.isPaused) {
        await delay(1000);
        continue;
      }

      // For unit tests - decrement iterations in producer loop
      if (this.queueIterations > 0) this.queueIterations--;
      if (this.queueIterations === 0) break;

      try {
        await this.processQueueMessages();

        failedIterations = 0;
        errorBackoffMs = 1000;

        await delay(this.queuePullInterval);
      } catch (err) {
        this.logger.error(`[${this.workerId}]: Error in queue producer loop: ${err}. Retrying in ${errorBackoffMs}ms`);
        failedIterations++;

        if (failedIterations > 10) {
          this.logger.error(`[${this.workerId}]: Too many queue failures (${failedIterations}). Pausing worker.`);
          this.pause();
          failedIterations = 0;
        }

        await delay(errorBackoffMs);
        errorBackoffMs = Math.min(errorBackoffMs * 2, maxErrorBackoffMs);
      }
    }

    this.logger.info(`[${this.workerId}]: Queue producer loop stopped`);
  }

  private async runDBConsumerLoop(): Promise<void> {
    this.logger.info(`[${this.workerId}]: DB consumer loop started - interval: ${this.dbProcessInterval}ms`);

    let failedIterations = 0;
    let errorBackoffMs = 1000;
    const maxErrorBackoffMs = 20000;
    let lastStatsLog = 0;

    while (this.state === WorkerState.ACTIVE) {
      if (this.isPaused) {
        // Check if pause duration has elapsed for auto-resume
        if (this.pausedAt > 0 && Date.now() - this.pausedAt >= this.pauseDuration) {
          this.logger.info(`[${this.workerId}]: Auto-resuming worker after ${this.pauseDuration}ms pause`);
          this.resume();
        } else {
          await delay(1000);
          continue;
        }
      }

      // For unit tests - decrement iterations in consumer loop
      if (this.iterations > 0) this.iterations--;
      if (this.iterations === 0) this.state = WorkerState.INACTIVE;

      try {
        await this.processInternalQueue();

        // Log queue stats periodically (every 30 seconds)
        const now = Date.now();
        if (now - lastStatsLog >= 30000) {
          const stats = this.internalQueue.getStats();
          const capacity = this.internalQueue.getAvailableCapacity();
          if (stats.size > 0) {
            this.logger.info(`[${this.workerId}]: Internal queue stats - Size: ${stats.size}/${this.internalQueue.maxQueueSize}, Available capacity: ${capacity}, Oldest message: ${stats.oldestMessage}ms`);
          }
          if (capacity === 0) {
            this.logger.warn(`[${this.workerId}]: Internal queue is at capacity! Queue consumption is paused.`);
          }
          lastStatsLog = now;
        }

        failedIterations = 0;
        errorBackoffMs = 1000;

        await delay(this.dbProcessInterval);
      } catch (err) {
        this.logger.error(`[${this.workerId}]: Error in DB consumer loop: ${err}. Retrying in ${errorBackoffMs}ms`);
        failedIterations++;

        if (failedIterations > 10) {
          this.logger.error(`[${this.workerId}]: Too many DB failures (${failedIterations}). Pausing worker.`);
          this.pause();
          failedIterations = 0;
        }

        await delay(errorBackoffMs);
        errorBackoffMs = Math.min(errorBackoffMs * 2, maxErrorBackoffMs);
      }
    }

    this.logger.info(`[${this.workerId}]: DB consumer loop stopped`);
  }

  async startAsync() {
    this.state = WorkerState.ACTIVE;

    // Apply random startup jitter to spread out worker starts and avoid thundering herd
    if (this.startupJitterMs > 0 && this.iterations === -1) {
      const jitter = Math.floor(Math.random() * this.startupJitterMs);
      this.logger.info(`[${this.workerId}]: Applying startup jitter of ${jitter}ms`);
      await delay(jitter);
    }

    this.logger.info(`[${this.workerId}]: Worker starting with concurrent producer/consumer loops - Queue interval: ${this.queuePullInterval}ms, DB interval: ${this.dbProcessInterval}ms`);

    // Run both loops concurrently - they operate independently
    this.startPromise = Promise.all([
      this.runQueueProducerLoop(),
      this.runDBConsumerLoop()
    ]).then(() => {
      /* collapse Promise.all results to Promise<void> */
    });

    await this.startPromise;

    this.logger.info(`[${this.workerId}]: Worker stopped. Final internal queue size: ${this.internalQueue.getQueueSize()}`);
  }

  /**
   * Gracefully stop the worker. Sets state to INACTIVE so both loops
   * exit after their current iteration, then waits for them to finish.
   */
  async stop(): Promise<void> {
    this.logger.info(`[${this.workerId}]: Stop requested`);
    this.state = WorkerState.INACTIVE;
    if (this.startPromise) {
      await this.startPromise;
    }
    await this.flushOnStop();
  }
}
