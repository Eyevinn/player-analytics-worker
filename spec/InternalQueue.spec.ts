import Logger from '../logging/logger';
import InternalQueue from '../lib/InternalQueue';

Logger.silent = true;

function makeMessage(event: string, table: string, index = 0) {
  return {
    message: { MessageId: `msg-${index}` },
    event: { event, timestamp: Date.now() },
    tableName: table,
    messageIndex: index,
  };
}

describe('InternalQueue', () => {
  let queue: InternalQueue;

  beforeEach(() => {
    delete process.env.INTERNAL_QUEUE_BATCH_SIZE;
    delete process.env.INTERNAL_QUEUE_MAX_SIZE;
    delete process.env.INTERNAL_QUEUE_MAX_RETRIES;
    queue = new InternalQueue(Logger, 'test-queue');
  });

  // Don't leak queue settings into other spec files: with random order, a
  // leftover INTERNAL_QUEUE_BATCH_SIZE made the Worker batching test flaky.
  afterEach(() => {
    delete process.env.INTERNAL_QUEUE_BATCH_SIZE;
    delete process.env.INTERNAL_QUEUE_MAX_SIZE;
    delete process.env.INTERNAL_QUEUE_MAX_RETRIES;
    delete process.env.WRITE_RETRY_WINDOW_MS;
  });

  describe('add()', () => {
    it('should add a message and report correct size', () => {
      const added = queue.add({ id: '1' }, { event: 'playing' }, 'epas_default', 0);
      expect(added).toBe(true);
      expect(queue.getQueueSize()).toBe(1);
    });

    it('should reject when queue is full', () => {
      queue.maxQueueSize = 2;
      queue.add({}, {}, 'table', 0);
      queue.add({}, {}, 'table', 1);
      const added = queue.add({}, {}, 'table', 2);
      expect(added).toBe(false);
      expect(queue.getQueueSize()).toBe(2);
    });

    it('should accept after getBatch consumes, even before compaction', () => {
      // Batch size small enough that consumption doesn't trigger compact()
      // (compact only runs when headIndex > queue.length/2)
      process.env.INTERNAL_QUEUE_BATCH_SIZE = '1';
      queue = new InternalQueue(Logger, 'test-capacity');
      queue.maxQueueSize = 3;

      queue.add({}, {}, 'table', 0);
      queue.add({}, {}, 'table', 1);
      queue.add({}, {}, 'table', 2);
      expect(queue.getQueueSize()).toBe(3);
      expect(queue.hasCapacity(1)).toBe(false);

      // Consume 1 item — headIndex now 1, queue.length still 3
      // (no compaction because 1 !> 3/2)
      const consumed = queue.getBatch();
      expect(queue.getQueueSize()).toBe(2);
      // The consumed message keeps its room until it is written (#55).
      expect(queue.hasCapacity(1)).toBe(false);
      queue.complete(consumed.length);
      expect(queue.hasCapacity(1)).toBe(true);

      // add() must use active size, not raw queue.length, else it would reject
      const added = queue.add({}, {}, 'table', 3);
      expect(added).toBe(true);
      expect(queue.getQueueSize()).toBe(3);
    });
  });

  describe('getBatch()', () => {
    it('should return empty array when queue is empty', () => {
      expect(queue.getBatch()).toEqual([]);
    });

    it('should return a batch of correct size', () => {
      process.env.INTERNAL_QUEUE_BATCH_SIZE = '3';
      queue = new InternalQueue(Logger, 'test-batch');

      for (let i = 0; i < 5; i++) {
        queue.add({}, { event: `e${i}` }, 'table', i);
      }

      const batch = queue.getBatch();
      expect(batch.length).toBe(3);
      expect(queue.getQueueSize()).toBe(2);

      const batch2 = queue.getBatch();
      expect(batch2.length).toBe(2);
      expect(queue.getQueueSize()).toBe(0);
    });

    it('should preserve FIFO order', () => {
      for (let i = 0; i < 5; i++) {
        queue.add({}, { event: `event-${i}` }, 'table', i);
      }

      process.env.INTERNAL_QUEUE_BATCH_SIZE = '2';
      queue = new InternalQueue(Logger, 'test-order');
      for (let i = 0; i < 5; i++) {
        queue.add({}, { event: `event-${i}` }, 'table', i);
      }

      const batch1 = queue.getBatch();
      expect(batch1[0].event.event).toBe('event-0');
      expect(batch1[1].event.event).toBe('event-1');

      const batch2 = queue.getBatch();
      expect(batch2[0].event.event).toBe('event-2');
      expect(batch2[1].event.event).toBe('event-3');
    });

    it('should compact after consuming more than half the array', () => {
      process.env.INTERNAL_QUEUE_BATCH_SIZE = '3';
      queue = new InternalQueue(Logger, 'test-compact');

      for (let i = 0; i < 6; i++) {
        queue.add({}, { event: `e${i}` }, 'table', i);
      }

      // Consume first batch (3 items) — headIndex = 3, array length = 6 → triggers compact
      queue.getBatch();
      expect(queue.getQueueSize()).toBe(3);

      // Add more — should work normally after compaction
      queue.add({}, { event: 'e6' }, 'table', 6);
      expect(queue.getQueueSize()).toBe(4);
    });
  });

  describe('requeue()', () => {
    it('should prepend requeued messages', () => {
      process.env.INTERNAL_QUEUE_BATCH_SIZE = '2';
      queue = new InternalQueue(Logger, 'test-requeue');

      for (let i = 0; i < 4; i++) {
        queue.add({}, { event: `e${i}` }, 'table', i);
      }

      const batch = queue.getBatch(); // gets e0, e1
      // Requeue e0, e1
      queue.requeue(batch);

      // Once their retry time has come, requeued items come first
      const batch2 = queue.getBatch(Date.now() + 60000);
      expect(batch2[0].event.event).toBe('e0');
      expect(batch2[1].event.event).toBe('e1');
    });

    it('should drop messages that exceed max retries', () => {
      process.env.INTERNAL_QUEUE_MAX_RETRIES = '1';
      queue = new InternalQueue(Logger, 'test-retry-limit');

      queue.add({}, { event: 'e0' }, 'table', 0);
      const batch = queue.getBatch();

      // First requeue — retryCount goes to 1 (at max)
      queue.requeue(batch);
      expect(queue.getQueueSize()).toBe(1);

      const later = Date.now() + 60000;
      const batch2 = queue.getBatch(later);
      // Second requeue — retryCount would be 2, exceeds max (1)
      queue.requeue(batch2, later);
      expect(queue.getQueueSize()).toBe(0); // dropped
    });

    it('should never grow past maxQueueSize under sustained requeue volume', () => {
      // Simulate a sustained downstream DB failure: every tick a whole batch
      // fails to write and is handed back to requeue(). Because Worker also
      // keeps consuming batches and re-requeuing them, the requeue candidates
      // handed over per tick can alone exceed maxQueueSize. Under the bug this
      // grows the queue without bound. Use a high maxRetries so the maxRetries
      // drop path does not mask the maxQueueSize enforcement.
      process.env.INTERNAL_QUEUE_BATCH_SIZE = '20';
      process.env.INTERNAL_QUEUE_MAX_RETRIES = '1000';
      queue = new InternalQueue(Logger, 'test-requeue-bound');
      queue.maxQueueSize = 5;

      // Fill to the bound.
      for (let i = 0; i < 5; i++) {
        queue.add({}, { event: `e${i}` }, 'table', i);
      }
      expect(queue.getQueueSize()).toBe(5);

      // Sustained failure loop: drain the whole queue, then hand it back to
      // requeue() together with a fresh oversized batch of failed messages —
      // far more candidates than maxQueueSize can ever hold.
      for (let tick = 0; tick < 20; tick++) {
        const drained = queue.getBatch();
        const oversized: any[] = [];
        for (let i = 0; i < 50; i++) {
          oversized.push({
            message: {},
            event: { event: `failed-${tick}-${i}` },
            tableName: 'table',
            messageIndex: i,
            retryCount: 0,
            addedAt: Date.now(),
          });
        }
        queue.requeue([...drained, ...oversized]);
        expect(queue.getQueueSize()).toBeLessThanOrEqual(queue.maxQueueSize);
      }

      expect(queue.getQueueSize()).toBeLessThanOrEqual(queue.maxQueueSize);
    });
  });

  describe('groupByTable()', () => {
    it('should group messages by table name', () => {
      const messages = [
        { ...makeMessage('play', 'epas_site_a', 0), retryCount: 0, addedAt: Date.now() },
        { ...makeMessage('pause', 'epas_site_b', 1), retryCount: 0, addedAt: Date.now() },
        { ...makeMessage('seek', 'epas_site_a', 2), retryCount: 0, addedAt: Date.now() },
      ];

      const grouped = queue.groupByTable(messages);
      expect(Object.keys(grouped).length).toBe(2);
      expect(grouped['epas_site_a'].length).toBe(2);
      expect(grouped['epas_site_b'].length).toBe(1);
    });
  });

  describe('utility methods', () => {
    it('isEmpty should reflect queue state', () => {
      expect(queue.isEmpty()).toBe(true);
      queue.add({}, {}, 'table', 0);
      expect(queue.isEmpty()).toBe(false);
    });

    it('clear should empty the queue', () => {
      queue.add({}, {}, 'table', 0);
      queue.add({}, {}, 'table', 1);
      queue.clear();
      expect(queue.getQueueSize()).toBe(0);
      expect(queue.isEmpty()).toBe(true);
    });

    it('hasCapacity should check against maxQueueSize', () => {
      queue.maxQueueSize = 2;
      expect(queue.hasCapacity(1)).toBe(true);
      expect(queue.hasCapacity(2)).toBe(true);
      expect(queue.hasCapacity(3)).toBe(false);
      queue.add({}, {}, 'table', 0);
      expect(queue.hasCapacity(2)).toBe(false);
    });

    it('getStats should return size and oldest message age', () => {
      const stats = queue.getStats();
      expect(stats.size).toBe(0);
      expect(stats.oldestMessage).toBeNull();

      queue.add({}, {}, 'table', 0);
      const stats2 = queue.getStats();
      expect(stats2.size).toBe(1);
      expect(stats2.oldestMessage).toBeGreaterThanOrEqual(0);
    });
  });

  describe('retry with backoff (#55)', () => {
    const T0 = 1_000_000;

    function fill(q: InternalQueue, n: number, table = 'epas_a') {
      for (let i = 0; i < n; i++) q.add({ id: i }, { event: `e${i}`, timestamp: T0 }, table, i);
    }

    beforeEach(() => {
      delete process.env.WRITE_RETRY_WINDOW_MS;
      spyOn(Math, 'random').and.returnValue(0.5); // jitter factor 1.0
    });

    it('waits a growing delay, capped at 30 s, before handing a failed message out again', () => {
      fill(queue, 1);
      let now = T0;
      const seen: number[] = [];
      let batch = queue.getBatch(now);
      for (let attempt = 1; attempt <= 7; attempt++) {
        queue.requeue(batch, now);
        const due = (batch[0] as any).nextAttemptAt as number;
        seen.push(due - now);
        expect(queue.getBatch(due - 1)).toEqual([]); // not before its delay
        now = due;
        batch = queue.getBatch(now);
        expect(batch.length).toBe(1);
      }
      expect(seen).toEqual([1000, 2000, 4000, 8000, 16000, 30000, 30000]);
    });

    it('keeps a message for the whole window and drops it only after', () => {
      fill(queue, 1);
      let now = T0;
      let batch = queue.getBatch(now);
      let dropped: any[] = [];
      while (dropped.length === 0) {
        const r = queue.requeue(batch, now);
        dropped = r.dropped;
        if (dropped.length) break;
        now = (batch[0] as any).nextAttemptAt;
        batch = queue.getBatch(now);
      }
      expect(now - T0).toBe(300000);
      expect(queue.getQueueSize()).toBe(0);
      expect(queue.getInFlightCount()).toBe(0);
    });

    it('does not drop after 3 retries by default', () => {
      fill(queue, 1);
      let now = T0;
      let batch = queue.getBatch(now);
      for (let i = 0; i < 6; i++) {
        expect(queue.requeue(batch, now).dropped.length).toBe(0);
        now = (batch[0] as any).nextAttemptAt;
        batch = queue.getBatch(now);
      }
      expect(batch.length).toBe(1);
    });

    it('counts waiting and in-flight messages towards maxQueueSize and never drops a requeued in-flight batch', () => {
      queue.maxQueueSize = 10;
      fill(queue, 10);
      expect(queue.hasCapacity(1)).toBe(false);
      const batch = queue.getBatch(T0); // 10 in flight
      expect(queue.hasCapacity(1)).toBe(false);
      expect(queue.add({}, {}, 'x', 0)).toBe(false);
      const r = queue.requeue(batch, T0);
      expect(r.dropped.length).toBe(0);
      expect(queue.getWaitingCount()).toBe(10);
      expect(queue.hasCapacity(1)).toBe(false);
    });

    it('lets ready messages for another table through while one table waits', () => {
      fill(queue, 3, 'epas_down');
      const failed = queue.getBatch(T0);
      queue.requeue(failed, T0);
      fill(queue, 2, 'epas_up');
      const next = queue.getBatch(T0 + 10);
      expect(next.map(m => m.tableName)).toEqual(['epas_up', 'epas_up']);
    });

    it('honours INTERNAL_QUEUE_MAX_RETRIES when it is set', () => {
      process.env.INTERNAL_QUEUE_MAX_RETRIES = '2';
      queue = new InternalQueue(Logger, 'test-max-retries');
      fill(queue, 1);
      let now = T0;
      let batch = queue.getBatch(now);
      expect(queue.requeue(batch, now).dropped.length).toBe(0);
      now += 60000; batch = queue.getBatch(now);
      expect(queue.requeue(batch, now).dropped.length).toBe(0);
      now += 60000; batch = queue.getBatch(now);
      expect(queue.requeue(batch, now).dropped.length).toBe(1);
    });

    it('reads WRITE_RETRY_WINDOW_MS', () => {
      process.env.WRITE_RETRY_WINDOW_MS = '5000';
      queue = new InternalQueue(Logger, 'test-window');
      expect(queue.retryWindowMs).toBe(5000);
      delete process.env.WRITE_RETRY_WINDOW_MS;
    });

    it('drainAll hands out waiting messages regardless of retry time', () => {
      fill(queue, 2);
      queue.requeue(queue.getBatch(T0), T0);
      fill(queue, 1);
      const all = queue.drainAll();
      expect(all.length).toBe(3);
      expect(queue.getQueueSize()).toBe(0);
      expect(queue.getInFlightCount()).toBe(3);
    });
  });
});
