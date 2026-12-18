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
    delete process.env.WRITE_RETRY_WINDOW_MS;
    delete process.env.WRITE_RETRY_BACKOFF_BASE_MS;
    delete process.env.WRITE_RETRY_BACKOFF_CAP_MS;
    delete process.env.WRITE_RETRY_BACKOFF_JITTER;
    queue = new InternalQueue(Logger, 'test-queue');
  });

  function failed(event: string, table = 'table', retryCount = 0, extra: any = {}) {
    return {
      message: {},
      event: { event, timestamp: 0 },
      tableName: table,
      messageIndex: 0,
      retryCount,
      addedAt: 0,
      ...extra
    };
  }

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
      queue.getBatch();
      expect(queue.getQueueSize()).toBe(2);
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

      // Next batch should get requeued items first
      const batch2 = queue.getBatch();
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

      const batch2 = queue.getBatch();
      // Second requeue — retryCount would be 2, exceeds max (1)
      queue.requeue(batch2);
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

  describe('retry policy (time-window + backoff)', () => {
    it('computeBackoffMs grows exponentially and is capped (jitter=0)', () => {
      process.env.WRITE_RETRY_BACKOFF_BASE_MS = '1000';
      process.env.WRITE_RETRY_BACKOFF_CAP_MS = '30000';
      process.env.WRITE_RETRY_BACKOFF_JITTER = '0';
      queue = new InternalQueue(Logger, 'test-backoff');

      expect(queue.computeBackoffMs(1)).toBe(1000);
      expect(queue.computeBackoffMs(2)).toBe(2000);
      expect(queue.computeBackoffMs(3)).toBe(4000);
      expect(queue.computeBackoffMs(4)).toBe(8000);
      // Capped at 30s no matter how many attempts.
      expect(queue.computeBackoffMs(10)).toBe(30000);
      expect(queue.computeBackoffMs(100)).toBe(30000);
    });

    it('computeBackoffMs adds jitter within [0, jitter*delay]', () => {
      process.env.WRITE_RETRY_BACKOFF_BASE_MS = '1000';
      process.env.WRITE_RETRY_BACKOFF_JITTER = '0.5';
      queue = new InternalQueue(Logger, 'test-jitter');
      for (let i = 0; i < 50; i++) {
        const d = queue.computeBackoffMs(1);
        expect(d).toBeGreaterThanOrEqual(1000);
        expect(d).toBeLessThanOrEqual(1500);
      }
    });

    it('splitByReadiness separates due from not-yet-due messages', () => {
      const now = 10000;
      const batch = [
        failed('ready-no-timer'),                               // nextRetryAt undefined => due
        failed('ready-past', 'table', 1, { nextRetryAt: 9000 }),// due (past)
        failed('ready-now', 'table', 1, { nextRetryAt: 10000 }),// due (== now)
        failed('waiting', 'table', 1, { nextRetryAt: 11000 })   // not due
      ];
      const { due, notDue } = queue.splitByReadiness(batch, now);
      expect(due.map(m => m.event.event)).toEqual(['ready-no-timer', 'ready-past', 'ready-now']);
      expect(notDue.map(m => m.event.event)).toEqual(['waiting']);
    });

    it('classifyFailures keeps retrying within the window, then drops on time (not count)', () => {
      process.env.WRITE_RETRY_WINDOW_MS = '300000';
      process.env.WRITE_RETRY_BACKOFF_BASE_MS = '1000';
      process.env.WRITE_RETRY_BACKOFF_JITTER = '0';
      queue = new InternalQueue(Logger, 'test-window');

      const msg = failed('e');
      // First failure at t=0: records firstFailedAt, schedules a retry.
      let res = queue.classifyFailures([msg], 0);
      expect(res.toRetry.length).toBe(1);
      expect(res.toDrop.length).toBe(0);
      expect(msg.firstFailedAt).toBe(0);
      expect(msg.retryCount).toBe(1);
      expect(msg.nextRetryAt).toBe(1000);

      // Many failures well past the usual 3-retry count but inside the window:
      // still retried, because give-up is time-based, not count-based.
      for (let attempt = 2; attempt <= 20; attempt++) {
        res = queue.classifyFailures([msg], attempt * 1000);
        expect(res.toRetry.length).toBe(1);
        expect(res.toDrop.length).toBe(0);
      }

      // Once the window has elapsed from firstFailedAt, the event is dropped.
      res = queue.classifyFailures([msg], 300000);
      expect(res.toRetry.length).toBe(0);
      expect(res.toDrop.length).toBe(1);
    });

    it('classifyFailures still honours INTERNAL_QUEUE_MAX_RETRIES when explicitly set', () => {
      process.env.INTERNAL_QUEUE_MAX_RETRIES = '2';
      process.env.WRITE_RETRY_WINDOW_MS = '300000';
      queue = new InternalQueue(Logger, 'test-explicit-cap');

      const msg = failed('e');
      // Attempt 1 -> retryCount 1 (below cap)
      expect(queue.classifyFailures([msg], 0).toRetry.length).toBe(1);
      // Attempt 2 -> retryCount 2 (below cap at entry, incremented to 2)
      expect(queue.classifyFailures([msg], 10).toRetry.length).toBe(1);
      // retryCount is now 2 >= cap 2 at entry -> dropped, well inside the window
      const res = queue.classifyFailures([msg], 20);
      expect(res.toRetry.length).toBe(0);
      expect(res.toDrop.length).toBe(1);
    });

    it('restore puts messages back at the head preserving order, without dropping (capacity-safe)', () => {
      process.env.INTERNAL_QUEUE_BATCH_SIZE = '10';
      queue = new InternalQueue(Logger, 'test-restore');
      queue.maxQueueSize = 3;

      queue.add({}, { event: 'a' }, 'table', 0);
      queue.add({}, { event: 'b' }, 'table', 1);
      queue.add({}, { event: 'c' }, 'table', 2);
      expect(queue.getQueueSize()).toBe(3);

      const batch = queue.getBatch();
      expect(queue.getQueueSize()).toBe(0);

      // Put the whole batch back — even at full maxQueueSize this must not drop.
      queue.restore(batch);
      expect(queue.getQueueSize()).toBe(3);

      const again = queue.getBatch();
      expect(again.map(m => m.event.event)).toEqual(['a', 'b', 'c']);
    });

    it('waiting (restored) events count towards the size bound and keep add() blocked', () => {
      process.env.INTERNAL_QUEUE_BATCH_SIZE = '10';
      queue = new InternalQueue(Logger, 'test-size-bound');
      queue.maxQueueSize = 2;

      queue.add({}, { event: 'a' }, 'table', 0);
      queue.add({}, { event: 'b' }, 'table', 1);

      // Simulate a failed write tick: pull the batch, mark it waiting, restore it.
      const batch = queue.getBatch();
      queue.classifyFailures(batch, 0); // sets nextRetryAt on each
      queue.restore(batch);

      // Still full: waiting events occupy the bound, so no new event can be added.
      expect(queue.getQueueSize()).toBe(2);
      expect(queue.hasCapacity(1)).toBe(false);
      expect(queue.add({}, { event: 'c' }, 'table', 2)).toBe(false);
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
});
