// Worker-level tests for #55: a ClickHouse outage must not lose events.
// Virtual time: Date.now is stubbed and the worker's two loop bodies are
// driven step by step (queue read every 1 s, DB write every 2 s), so a
// several-minute outage runs in milliseconds and the result is exact.
import Logger from '../logging/logger';
import { Worker } from '../lib/Worker';

Logger.silent = true;

interface Sim {
  worker: any;
  sourceQueue: any[];
  written: { [table: string]: number };
  errors: string[];
  now: () => number;
  run: (seconds: number, opts?: { rate?: number; tables?: string[] }) => Promise<void>;
  sent: number;
}

function makeSim(opts: { downFrom: number; downFor: number; tableKnown: boolean; downTables?: string[] }): Sim {
  let t = 10_000_000;
  const start = t;
  spyOn(Date, 'now').and.callFake(() => t);
  spyOn(Math, 'random').and.returnValue(0.5);

  const errors: string[] = [];
  const ignore = () => undefined;
  const logger: any = { debug: ignore, info: ignore, warn: ignore, error(m: any) { errors.push(String(m)); } };
  const worker: any = new Worker({ logger });
  const sourceQueue: any[] = [];
  const invisible = new Set<any>();
  const written: { [table: string]: number } = {};
  const isDown = (table: string) => {
    const e = t - start;
    const inWindow = e >= opts.downFrom * 1000 && e < (opts.downFrom + opts.downFor) * 1000;
    return inWindow && (!opts.downTables || opts.downTables.includes(table));
  };

  worker.queue = {
    // Like SQS visibility: a received message is not handed out again until
    // it is removed or put back (not needed here: the worker removes at once).
    receive: async () => {
      const batch = sourceQueue.filter(m => !invisible.has(m)).slice(0, 10);
      batch.forEach(m => invisible.add(m));
      return batch;
    },
    getEventJSONsFromMessages: (msgs: any[]) => msgs.map(m => m.event),
    removeBatch: async (msgs: any[]) => {
      for (const m of msgs) { sourceQueue.splice(sourceQueue.indexOf(m), 1); invisible.delete(m); }
      return { successful: msgs.map(m => ({ id: m.id })), failed: [] };
    },
    remove: async () => undefined,
  };
  worker.queueConcurrentReceives = 5;
  worker.db.DBAdapter = {
    tableExists: async (name: string) => !isDown(name),
    putItems: async ({ tableName, data }: any) => {
      if (isDown(tableName)) throw new Error('503 Service Unavailable');
      written[tableName] = (written[tableName] || 0) + data.length;
    },
  };
  worker.tablePrefix = 'epas_';
  if (opts.tableKnown) worker.db.tableNamesCache.push('epas_a', 'epas_b');

  const sim: Sim = {
    worker, sourceQueue, written, errors, sent: 0,
    now: () => t - start,
    run: async (seconds, runOpts = {}) => {
      const rate = runOpts.rate ?? 20;
      const tables = runOpts.tables ?? ['a'];
      for (let s = 0; s < seconds; s++) {
        for (let i = 0; i < rate; i++) {
          const shardId = tables[i % tables.length];
          sourceQueue.push({ id: sim.sent++, event: { event: 'heartbeat', sessionId: 's', timestamp: t, shardId } });
        }
        await worker.processQueueMessages();
        invisible.clear(); // whatever was received and not removed is visible again
        if (s % 2 === 0) await worker.processInternalQueue();
        t += 1000;
      }
    },
  };
  return sim;
}

const total = (w: { [k: string]: number }) => Object.values(w).reduce((a, b) => a + b, 0);
const held = (sim: Sim) => sim.sourceQueue.length + sim.worker.internalQueue.getQueueSize() + sim.worker.internalQueue.getInFlightCount();

describe('Worker during a database outage (#55)', () => {
  beforeEach(() => {
    delete process.env.MAX_AGE;
    delete process.env.INTERNAL_QUEUE_MAX_RETRIES;
    delete process.env.WRITE_RETRY_WINDOW_MS;
    process.env.INTERNAL_QUEUE_BATCH_SIZE = '200';
  });
  afterEach(() => {
    delete process.env.INTERNAL_QUEUE_BATCH_SIZE;
    delete process.env.INTERNAL_QUEUE_MAX_SIZE;
    delete process.env.WRITE_RETRY_WINDOW_MS;
    delete process.env.MAX_AGE;
  });

  for (const tableKnown of [true, false]) {
    it(`loses no event in a 3-minute outage (table ${tableKnown ? 'known' : 'not checked yet'})`, async () => {
      const sim = makeSim({ downFrom: 10, downFor: 180, tableKnown });
      await sim.run(10 + 180 + 10);       // traffic before, during and after
      await sim.run(400, { rate: 0 });    // no new traffic: drain
      expect(total(sim.written)).toBe(sim.sent);
      expect(held(sim)).toBe(0);
      expect(sim.worker.getStats().droppedEventCount).toBe(0);
      expect(sim.worker.getStats().discardedEventCount).toBe(0);
    });
  }

  it('loses no event when the internal queue is full as the outage starts', async () => {
    // Writes (20 per 2 s) are slower than the traffic (60/s), so the queue is
    // already full when the database goes away.
    process.env.INTERNAL_QUEUE_MAX_SIZE = '100';
    process.env.INTERNAL_QUEUE_BATCH_SIZE = '20';
    const sim = makeSim({ downFrom: 3, downFor: 180, tableKnown: true });
    await sim.run(3, { rate: 60 });
    expect(sim.worker.internalQueue.getQueueSize()).toBeGreaterThanOrEqual(70);
    await sim.run(2, { rate: 60 });
    expect(sim.worker.internalQueue.hasCapacity(1)).toBe(false);
    await sim.run(188, { rate: 60 });
    let maxSeen = 0;
    for (let i = 0; i < 1500; i++) {
      maxSeen = Math.max(maxSeen, sim.worker.internalQueue.getQueueSize() + sim.worker.internalQueue.getInFlightCount());
      await sim.run(1, { rate: 0 });
    }
    expect(maxSeen).toBeLessThanOrEqual(100);
    expect(total(sim.written)).toBe(sim.sent);
    expect(held(sim)).toBe(0);
  });

  it('never holds more than INTERNAL_QUEUE_MAX_SIZE, waiting events included', async () => {
    process.env.INTERNAL_QUEUE_MAX_SIZE = '50';
    const sim = makeSim({ downFrom: 0, downFor: 120, tableKnown: true });
    for (let i = 0; i < 150; i++) {
      await sim.run(1, { rate: 30 });
      const iq = sim.worker.internalQueue;
      expect(iq.getQueueSize() + iq.getInFlightCount()).toBeLessThanOrEqual(50);
    }
  });

  it('drops after the window, counts the drop and logs once per batch and table', async () => {
    process.env.WRITE_RETRY_WINDOW_MS = '60000';
    const sim = makeSim({ downFrom: 0, downFor: 100000, tableKnown: true });
    await sim.run(1, { rate: 10, tables: ['a', 'b'] });   // one batch, two tables
    await sim.run(120, { rate: 0 });
    expect(sim.worker.getStats().droppedEventCount).toBe(10);
    const dropLines = sim.errors.filter(e => e.startsWith('[') && e.includes('Dropped'));
    expect(dropLines.length).toBe(2);
    expect(dropLines.some(l => l.includes("5 event(s) for table 'epas_a'"))).toBe(true);
    expect(dropLines.some(l => l.includes("5 event(s) for table 'epas_b'"))).toBe(true);
  });

  it('keeps writing a healthy table while another one is failing', async () => {
    const sim = makeSim({ downFrom: 0, downFor: 100000, tableKnown: true, downTables: ['epas_b'] });
    await sim.run(60, { rate: 20, tables: ['a', 'b'] });
    // Everything for 'a' received up to the last write tick is written.
    expect(sim.written['epas_a']).toBeGreaterThanOrEqual(580);
    expect(sim.written['epas_b']).toBeUndefined();
  });

  it('makes one last write attempt on graceful shutdown and counts what fails', async () => {
    const sim = makeSim({ downFrom: 0, downFor: 30, tableKnown: true });
    await sim.run(20);                      // all of it waiting for a retry
    expect(sim.worker.internalQueue.getQueueSize()).toBeGreaterThan(0);
    await sim.run(15, { rate: 0 });         // the outage is over, retries not all due yet
    const before = total(sim.written);
    await sim.worker.stop();
    expect(total(sim.written)).toBeGreaterThan(before);
    expect(sim.worker.internalQueue.getQueueSize()).toBe(0);
    expect(total(sim.written) + sim.worker.getStats().droppedEventCount + sim.sourceQueue.length).toBe(sim.sent);
  });

  it('counts and logs events still failing at shutdown', async () => {
    const sim = makeSim({ downFrom: 0, downFor: 100000, tableKnown: true });
    await sim.run(4);
    await sim.worker.stop();
    expect(sim.worker.getStats().droppedEventCount).toBe(sim.sent - sim.sourceQueue.length);
    expect(sim.errors.some(e => e.includes('on shutdown'))).toBe(true);
  });

  it('still discards expired events for a missing table when MAX_AGE is set explicitly', async () => {
    process.env.MAX_AGE = '60000';
    const sim = makeSim({ downFrom: 0, downFor: 100000, tableKnown: false });
    await sim.run(1, { rate: 5 });
    await sim.run(90, { rate: 0 });
    expect(sim.worker.getStats().discardedEventCount).toBe(5);
    delete process.env.MAX_AGE;
  });

  it('does not let events for a table that never exists fill the queue while the database is up', async () => {
    // 'ghost' is missing for good (the check answers false) while 'a' writes fine.
    process.env.INTERNAL_QUEUE_MAX_SIZE = '200';
    const sim = makeSim({ downFrom: 0, downFor: 0, tableKnown: true });
    sim.worker.db.DBAdapter.tableExists = async (name: string) => name !== 'epas_ghost';
    await sim.run(600, { rate: 20, tables: ['a', 'ghost'] });
    const iq = sim.worker.internalQueue;
    // Held ghost events are bounded by 3 tries (about 7 s at 10/s), not the 5-minute window.
    expect(iq.getQueueSize() + iq.getInFlightCount()).toBeLessThan(150);
    expect(sim.worker.getStats().discardedEventCount).toBeGreaterThan(5800);
    expect(sim.written['epas_a']).toBeGreaterThanOrEqual(5990);
  });

  it('loses no event for a table not checked yet when the outage starts right after successful writes', async () => {
    // 'a' is known and writing fine; 'c' is new. The database goes down at 10 s.
    const sim = makeSim({ downFrom: 10, downFor: 90, tableKnown: true });
    await sim.run(9, { rate: 20, tables: ['a'] });
    await sim.run(100, { rate: 20, tables: ['a', 'c'] });
    await sim.run(400, { rate: 0 });
    expect(total(sim.written)).toBe(sim.sent);
    expect(sim.worker.getStats().discardedEventCount).toBe(0);
    expect(sim.worker.getStats().droppedEventCount).toBe(0);
  });
});
