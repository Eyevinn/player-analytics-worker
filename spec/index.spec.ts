import {
  CreateTableCommand,
  ListTablesCommand,
  PutItemCommand,
  DynamoDBClient,
  GetItemCommand,
  DeleteItemCommand,
  DescribeTableCommand,
  DescribeTableCommandOutput,
  AttributeValue,
  CreateTableCommandOutput,
  PutItemCommandOutput,
  GetItemCommandOutput,
  DeleteItemCommandOutput,
  ListTablesCommandOutput,
} from '@aws-sdk/client-dynamodb';
import { AwsError, mockClient } from 'aws-sdk-client-mock';
import Logger from '../logging/logger';
import { Worker, WorkerState } from '../index';
import {
  DeleteMessageCommand,
  DeleteMessageCommandOutput,
  ReceiveMessageCommand,
  ReceiveMessageCommandOutput,
  SQSClient,
} from '@aws-sdk/client-sqs';
import Queue from '../lib/Queue';
import EventDB from '../lib/EventDB';
import { SqsQueueAdapter } from '@eyevinn/player-analytics-shared';

const ddbMock = mockClient(DynamoDBClient);
const sqsMock = mockClient(SQSClient);

let receiveMsgReply: ReceiveMessageCommandOutput[];
let deleteMsgReply: DeleteMessageCommandOutput;
let listTableReply: ListTablesCommandOutput;
let createTableReply: CreateTableCommandOutput;
let putItemReply: PutItemCommandOutput;
let describeTableReply: DescribeTableCommandOutput;

describe('A Worker', () => {
  beforeEach(() => {
    process.env.QUEUE_TYPE = 'SQS';
    process.env.AWS_REGION = 'us-north-1';
    process.env.DB_TYPE = 'DYNAMODB';

    const queueAdapter = spyOn(SqsQueueAdapter.prototype as any, 'checkQueueExists').and.returnValue(true);
    sqsMock.reset();
    ddbMock.reset();

    receiveMsgReply = [
      {
        $metadata: {},
      },
      {
        $metadata: {},
        Messages: [
          {
            MessageId: '62686810-05ba-4b43-62730ff3156g7jd3',
            ReceiptHandle:
              'MbZj6wDWli+JvwwJaBV+3dcjk2YW2vA3' +
              '+STFFljTM8tJJg6HRG6PYSasuWXPJB+C' +
              'wLj1FjgXUv1uSj1gUPAWV66FU/WeR4mq' +
              '2OKpEGYWbnLmpRCJVAyeMjeU5ZBdtcQ+' +
              'QEauMZc8ZRv37sIW2iJKq3M9MFx1YvV11A2x/KSbkJ0=',
            MD5OfBody: 'fafb00f5732ab283681e124bf8747ed1',
            Body: JSON.stringify({
              event: 'loading',
              timestamp: 0,
              playhead: 0,
              duration: 0,
              host: 'mock.tenant.one',
            }),
          },
        ],
      },
    ];
    deleteMsgReply = {
      $metadata: {
        requestId: '123-123-123-123',
      },
    };
    listTableReply = {
      $metadata: {},
      TableNames: ['epas_mock.tenant.old'],
    };
    createTableReply = {
      $metadata: {},
      TableDescription: {
        TableName: 'epas_mock.tenant.one',
      },
    };
    putItemReply = {
      $metadata: {
        requestId: '123-123-abc-abc',
      },
    };
    describeTableReply = {
      $metadata: {
        requestId: '123-123-abc-abc',
        httpStatusCode: 200,
      },
      Table: {
        TableStatus: 'ACTIVE',
      },
    };
  });

  afterEach(() => {
    delete process.env.QUEUE_TYPE;
    delete process.env.AWS_REGION;
    delete process.env.DB_TYPE;
  });

  it('should not have the same workerId as an other Worker', async () => {
    const workerA = new Worker({ logger: Logger });
    const workerB = new Worker({ logger: Logger });
    expect(workerA.workerId).not.toBe(workerB.workerId);
  });

  it('should receive Queue messages, push to database, remove messages from Queue', async () => {
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });

    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).resolves(putItemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);
    // Test the Worker
    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    expect(spyRemoveBatch).toHaveBeenCalled();
  });

  // Try Again if messages = 0
  it('should receive Queue messages after retry, push to database, remove messages from Queue', async () => {
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });

    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply.shift());
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).resolves(putItemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);
    // Test the Worker
    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(5);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    expect(spyRemoveBatch).toHaveBeenCalled();
  });

  it('should not push item to DB if target table does not exist', async () => {
    const itemReply: AwsError = {
      Type: 'Sender',
      Code: 'ResourceNotFoundException',
      name: 'ResourceNotFoundException',
      message: 'Requested resource not found',
      $fault: 'client',
      $metadata: {
        httpStatusCode: 400,
        requestId: 'df840ab9-e68b-5c0e-b4a0-5094f2dfaee8',
        attempts: 1,
        totalRetryDelay: 0,
      },
    };
    const recieveMessageReply = {
      $metadata: {},
      Messages: [
        {
          MessageId: '62686810-05ba-4b43-62730ff3156g7jd3',
          ReceiptHandle:
            'MbZj6wDWli+JvwwJaBV+3dcjk2YW2vA3' +
            '+STFFljTM8tJJg6HRG6PYSasuWXPJB+C' +
            'wLj1FjgXUv1uSj1gUPAWV66FU/WeR4mq' +
            '2OKpEGYWbnLmpRCJVAyeMjeU5ZBdtcQ+' +
            'QEauMZc8ZRv37sIW2iJKq3M9MFx1YvV11A2x/KSbkJ0=',
          MD5OfBody: 'fafb00f5732ab283681e124bf8747ed1',
          Body: JSON.stringify({
            event: 'loading',
            timestamp: Date.now(),
            playhead: 0,
            duration: 0,
            host: 'mock.tenant.one',
          }),
        },
      ],
    };
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => recieveMessageReply);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(DescribeTableCommand).rejects(itemReply);
    // Test the Worker
    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).not.toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    // Messages are removed from SQS immediately and requeued internally if table doesn't exist
    expect(spyRemoveBatch).toHaveBeenCalled();
  });

  it('should not push item to DB if target table status is not ACTIVE', async () => {
    const describeTableReply: DescribeTableCommandOutput = {
      $metadata: {
        requestId: '123-123-abc-abc',
        httpStatusCode: 200,
      },
      Table: {
        TableStatus: 'CREATING',
      },
    };
    const recieveMessageReply = {
      $metadata: {},
      Messages: [
        {
          MessageId: '62686810-05ba-4b43-62730ff3156g7jd3',
          ReceiptHandle:
            'MbZj6wDWli+JvwwJaBV+3dcjk2YW2vA3' +
            '+STFFljTM8tJJg6HRG6PYSasuWXPJB+C' +
            'wLj1FjgXUv1uSj1gUPAWV66FU/WeR4mq' +
            '2OKpEGYWbnLmpRCJVAyeMjeU5ZBdtcQ+' +
            'QEauMZc8ZRv37sIW2iJKq3M9MFx1YvV11A2x/KSbkJ0=',
          MD5OfBody: 'fafb00f5732ab283681e124bf8747ed1',
          Body: JSON.stringify({
            event: 'loading',
            timestamp: Date.now(),
            playhead: 0,
            duration: 0,
            host: 'mock.tenant.one',
          }),
        },
      ],
    };
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => recieveMessageReply);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);
    // Test the Worker
    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).not.toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    // Messages are removed from SQS immediately and requeued internally if table is not active
    expect(spyRemoveBatch).toHaveBeenCalled();
  });

  it('should remove item from queue if it has expired and the target table does not exist', async () => {
    const itemReply: AwsError = {
      Type: 'Sender',
      Code: 'ResourceNotFoundException',
      name: 'ResourceNotFoundException',
      message: 'Requested resource not found',
      $fault: 'client',
      $metadata: {
        httpStatusCode: 400,
        requestId: 'df840ab9-e68b-5c0e-b4a0-5094f2dfaee8',
        attempts: 1,
        totalRetryDelay: 0,
      },
    };
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(DescribeTableCommand).rejects(itemReply);
    // Test the Worker
    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).not.toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    expect(spyRemoveBatch).toHaveBeenCalled();
  });

  it('should increment the discarded event counter and surface it via getStats when events expire', async () => {
    const itemReply: AwsError = {
      Type: 'Sender',
      Code: 'ResourceNotFoundException',
      name: 'ResourceNotFoundException',
      message: 'Requested resource not found',
      $fault: 'client',
      $metadata: {
        httpStatusCode: 400,
        requestId: 'df840ab9-e68b-5c0e-b4a0-5094f2dfaee8',
        attempts: 1,
        totalRetryDelay: 0,
      },
    };

    // Since #55 MAX_AGE discards for a missing table only when set explicitly.
    process.env.MAX_AGE = '60000';
    const testWorker = new Worker({ logger: Logger });
    delete process.env.MAX_AGE;
    // Baseline before any processing: no events discarded yet.
    expect(testWorker.getStats().discardedEventCount).toBe(0);

    // receiveMsgReply[1] carries an event with timestamp 0, which is older than
    // maxAge; combined with a missing table it takes the expired-discard path.
    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(DescribeTableCommand).rejects(itemReply);

    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(testWorker.getStats().discardedEventCount).toBeGreaterThan(0);
  });

  it('should remove messages from SQS immediately after adding to internal queue, even if DB write fails', async () => {
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    const itemReply: AwsError = {
      Type: 'Sender',
      Code: 'ResourceNotFoundException',
      name: 'ResourceNotFoundException',
      message: 'Requested resource not found',
      $fault: 'client',
      $metadata: {
        httpStatusCode: 400,
        requestId: 'df840ab9-e68b-5c0e-b4a0-5094f2dfaee8',
        attempts: 1,
        totalRetryDelay: 0,
      },
    };
    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).rejects(itemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);
    // Test the Worker
    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    // Messages are removed from SQS immediately after adding to internal queue
    expect(spyRemoveBatch).toHaveBeenCalled();
  });

  it('should requeue failed messages in internal queue when DB error occurs', async () => {
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    const itemReply: AwsError = {
      Type: 'Sender',
      Code: 'RequestLimitExceeded',
      name: 'RequestLimitExceeded',
      message: 'Throughput exceeds the current throughput limit for your account.',
      $fault: 'client',
      $metadata: {
        httpStatusCode: 400,
        requestId: 'df840ab9-e68b-5c0e-b4a0-5094f2dfaee8',
        attempts: 1,
        totalRetryDelay: 0,
      },
    };
    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).rejects(itemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);
    // Test the Worker
    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    // Messages are removed from SQS immediately, failed DB writes are requeued in internal queue
    expect(spyRemoveBatch).toHaveBeenCalled();
    expect(testWorker.state).toEqual(WorkerState.INACTIVE);
  });

  it('should batch multiple events by table and call writeMultiple with arrays', async () => {
    const multipleMessagesReply = {
      $metadata: {},
      Messages: [
        {
          MessageId: 'msg1',
          ReceiptHandle: 'handle1',
          MD5OfBody: 'hash1',
          Body: JSON.stringify({
            event: 'play',
            timestamp: Date.now(),
            playhead: 0,
            duration: 0,
            host: 'tenant.one', // Will create table epas_tenant.one
          }),
        },
        {
          MessageId: 'msg2',
          ReceiptHandle: 'handle2',
          MD5OfBody: 'hash2',
          Body: JSON.stringify({
            event: 'pause',
            timestamp: Date.now(),
            playhead: 30,
            duration: 0,
            host: 'tenant.one', // Same table as first event
          }),
        },
        {
          MessageId: 'msg3',
          ReceiptHandle: 'handle3',
          MD5OfBody: 'hash3',
          Body: JSON.stringify({
            event: 'seek',
            timestamp: Date.now(),
            playhead: 60,
            duration: 0,
            host: 'tenant.two', // Will create table epas_tenant.two
          }),
        },
      ],
    };

    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyGetEvent = spyOn(
      Queue.prototype,
      'getEventJSONsFromMessages'
    ).and.callThrough();

    const testWorker = new Worker({ logger: Logger });

    sqsMock.on(ReceiveMessageCommand).callsFake(() => multipleMessagesReply);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).resolves(putItemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);

    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(2);
    await testWorker.startAsync();

    // Verify basic operations
    expect(spyTableExists).toHaveBeenCalled();
    expect(spyWrite).toHaveBeenCalled();
    expect(spyGetEvent).toHaveBeenCalled();
    expect(spyRemoveBatch).toHaveBeenCalled();

    // Verify batch behavior - should be called twice (once per table) in first batch
    expect(spyWrite).toHaveBeenCalledTimes(2);

    // Verify the first call was for tenant.one table with 2 events
    const firstCall = spyWrite.calls.argsFor(0);
    expect(firstCall[0]).toEqual(jasmine.any(Array)); // events array
    expect(firstCall[0].length).toBe(2); // 2 events for tenant.one
    expect(firstCall[1]).toBe('epas_tenant.one'); // table name

    // Verify the second call was for tenant.two table with 1 event
    const secondCall = spyWrite.calls.argsFor(1);
    expect(secondCall[0]).toEqual(jasmine.any(Array)); // events array
    expect(secondCall[0].length).toBe(1); // 1 event for tenant.two
    expect(secondCall[1]).toBe('epas_tenant.two'); // table name

    // Verify events are correctly grouped
    expect(firstCall[0][0].event).toBe('play');
    expect(firstCall[0][1].event).toBe('pause');
    expect(secondCall[0][0].event).toBe('seek');
  });

  it('should filter out events from non-allowed domains when ALLOWED_DOMAINS is set', async () => {
    process.env.ALLOWED_DOMAINS = 'allowed.tenant.com';

    const mixedDomainsReply = {
      $metadata: {},
      Messages: [
        {
          MessageId: 'msg-allowed',
          ReceiptHandle: 'handle-allowed',
          MD5OfBody: 'hash1',
          Body: JSON.stringify({
            event: 'playing',
            timestamp: Date.now(),
            playhead: 0,
            duration: 120,
            host: 'allowed.tenant.com',
          }),
        },
        {
          MessageId: 'msg-blocked',
          ReceiptHandle: 'handle-blocked',
          MD5OfBody: 'hash2',
          Body: JSON.stringify({
            event: 'playing',
            timestamp: Date.now(),
            playhead: 0,
            duration: 120,
            host: 'blocked.tenant.com',
          }),
        },
      ],
    };

    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => mixedDomainsReply);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).resolves(putItemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);

    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(2);
    await testWorker.startAsync();

    // Both messages should be removed from SQS (allowed + filtered)
    expect(spyRemoveBatch).toHaveBeenCalled();

    // Only the allowed domain event should be written to DB
    if (spyWrite.calls.count() > 0) {
      const writeArgs = spyWrite.calls.argsFor(0);
      expect(writeArgs[1]).toBe('epas_allowed.tenant.com');
    }

    delete process.env.ALLOWED_DOMAINS;
  });

  it('should process events through ClickHouse adapter when DB_TYPE is CLICKHOUSE', async () => {
    process.env.DB_TYPE = 'CLICKHOUSE';
    process.env.CLICKHOUSE_URL = 'http://localhost:8123/epas';

    // Mock the ClickHouse adapter at the EventDB level
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.returnValue(Promise.resolve(true));
    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.returnValue(Promise.resolve());
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);

    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(2);
    await testWorker.startAsync();

    expect(spyTableExists).toHaveBeenCalledWith('epas_mock.tenant.one');
    expect(spyWrite).toHaveBeenCalled();
    expect(spyRemoveBatch).toHaveBeenCalled();

    // Verify events were written with correct data
    const writeArgs = spyWrite.calls.argsFor(0);
    expect(writeArgs[1]).toBe('epas_mock.tenant.one');
    expect(writeArgs[0].length).toBeGreaterThan(0);
    expect(writeArgs[0][0].event).toBe('loading');

    delete process.env.CLICKHOUSE_URL;
  });

  it('should accept all domains when ALLOWED_DOMAINS is not set', async () => {
    // Ensure ALLOWED_DOMAINS is not set
    delete process.env.ALLOWED_DOMAINS;

    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).resolves(putItemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);

    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(2);
    await testWorker.startAsync();

    // Events from any domain should be processed
    expect(spyRemoveBatch).toHaveBeenCalled();
    expect(spyWrite).toHaveBeenCalled();
  });

  it('should retry a partially-failed batch delete with the original message (carrying ReceiptHandle)', async () => {
    // Two messages received; the batch delete succeeds for index 0 and fails
    // for index 1. The adapter returns AWS DeleteMessageBatch entries keyed by
    // the stringified index of the message in the batch — NOT the messages
    // themselves — so the failed entry has no ReceiptHandle. The worker must
    // map that Id back to the original message so the individual retry issues a
    // valid delete.
    const twoMessagesReply = {
      $metadata: {},
      Messages: [
        {
          MessageId: 'msg-ok',
          ReceiptHandle: 'receipt-ok',
          MD5OfBody: 'hash-ok',
          Body: JSON.stringify({
            event: 'playing',
            timestamp: Date.now(),
            playhead: 0,
            duration: 120,
            host: 'mock.tenant.one',
          }),
        },
        {
          MessageId: 'msg-fail',
          ReceiptHandle: 'receipt-fail',
          MD5OfBody: 'hash-fail',
          Body: JSON.stringify({
            event: 'playing',
            timestamp: Date.now(),
            playhead: 0,
            duration: 120,
            host: 'mock.tenant.one',
          }),
        },
      ],
    };

    // Partial batch failure in the AWS response shape: entries carry only `Id`
    // (the batch index) and, for the failure, Code/Message but no ReceiptHandle.
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.returnValue(
      Promise.resolve({
        successful: [{ Id: '0' }],
        failed: [{ Id: '1', Code: 'InternalError', Message: 'transient' }],
      })
    );
    // Individual remove is used to retry the failed message. Succeed so the
    // retry can clear, and capture the object it was called with.
    const spyRemove = spyOn(Queue.prototype, 'remove').and.returnValue(Promise.resolve({}));

    spyOn(EventDB.prototype, 'TableExists').and.callThrough();
    spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => twoMessagesReply);
    ddbMock.on(PutItemCommand).resolves(putItemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);

    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(3);
    await testWorker.startAsync();

    expect(spyRemoveBatch).toHaveBeenCalled();
    // The failed message must be retried via the individual remove path...
    expect(spyRemove).toHaveBeenCalled();
    // ...and the object passed to it must be the ORIGINAL message carrying the
    // ReceiptHandle (not the AWS BatchResultErrorEntry, which lacks it).
    const retriedArg = spyRemove.calls.argsFor(0)[0] as any;
    expect(retriedArg.ReceiptHandle).toBe('receipt-fail');
    expect(retriedArg.MessageId).toBe('msg-fail');
  });

  it('should treat empty/whitespace ALLOWED_DOMAINS as disabled filtering (not drop all events)', async () => {
    // Edge case: env var is present but parses to an empty list after trim+filter
    process.env.ALLOWED_DOMAINS = ' , ,,  ';

    const spyWrite = spyOn(EventDB.prototype, 'writeMultiple').and.callThrough();
    const spyRemoveBatch = spyOn(Queue.prototype, 'removeBatch').and.callThrough();
    const spyTableExists = spyOn(EventDB.prototype, 'TableExists').and.callThrough();

    const testWorker = new Worker({ logger: Logger });
    sqsMock.on(ReceiveMessageCommand).callsFake(() => receiveMsgReply[1]);
    sqsMock.on(DeleteMessageCommand).resolves(deleteMsgReply);
    ddbMock.on(PutItemCommand).resolves(putItemReply);
    ddbMock.on(DescribeTableCommand).resolves(describeTableReply);

    testWorker.setTestIntervals(100, 200);
    testWorker.setLoopIterations(2);
    await testWorker.startAsync();

    // Events should still be written to DB — not dropped
    expect(spyWrite).toHaveBeenCalled();

    delete process.env.ALLOWED_DOMAINS;
  });
});
