[![Slack](https://slack.osaas.io/badge.svg)](https://slack.osaas.io)

#  Eyevinn Open Analytics Worker

> _Part of Eyevinn Open Analytics Solution_

[![Badge OSC](https://img.shields.io/badge/Evaluate-24243B?style=for-the-badge&logo=data:image/svg+xml;base64,PHN2ZyB3aWR0aD0iMjQiIGhlaWdodD0iMjQiIHZpZXdCb3g9IjAgMCAyNCAyNCIgZmlsbD0ibm9uZSIgeG1sbnM9Imh0dHA6Ly93d3cudzMub3JnLzIwMDAvc3ZnIj4KPGNpcmNsZSBjeD0iMTIiIGN5PSIxMiIgcj0iMTIiIGZpbGw9InVybCgjcGFpbnQwX2xpbmVhcl8yODIxXzMxNjcyKSIvPgo8Y2lyY2xlIGN4PSIxMiIgY3k9IjEyIiByPSI3IiBzdHJva2U9ImJsYWNrIiBzdHJva2Utd2lkdGg9IjIiLz4KPGRlZnM%2BCjxsaW5lYXJHcmFkaWVudCBpZD0icGFpbnQwX2xpbmVhcl8yODIxXzMxNjcyIiB4MT0iMTIiIHkxPSIwIiB4Mj0iMTIiIHkyPSIyNCIgZ3JhZGllbnRVbml0cz0idXNlclNwYWNlT25Vc2UiPgo8c3RvcCBzdG9wLWNvbG9yPSIjQzE4M0ZGIi8%2BCjxzdG9wIG9mZnNldD0iMSIgc3RvcC1jb2xvcj0iIzREQzlGRiIvPgo8L2xpbmVhckdyYWRpZW50Pgo8L2RlZnM%2BCjwvc3ZnPgo%3D)](https://app.osaas.io/browse/eyevinn-player-analytics-worker?create=1&utm_source=github&utm_medium=readme&utm_campaign=player-analytics-worker)


Eyevinn Open Analytics is an open source solution for tracking events from video players. Based on the open standard Eyevinn Player Analytics ([EPAS](https://github.com/Eyevinn/player-analytics-specification/tree/main)) it enables a modular framework where you are not locked in with a specific vendor. This is the worker module that process the data from the eventsink and processing queue and stores it in a database.

## Hosted Solution

Available as an open web service in [Eyevinn Open Source Cloud](https://www.osaas.io). Read this [documentation to quickly get started](https://docs.osaas.io/osaas.wiki/Service%3A-Player-Analytics-Worker.html) with the hosted solution.

## Development

To run it with SQS and Clickhouse hosted in Eyevinn Open Source Cloud:

```
% npm install
% npm run build
% AWS_ACCESS_KEY_ID=<SQS-ACCESS-KEY-ID> \
  AWS_SECRET_ACCESS_KEY=<SQS-SECRET-ACCESS-KEY> \
  SQS_ENDPOINT=https://<tenant-id>-<instance-name>.poundifdef-smoothmq.auto.prod.osaas.io \
  SQS_QUEUE_URL=https://sqs.us-east-1.amazonaws.com/1/events \
  CLICKHOUSE_URL=https://<username>:<password>@<tenant-id>-<instance-name>.clickhouse-clickhouse.auto.prod.osaas.io \ 
  DB_TYPE=CLICKHOUSE \
  QUEUE_TYPE=SQS \
  AWS_REGION=dummy \
  npm start
```

The workers should start polling the SQS queue for messages and writing them to the Clickhouse database.

## Configuration

### Environment Variables

| Variable | Description | Default |
|----------|-------------|---------|
| `QUEUE_TYPE` | Queue type to use (`SQS`, `beanstalkd`, `redis`) | Required |
| `DB_TYPE` | Database type (`DYNAMODB`, `CLICKHOUSE`) | Required |
| `NUMBER_OF_WORKERS` | Number of worker instances to run | `2` |
| `SQS_PULL_INTERVAL` | Interval in ms between SQS polling cycles | `1000` |
| `SQS_CONCURRENT_RECEIVES` | Number of concurrent SQS receive calls per interval (max 10 msgs each) | `5` |
| `DB_PROCESS_INTERVAL` | Interval in ms between database write cycles | `2000` |
| `STARTUP_JITTER_MS` | Maximum random startup delay in ms to spread out worker starts | `5000` |
| `SKIP_QUEUE_EXISTS_CHECK` | Skip queue existence validation on startup (`true`/`false`) | `false` |
| `MAX_AGE` | Maximum age in ms for events before they are discarded. Age-based discard **only applies when this is set explicitly**; left unset, an event is never dropped on age alone while its table is missing/unreachable (the worker relies on the retry window instead, since it cannot tell a genuinely-missing table from an unreachable one). | `60000` |
| `PAUSE_DURATION` | Duration in ms to pause worker after repeated failures | `300000` |
| `WRITE_RETRY_WINDOW_MS` | How long (from an event's first failed write/table-check) the worker keeps retrying before giving up and counting the event as lost. Survives a database outage up to this long without losing events. | `300000` (5 min) |
| `WRITE_RETRY_BACKOFF_BASE_MS` | Base delay for the exponential retry backoff (`base`, `2×base`, `4×base`, …). | `1000` |
| `WRITE_RETRY_BACKOFF_CAP_MS` | Maximum delay between retries (the backoff is capped here). | `30000` |
| `WRITE_RETRY_BACKOFF_JITTER` | Fraction of the computed delay added as random jitter to avoid synchronised retries (`0` disables jitter). | `0.2` |
| `INTERNAL_QUEUE_MAX_RETRIES` | Optional hard cap on retry attempts per event. When unset, retries are bounded only by `WRITE_RETRY_WINDOW_MS` (time, not count). When set, this count cap also applies. | unset |
| `INTERNAL_QUEUE_MAX_SIZE` | Maximum number of events held in the in-memory queue, **including events waiting out a retry backoff**. When full, the worker stops reading from the source queue so unread events stay safely in it. | `1000` |

### Concurrent Producer/Consumer Architecture

Each worker runs two independent concurrent loops:

- **SQS Producer Loop**: Polls messages from SQS and adds them to an internal memory queue
- **DB Consumer Loop**: Processes messages from the internal queue and writes them to the database

This architecture allows SQS polling and database writes to happen concurrently, improving throughput. The internal queue acts as a buffer, decoupling the two operations.

### Startup Jitter

When running multiple workers, the `STARTUP_JITTER_MS` setting helps avoid the "thundering herd" problem by adding a random delay (between 0 and the configured value) before each worker starts. This spreads out initial SQS and database connections across workers.

### Database outage resilience

A message is removed from the source queue as soon as it is buffered in the internal
queue, so the worker is responsible for not losing it. When a database write fails — or a
table check comes back negative (which, with the current adapter, is indistinguishable from
the database being unreachable) — the event is retried with exponential backoff
(`WRITE_RETRY_BACKOFF_BASE_MS` → `WRITE_RETRY_BACKOFF_CAP_MS`, plus
`WRITE_RETRY_BACKOFF_JITTER`) and is kept for up to `WRITE_RETRY_WINDOW_MS` from its first
failure. A database outage shorter than that window therefore loses no events, including for
tables the worker had not yet checked. Events for other tables keep flowing while one table's
batch waits, and waiting events count towards `INTERNAL_QUEUE_MAX_SIZE` so the worker stops
reading the source queue (rather than dropping) once the buffer is full. On graceful shutdown
the worker makes one final write attempt for any waiting events.

Events are only given up on — and counted as lost — when the retry window (or an explicit
`INTERNAL_QUEUE_MAX_RETRIES`) is exhausted. Each such loss is logged once per batch and table.
`Worker.getStats()` exposes two cumulative counters:

- `droppedEventCount` — events lost because writes kept failing past the retry window.
- `discardedEventCount` — events dropped for exceeding an explicitly configured `MAX_AGE`
  while their table was missing/unreachable.

## License

MIT, see [LICENSE](LICENSE).

# Support

Join our [community on Slack](http://slack.osaas.io) where you can post any questions regarding any of our open source projects. Eyevinn's consulting business can also offer you:

- Further development of this component
- Customization and integration of this component into your platform
- Support and maintenance agreement

Contact [sales@eyevinn.se](mailto:sales@eyevinn.se) if you are interested.

# About Eyevinn Technology

Eyevinn Technology is an independent consultant firm specialized in video and streaming. Independent in a way that we are not commercially tied to any platform or technology vendor.

At Eyevinn, every software developer consultant has a dedicated budget reserved for open source development and contribution to the open source community. This give us room for innovation, team building and personal competence development. And also gives us as a company a way to contribute back to the open source community.

Want to know more about Eyevinn and how it is to work here. Contact us at work@eyevinn.se!
