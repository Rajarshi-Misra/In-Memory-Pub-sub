# In-Memory Pub/Sub Service

Node.js in-memory Pub/Sub service with:
- WebSocket endpoint at `/ws` for `publish`, `subscribe`, `unsubscribe`, and `ping`
- REST endpoints for topic management and observability
- No database or external broker

## Run Locally

```bash
npm install
node src/server.js
```

The service listens on `http://localhost:3000`.

## Docker

Build:

```bash
docker build -t in-memory-pubsub .
```

Run:

```bash
docker run --rm -p 3000:3000 in-memory-pubsub
```

## REST Endpoints

- `POST /topics` with `{ "name": "orders" }`
- `DELETE /topics/:name`
- `GET /topics`
- `GET /health`
- `GET /stats`

## WebSocket

Connect to `ws://localhost:3000/ws`.

Supported client message types:
- `subscribe`
- `unsubscribe`
- `publish`
- `ping`

## Code Flow

### REST flow

- `src/server.js` boots Express, creates the HTTP server, and attaches the WebSocket server on `/ws`.
- Topic management routes call helpers from `src/dto.js` to validate request bodies.
- After validation, `src/server.js` delegates all topic state changes and read models to `src/topics.js`.
- `src/topics.js` is the in-memory source of truth. It stores:
  - topics
  - subscribers per topic
  - a ring buffer of the last `100` messages per topic
  - cumulative `messageCount` per topic
- `GET /health` and `GET /stats` are computed from in-memory registry state only.

### WebSocket flow

- `src/websocket.js` attaches a `ws` server to `/ws`.
- Every client message is parsed as JSON and validated in `src/dto.js`.
- `handleMessage(ws, msg)` routes by `type`:
  - `subscribe`: validates topic exists, binds the socket to `client_id`, registers the subscriber, sends `ack`, then replays the last `last_n` messages.
  - `unsubscribe`: removes the subscriber from the topic and sends `ack`.
  - `publish`: validates topic exists, appends the message to the topic ring buffer, increments `messageCount`, fans the message out to all subscribers, then sends `ack` to the publisher.
  - `ping`: returns `pong`.
- Outbound WebSocket frames go through a bounded queue. If a subscriber cannot keep up, the server disconnects it with a `SLOW_CONSUMER` error.

### Topic lifecycle flow

- `POST /topics` creates a topic entry in memory.
- `DELETE /topics/:name` removes the topic, sends best-effort `info` with `msg: "topic_deleted"` to subscribers, and disconnects them.
- Process restart clears all topics, subscribers, and buffered messages.

## Manual Test Scenarios

Start the server first:

```bash
node src/server.js
```

### 1. Create a topic

```bash
curl -X POST http://localhost:3000/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"orders"}'
```

Expected:

```json
{
  "status": "created",
  "topic": "orders"
}
```

### 2. Create the same topic again

```bash
curl -X POST http://localhost:3000/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"orders"}'
```

Expected: HTTP `409`.

### 3. List topics

```bash
curl http://localhost:3000/topics
```

Expected:

```json
{
  "topics": [
    {
      "name": "orders",
      "subscribers": 0
    }
  ]
}
```

### 4. Health check

```bash
curl http://localhost:3000/health
```

Expected shape:

```json
{
  "uptime_sec": 12,
  "topics": 1,
  "subscribers": 0
}
```

### 5. Stats check

```bash
curl http://localhost:3000/stats
```

Expected shape:

```json
{
  "topics": {
    "orders": {
      "messages": 0,
      "subscribers": 0
    }
  }
}
```

### 6. WebSocket subscribe

Run this in a second terminal and keep it open:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => ws.send(JSON.stringify({ type: 'subscribe', topic: 'orders', client_id: 's1', last_n: 0, request_id: 'req-sub-1' }))); ws.on('message', (data) => console.log(data.toString()));"
```

Expected `ack`:

```json
{
  "type": "ack",
  "status": "ok",
  "request_id": "req-sub-1",
  "topic": "orders",
  "ts": "2026-03-09T00:00:00.000Z"
}
```

### 7. WebSocket publish

From another terminal, run:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => ws.send(JSON.stringify({ type: 'publish', topic: 'orders', message: { id: '550e8400-e29b-41d4-a716-446655440000', payload: { order_id: 'ORD-123', amount: 99.5, currency: 'USD' } }, request_id: 'req-pub-1' }))); ws.on('message', (data) => { console.log(data.toString()); ws.close(); });"
```

Expected publisher `ack`:

```json
{
  "type": "ack",
  "status": "ok",
  "request_id": "req-pub-1",
  "topic": "orders",
  "ts": "2026-03-09T00:00:00.000Z"
}
```

Expected subscriber `event`:

```json
{
  "type": "event",
  "topic": "orders",
  "message": {
    "id": "550e8400-e29b-41d4-a716-446655440000",
    "payload": {
      "order_id": "ORD-123",
      "amount": 99.5,
      "currency": "USD"
    }
  },
  "ts": "2026-03-09T00:00:00.000Z"
}
```

### 8. Replay historical messages

After at least one publish to `orders`, run:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => ws.send(JSON.stringify({ type: 'subscribe', topic: 'orders', client_id: 's2', last_n: 1, request_id: 'req-sub-2' }))); ws.on('message', (data) => console.log(data.toString()));"
```

Expected:
- one `ack`
- one replayed `event` containing the latest buffered message

### 9. Ping and pong

Run:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => ws.send(JSON.stringify({ type: 'ping', request_id: 'req-ping-1' }))); ws.on('message', (data) => { console.log(data.toString()); ws.close(); });"
```

Expected:

```json
{
  "type": "pong",
  "request_id": "req-ping-1",
  "ts": "2026-03-09T00:00:00.000Z"
}
```

### 10. Unsubscribe

Run this against an already subscribed client id:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => { ws.send(JSON.stringify({ type: 'subscribe', topic: 'orders', client_id: 's1', last_n: 0, request_id: 'req-sub-temp' })); setTimeout(() => ws.send(JSON.stringify({ type: 'unsubscribe', topic: 'orders', client_id: 's1', request_id: 'req-unsub-1' })), 200); }); ws.on('message', (data) => console.log(data.toString()));"
```

Expected:

```json
{
  "type": "ack",
  "status": "ok",
  "request_id": "req-unsub-1",
  "topic": "orders",
  "ts": "2026-03-09T00:00:00.000Z"
}
```

### 11. Topic not found error

Run:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => ws.send(JSON.stringify({ type: 'publish', topic: 'missing-topic', message: { id: '550e8400-e29b-41d4-a716-446655440000', payload: { x: 1 } }, request_id: 'req-error-1' }))); ws.on('message', (data) => { console.log(data.toString()); ws.close(); });"
```

Expected:

```json
{
  "type": "error",
  "request_id": "req-error-1",
  "error": {
    "code": "TOPIC_NOT_FOUND",
    "message": "Topic 'missing-topic' does not exist."
  },
  "ts": "2026-03-09T00:00:00.000Z"
}
```

### 12. Delete a topic with subscribers

Keep a subscriber connected to `orders`, then call:

```bash
curl -X DELETE http://localhost:3000/topics/orders
```

Expected REST response:

```json
{
  "status": "deleted",
  "topic": "orders"
}
```

Expected subscriber notice before disconnect:

```json
{
  "type": "info",
  "topic": "orders",
  "msg": "topic_deleted",
  "ts": "2026-03-09T00:00:00.000Z"
}
```

### 13. Invalid JSON over WebSocket

Run:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => ws.send('{bad json')); ws.on('message', (data) => { console.log(data.toString()); ws.close(); });"
```

Expected:

```json
{
  "type": "error",
  "error": {
    "code": "BAD_REQUEST",
    "message": "Invalid JSON payload."
  },
  "ts": "2026-03-09T00:00:00.000Z"
}
```

### 14. Backpressure and slow consumer test

Current policy:
- every subscriber socket has an outbound queue
- if queued frames exceed `100`, the subscriber is disconnected
- if the underlying socket buffer exceeds `1 MiB`, the subscriber is disconnected
- the server sends a best-effort `SLOW_CONSUMER` error before closing the socket

Because localhost is usually very fast, backpressure is easier to observe by temporarily lowering the thresholds in `src/websocket.js`:

```js
const MAX_OUTBOUND_QUEUE_LENGTH = 2;
const MAX_SOCKET_BUFFER_BYTES = 4096;
```

Then restart the server and run the following.

Create the topic:

```bash
curl -X POST http://localhost:3000/topics \
  -H 'Content-Type: application/json' \
  -d '{"name":"orders"}'
```

Start a deliberately slow subscriber in another terminal:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); ws.on('open', () => { ws._socket.pause(); ws.send(JSON.stringify({ type: 'subscribe', topic: 'orders', client_id: 'slow-1', last_n: 0, request_id: 'req-slow-sub' })); }); ws.on('message', (data) => console.log(data.toString())); ws.on('close', (code, reason) => console.log('closed', code, reason.toString()));"
```

Flood the topic from a publisher:

```bash
node -e "const { WebSocket } = require('ws'); const ws = new WebSocket('ws://127.0.0.1:3000/ws'); const payload = 'x'.repeat(20000); ws.on('open', () => { for (let i = 0; i < 200; i++) { ws.send(JSON.stringify({ type: 'publish', topic: 'orders', request_id: 'req-' + i, message: { id: String(i), payload: { data: payload } } })); } }); ws.on('message', (data) => console.log(data.toString()));"
```

Expected result:
- the slow subscriber receives an `error` with code `SLOW_CONSUMER`
- the slow subscriber connection closes
- publisher `ack` responses may include `"slowConsumers": 1`

If you do not want to change the thresholds, the same test may still work, but you will usually need much larger payloads or many more publishes to trigger the buffer limits.

## Assumptions

- All state is memory-only and is lost on restart.
- Topic replay uses a ring buffer of the last `100` messages per topic.
- `request_id` is optional and is echoed back when provided.
- Backpressure policy is `disconnect with SLOW_CONSUMER` when a subscriber's outbound queue exceeds the configured bound or the socket buffer is too large.
- On topic deletion, subscribers receive a best-effort `info` message with `msg: "topic_deleted"` before the socket is closed.
- On shutdown, the server stops accepting new HTTP requests, sends a best-effort `info` message with `msg: "server_shutdown"`, and closes active sockets.
