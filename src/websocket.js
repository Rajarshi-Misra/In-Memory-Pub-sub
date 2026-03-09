const { randomUUID } = require('crypto');
const { WebSocket, WebSocketServer } = require('ws');

const topics = require('./topics');
const { parseWsEnvelope } = require('./dto');

const HEARTBEAT_INTERVAL_MS = 30000;
const MAX_OUTBOUND_QUEUE_LENGTH = 100;
const MAX_SOCKET_BUFFER_BYTES = 1024 * 1024;
const SHUTDOWN_CLOSE_CODE = 1001;
const SHUTDOWN_CLOSE_REASON = 'Server shutting down';
const SLOW_CONSUMER_CLOSE_CODE = 1008;
const SLOW_CONSUMER_CLOSE_REASON = 'Slow consumer';

function nowIso() {
  return new Date().toISOString();
}

function sendRaw(ws, payload) {
  if (ws.readyState !== WebSocket.OPEN) {
    return false;
  }

  try {
    ws.send(JSON.stringify(payload));
    return true;
  } catch (_error) {
    return false;
  }
}

function disconnectSlowConsumer(ws) {
  if (ws.__slowConsumerDisconnected) {
    return false;
  }

  ws.__slowConsumerDisconnected = true;
  topics.unsubscribeFromAll(ws);

  sendRaw(ws, {
    type: 'error',
    error: {
      code: 'SLOW_CONSUMER',
      message: 'Disconnected because the socket buffer is full or sending failed.',
    },
    ts: nowIso(),
  });

  try {
    ws.close(SLOW_CONSUMER_CLOSE_CODE, SLOW_CONSUMER_CLOSE_REASON);
  } catch (_error) {
    // Ignore close failures while disconnecting a slow consumer.
  }

  return false;
}

function flushOutboundQueue(ws) {
  if (ws.readyState !== WebSocket.OPEN || ws.__outboundSending || ws.__outboundQueue.length === 0) {
    return;
  }

  if (ws.bufferedAmount > MAX_SOCKET_BUFFER_BYTES) {
    disconnectSlowConsumer(ws);
    return;
  }

  ws.__outboundSending = true;
  const frame = ws.__outboundQueue.shift();

  try {
    ws.send(frame, (error) => {
      ws.__outboundSending = false;

      if (error || ws.bufferedAmount > MAX_SOCKET_BUFFER_BYTES) {
        disconnectSlowConsumer(ws);
        return;
      }

      flushOutboundQueue(ws);
    });
  } catch (_error) {
    ws.__outboundSending = false;
    disconnectSlowConsumer(ws);
  }
}

function sendEvent(ws, event) {
  if (ws.readyState !== WebSocket.OPEN) {
    return false;
  }

  if (!Array.isArray(ws.__outboundQueue)) {
    ws.__outboundQueue = [];
  }

  if (ws.__outboundQueue.length >= MAX_OUTBOUND_QUEUE_LENGTH) {
    return disconnectSlowConsumer(ws);
  }

  ws.__outboundQueue.push(JSON.stringify(event));
  flushOutboundQueue(ws);
  return true;
}

function sendError(ws, message, code, options = {}) {
  sendEvent(ws, {
    type: 'error',
    error: {
      code,
      message,
    },
    ...(options.requestId ? { request_id: options.requestId } : {}),
    ...(options.topic ? { topic: options.topic } : {}),
    ts: nowIso(),
  });
}

function normalizeErrorCode(error) {
  if (error?.code === 'TOPIC_NOT_FOUND') {
    return 'TOPIC_NOT_FOUND';
  }

  if (error?.code === 'SLOW_CONSUMER') {
    return 'SLOW_CONSUMER';
  }

  if (error?.code === 'BAD_REQUEST') {
    return 'BAD_REQUEST';
  }

  return 'INTERNAL';
}

function sendAck(ws, topic, requestId, extra = {}) {
  sendEvent(ws, {
    type: 'ack',
    status: 'ok',
    ...(requestId ? { request_id: requestId } : {}),
    ...(topic ? { topic } : {}),
    ts: nowIso(),
    ...extra,
  });
}

function sendInfo(ws, msg, topic) {
  sendEvent(ws, {
    type: 'info',
    msg,
    ...(topic ? { topic } : {}),
    ts: nowIso(),
  });
}

function sendInfoRaw(ws, msg, topic) {
  sendRaw(ws, {
    type: 'info',
    msg,
    ...(topic ? { topic } : {}),
    ts: nowIso(),
  });
}

function bindClientId(ws, clientId) {
  if (clientId) {
    ws.__topicSubscriberId = clientId;
  }
}

function replayHistory(ws, topic, lastN) {
  const replayCount = Math.min(lastN, topic.messages.length);
  const replayMessages = replayCount === 0 ? [] : topic.messages.slice(-replayCount);

  for (const entry of replayMessages) {
    sendEvent(ws, {
      type: 'event',
      topic: topic.name,
      message: entry.message,
      ts: entry.timestamp,
    });
  }
}

function handleMessage(ws, msg) {
  const requestId =
    typeof msg?.request_id === 'string' && msg.request_id.trim().length > 0
      ? msg.request_id.trim()
      : undefined;
  const parsedEnvelope = parseWsEnvelope(msg);

  if (!parsedEnvelope.ok) {
    sendError(ws, parsedEnvelope.error.message, parsedEnvelope.error.code, { requestId });
    return;
  }

  const { type, topic, message, clientId, requestId: parsedRequestId, lastN } = parsedEnvelope.data;

  if (type === 'ping') {
    sendEvent(ws, {
      type: 'pong',
      ...(parsedRequestId ? { request_id: parsedRequestId } : {}),
      ts: nowIso(),
    });
    return;
  }

  if (type === 'subscribe') {
    try {
      const topicRecord = topics.getTopic(topic);
      bindClientId(ws, clientId);
      topics.subscribe(topic, ws);
      sendAck(ws, topic, parsedRequestId);
      replayHistory(ws, topicRecord, lastN);
    } catch (error) {
      sendError(ws, error.message, normalizeErrorCode(error), {
        requestId: parsedRequestId,
        topic,
      });
    }
    return;
  }

  if (type === 'unsubscribe') {
    try {
      topics.getTopic(topic);
      bindClientId(ws, clientId);
      topics.unsubscribe(topic, ws);
      sendAck(ws, topic, parsedRequestId);
    } catch (error) {
      sendError(ws, error.message, normalizeErrorCode(error), {
        requestId: parsedRequestId,
        topic,
      });
    }
    return;
  }

  try {
    const result = topics.publish(topic, message, {
      source: 'websocket',
      connectionId: ws.connectionId,
      timestamp: nowIso(),
    });

    sendAck(ws, topic, parsedRequestId, {
      delivered: result.delivered,
      skipped: result.skipped,
      slowConsumers: result.slowConsumers,
      messageCount: result.messageCount,
      bufferedMessages: result.bufferedMessages,
    });
  } catch (error) {
    sendError(ws, error.message, normalizeErrorCode(error), {
      requestId: parsedRequestId,
      topic,
    });
  }
}

function attachWebSocketServer(httpServer, options = {}) {
  const path = options.path || '/ws';
  const isShuttingDown = options.isShuttingDown || (() => false);
  const wss = new WebSocketServer({ server: httpServer, path });
  const heartbeatTimer = setInterval(() => {
    for (const ws of wss.clients) {
      if (ws.readyState === WebSocket.OPEN) {
        sendInfo(ws, 'ping');
      }
    }
  }, HEARTBEAT_INTERVAL_MS);

  heartbeatTimer.unref();

  wss.on('close', () => {
    clearInterval(heartbeatTimer);
  });

  wss.on('connection', (ws) => {
    if (isShuttingDown()) {
      sendRaw(ws, {
        type: 'info',
        msg: 'server_shutdown',
        ts: nowIso(),
      });
      ws.close(SHUTDOWN_CLOSE_CODE, SHUTDOWN_CLOSE_REASON);
      return;
    }

    const connectionId = randomUUID();
    ws.connectionId = connectionId;
    ws.__outboundQueue = [];
    ws.__outboundSending = false;
    ws.__sendInfo = (msg, topic) => sendInfo(ws, msg, topic);
    ws.__sendInfoRaw = (msg, topic) => sendInfoRaw(ws, msg, topic);
    ws.__sendTopicEvent = (event) => sendEvent(ws, event);

    console.log(`WebSocket connected: ${connectionId}`);

    ws.on('message', (rawMessage) => {
      let parsedJson;

      try {
        parsedJson = JSON.parse(rawMessage.toString());
      } catch (_error) {
        sendError(ws, 'Invalid JSON payload.', 'BAD_REQUEST');
        return;
      }

      handleMessage(ws, parsedJson);
    });

    ws.on('close', () => {
      console.log(`WebSocket disconnected: ${connectionId}`);
      topics.unsubscribeFromAll(ws);
    });

    ws.on('error', (error) => {
      console.error(`WebSocket error: ${connectionId}`, error);
      topics.unsubscribeFromAll(ws);
    });
  });

  return wss;
}

module.exports = {
  attachWebSocketServer,
  handleMessage,
};
