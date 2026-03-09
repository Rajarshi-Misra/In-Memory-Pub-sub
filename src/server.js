const http = require('http');
const express = require('express');

const topics = require('./topics');
const {
  parseCreateTopicBody,
  parsePublishBody,
  formatValidationError,
} = require('./dto');
const { attachWebSocketServer } = require('./websocket');

const PORT = 3000;

const app = express();
let isShuttingDown = false;

app.use(express.json());
app.use((req, res, next) => {
  if (isShuttingDown) {
    return res.status(503).json({
      error: 'Server is shutting down.',
      code: 'UNAVAILABLE',
    });
  }

  return next();
});

app.get('/health', (_req, res) => {
  const stats = topics.getStats();
  res.json({
    uptime_sec: Math.floor(process.uptime()),
    topics: stats.topicCount,
    subscribers: stats.totalSubscribers,
  });
});

app.post('/topics', (req, res) => {
  const parsed = parseCreateTopicBody(req.body);
  if (!parsed.ok) {
    return res.status(400).json(formatValidationError(parsed));
  }

  try {
    const created = topics.createTopic(parsed.data.topic);

    return res.status(201).json({
      status: 'created',
      topic: created.name,
    });
  } catch (error) {
    if (error.code === 'TOPIC_EXISTS' || error.code === 'INVALID_TOPIC') {
      return res.status(error.code === 'TOPIC_EXISTS' ? 409 : 400).json({
        error: error.message,
        code: error.code,
      });
    }

    return res.status(500).json({
      error: 'Internal server error.',
      code: 'INTERNAL_ERROR',
    });
  }
});

app.get('/topics', (_req, res) => {
  res.json({ topics: topics.getTopicListView() });
});

app.delete('/topics/:name', (req, res) => {
  const topicName = req.params.name;
  if (!topicName || !topicName.trim()) {
    return res.status(400).json({
      error: 'Invalid topic in path.',
      code: 'INVALID_TOPIC',
    });
  }

  try {
    const deleted = topics.deleteTopic(topicName);

    return res.status(200).json({
      status: 'deleted',
      topic: deleted.name,
    });
  } catch (error) {
    if (error.code === 'TOPIC_NOT_FOUND' || error.code === 'INVALID_TOPIC') {
      return res.status(error.code === 'TOPIC_NOT_FOUND' ? 404 : 400).json({
        error: error.message,
        code: error.code,
      });
    }

    return res.status(500).json({
      error: 'Internal server error.',
      code: 'INTERNAL_ERROR',
    });
  }
});

app.get('/stats', (_req, res) => {
  return res.json({
    topics: topics.getTopicStatsView(),
  });
});

app.post('/publish', (req, res) => {
  const parsed = parsePublishBody(req.body);
  if (!parsed.ok) {
    return res.status(400).json(formatValidationError(parsed));
  }

  try {
    const result = topics.publish(parsed.data.topic, parsed.data.payload, {
      source: 'rest',
      timestamp: new Date().toISOString(),
    });

    return res.status(200).json({
      topic: parsed.data.topic,
      delivered: result.delivered,
      skipped: result.skipped,
      messageCount: result.messageCount,
      bufferedMessages: result.bufferedMessages,
    });
  } catch (error) {
    if (error.code === 'TOPIC_NOT_FOUND' || error.code === 'INVALID_TOPIC') {
      return res.status(error.code === 'TOPIC_NOT_FOUND' ? 404 : 400).json({
        error: error.message,
        code: error.code,
      });
    }

    return res.status(500).json({
      error: 'Internal server error.',
      code: 'INTERNAL_ERROR',
    });
  }
});

app.use((err, _req, res, _next) => {
  if (err instanceof SyntaxError && 'body' in err) {
    return res.status(400).json({
      error: 'Invalid JSON body.',
      code: 'INVALID_JSON',
    });
  }

  return res.status(500).json({
    error: 'Internal server error.',
    code: 'INTERNAL_ERROR',
  });
});

const httpServer = http.createServer(app);
const webSocketServer = attachWebSocketServer(httpServer, {
  path: '/ws',
  isShuttingDown: () => isShuttingDown,
});

function shutdown(signal) {
  if (isShuttingDown) {
    return;
  }

  isShuttingDown = true;
  console.log(`${signal} received, shutting down.`);

  for (const ws of webSocketServer.clients) {
    if (typeof ws.__sendInfoRaw === 'function') {
      ws.__sendInfoRaw('server_shutdown');
    }

    try {
      ws.close(1001, 'Server shutting down');
    } catch (_error) {
      // Ignore close failures during shutdown.
    }
  }

  httpServer.close(() => {
    webSocketServer.close(() => {
      process.exit(0);
    });
  });

  setTimeout(() => {
    process.exit(1);
  }, 10000).unref();
}

process.on('SIGINT', () => shutdown('SIGINT'));
process.on('SIGTERM', () => shutdown('SIGTERM'));

httpServer.listen(PORT, () => {
  console.log(`Pub/Sub server listening on http://localhost:${PORT}`);
});

module.exports = {
  app,
  httpServer,
  webSocketServer,
};
