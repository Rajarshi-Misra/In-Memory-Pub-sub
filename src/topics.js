const { randomUUID } = require('crypto');
const { WebSocket } = require('ws');

const MAX_BUFFERED_MESSAGES = 100;
const MAX_SOCKET_BUFFER_BYTES = 1024 * 1024;
const TOPIC_DELETED_CLOSE_CODE = 1000;
const TOPIC_DELETED_REASON = 'Topic deleted';
const SLOW_CONSUMER_CLOSE_CODE = 1008;
const SLOW_CONSUMER_REASON = 'Slow consumer';

const topics = new Map();

function createTopicError(code, message) {
  const error = new Error(message);
  error.code = code;
  return error;
}

function normalizeTopicName(name) {
  if (typeof name !== 'string' || name.trim().length === 0) {
    throw createTopicError('INVALID_TOPIC', 'Topic name must be a non-empty string.');
  }

  return name.trim();
}

function createTopicRecord(name) {
  return {
    name,
    subscribers: new Map(),
    messages: [],
    messageCount: 0,
  };
}

function createTopic(name) {
  const normalizedName = normalizeTopicName(name);
  if (topics.has(normalizedName)) {
    throw createTopicError('TOPIC_EXISTS', `Topic '${normalizedName}' already exists.`);
  }

  const topic = createTopicRecord(normalizedName);
  topics.set(normalizedName, topic);
  return topic;
}

function getTopic(name) {
  const normalizedName = normalizeTopicName(name);
  const topic = topics.get(normalizedName);

  if (!topic) {
    throw createTopicError('TOPIC_NOT_FOUND', `Topic '${normalizedName}' does not exist.`);
  }

  return topic;
}

function deleteTopic(name) {
  const topic = getTopic(name);
  let disconnected = 0;

  for (const ws of topic.subscribers.values()) {
    disconnected += 1;

    try {
      if (typeof ws.__sendInfoRaw === 'function') {
        ws.__sendInfoRaw('topic_deleted', topic.name);
      }

      if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
        ws.close(TOPIC_DELETED_CLOSE_CODE, TOPIC_DELETED_REASON);
      }
    } catch (_error) {
      // Ignore close errors while tearing down the topic.
    }
  }

  topics.delete(topic.name);

  return {
    name: topic.name,
    disconnected,
  };
}

function listTopics() {
  return Array.from(topics.values()).map((topic) => ({
    name: topic.name,
    subscriberCount: topic.subscribers.size,
    messageCount: topic.messageCount,
    bufferedMessages: topic.messages.length,
  }));
}

function getTopicListView() {
  return listTopics().map((topic) => ({
    name: topic.name,
    subscribers: topic.subscriberCount,
  }));
}

function getTopicStatsView() {
  return Array.from(topics.values()).reduce((result, topic) => {
    result[topic.name] = {
      messages: topic.messageCount,
      subscribers: topic.subscribers.size,
    };

    return result;
  }, {});
}

function getStats() {
  const topicSummaries = listTopics();
  const totalSubscribers = topicSummaries.reduce(
    (count, topic) => count + topic.subscriberCount,
    0
  );
  const totalPublishedMessages = topicSummaries.reduce(
    (count, topic) => count + topic.messageCount,
    0
  );

  return {
    topicCount: topicSummaries.length,
    totalSubscribers,
    totalPublishedMessages,
    topics: topicSummaries,
  };
}

function hasTopic(name) {
  try {
    const normalizedName = normalizeTopicName(name);
    return topics.has(normalizedName);
  } catch (_error) {
    return false;
  }
}

function getSubscriberKey(ws) {
  if (typeof ws.__topicSubscriberId === 'string' && ws.__topicSubscriberId.length > 0) {
    return ws.__topicSubscriberId;
  }

  const remoteAddress = ws?._socket?.remoteAddress;
  const remotePort = ws?._socket?.remotePort;
  if (remoteAddress && remotePort) {
    ws.__topicSubscriberId = `${remoteAddress}:${remotePort}`;
    return ws.__topicSubscriberId;
  }

  ws.__topicSubscriberId = randomUUID();
  return ws.__topicSubscriberId;
}

function subscribe(name, ws) {
  const normalizedName = normalizeTopicName(name);
  const topic = hasTopic(normalizedName) ? getTopic(normalizedName) : createTopicRecord(normalizedName);

  if (!topics.has(normalizedName)) {
    topics.set(normalizedName, topic);
  }

  const subscriberKey = getSubscriberKey(ws);
  topic.subscribers.set(subscriberKey, ws);

  return topic.subscribers.size;
}

function unsubscribe(name, ws) {
  const topic = getTopic(name);
  const subscriberKey = getSubscriberKey(ws);
  return topic.subscribers.delete(subscriberKey);
}

function unsubscribeFromAll(ws) {
  const subscriberKey = getSubscriberKey(ws);

  for (const topic of topics.values()) {
    topic.subscribers.delete(subscriberKey);
  }
}

function appendMessage(topic, message, meta = {}) {
  const entry = {
    id: typeof message.id === 'string' ? message.id : randomUUID(),
    message,
    meta,
    timestamp: new Date().toISOString(),
  };

  topic.messageCount += 1;
  topic.messages.push(entry);

  if (topic.messages.length > MAX_BUFFERED_MESSAGES) {
    topic.messages.shift();
  }

  return entry;
}

function publish(name, payload, meta = {}) {
  const topic = getTopic(name);
  const entry = appendMessage(topic, payload, meta);
  const outboundEvent = {
    type: 'event',
    topic: topic.name,
    message: entry.message,
    ts: entry.timestamp,
  };

  let delivered = 0;
  let skipped = 0;
  let slowConsumers = 0;

  for (const [subscriberKey, ws] of topic.subscribers.entries()) {
    if (ws.readyState !== WebSocket.OPEN) {
      topic.subscribers.delete(subscriberKey);
      skipped += 1;
      continue;
    }

    if (typeof ws.__sendTopicEvent === 'function') {
      const queued = ws.__sendTopicEvent(outboundEvent);
      if (!queued) {
        topic.subscribers.delete(subscriberKey);
        slowConsumers += 1;
        continue;
      }

      delivered += 1;
      continue;
    }

    if (ws.bufferedAmount > MAX_SOCKET_BUFFER_BYTES) {
      topic.subscribers.delete(subscriberKey);
      slowConsumers += 1;

      try {
        ws.close(SLOW_CONSUMER_CLOSE_CODE, SLOW_CONSUMER_REASON);
      } catch (_error) {
        // Ignore close errors while ejecting the subscriber.
      }

      continue;
    }

    try {
      ws.send(JSON.stringify(outboundEvent));
    } catch (_error) {
      topic.subscribers.delete(subscriberKey);
      slowConsumers += 1;
      continue;
    }

    delivered += 1;
  }

  return {
    delivered,
    skipped,
    slowConsumers,
    messageCount: topic.messageCount,
    bufferedMessages: topic.messages.length,
  };
}

module.exports = {
  createTopic,
  createTopicError,
  deleteTopic,
  getStats,
  getTopicListView,
  getTopicStatsView,
  getTopic,
  hasTopic,
  listTopics,
  publish,
  subscribe,
  unsubscribe,
  unsubscribeFromAll,
};
