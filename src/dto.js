const WS_MESSAGE_TYPES = new Set(['subscribe', 'unsubscribe', 'publish', 'ping']);

function asObject(value) {
  return value !== null && typeof value === 'object' && !Array.isArray(value);
}

function validateTopicName(topic) {
  return typeof topic === 'string' && topic.trim().length > 0;
}

function validateClientId(clientId) {
  return typeof clientId === 'string' && clientId.trim().length > 0;
}

function validateRequestId(requestId) {
  return typeof requestId === 'string' && requestId.trim().length > 0;
}

function parseCreateTopicBody(body) {
  if (!asObject(body)) {
    return error('Invalid request body. Expected JSON object.', 'INVALID_BODY');
  }

  if (!validateTopicName(body.name)) {
    return error('Invalid topic. Topic must be a non-empty string.', 'INVALID_TOPIC');
  }

  return ok({ topic: body.name.trim() });
}

function parsePublishBody(body) {
  if (!asObject(body)) {
    return error('Invalid request body. Expected JSON object.', 'INVALID_BODY');
  }

  if (!validateTopicName(body.topic)) {
    return error('Invalid topic. Topic must be a non-empty string.', 'INVALID_TOPIC');
  }

  if (!Object.prototype.hasOwnProperty.call(body, 'payload')) {
    return error('Invalid payload. Field "payload" is required.', 'INVALID_PAYLOAD');
  }

  return ok({ topic: body.topic.trim(), payload: body.payload });
}

function parseWsEnvelope(raw) {
  if (!asObject(raw)) {
    return error('Invalid WebSocket message. Expected JSON object.', 'BAD_REQUEST');
  }

  if (!WS_MESSAGE_TYPES.has(raw.type)) {
    return error('Invalid type. Supported types: subscribe, unsubscribe, publish, ping.', 'BAD_REQUEST');
  }

  if (raw.type === 'ping') {
    if (raw.request_id !== undefined && !validateRequestId(raw.request_id)) {
      return error('Invalid request_id. request_id must be a non-empty string.', 'BAD_REQUEST');
    }

    return ok({
      type: 'ping',
      requestId: raw.request_id?.trim(),
    });
  }

  if (!validateTopicName(raw.topic)) {
    return error('Invalid topic. Topic must be a non-empty string.', 'BAD_REQUEST');
  }

  if ((raw.type === 'subscribe' || raw.type === 'unsubscribe') && !validateClientId(raw.client_id)) {
    return error('Invalid client_id. client_id must be a non-empty string.', 'BAD_REQUEST');
  }

  if (
    (raw.type === 'subscribe' || raw.type === 'unsubscribe' || raw.type === 'publish') &&
    raw.request_id !== undefined &&
    !validateRequestId(raw.request_id)
  ) {
    return error('Invalid request_id. request_id must be a non-empty string.', 'BAD_REQUEST');
  }

  if (
    raw.type === 'subscribe' &&
    raw.last_n !== undefined &&
    (!Number.isInteger(raw.last_n) || raw.last_n < 0)
  ) {
    return error('Invalid last_n. last_n must be a non-negative integer.', 'BAD_REQUEST');
  }

  if (raw.type === 'publish' && !asObject(raw.message)) {
    return error('Invalid message. Field "message" must be a JSON object.', 'BAD_REQUEST');
  }

  if (raw.type === 'publish' && typeof raw.message.id !== 'string') {
    return error('Invalid message.id. message.id must be a string.', 'BAD_REQUEST');
  }

  if (raw.type === 'publish' && !Object.prototype.hasOwnProperty.call(raw.message, 'payload')) {
    return error('Invalid message.payload. Field "message.payload" is required.', 'BAD_REQUEST');
  }

  return ok({
    type: raw.type,
    topic: raw.topic.trim(),
    clientId: validateClientId(raw.client_id) ? raw.client_id.trim() : undefined,
    requestId: validateRequestId(raw.request_id) ? raw.request_id.trim() : undefined,
    lastN: raw.type === 'subscribe' ? raw.last_n ?? 0 : undefined,
    message: raw.message,
  });
}

function ok(data) {
  return {
    ok: true,
    data,
  };
}

function error(message, code = 'BAD_REQUEST') {
  return {
    ok: false,
    error: {
      message,
      code,
    },
  };
}

function formatValidationError(result) {
  return {
    error: result.error.message,
    code: result.error.code,
  };
}

module.exports = {
  parseCreateTopicBody,
  parsePublishBody,
  parseWsEnvelope,
  ok,
  error,
  formatValidationError,
};
