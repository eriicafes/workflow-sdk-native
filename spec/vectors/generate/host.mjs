// Splits a delivery's start into the message that describes its host and the
// `DeliveryStart` made on it, as a delivery vector holds them.
const HOST_FIELDS = ['environment', 'capabilities', 'specVersion', 'minSpecVersion', 'methods', 'maxQueueDelayMs', 'store', 'registry'];

export function onHost(fields) {
  const host = {}, start = {};
  for (const [key, value] of Object.entries(fields)) (HOST_FIELDS.includes(key) ? host : start)[key] = value;
  return { host, start };
}
