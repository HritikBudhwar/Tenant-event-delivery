import client from 'prom-client';

// Per-process Prometheus metrics. Labels stay low-cardinality (tenant, endpoint),
// never partition keys. Cross-replica truth for the dashboard comes from Postgres;
// these are for alerting and graphs.
export const registry = new client.Registry();
client.collectDefaultMetrics({ register: registry });

const make = (Type, cfg) => new Type({ ...cfg, registers: [registry] });

export const metrics = {
  eventsAccepted: make(client.Counter, {
    name: 'relay_events_accepted_total',
    help: 'Events accepted by the API',
    labelNames: ['tenant'],
  }),
  deliveries: make(client.Counter, {
    name: 'relay_delivery_attempts_total',
    help: 'Delivery attempts by outcome (delivered|failed|rate_limited|dead_lettered|released|lease_lost)',
    labelNames: ['tenant', 'outcome'],
  }),
  attemptSeconds: make(client.Histogram, {
    name: 'relay_delivery_attempt_seconds',
    help: 'Partner HTTP response time',
    labelNames: ['tenant'],
    buckets: [0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 15],
  }),
  acceptToDelivery: make(client.Histogram, {
    name: 'relay_accept_to_delivery_seconds',
    help: 'Time from API accept to successful delivery',
    labelNames: ['tenant'],
    buckets: [0.05, 0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 300],
  }),
  inFlight: make(client.Gauge, {
    name: 'relay_inflight_deliveries',
    help: 'Deliveries currently in flight on this worker',
    labelNames: ['tenant'],
  }),
  circuitTransitions: make(client.Counter, {
    name: 'relay_circuit_transitions_total',
    help: 'Circuit breaker state changes',
    labelNames: ['endpoint', 'to'],
  }),
};
