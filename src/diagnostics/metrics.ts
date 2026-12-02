/**
 * Low-cardinality metrics interface and in-memory registry.
 * High-cardinality IDs (requestId, operationId, eventId, traceId) are stripped from metric labels.
 */

export type BusMetricName =
  | 'bus_request_duration_seconds'
  | 'bus_retry_total'
  | 'bus_connections_active'
  | 'bus_reconnect_total'
  | 'bus_resync_total'
  | 'bus_queue_bytes'
  | 'bus_event_lag_seconds'
  | 'bus_operation_unknown_total'
  | 'bus_idempotency_conflict_total'
  | 'bus_terminal_gap_total'
  | 'bus_fallback_total'
  | 'view_fatal_abort_total';

export type MetricLabels = Record<string, string>;

export interface BusMetrics {
  incCounter(name: BusMetricName, labels?: MetricLabels, value?: number): void;
  setGauge(name: BusMetricName, value: number, labels?: MetricLabels): void;
  observeHistogram(name: BusMetricName, value: number, labels?: MetricLabels): void;
}

const ALLOWED_LABEL_KEYS = new Set([
  'transport',
  'reason',
  'module',
  'kind',
  'outcome',
  'code',
  'plane',
  'state',
]);

export function filterLowCardinalityLabels(labels?: MetricLabels): MetricLabels {
  if (!labels) return {};
  const filtered: MetricLabels = {};
  for (const [k, v] of Object.entries(labels)) {
    if (ALLOWED_LABEL_KEYS.has(k)) {
      filtered[k] = v;
    }
  }
  return filtered;
}

function serializeKey(name: string, labels: MetricLabels): string {
  const entries = Object.entries(labels).sort(([a], [b]) => a.localeCompare(b));
  if (entries.length === 0) return name;
  return `${name}{${entries.map(([k, v]) => `${k}=${v}`).join(',')}}`;
}

export class InMemoryBusMetrics implements BusMetrics {
  readonly counters = new Map<string, number>();
  readonly gauges = new Map<string, number>();
  readonly histograms = new Map<string, number[]>();

  incCounter(name: BusMetricName, labels?: MetricLabels, value = 1): void {
    const key = serializeKey(name, filterLowCardinalityLabels(labels));
    this.counters.set(key, (this.counters.get(key) ?? 0) + value);
  }

  setGauge(name: BusMetricName, value: number, labels?: MetricLabels): void {
    const key = serializeKey(name, filterLowCardinalityLabels(labels));
    this.gauges.set(key, value);
  }

  observeHistogram(name: BusMetricName, value: number, labels?: MetricLabels): void {
    const key = serializeKey(name, filterLowCardinalityLabels(labels));
    const list = this.histograms.get(key) ?? [];
    list.push(value);
    this.histograms.set(key, list);
  }

  getCounter(name: BusMetricName, labels?: MetricLabels): number {
    return this.counters.get(serializeKey(name, filterLowCardinalityLabels(labels))) ?? 0;
  }

  getGauge(name: BusMetricName, labels?: MetricLabels): number {
    return this.gauges.get(serializeKey(name, filterLowCardinalityLabels(labels))) ?? 0;
  }

  getHistogram(name: BusMetricName, labels?: MetricLabels): number[] {
    return this.histograms.get(serializeKey(name, filterLowCardinalityLabels(labels))) ?? [];
  }
}

export const noopMetrics: BusMetrics = {
  incCounter() {},
  setGauge() {},
  observeHistogram() {},
};
