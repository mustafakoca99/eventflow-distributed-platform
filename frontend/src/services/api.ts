import type {
  AuditLog,
  DashboardMetrics,
  DeadLetter,
  EventDetail,
  EventSummary,
  RoutingRule,
} from '../types/eventflow';

const API_BASE = (import.meta.env.VITE_API_BASE_URL as string | undefined) ?? '';

async function request<T>(path: string, init?: RequestInit): Promise<T> {
  const response = await fetch(`${API_BASE}${path}`, {
    headers: {
      'Content-Type': 'application/json',
      ...(init?.headers ?? {}),
    },
    ...init,
  });

  if (!response.ok) {
    const text = await response.text();
    throw new Error(text || `Request failed with status ${response.status}`);
  }

  return response.json() as Promise<T>;
}

export const eventFlowApi = {
  getMetrics: () => request<DashboardMetrics>('/api/metrics/dashboard'),
  getEvents: (status?: string) =>
    request<EventSummary[]>(`/api/events?take=60${status ? `&status=${encodeURIComponent(status)}` : ''}`),
  getEventDetail: (id: string) => request<EventDetail>(`/api/events/${id}`),
  getDeadLetters: () => request<DeadLetter[]>('/api/dead-letters?take=50'),
  getAuditLogs: () => request<AuditLog[]>('/api/audit-logs?take=100'),
  getRoutingRules: () => request<RoutingRule[]>('/api/routing-rules'),

  simulateOrder: (payload: {
    customerEmail: string;
    totalAmount: number;
    simulateFailure: boolean;
    failureStage?: string;
  }) =>
    request<{ eventId: string; correlationId: string; isDuplicate: boolean }>(
      '/api/events/simulate/ecommerce-order',
      {
        method: 'POST',
        body: JSON.stringify(payload),
      }
    ),

  publishCustomEvent: (payload: {
    eventType: string;
    source: string;
    idempotencyKey?: string;
    payload: unknown;
    maxRetries?: number;
  }) =>
    request<{ eventId: string; isDuplicate: boolean }>('/api/events', {
      method: 'POST',
      body: JSON.stringify(payload),
    }),

  replayDeadLetter: (id: string, reason: string) =>
    request<DeadLetter>(`/api/dead-letters/${id}/replay`, {
      method: 'POST',
      body: JSON.stringify({ replayedBy: 'dashboard-operator', reason, resetRetryCount: true }),
    }),

  discardDeadLetter: (id: string) =>
    request<DeadLetter>(`/api/dead-letters/${id}/discard?actor=dashboard-operator`, {
      method: 'POST',
    }),
};
