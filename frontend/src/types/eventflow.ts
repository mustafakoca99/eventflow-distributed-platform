export interface EventSummary {
  id: string;
  eventType: string;
  source: string;
  correlationId: string;
  idempotencyKey: string;
  routingKey: string;
  status: string;
  retryCount: number;
  maxRetries: number;
  lastError?: string | null;
  occurredAtUtc: string;
  processedAtUtc?: string | null;
}

export interface AuditLog {
  id: string;
  eventId?: string | null;
  correlationId: string;
  action: string;
  actor: string;
  details: string;
  severity: string;
  createdAtUtc: string;
}

export interface EventDetail extends EventSummary {
  causationId?: string | null;
  schemaVersion: string;
  payloadJson: string;
  headersJson: string;
  publishedAtUtc?: string | null;
  auditTrail: AuditLog[];
}

export interface DeadLetter {
  id: string;
  originalEventId: string;
  eventType: string;
  source: string;
  routingKey: string;
  consumerName: string;
  payloadJson: string;
  errorMessage: string;
  stackTrace?: string | null;
  failureCount: number;
  status: string;
  failedAtUtc: string;
  replayedAtUtc?: string | null;
  replayedBy?: string | null;
}

export interface RoutingRule {
  id: string;
  name: string;
  eventTypePattern: string;
  targetExchange: string;
  targetRoutingKey: string;
  targetConsumer: string;
  priority: number;
  isEnabled: boolean;
  createdAtUtc: string;
}

export interface DashboardMetrics {
  totalEvents: number;
  processedEvents: number;
  failedEvents: number;
  retryingEvents: number;
  pendingOutboxCount: number;
  activeDeadLetters: number;
  failureRatePercent: number;
  averageProcessingTimeMs: number;
  statusBreakdown: { status: string; count: number }[];
  throughputTimeline: { bucket: string; total: number; succeeded: number; failed: number }[];
}

export interface RealtimeNotification {
  eventId: string;
  eventType: string;
  source: string;
  correlationId: string;
  status: string;
  stage: string;
  message: string;
  retryCount: number;
  timestampUtc: string;
}
