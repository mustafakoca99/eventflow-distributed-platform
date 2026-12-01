import { useCallback, useEffect, useState } from 'react';
import {
  Activity,
  AlertTriangle,
  CheckCircle2,
  Clock,
  GitBranch,
  Layers,
  Play,
  RefreshCw,
  RotateCcw,
  ScrollText,
  Send,
  ShieldAlert,
  Trash2,
  Zap,
} from 'lucide-react';
import {
  Area,
  AreaChart,
  CartesianGrid,
  ResponsiveContainer,
  Tooltip,
  XAxis,
  YAxis,
} from 'recharts';
import { eventFlowApi } from './services/api';
import { createEventStreamConnection } from './services/signalr';
import type {
  AuditLog,
  DashboardMetrics,
  DeadLetter,
  EventSummary,
  RealtimeNotification,
  RoutingRule,
} from './types/eventflow';

type TabKey = 'overview' | 'events' | 'dlq' | 'routing' | 'audit';

export default function App() {
  const [activeTab, setActiveTab] = useState<TabKey>('overview');
  const [connectionState, setConnectionState] = useState<'connected' | 'reconnecting' | 'disconnected'>('disconnected');

  const [metrics, setMetrics] = useState<DashboardMetrics | null>(null);
  const [events, setEvents] = useState<EventSummary[]>([]);
  const [deadLetters, setDeadLetters] = useState<DeadLetter[]>([]);
  const [routingRules, setRoutingRules] = useState<RoutingRule[]>([]);
  const [auditLogs, setAuditLogs] = useState<AuditLog[]>([]);
  const [liveStream, setLiveStream] = useState<RealtimeNotification[]>([]);

  const [loading, setLoading] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const [statusFilter, setStatusFilter] = useState('');

  // E-commerce simulator form state
  const [customerEmail, setCustomerEmail] = useState('buyer@acme-commerce.io');
  const [totalAmount, setTotalAmount] = useState(349.9);
  const [simulateFailure, setSimulateFailure] = useState(false);
  const [failureStage, setFailureStage] = useState('payment');
  const [publishing, setPublishing] = useState(false);

  const loadAll = useCallback(async () => {
    setLoading(true);
    try {
      const [m, e, dlq, rules, audits] = await Promise.all([
        eventFlowApi.getMetrics(),
        eventFlowApi.getEvents(statusFilter || undefined),
        eventFlowApi.getDeadLetters(),
        eventFlowApi.getRoutingRules(),
        eventFlowApi.getAuditLogs(),
      ]);
      setMetrics(m);
      setEvents(e);
      setDeadLetters(dlq);
      setRoutingRules(rules);
      setAuditLogs(audits);
      setError(null);
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Unable to reach EventFlow API');
    } finally {
      setLoading(false);
    }
  }, [statusFilter]);

  useEffect(() => {
    void loadAll();
  }, [loadAll]);

  useEffect(() => {
    const connection = createEventStreamConnection(
      (notification) => {
        setLiveStream((prev) => [notification, ...prev].slice(0, 40));
        void loadAll();
      },
      setConnectionState
    );

    connection
      .start()
      .then(() => setConnectionState('connected'))
      .catch(() => setConnectionState('disconnected'));

    return () => {
      void connection.stop();
    };
  }, [loadAll]);

  const handleSimulateOrder = async () => {
    setPublishing(true);
    try {
      await eventFlowApi.simulateOrder({
        customerEmail,
        totalAmount,
        simulateFailure,
        failureStage: simulateFailure ? failureStage : undefined,
      });
      await loadAll();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to publish simulated order');
    } finally {
      setPublishing(false);
    }
  };

  const handleReplayDlq = async (id: string) => {
    try {
      await eventFlowApi.replayDeadLetter(id, 'Replayed via EventFlow Operations Dashboard');
      await loadAll();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to replay DLQ message');
    }
  };

  const handleDiscardDlq = async (id: string) => {
    try {
      await eventFlowApi.discardDeadLetter(id);
      await loadAll();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Failed to discard DLQ message');
    }
  };

  const formatTime = (iso?: string | null) =>
    iso ? new Date(iso).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : '—';

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="brand">
          <div className="brand-icon">
            <Zap size={22} />
          </div>
          <div>
            <h1>EventFlow Platform</h1>
            <p>Distributed Event-Driven Automation · RabbitMQ · Outbox · SignalR · OpenTelemetry</p>
          </div>
        </div>
        <div className="topbar-actions">
          <span className="signalr-pill">
            <span className={`dot ${connectionState}`} />
            SignalR: {connectionState}
          </span>
          <button className="btn btn-ghost" onClick={() => void loadAll()} disabled={loading}>
            <RefreshCw size={15} /> Refresh
          </button>
        </div>
      </header>

      {error && (
        <div className="error-banner">
          <strong>API Notice:</strong> {error}
        </div>
      )}

      <nav className="tabs">
        <button className={`tab-btn ${activeTab === 'overview' ? 'active' : ''}`} onClick={() => setActiveTab('overview')}>
          <Activity size={16} /> Overview &amp; Live Flow
        </button>
        <button className={`tab-btn ${activeTab === 'events' ? 'active' : ''}`} onClick={() => setActiveTab('events')}>
          <Layers size={16} /> Events ({events.length})
        </button>
        <button className={`tab-btn ${activeTab === 'dlq' ? 'active' : ''}`} onClick={() => setActiveTab('dlq')}>
          <ShieldAlert size={16} /> Dead Letter Queue ({metrics?.activeDeadLetters ?? 0})
        </button>
        <button className={`tab-btn ${activeTab === 'routing' ? 'active' : ''}`} onClick={() => setActiveTab('routing')}>
          <GitBranch size={16} /> Routing Rules ({routingRules.length})
        </button>
        <button className={`tab-btn ${activeTab === 'audit' ? 'active' : ''}`} onClick={() => setActiveTab('audit')}>
          <ScrollText size={16} /> Audit Trail ({auditLogs.length})
        </button>
      </nav>

      {/* KPI Row */}
      <section className="kpi-grid">
        <div className="kpi-card">
          <div className="kpi-header">
            <span>Total Events (24h)</span>
            <Activity size={17} color="#38bdf8" />
          </div>
          <div className="kpi-value">{metrics?.totalEvents ?? 0}</div>
          <div className="kpi-sub">Outbox pending: {metrics?.pendingOutboxCount ?? 0}</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span>Processed</span>
            <CheckCircle2 size={17} color="#22c55e" />
          </div>
          <div className="kpi-value">{metrics?.processedEvents ?? 0}</div>
          <div className="kpi-sub">Avg latency: {metrics?.averageProcessingTimeMs ?? 0} ms</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span>Retrying (Backoff)</span>
            <Clock size={17} color="#f59e0b" />
          </div>
          <div className="kpi-value">{metrics?.retryingEvents ?? 0}</div>
          <div className="kpi-sub">Exponential backoff + jitter</div>
        </div>

        <div className="kpi-card">
          <div className="kpi-header">
            <span>Dead Lettered / Failure Rate</span>
            <AlertTriangle size={17} color="#ef4444" />
          </div>
          <div className="kpi-value">
            {metrics?.activeDeadLetters ?? 0}{' '}
            <span style={{ fontSize: '0.95rem', color: '#94a3b8' }}>({metrics?.failureRatePercent ?? 0}%)</span>
          </div>
          <div className="kpi-sub">Replayable from DLQ console</div>
        </div>
      </section>

      {activeTab === 'overview' && (
        <>
          {/* E-Commerce Simulator */}
          <section className="card" style={{ marginBottom: 24 }}>
            <div className="card-title">
              <h2>
                <Send size={18} color="#38bdf8" /> E-Commerce Order Event Simulator
              </h2>
              <span style={{ fontSize: '0.78rem', color: '#94a3b8' }}>
                OrderCreated -&gt; Inventory Reserve -&gt; PaymentWorker -&gt; NotificationWorker
              </span>
            </div>
            <div className="form-grid">
              <div className="field">
                <label>Customer Email</label>
                <input value={customerEmail} onChange={(e) => setCustomerEmail(e.target.value)} />
              </div>
              <div className="field">
                <label>Order Amount (USD)</label>
                <input
                  type="number"
                  step="0.01"
                  value={totalAmount}
                  onChange={(e) => setTotalAmount(Number(e.target.value))}
                />
              </div>
              <div className="field">
                <label>Fault Injection (Test Retry + DLQ)</label>
                <select
                  value={simulateFailure ? failureStage : 'none'}
                  onChange={(e) => {
                    if (e.target.value === 'none') {
                      setSimulateFailure(false);
                    } else {
                      setSimulateFailure(true);
                      setFailureStage(e.target.value);
                    }
                  }}
                >
                  <option value="none">Healthy Flow (No Failure)</option>
                  <option value="order">Fail at OrderWorker (Inventory)</option>
                  <option value="payment">Fail at PaymentWorker (Gateway 503)</option>
                  <option value="notification">Fail at NotificationWorker (SMTP)</option>
                </select>
              </div>
              <div className="field" style={{ display: 'flex', alignItems: 'flex-end' }}>
                <button className="btn btn-primary" style={{ width: '100%', justifyContent: 'center' }} onClick={() => void handleSimulateOrder()} disabled={publishing}>
                  <Play size={15} /> {publishing ? 'Publishing...' : 'Trigger Order Event'}
                </button>
              </div>
            </div>
          </section>

          <section className="grid-2">
            {/* Throughput Chart */}
            <div className="card">
              <div className="card-title">
                <h2>
                  <Activity size={17} color="#38bdf8" /> Event Throughput (Last 60 min)
                </h2>
              </div>
              <div style={{ width: '100%', height: 290 }}>
                <ResponsiveContainer>
                  <AreaChart data={metrics?.throughputTimeline ?? []}>
                    <defs>
                      <linearGradient id="okGrad" x1="0" y1="0" x2="0" y2="1">
                        <stop offset="5%" stopColor="#22c55e" stopOpacity={0.45} />
                        <stop offset="95%" stopColor="#22c55e" stopOpacity={0} />
                      </linearGradient>
                      <linearGradient id="failGrad" x1="0" y1="0" x2="0" y2="1">
                        <stop offset="5%" stopColor="#ef4444" stopOpacity={0.45} />
                        <stop offset="95%" stopColor="#ef4444" stopOpacity={0} />
                      </linearGradient>
                    </defs>
                    <CartesianGrid strokeDasharray="3 3" stroke="#1f2a40" />
                    <XAxis dataKey="bucket" stroke="#64748b" fontSize={12} />
                    <YAxis stroke="#64748b" fontSize={12} allowDecimals={false} />
                    <Tooltip
                      contentStyle={{ background: '#0f172a', border: '1px solid #334155', borderRadius: 10 }}
                    />
                    <Area type="monotone" dataKey="succeeded" name="Succeeded" stroke="#22c55e" fill="url(#okGrad)" />
                    <Area type="monotone" dataKey="failed" name="Retrying / Failed" stroke="#ef4444" fill="url(#failGrad)" />
                  </AreaChart>
                </ResponsiveContainer>
              </div>
            </div>

            {/* Live SignalR Feed */}
            <div className="card">
              <div className="card-title">
                <h2>
                  <Zap size={17} color="#f59e0b" /> Real-Time SignalR Stream
                </h2>
                <span style={{ fontSize: '0.75rem', color: '#94a3b8' }}>{liveStream.length} updates</span>
              </div>
              {liveStream.length === 0 ? (
                <div className="empty-state">
                  Trigger an order event above to watch live pipeline updates stream over SignalR.
                </div>
              ) : (
                <div className="stream-list">
                  {liveStream.map((item, idx) => (
                    <div className="stream-item" key={`${item.eventId}-${idx}`}>
                      <div className="stream-item-head">
                        <span className="mono" style={{ color: '#38bdf8' }}>
                          {item.eventType} · {item.stage}
                        </span>
                        <span className={`badge badge-${item.status}`}>{item.status}</span>
                      </div>
                      <div style={{ color: '#cbd5e1', marginBottom: 4 }}>{item.message}</div>
                      <div className="mono" style={{ color: '#64748b', fontSize: '0.72rem' }}>
                        corr:{item.correlationId.slice(0, 14)} · {formatTime(item.timestampUtc)}
                      </div>
                    </div>
                  ))}
                </div>
              )}
            </div>
          </section>
        </>
      )}

      {activeTab === 'events' && (
        <section className="card">
          <div className="card-title">
            <h2>
              <Layers size={18} color="#38bdf8" /> Event Processing History
            </h2>
            <select
              value={statusFilter}
              onChange={(e) => setStatusFilter(e.target.value)}
              style={{
                background: '#0b1120',
                color: '#e2e8f0',
                border: '1px solid #1f2a40',
                borderRadius: 8,
                padding: '6px 10px',
                fontSize: '0.82rem',
              }}
            >
              <option value="">All Statuses</option>
              <option value="Pending">Pending</option>
              <option value="Queued">Queued</option>
              <option value="Processing">Processing</option>
              <option value="Processed">Processed</option>
              <option value="Retrying">Retrying</option>
              <option value="DeadLettered">DeadLettered</option>
            </select>
          </div>
          {events.length === 0 ? (
            <div className="empty-state">No events recorded yet.</div>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Event Type</th>
                    <th>Source</th>
                    <th>Routing Key</th>
                    <th>Status</th>
                    <th>Retries</th>
                    <th>Correlation ID</th>
                    <th>Occurred</th>
                  </tr>
                </thead>
                <tbody>
                  {events.map((ev) => (
                    <tr key={ev.id}>
                      <td className="mono">{ev.eventType}</td>
                      <td>{ev.source}</td>
                      <td className="mono" style={{ color: '#94a3b8' }}>{ev.routingKey}</td>
                      <td><span className={`badge badge-${ev.status}`}>{ev.status}</span></td>
                      <td>{ev.retryCount} / {ev.maxRetries}</td>
                      <td className="mono">{ev.correlationId.slice(0, 16)}</td>
                      <td>{formatTime(ev.occurredAtUtc)}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}

      {activeTab === 'dlq' && (
        <section className="card">
          <div className="card-title">
            <h2>
              <ShieldAlert size={18} color="#ef4444" /> Dead Letter Queue Management &amp; Replay
            </h2>
          </div>
          {deadLetters.length === 0 ? (
            <div className="empty-state">Dead Letter Queue is clean — no failed messages pending replay.</div>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Event Type</th>
                    <th>Consumer</th>
                    <th>Error Reason</th>
                    <th>Failures</th>
                    <th>Status</th>
                    <th>Failed At</th>
                    <th>Actions</th>
                  </tr>
                </thead>
                <tbody>
                  {deadLetters.map((dlq) => (
                    <tr key={dlq.id}>
                      <td className="mono">{dlq.eventType}</td>
                      <td>{dlq.consumerName}</td>
                      <td style={{ maxWidth: 320, color: '#fca5a5' }}>{dlq.errorMessage}</td>
                      <td>{dlq.failureCount}</td>
                      <td><span className={`badge badge-${dlq.status}`}>{dlq.status}</span></td>
                      <td>{formatTime(dlq.failedAtUtc)}</td>
                      <td>
                        {dlq.status === 'Active' ? (
                          <div style={{ display: 'flex', gap: 8 }}>
                            <button className="btn btn-success" onClick={() => void handleReplayDlq(dlq.id)}>
                              <RotateCcw size={14} /> Replay
                            </button>
                            <button className="btn btn-danger" onClick={() => void handleDiscardDlq(dlq.id)}>
                              <Trash2 size={14} /> Discard
                            </button>
                          </div>
                        ) : (
                          <span style={{ color: '#64748b', fontSize: '0.78rem' }}>
                            {dlq.status} by {dlq.replayedBy ?? 'system'}
                          </span>
                        )}
                      </td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}

      {activeTab === 'routing' && (
        <section className="card">
          <div className="card-title">
            <h2>
              <GitBranch size={18} color="#a855f7" /> Active Event Routing Rules
            </h2>
          </div>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Priority</th>
                  <th>Rule Name</th>
                  <th>Event Pattern</th>
                  <th>Exchange</th>
                  <th>Routing Key</th>
                  <th>Target Consumer</th>
                </tr>
              </thead>
              <tbody>
                {routingRules.map((rule) => (
                  <tr key={rule.id}>
                    <td>{rule.priority}</td>
                    <td>{rule.name}</td>
                    <td className="mono" style={{ color: '#38bdf8' }}>{rule.eventTypePattern}</td>
                    <td className="mono">{rule.targetExchange}</td>
                    <td className="mono">{rule.targetRoutingKey}</td>
                    <td>{rule.targetConsumer}</td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>
      )}

      {activeTab === 'audit' && (
        <section className="card">
          <div className="card-title">
            <h2>
              <ScrollText size={18} color="#22c55e" /> Immutable Audit Log
            </h2>
          </div>
          {auditLogs.length === 0 ? (
            <div className="empty-state">No audit logs captured yet.</div>
          ) : (
            <div className="table-wrap">
              <table>
                <thead>
                  <tr>
                    <th>Timestamp</th>
                    <th>Action</th>
                    <th>Actor</th>
                    <th>Severity</th>
                    <th>Details</th>
                  </tr>
                </thead>
                <tbody>
                  {auditLogs.map((log) => (
                    <tr key={log.id}>
                      <td>{formatTime(log.createdAtUtc)}</td>
                      <td className="mono">{log.action}</td>
                      <td>{log.actor}</td>
                      <td><span className={`badge badge-${log.severity}`}>{log.severity}</span></td>
                      <td>{log.details}</td>
                    </tr>
                  ))}
                </tbody>
              </table>
            </div>
          )}
        </section>
      )}
    </div>
  );
}
