import http from 'k6/http';
import { check, sleep } from 'k6';

export const options = {
  stages: [
    { duration: '20s', target: 15 },
    { duration: '40s', target: 40 },
    { duration: '20s', target: 0 },
  ],
  thresholds: {
    http_req_duration: ['p(95)<400'],
    http_req_failed: ['rate<0.02'],
  },
};

const BASE_URL = __ENV.EVENTFLOW_URL || 'http://localhost:8080';

export default function () {
  const idemKey = `k6-order-${__VU}-${__ITER}`;
  const payload = JSON.stringify({
    eventType: 'order.created',
    source: 'k6-load-generator',
    idempotencyKey: idemKey,
    payload: {
      orderId: `ORD-${__VU}-${__ITER}`,
      customerId: `CUST-${__VU}`,
      customerEmail: `user${__VU}@loadtest.eventflow.io`,
      totalAmount: 149.99,
      currency: 'USD',
      items: [{ sku: 'SKU-LOAD-01', productName: 'Benchmark Item', quantity: 1, unitPrice: 149.99 }],
      simulateFailure: false,
    },
  });

  const headers = {
    'Content-Type': 'application/json',
    'Idempotency-Key': idemKey,
  };

  const publishRes = http.post(`${BASE_URL}/api/events`, payload, { headers });
  check(publishRes, {
    'publish accepted (202)': (r) => r.status === 202,
  });

  // Verify idempotency deduplication under load
  const dupRes = http.post(`${BASE_URL}/api/events`, payload, { headers });
  check(dupRes, {
    'duplicate suppressed (200)': (r) => r.status === 200,
  });

  const metricsRes = http.get(`${BASE_URL}/api/metrics/dashboard`);
  check(metricsRes, {
    'metrics 200 OK': (r) => r.status === 200,
  });

  sleep(0.2);
}
