import http from 'k6/http';
import { check, sleep } from 'k6';

const PRODUCER_URL = __ENV.PRODUCER_URL || 'http://localhost:18082';
const CONSUMER_URL = __ENV.CONSUMER_URL || 'http://localhost:18080';

export const options = {
  vus: 10,
  duration: '30s',
  thresholds: {
    http_req_failed: ['rate<0.01'],
    http_req_duration: ['p(95)<500'],
    checks: ['rate>0.99'],
  },
};

export default function () {
  const payload = JSON.stringify({
    event_type: 'PRODUCT_RECEIVED',
    event_id: `load-${__VU}-${__ITER}-${Date.now()}`,
    product_id: `SKU-LOAD-${__VU}`,
    zone_id: 'ZONE-A',
    quantity: 1,
  });

  const publish = http.post(`${PRODUCER_URL}/events`, payload, {
    headers: { 'Content-Type': 'application/json' },
  });
  check(publish, { 'publish status 201': (r) => r.status === 201 });

  const health = http.get(`${CONSUMER_URL}/health`);
  check(health, { 'consumer health 200': (r) => r.status === 200 });

  sleep(0.1);
}
