import http from 'k6/http';
import { check, sleep } from 'k6';
import encoding from 'k6/encoding';

export const options = {
  stages: [
    { duration: '15s', target: 20 },   // Aquecimento gradual e suave
    { duration: '30s', target: 50 },   // Carga moderada e estável
    { duration: '30s', target: 50 },   // Sustentação
    { duration: '10s', target: 0 },    // Encerramento
  ],
  // Aumenta o timeout HTTP global para 10s para evitar quebras por lentidão temporária
  thresholds: {
    http_req_failed: ['rate<0.05'],
    http_req_duration: ['p(95)<3000'], // Permite até 3 segundos no percentil 95
    checks: ['rate>0.95'],
  },
};

export default function () {
  const baseUrl = __ENV.MELICORE_BASE_URL || 'http://host.docker.internal:8080';
  const url = `${baseUrl}/api/v1/checkout`;
  const username = __ENV.MELICORE_DEMO_USERNAME || 'demo';
  const password = __ENV.MELICORE_DEMO_PASSWORD;
  if (!password) throw new Error('Defina MELICORE_DEMO_PASSWORD para o teste de carga.');
  const authorization = 'Basic ' + encoding.b64encode(`${username}:${password}`);
  const csrfResponse = http.get(`${baseUrl}/api/v1/csrf`, {
    headers: { Authorization: authorization },
  });
  if (csrfResponse.status !== 200) throw new Error(`Falha ao obter CSRF: HTTP ${csrfResponse.status}`);
  const csrf = csrfResponse.json();

  const payload = JSON.stringify({
    productId: 'PROD-MELI-01',
    quantity: 1,
    amount: 150.00
  });

  const params = {
    headers: {
      'Content-Type': 'application/json',
      Authorization: authorization,
      'Idempotency-Key': `IDEM-${__VU}-${__ITER}-${Date.now()}`,
      [csrf.headerName]: csrf.token,
    },
    timeout: '10s', // Força o k6 a esperar até 10 segundos pela resposta do servidor
  };

  const res = http.post(url, payload, params);

  check(res, {
    'status é 200 ou 202': (r) => r.status === 200 || r.status === 202,
    'resposta contém fallback ou sucesso': (r) => {
      if (!r.body) return false;
      return r.body.includes('SUCCESS') || r.body.includes('FALLBACK') || r.body.includes('processing');
    },
  });

  sleep(0.15); // Pausa ligeiramente maior para garantir estabilidade total
}