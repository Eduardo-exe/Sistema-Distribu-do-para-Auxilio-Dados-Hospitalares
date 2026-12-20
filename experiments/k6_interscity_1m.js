import http from 'k6/http';
import { check } from 'k6';

export const options = {
  scenarios: {
    ingest_1m: {
      executor: 'shared-iterations',
      vus: 100,
      iterations: 1000000,
      maxDuration: '10m',
    },
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const payload = JSON.stringify({
  paciente_id: 1001,
  frequencia_cardiaca: 92,
  spo2: 97,
  pressao_sistolica: 120,
  pressao_diastolica: 80,
  temperatura: 36.7,
  deteccao_queda: 'No',
  doenca_prevista: 'Normal',
  precisao_dados: 98,
  alerta_freq_cardiaca: 'NORMAL',
  alerta_spo2: 'NORMAL',
  alerta_pressao: 'NORMAL',
  alerta_temperatura: 'NORMAL',
});
const params = { headers: { 'Content-Type': 'application/json' } };

export default function () {
  const res = http.post(`${BASE_URL}/dados`, payload, params);
  check(res, { 'status 200/201': (r) => r.status === 200 || r.status === 201 });
}
