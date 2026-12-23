// 한계 측정 시나리오 (compose.yaml의 k6 서비스가 실행). docs/evidence/capacity2.js와 같은 시나리오이고
// 기본 주소만 컨테이너 네트워크의 flow로 바꿨다.
//  - 요청 URL에 사용자 번호가 들어가 요청마다 시계열이 늘어나는 것을 막으려고 name 태그를 고정하고 url 태그는 수집하지 않는다.
//  - 응답 본문은 버린다(상태 코드만 사용).
import http from 'k6/http';
import { check } from 'k6';

const BASE = __ENV.BASE || 'http://flow:9010';
const STAGE_SECONDS = 20;
const GAP_SECONDS = 5;
const LEVELS = [100, 300, 500, 1000, 2000];

const scenarios = {};
const thresholds = {};
LEVELS.forEach((vus, i) => {
  const name = `s${vus}`;
  scenarios[name] = {
    executor: 'constant-vus',
    vus: vus,
    duration: `${STAGE_SECONDS}s`,
    startTime: `${i * (STAGE_SECONDS + GAP_SECONDS)}s`,
    gracefulStop: '2s',
  };
  thresholds[`http_req_duration{scenario:${name}}`] = ['p(95)<999999'];
  thresholds[`http_req_failed{scenario:${name}}`] = ['rate<=1'];
  thresholds[`http_reqs{scenario:${name}}`] = ['count>=0'];
});

export const options = {
  scenarios,
  thresholds,
  discardResponseBodies: true,
  systemTags: ['status', 'method', 'name', 'scenario', 'check', 'error', 'error_code', 'expected_response'],
};

export default function () {
  const userId = __VU * 100000 + __ITER;
  const reg = http.post(`${BASE}/api/v1/queue?user_id=${userId}`, null, { tags: { name: 'register' } });
  const rank = http.get(`${BASE}/api/v1/queue/rank?user_id=${userId}`, { tags: { name: 'rank' } });
  check(reg, { 'register 200': (r) => r.status === 200 });
  check(rank, { 'rank 200': (r) => r.status === 200 });
}
