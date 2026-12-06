import http from 'k6/http';
import { check, sleep } from 'k6';
import { Trend, Rate, Counter } from 'k6/metrics';

// Custom Metrics for TÜBİTAK Benchmark Matrix
export const failureRate = new Rate('failed_requests');
export const successCounter = new Counter('successful_transactions');
export const latencyTrend = new Trend('custom_latency');

export const options = {
    scenarios: {
        high_contention_benchmark: {
            executor: 'constant-vus',
            vus: __ENV.VUS ? parseInt(__ENV.VUS) : 100, // 100, 500, 1000
            duration: __ENV.DURATION || '30s',
        },
    },
    thresholds: {
        http_req_duration: ['p(95)<200'], // TÜBİTAK KPI: p95 < 200ms
        failed_requests: ['rate<0.05'],    // Less than 5% failure
    },
};

const BASE_URL = __ENV.API_URL || 'http://localhost:8081/api/wallets';
const STRATEGY = __ENV.STRATEGY || 'pessimistic'; // 'optimistic', 'pessimistic', 'redis'
const TARGET_USER = 'target-account-high-contention';

export default function () {
    const url = `${BASE_URL}/${TARGET_USER}/deduct/${STRATEGY}?amount=1.00`;
    const params = {
        headers: { 'Content-Type': 'application/json' },
    };

    const res = http.post(url, null, params);

    const isSuccess = check(res, {
        'status is 200': (r) => r.status === 200,
    });

    if (isSuccess) {
        successCounter.add(1);
        failureRate.add(0);
    } else {
        failureRate.add(1);
    }

    latencyTrend.add(res.timings.duration);
    sleep(0.01);
}
