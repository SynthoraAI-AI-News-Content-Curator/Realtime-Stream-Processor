import http from 'k6/http';
import ws from 'k6/ws';
import { check, group, sleep } from 'k6';
import { Counter, Rate, Trend } from 'k6/metrics';

// Custom metrics
const articleProcessingTime = new Trend('article_processing_time');
const articleErrors = new Counter('article_errors');
const articleSuccessRate = new Rate('article_success_rate');
const wsConnectionTime = new Trend('ws_connection_time');
const wsMessageRate = new Rate('ws_message_received');

// Test configuration
export const options = {
  stages: [
    { duration: '2m', target: 50 },   // Ramp up to 50 users
    { duration: '5m', target: 50 },   // Stay at 50 users for 5 minutes
    { duration: '2m', target: 100 },  // Ramp up to 100 users
    { duration: '5m', target: 100 },  // Stay at 100 users for 5 minutes
    { duration: '2m', target: 200 },  // Spike to 200 users
    { duration: '5m', target: 200 },  // Stay at 200 users for 5 minutes
    { duration: '3m', target: 0 },    // Ramp down to 0 users
  ],
  thresholds: {
    http_req_duration: ['p(95)<500', 'p(99)<1000'], // 95% of requests must complete below 500ms, 99% below 1s
    http_req_failed: ['rate<0.01'],                  // Error rate must be below 1%
    article_success_rate: ['rate>0.99'],             // Success rate must be above 99%
    ws_connection_time: ['p(95)<1000'],              // WebSocket connection time below 1s
  },
};

const BASE_URL = __ENV.BASE_URL || 'http://localhost:8080';
const WS_URL = __ENV.WS_URL || 'ws://localhost:8080';
const AUTH_TOKEN = __ENV.AUTH_TOKEN || '';

// Headers with authentication
const authHeaders = {
  'Content-Type': 'application/json',
  'Authorization': `Bearer ${AUTH_TOKEN}`,
};

export default function () {
  group('Health Check', () => {
    const healthRes = http.get(`${BASE_URL}/health`);
    check(healthRes, {
      'health check status is 200': (r) => r.status === 200,
      'health check returns valid JSON': (r) => {
        try {
          const body = JSON.parse(r.body);
          return body.status !== undefined;
        } catch (e) {
          return false;
        }
      },
    });
  });

  group('List Articles', () => {
    const params = {
      headers: authHeaders,
      tags: { name: 'ListArticles' },
    };

    const listRes = http.get(`${BASE_URL}/api/v1/articles?limit=20&offset=0`, params);

    const success = check(listRes, {
      'list articles status is 200': (r) => r.status === 200,
      'list articles returns array': (r) => {
        try {
          const body = JSON.parse(r.body);
          return Array.isArray(body.articles);
        } catch (e) {
          return false;
        }
      },
      'response time < 500ms': (r) => r.timings.duration < 500,
    });

    articleSuccessRate.add(success);
    articleProcessingTime.add(listRes.timings.duration);

    if (!success) {
      articleErrors.add(1);
    }
  });

  group('Get Article by ID', () => {
    // First, get a list of articles to fetch a valid ID
    const listRes = http.get(`${BASE_URL}/api/v1/articles?limit=1`, { headers: authHeaders });

    if (listRes.status === 200) {
      try {
        const articles = JSON.parse(listRes.body).articles;
        if (articles && articles.length > 0) {
          const articleId = articles[0].id;
          const getRes = http.get(`${BASE_URL}/api/v1/articles/${articleId}`, { headers: authHeaders });

          check(getRes, {
            'get article status is 200': (r) => r.status === 200,
            'get article returns valid data': (r) => {
              try {
                const body = JSON.parse(r.body);
                return body.id === articleId;
              } catch (e) {
                return false;
              }
            },
          });
        }
      } catch (e) {
        console.error('Error parsing article list:', e);
      }
    }
  });

  group('Search Articles', () => {
    const searchQueries = ['politics', 'economy', 'technology', 'healthcare', 'government'];
    const query = searchQueries[Math.floor(Math.random() * searchQueries.length)];

    const searchRes = http.get(`${BASE_URL}/api/v1/articles?topic=${query}&limit=10`, { headers: authHeaders });

    check(searchRes, {
      'search status is 200': (r) => r.status === 200,
      'search returns results': (r) => {
        try {
          const body = JSON.parse(r.body);
          return body.articles !== undefined;
        } catch (e) {
          return false;
        }
      },
    });
  });

  group('GraphQL Query', () => {
    const graphqlQuery = {
      query: `
        query {
          articles(limit: 10) {
            edges {
              node {
                id
                title
                source
                publishedAt
              }
            }
            totalCount
          }
        }
      `,
    };

    const graphqlRes = http.post(
      `${BASE_URL}/graphql`,
      JSON.stringify(graphqlQuery),
      { headers: authHeaders }
    );

    check(graphqlRes, {
      'graphql status is 200': (r) => r.status === 200,
      'graphql returns data': (r) => {
        try {
          const body = JSON.parse(r.body);
          return body.data !== undefined;
        } catch (e) {
          return false;
        }
      },
    });
  });

  group('Metrics Endpoint', () => {
    const metricsRes = http.get(`${BASE_URL}/metrics`);
    check(metricsRes, {
      'metrics endpoint accessible': (r) => r.status === 200,
      'metrics in Prometheus format': (r) => r.body.includes('articles_processed_total'),
    });
  });

  // WebSocket load test (run for a subset of users)
  if (__VU % 5 === 0) {
    group('WebSocket Connection', () => {
      const wsStart = new Date();
      const url = `${WS_URL}/ws`;

      const res = ws.connect(url, { headers: authHeaders }, function (socket) {
        wsConnectionTime.add(new Date() - wsStart);

        socket.on('open', () => {
          // Subscribe to topics
          socket.send(JSON.stringify({
            type: 'subscribe',
            topics: ['politics', 'economy'],
          }));
        });

        socket.on('message', (data) => {
          wsMessageRate.add(1);
          try {
            const message = JSON.parse(data);
            check(message, {
              'ws message has valid structure': (m) => m.type !== undefined,
            });
          } catch (e) {
            console.error('Invalid WebSocket message:', e);
          }
        });

        socket.on('error', (e) => {
          console.error('WebSocket error:', e);
        });

        // Keep connection open for 10 seconds
        socket.setTimeout(() => {
          socket.close();
        }, 10000);
      });

      check(res, {
        'ws connection successful': (r) => r && r.status === 101,
      });
    });
  }

  sleep(Math.random() * 3 + 1); // Random sleep between 1-4 seconds
}

export function handleSummary(data) {
  return {
    'summary.json': JSON.stringify(data, null, 2),
    stdout: textSummary(data, { indent: ' ', enableColors: true }),
  };
}

function textSummary(data, options) {
  const indent = options.indent || '';
  const colors = options.enableColors;

  let summary = '\n' + indent + '📊 Load Test Summary\n';
  summary += indent + '==================\n\n';

  // Request statistics
  summary += indent + '🔵 HTTP Requests:\n';
  summary += indent + `  Total Requests: ${data.metrics.http_reqs.values.count}\n`;
  summary += indent + `  Failed Requests: ${data.metrics.http_req_failed.values.passes}\n`;
  summary += indent + `  Request Rate: ${data.metrics.http_reqs.values.rate.toFixed(2)}/s\n`;
  summary += indent + `  Average Duration: ${data.metrics.http_req_duration.values.avg.toFixed(2)}ms\n`;
  summary += indent + `  P95 Duration: ${data.metrics.http_req_duration.values['p(95)'].toFixed(2)}ms\n`;
  summary += indent + `  P99 Duration: ${data.metrics.http_req_duration.values['p(99)'].toFixed(2)}ms\n\n`;

  // Custom metrics
  if (data.metrics.article_success_rate) {
    summary += indent + '📈 Article Processing:\n';
    summary += indent + `  Success Rate: ${(data.metrics.article_success_rate.values.rate * 100).toFixed(2)}%\n`;
    summary += indent + `  Average Processing Time: ${data.metrics.article_processing_time.values.avg.toFixed(2)}ms\n`;
    summary += indent + `  Errors: ${data.metrics.article_errors.values.count}\n\n`;
  }

  // WebSocket metrics
  if (data.metrics.ws_connection_time) {
    summary += indent + '🔌 WebSocket:\n';
    summary += indent + `  Average Connection Time: ${data.metrics.ws_connection_time.values.avg.toFixed(2)}ms\n`;
    summary += indent + `  Messages Received: ${data.metrics.ws_message_received.values.count}\n\n`;
  }

  // Virtual Users
  summary += indent + '👥 Virtual Users:\n';
  summary += indent + `  Peak VUs: ${data.metrics.vus_max.values.max}\n`;
  summary += indent + `  Average VUs: ${data.metrics.vus.values.value}\n\n`;

  return summary;
}
