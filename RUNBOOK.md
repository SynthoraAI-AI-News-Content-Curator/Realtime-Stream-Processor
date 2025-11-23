# Production Runbook - Realtime Stream Processor

## Table of Contents
1. [Architecture Overview](#architecture-overview)
2. [Deployment](#deployment)
3. [Monitoring & Alerts](#monitoring--alerts)
4. [Common Operations](#common-operations)
5. [Troubleshooting](#troubleshooting)
6. [Disaster Recovery](#disaster-recovery)
7. [Performance Tuning](#performance-tuning)
8. [Security](#security)

---

## Architecture Overview

### Components
- **Stream Processor**: Main Go application (3 replicas)
- **MongoDB**: Document database for article storage
- **Redis**: Caching and message streaming
- **Kafka** (optional): High-throughput message broker
- **Prometheus**: Metrics collection
- **Grafana**: Metrics visualization
- **Jaeger**: Distributed tracing

### Data Flow
```
Sources → Stream Broker → Processor → AI Analysis → Database → WebSocket/API → Clients
```

### Health Checks
- **Liveness**: `/health` - Checks if service is running
- **Readiness**: `/ready` - Checks if service can accept traffic
- **Dependencies**: MongoDB, Redis, Kafka connectivity

---

## Deployment

### Prerequisites
- Kubernetes cluster (1.24+)
- kubectl configured
- Docker registry access
- Secrets configured

### Standard Deployment

```bash
# Apply configurations
kubectl apply -f k8s/namespace.yaml
kubectl apply -f k8s/configmap.yaml
kubectl apply -f k8s/secrets.yaml

# Deploy application
kubectl apply -f k8s/deployment.yaml

# Verify deployment
kubectl get pods -n stream-processor
kubectl logs -f -n stream-processor deployment/stream-processor
```

### Rolling Update

```bash
# Update image
kubectl set image deployment/stream-processor \
  stream-processor=your-registry/stream-processor:v1.2.0 \
  -n stream-processor

# Monitor rollout
kubectl rollout status deployment/stream-processor -n stream-processor

# Rollback if needed
kubectl rollout undo deployment/stream-processor -n stream-processor
```

### Blue-Green Deployment

```bash
# Deploy green environment
kubectl apply -f k8s/deployment-green.yaml

# Verify green is healthy
kubectl get pods -l version=green -n stream-processor

# Switch traffic
kubectl patch service stream-processor -n stream-processor \
  -p '{"spec":{"selector":{"version":"green"}}}'

# Keep blue for rollback for 1 hour, then delete
```

---

## Monitoring & Alerts

### Key Metrics

#### Application Metrics
- `articles_processed_total` - Total articles processed
- `articles_errors_total` - Processing errors
- `articles_duplicate_total` - Duplicate detections
- `articles_processing_duration_seconds` - Processing latency (histogram)
- `websocket_connections_active` - Active WebSocket connections
- `queue_depth` - Message queue backlog

#### System Metrics
- CPU usage (target: <70%)
- Memory usage (target: <80%)
- Disk I/O
- Network bandwidth

### Grafana Dashboards
Access: https://monitoring.example.com/grafana

**Main Dashboard**: Real-time Stream Processor
- Article processing rate
- Error rates
- Latency percentiles (p50, p95, p99)
- WebSocket connections
- Queue depth

### Alert Rules

#### Critical Alerts (PagerDuty)
- Service down for >2 minutes
- Error rate >5% for >5 minutes
- Database connection failures
- High memory usage >90% for >5 minutes

#### Warning Alerts (Slack)
- Error rate >1% for >10 minutes
- Processing latency p99 >1s for >10 minutes
- Queue depth >1000 for >15 minutes
- WebSocket connections >9000

### Accessing Logs

```bash
# Stream processor logs
kubectl logs -f -n stream-processor deployment/stream-processor

# Filter by log level
kubectl logs -n stream-processor deployment/stream-processor | grep ERROR

# Export logs for analysis
kubectl logs -n stream-processor deployment/stream-processor --since=1h > logs.txt

# Tail logs from all pods
kubectl logs -f -n stream-processor -l app=stream-processor --all-containers=true
```

---

## Common Operations

### Scaling

#### Manual Scaling
```bash
# Scale up
kubectl scale deployment/stream-processor --replicas=5 -n stream-processor

# Scale down
kubectl scale deployment/stream-processor --replicas=2 -n stream-processor
```

#### Auto-scaling
HPA is configured (3-10 replicas) based on CPU and memory:
```bash
# Check HPA status
kubectl get hpa -n stream-processor

# Modify HPA
kubectl edit hpa stream-processor-hpa -n stream-processor
```

### Cache Management

```bash
# Flush Redis cache
redis-cli -h redis-host -p 6379 FLUSHDB

# Check cache hit rate
redis-cli -h redis-host -p 6379 INFO stats | grep keyspace

# Monitor cache in real-time
redis-cli -h redis-host -p 6379 MONITOR
```

### Database Maintenance

```bash
# Compact MongoDB
mongo streamprocessor --eval "db.runCommand({compact: 'articles'})"

# Rebuild indexes
mongo streamprocessor --eval "db.articles.reIndex()"

# Check slow queries
mongo streamprocessor --eval "db.system.profile.find().sort({millis:-1}).limit(10)"

# Enable profiling
mongo streamprocessor --eval "db.setProfilingLevel(1, {slowms: 100})"
```

### Backup & Restore

#### Create Backup
```bash
# Run backup script
./scripts/backup.sh

# Manual MongoDB backup
mongodump --uri="mongodb://localhost:27017" --db=streamprocessor --out=/backup

# Manual Redis backup
redis-cli BGSAVE
```

#### Restore from Backup
```bash
# List available backups
./scripts/restore.sh

# Restore specific backup
./scripts/restore.sh 20240101-120000
```

### Circuit Breaker Management

```bash
# Check circuit breaker status
curl http://localhost:8080/api/v1/circuit-breakers

# Reset circuit breaker
curl -X POST http://localhost:8080/api/v1/circuit-breakers/ai-client/reset
```

---

## Troubleshooting

### High Error Rate

**Symptoms**: `articles_errors_total` increasing rapidly

**Diagnosis**:
```bash
# Check error logs
kubectl logs -n stream-processor deployment/stream-processor | grep ERROR

# Check AI API status
curl -I https://generativelanguage.googleapis.com/

# Check database connectivity
mongo --eval "db.adminCommand('ping')"
```

**Resolution**:
1. Identify error source from logs
2. If AI API: Check API key rotation, rate limits
3. If database: Check connection pool, query performance
4. If external service: Enable circuit breaker

### High Latency

**Symptoms**: `articles_processing_duration_seconds` p99 >1s

**Diagnosis**:
```bash
# Check slow queries in MongoDB
mongo streamprocessor --eval "db.system.profile.find({millis:{$gt:100}}).sort({millis:-1})"

# Check Redis latency
redis-cli --latency

# Check AI API latency
curl -w "@curl-format.txt" -o /dev/null -s https://generativelanguage.googleapis.com/
```

**Resolution**:
1. Add database indexes if missing
2. Increase cache TTL
3. Scale horizontally
4. Optimize AI prompts

### Memory Leak

**Symptoms**: Memory usage continuously increasing

**Diagnosis**:
```bash
# Check memory usage
kubectl top pods -n stream-processor

# Get heap profile
curl http://localhost:8080/debug/pprof/heap > heap.prof
go tool pprof heap.prof
```

**Resolution**:
1. Restart affected pods
2. Analyze heap profile
3. Check for goroutine leaks: `curl http://localhost:8080/debug/pprof/goroutine`
4. Update deployment with memory limits

### Queue Backlog

**Symptoms**: `queue_depth` increasing

**Diagnosis**:
```bash
# Check Redis stream length
redis-cli XLEN articles-stream

# Check consumer group lag
redis-cli XINFO GROUPS articles-stream

# Check processing rate
curl http://localhost:8080/metrics | grep articles_processed_total
```

**Resolution**:
1. Scale up replicas
2. Increase worker pool size
3. Optimize processing logic
4. Disable non-critical AI features temporarily

### Database Connection Issues

**Symptoms**: Unable to connect to MongoDB

**Diagnosis**:
```bash
# Test MongoDB connectivity
mongo --eval "db.adminCommand('ping')"

# Check MongoDB logs
kubectl logs -n stream-processor statefulset/mongodb

# Check network
kubectl run -it --rm debug --image=busybox --restart=Never -- nc -zv mongodb 27017
```

**Resolution**:
1. Check MongoDB status
2. Verify connection string
3. Check network policies
4. Restart MongoDB if needed

---

## Disaster Recovery

### Backup Strategy
- **Frequency**: Every 6 hours
- **Retention**: 7 days local, 30 days S3
- **Encryption**: AES-256-CBC
- **Location**: Local + S3 (different region)

### Recovery Time Objective (RTO)
- **Critical**: 15 minutes
- **Non-critical**: 1 hour

### Recovery Point Objective (RPO)
- **Maximum data loss**: 6 hours

### Recovery Procedures

#### Complete System Failure
1. Provision new infrastructure
2. Deploy from Docker images
3. Restore database from latest backup
4. Verify health checks
5. Re-route traffic

#### Data Corruption
1. Identify corruption timestamp
2. Stop writes to affected data
3. Restore from backup before corruption
4. Replay message queue if available
5. Verify data integrity

#### Region Failure
1. Activate DR region
2. Update DNS to point to DR
3. Restore from S3 backup in DR region
4. Monitor closely for issues

---

## Performance Tuning

### Database Optimization
```javascript
// MongoDB indexes
db.articles.createIndex({url: 1}, {unique: true})
db.articles.createIndex({source: 1, publishedAt: -1})
db.articles.createIndex({topics: 1})
db.articles.createIndex({title: "text", content: "text"})

// Connection pool
mongod --setParameter connPoolMaxConnectionsPerHost=200
```

### Redis Optimization
```bash
# Increase max connections
redis-cli CONFIG SET maxclients 10000

# Optimize memory
redis-cli CONFIG SET maxmemory-policy allkeys-lru
redis-cli CONFIG SET maxmemory 4gb
```

### Application Tuning
```yaml
# config.yaml
processing:
  worker_pool_size: 50  # Increase for more parallelism
  batch_size: 100       # Process articles in batches
  enable_ai_summary: true
  enable_sentiment: true
  enable_classification: true

websocket:
  max_connections: 10000
  read_buffer_size: 4096
  write_buffer_size: 4096
```

---

## Security

### Authentication & Authorization
- JWT tokens (24h expiration)
- API keys for service-to-service
- Role-based access control (RBAC)

### Secrets Management
```bash
# Rotate API keys
kubectl create secret generic ai-api-keys \
  --from-literal=key1=NEW_KEY_1 \
  --from-literal=key2=NEW_KEY_2 \
  --dry-run=client -o yaml | kubectl apply -f -

# Rotate database password
kubectl create secret generic mongodb-password \
  --from-literal=password=NEW_PASSWORD \
  --dry-run=client -o yaml | kubectl apply -f -
```

### SSL/TLS
- All external traffic uses TLS 1.2+
- Internal service mesh for inter-service communication
- Certificate auto-renewal via cert-manager

### Security Scanning
```bash
# Vulnerability scan
trivy image your-registry/stream-processor:latest

# Dependency audit
go list -m all | nancy sleuth

# SAST scan
gosec ./...
```

### Incident Response
1. **Detect**: Alerts, monitoring, logs
2. **Contain**: Isolate affected components
3. **Eradicate**: Fix vulnerability, update dependencies
4. **Recover**: Deploy patched version
5. **Learn**: Post-mortem, update runbook

---

## Contacts

- **On-Call**: [PagerDuty rotation]
- **Slack**: #stream-processor-alerts
- **Email**: sre-team@example.com
- **Escalation**: VP Engineering

## Change Log
| Date | Version | Changes | Author |
|------|---------|---------|--------|
| 2024-01-01 | 1.0 | Initial runbook | SRE Team |
