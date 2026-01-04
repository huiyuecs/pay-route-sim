# PayRouteSim - High-Performance Payment Routing Simulation Platform

A production-grade, high-performance payment routing simulation platform designed to process **120,000 events per minute with sub-45ms latency** through asynchronous Kafka pipelines and horizontal scaling capabilities.

## Architecture Overview

PayRouteSim is built as a microservices-based monorepo architecture consisting of three main components:

- **Gateway Service** (Python/FastAPI): High-concurrency API gateway that accepts payment requests
- **Processor Service** (Java/Spring Boot): Modular routing engine implementing the Strategy Pattern
- **Infrastructure** (Docker & Kubernetes): Containerization and orchestration with observability

### System Architecture

```
┌─────────────┐
│   Clients   │
└──────┬──────┘
       │
       ▼
┌─────────────────────────────────────────┐
│     Gateway Service (FastAPI)           │
│  - High-concurrency HTTP endpoint       │
│  - Async Kafka producer                 │
│  - Prometheus metrics                   │
└──────┬──────────────────────────────────┘
       │
       │ (Kafka Topic: transaction-auth)
       ▼
┌─────────────────────────────────────────┐
│   Kafka Cluster                         │
│  - Zookeeper                            │
│  - Kafka Broker                         │
│  - Schema Registry                      │
└──────┬──────────────────────────────────┘
       │
       │ (Consumer Group: processor-group)
       ▼
┌─────────────────────────────────────────┐
│  Processor Service (Spring Boot)        │
│  - Strategy Pattern Routing Engine      │
│  - StandardRoute & PriorityRoute        │
│  - Horizontal Scaling (HPA)             │
└─────────────────────────────────────────┘
```

## Performance Characteristics

### Throughput
- **Target**: 120,000 events/minute (2,000 events/second)
- **Achieved through**:
  - Asynchronous Kafka message queuing
  - Multi-worker FastAPI gateway (4 workers)
  - Concurrent Kafka consumers (10 threads per pod)
  - Horizontal Pod Autoscaling (3-20 replicas)

### Latency
- **Target**: <45ms end-to-end latency (P95)
- **Achieved through**:
  - Async/await patterns in gateway (non-blocking I/O)
  - Kafka producer with idempotence and batching
  - Optimized routing strategies with minimal processing overhead
  - Efficient thread pool management in processor

### Scalability
- **Horizontal Scaling**: Kubernetes HPA scales processor pods based on CPU (70%) and memory (80%) utilization
- **Message Buffering**: Kafka provides decoupling and back-pressure handling
- **Stateless Services**: Both gateway and processor are stateless, enabling seamless horizontal scaling

## Project Structure

```
payroutesim/
├── gateway/                    # FastAPI Gateway Service
│   ├── main.py                # FastAPI application with Kafka producer
│   ├── requirements.txt       # Python dependencies
│   └── Dockerfile             # Container image definition
│
├── processor/                  # Spring Boot Processor Service
│   ├── src/main/java/com/payroutesim/processor/
│   │   ├── ProcessorApplication.java
│   │   ├── model/
│   │   │   └── Transaction.java
│   │   ├── strategy/          # Strategy Pattern Implementation
│   │   │   ├── RoutingStrategy.java
│   │   │   ├── StandardRoute.java
│   │   │   ├── PriorityRoute.java
│   │   │   └── RouteResult.java
│   │   ├── service/
│   │   │   └── RoutingService.java  # Dependency Injection
│   │   ├── consumer/
│   │   │   └── TransactionConsumer.java
│   │   └── config/
│   │       └── KafkaConfig.java
│   ├── src/main/resources/
│   │   └── application.yml
│   ├── pom.xml
│   └── Dockerfile
│
└── infrastructure/
    ├── docker-compose.yml     # Kafka, Zookeeper, Schema Registry
    └── k8s/
        └── deployment.yaml    # K8s Deployment, Service, HPA
    └── monitoring/
        ├── prometheus.yml     # Prometheus scrape config
        └── grafana-dashboard.json  # Grafana dashboard
```

## Design Patterns

### Strategy Pattern
The routing engine implements the **Strategy Pattern** to provide flexible, extensible routing logic:

- **`RoutingStrategy` Interface**: Defines the contract for routing algorithms
- **`StandardRoute`**: Routes standard-priority transactions through cost-optimized paths
- **`PriorityRoute`**: Routes high-priority transactions through low-latency, optimized paths

This pattern allows for easy extension with additional routing strategies (e.g., `RegionalRoute`, `ComplianceRoute`) without modifying existing code.

### Dependency Injection
Spring Boot's dependency injection framework is used throughout:
- Strategy implementations are injected into `RoutingService`
- `@Qualifier` annotations enable multiple strategy bean selection
- Constructor injection ensures immutability and testability

## Quick Start

### Prerequisites
- Docker & Docker Compose
- Java 17+ and Maven (for local processor development)
- Python 3.11+ (for local gateway development)
- Kubernetes cluster (for deployment)

### 1. Start Infrastructure Services

```bash
cd infrastructure
docker-compose up -d
```

This starts:
- Zookeeper (port 2181)
- Kafka (port 9092)
- Schema Registry (port 8081)

### 2. Build and Run Gateway Service

```bash
cd gateway
pip install -r requirements.txt
python main.py
```

Or using Docker:
```bash
cd gateway
docker build -t payroutesim-gateway:1.0.0 .
docker run -p 8000:8000 payroutesim-gateway:1.0.0
```

### 3. Build and Run Processor Service

```bash
cd processor
mvn clean package
java -jar target/processor-1.0.0.jar
```

Or using Docker:
```bash
cd processor
docker build -t payroutesim/processor:1.0.0 .
docker run -p 8080:8080 payroutesim/processor:1.0.0
```

### 4. Send a Test Transaction

```bash
curl -X POST http://localhost:8000/api/v1/transactions \
  -H "Content-Type: application/json" \
  -d '{
    "transaction_id": "txn-12345",
    "amount": 1500.00,
    "currency": "USD",
    "merchant_id": "merchant-001",
    "payment_method": "credit_card",
    "priority": "standard"
  }'
```

## Kubernetes Deployment

### Deploy Processor Service

```bash
kubectl apply -f infrastructure/k8s/deployment.yaml
```

This creates:
- Deployment with 3 replicas
- Service (ClusterIP)
- HorizontalPodAutoscaler (3-20 replicas)
- ConfigMap for configuration

### Verify Deployment

```bash
# Check pods
kubectl get pods -l app=payroutesim-processor

# Check HPA
kubectl get hpa payroutesim-processor-hpa

# Check service
kubectl get svc payroutesim-processor-service
```

## Observability

### Prometheus Metrics

The system exposes metrics at:
- Gateway: `http://localhost:8000/metrics`
- Processor: `http://localhost:8080/actuator/prometheus`

Key metrics:
- `http_request_duration_seconds`: HTTP request latency histogram
- `transaction_count`: Transaction counter by status
- `routing_duration_seconds`: Routing processing time

### Grafana Dashboard

Import `infrastructure/monitoring/grafana-dashboard.json` into Grafana to visualize:
- HTTP request duration (P95, P99, average)
- Transaction count and rate
- Routing duration metrics
- Real-time performance indicators

### Health Checks

- Gateway: `GET /health`
- Processor: `GET /actuator/health`

## Configuration

### Gateway Configuration
- Kafka bootstrap servers: `KAFKA_BOOTSTRAP_SERVERS` (default: `localhost:9092`)
- Kafka topic: `transaction-auth`
- Workers: 4 (configured in `main.py`)

### Processor Configuration
- Kafka bootstrap servers: `spring.kafka.bootstrap-servers`
- Consumer concurrency: 10 threads per pod
- Consumer group: `processor-group`

### Kubernetes HPA
- Min replicas: 3
- Max replicas: 20
- CPU target: 70% utilization
- Memory target: 80% utilization

## Performance Optimization Strategies

### Achieving 120k Events/Minute

1. **Asynchronous Processing**: Gateway uses async/await to handle concurrent requests without blocking
2. **Kafka Batching**: Producer batches messages to reduce network overhead
3. **Consumer Parallelism**: 10 concurrent consumer threads per processor pod
4. **Horizontal Scaling**: HPA automatically scales processor pods based on load
5. **Efficient Routing**: Strategy pattern implementations minimize processing overhead

### Achieving <45ms Latency

1. **Non-blocking I/O**: FastAPI async handlers prevent thread blocking
2. **Kafka Producer Optimization**: Idempotence, batching, and compression
3. **Fast Routing Logic**: Minimal processing in strategy implementations
4. **Resource Allocation**: Appropriate CPU/memory limits prevent throttling
5. **Network Optimization**: Local Kafka cluster reduces network latency

## Development

### Running Tests

```bash
# Processor tests
cd processor
mvn test

# Gateway tests (if added)
cd gateway
pytest
```

### Code Quality

- Java: Follows Spring Boot best practices
- Python: Follows PEP 8, type hints with Pydantic
- Architecture: Strategy Pattern for extensibility, Dependency Injection for testability

## License

Proprietary - PayRouteSim Platform

## Contact

For questions or contributions, please contact the development team.

