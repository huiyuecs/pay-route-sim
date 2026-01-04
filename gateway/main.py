"""
PayRouteSim Gateway Service
High-concurrency FastAPI entry point for payment requests
"""
import asyncio
import json
import logging
import time
from contextlib import asynccontextmanager
from typing import Dict, Any

from fastapi import FastAPI, HTTPException, Request
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from aiokafka import AIOKafkaProducer
from prometheus_client import Counter, Histogram, make_asgi_app
from starlette.responses import Response

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Prometheus metrics
http_request_duration = Histogram(
    'http_request_duration_seconds',
    'HTTP request duration in seconds',
    ['method', 'endpoint', 'status']
)
transaction_count = Counter(
    'transaction_count',
    'Total number of transaction requests',
    ['status']
)

# Kafka configuration
KAFKA_BOOTSTRAP_SERVERS = "localhost:9092"
KAFKA_TOPIC = "transaction-auth"

# Global Kafka producer
producer: AIOKafkaProducer = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Manage Kafka producer lifecycle"""
    global producer
    producer = AIOKafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        value_serializer=lambda v: json.dumps(v).encode('utf-8'),
        acks='all',
        retries=3,
        max_in_flight_requests_per_connection=5,
        enable_idempotence=True
    )
    await producer.start()
    logger.info("Kafka producer started")
    yield
    await producer.stop()
    logger.info("Kafka producer stopped")


app = FastAPI(
    title="PayRouteSim Gateway",
    description="High-performance payment routing gateway",
    version="1.0.0",
    lifespan=lifespan
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

# Mount Prometheus metrics endpoint
metrics_app = make_asgi_app()
app.mount("/metrics", metrics_app)


class PaymentRequest(BaseModel):
    """Payment request model"""
    transaction_id: str = Field(..., description="Unique transaction identifier")
    amount: float = Field(..., gt=0, description="Transaction amount")
    currency: str = Field(default="USD", description="Currency code")
    merchant_id: str = Field(..., description="Merchant identifier")
    payment_method: str = Field(..., description="Payment method")
    priority: str = Field(default="standard", description="Transaction priority (standard/priority)")
    metadata: Dict[str, Any] = Field(default_factory=dict, description="Additional metadata")


@app.get("/health")
async def health_check():
    """Health check endpoint"""
    return {"status": "healthy", "service": "gateway"}


@app.post("/api/v1/transactions")
async def create_transaction(request: Request, payment: PaymentRequest):
    """
    Create a new payment transaction
    High-concurrency endpoint that pushes transactions to Kafka
    """
    start_time = time.time()
    status = "success"
    
    try:
        # Validate priority
        if payment.priority not in ["standard", "priority"]:
            raise HTTPException(
                status_code=400,
                detail="Priority must be 'standard' or 'priority'"
            )
        
        # Prepare message payload
        message = {
            "transaction_id": payment.transaction_id,
            "amount": payment.amount,
            "currency": payment.currency,
            "merchant_id": payment.merchant_id,
            "payment_method": payment.payment_method,
            "priority": payment.priority,
            "metadata": payment.metadata,
            "timestamp": time.time()
        }
        
        # Send to Kafka asynchronously
        await producer.send_and_wait(
            KAFKA_TOPIC,
            value=message,
            key=payment.transaction_id.encode('utf-8')
        )
        
        transaction_count.labels(status="success").inc()
        logger.info(
            f"Transaction {payment.transaction_id} sent to Kafka topic {KAFKA_TOPIC}"
        )
        
        return {
            "status": "accepted",
            "transaction_id": payment.transaction_id,
            "message": "Transaction queued for processing"
        }
        
    except Exception as e:
        status = "error"
        transaction_count.labels(status="error").inc()
        logger.error(f"Error processing transaction {payment.transaction_id}: {str(e)}")
        raise HTTPException(status_code=500, detail=str(e))
        
    finally:
        # Record metrics
        duration = time.time() - start_time
        http_request_duration.labels(
            method="POST",
            endpoint="/api/v1/transactions",
            status=status
        ).observe(duration)


@app.get("/api/v1/stats")
async def get_stats():
    """Get gateway statistics"""
    return {
        "service": "gateway",
        "kafka_topic": KAFKA_TOPIC,
        "kafka_brokers": KAFKA_BOOTSTRAP_SERVERS
    }


if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        "main:app",
        host="0.0.0.0",
        port=8000,
        workers=4,
        loop="uvloop",
        log_level="info"
    )

