# E-commerce Order Tracking System

An event-driven microservices project built in **Go**, using **Kafka** as the event backbone.  
The system simulates the flow of an order across multiple services:
- Orders Service
- Payments Service
- Inventory Service
- Notification Service

##  Tech Stack
- **Go** (microservices)
- **Kafka** (event streaming)
- **Docker** + **Docker Compose**
- **Kubernetes** (orchestration)

## ⚙️ Architecture
1. **Orders Service** → Receives new order requests via REST API.
2. **Payments Service** → Processes the payment event.
3. **Inventory Service** → Updates stock after payment success.
4. **Notification Service** → Sends out order confirmation notification.
5. **Kafka** → Used for async communication between services.

##  Run with Docker Compose
```bash
# Start Kafka + all services
docker compose up -d

# Tail logs
docker compose logs -f orders payments inventory notification

# Test order placement
curl -X POST http://localhost:8080/order \
  -H "Content-Type: application/json" \
  -d '{"item":"Laptop"}'
