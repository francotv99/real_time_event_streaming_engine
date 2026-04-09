# Real-Time Event Streaming Engine

Backend system for real-time event distribution across multiple concurrent clients. Built with FastAPI WebSockets for bidirectional communication and Redis Pub/Sub for decoupled, horizontally scalable message broadcasting. Fully containerized with Docker Compose.

---

## Tech Stack

- **Python / FastAPI** — async WebSocket handling
- **Redis Pub/Sub** — decoupled message distribution
- **Docker Compose** — orchestrates app + Redis

---

## Architecture

```
Client ↔ FastAPI WebSocket ↔ Redis Pub/Sub ↔ Other instances
```

Clients connect to a named channel. Any message published to that channel is broadcast to all connected subscribers — across multiple server instances if needed.

---

## Project Structure

```
app/
├── main.py                  # FastAPI app + WebSocket endpoint
├── websocket/
│   └── manager.py           # Per-channel connection management
└── services/
    └── pubsub.py            # Redis Pub/Sub subscribe/publish
Dockerfile
docker-compose.yml
requirements.txt
```

---

## Getting Started

```bash
docker compose up --build
```

API available at `http://localhost:8000`

---

## WebSocket Endpoint

```
ws://localhost:8000/ws/{channel}
```

Connect multiple clients to the same `{channel}` — messages sent by any client are instantly broadcast to all others in that channel.

---

## Flow

1. Client connects to `/ws/{channel}`
2. Server registers the connection and subscribes to the Redis channel
3. Client sends a message → published to Redis
4. Redis distributes to all subscribers → server broadcasts to connected WebSocket clients

---

## Health Check

```
GET /health
```

```json
{ "status": "ok" }
```

---

## Scaling

Because all state is in Redis, multiple app instances can run behind a load balancer. Each instance subscribes to the relevant Redis channels and broadcasts to its local WebSocket clients.
