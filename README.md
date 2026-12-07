# Ticket Booking: HTTP API, gRPC and Metrics (ESD Assignment 2)

This builds on the Assignment 1 ticket booking app and keeps its observability stack (Prometheus, Grafana, Node Exporter, Filebeat, Elasticsearch, Kibana). Prometheus now also scrapes the gRPC service, Filebeat also collects its logs, and the Grafana dashboard has new HTTP vs gRPC panels. A2 adds:

- **Part A:** RESTful booking endpoints, a single error format, input validation, an OpenAPI spec, idempotency keys, rate limiting, and a reliable Python caller (timeout, retry with backoff, circuit breaker).
- **Part B:** a gRPC `BookTicket` service in its own container. It uses the **same** business rules (`booking_logic.py`) and the **same** SQLite database as the HTTP app.
- **Part C:** gRPC metrics scraped by Prometheus, plus new Grafana panels that compare HTTP and gRPC.

## Project structure

```
assignment-2-esd/
├── docker-compose.yml
├── app/
│   ├── main.py               # http app (fastapi): endpoints, errors, rate limit, metrics
│   ├── grpc_server.py        # grpc service: BookTicket handler, interceptor metrics
│   ├── booking_logic.py      # shared business rules (used by BOTH http and grpc)
│   ├── db.py                 # sqlite database (shared volume, one source of truth)
│   ├── json_logging.py       # json log format from a1, shared by both services
│   ├── rate_limit.py         # sliding-window rate limiter
│   ├── protos/booking.proto  # grpc contract
│   ├── Dockerfile            # http app image
│   └── Dockerfile.grpc       # grpc image (runs the code generation command)
├── clients/
│   ├── caller.py             # reliable http caller: timeout + retry + circuit breaker
│   ├── grpc_client.py        # grpc client with deadline and request id
│   ├── compare_http_grpc.py  # same success/failure cases through both versions
│   ├── rate_limit_demo.py    # shows 429 + Retry-After and recovery
│   ├── generate_traffic.py   # repeatable traffic for the grafana panels
│   ├── requirements.txt      # pinned host-side dependencies for clients + tests
│   └── booking_pb2*.py       # generated grpc code
├── tests/test_api.py         # black-box tests (http + grpc) against the running stack
├── docs/openapi.json         # exported OpenAPI 3.1 spec
└── telemetry/                # prometheus, grafana, filebeat config
```

## Run

Requires Docker Desktop. Python 3.10+ is needed on the host for the clients.

```bash
docker compose up -d --build
# lighter, without the logging stack:
docker compose up -d --build ticket-app booking-grpc prometheus grafana

pip install -r clients/requirements.txt
```

| What | Where |
|---|---|
| HTTP API + Swagger UI (OpenAPI) | http://localhost:8000/docs |
| OpenAPI JSON | http://localhost:8000/openapi.json (exported copy in `docs/openapi.json`) |
| gRPC service | localhost:50051 |
| gRPC metrics | http://localhost:9101/metrics |
| Prometheus | http://localhost:9090 |
| Grafana (admin / admin) | http://localhost:3000, dashboard "Ticket Booking War Room" |
| Kibana | http://localhost:5601 |

## gRPC code generation

Run this from the project root to regenerate the client stubs:

```bash
python -m grpc_tools.protoc -I app/protos --python_out=clients --grpc_python_out=clients app/protos/booking.proto
```

The server image runs the same command at build time (see `app/Dockerfile.grpc`).

## Test commands

```bash
# automated tests (http + grpc), with the stack running
python -m pytest tests -v

# http: valid, invalid, and repeated requests
curl -i -X POST localhost:8000/events/1/bookings -H "Content-Type: application/json" -H "Idempotency-Key: demo-1" -d '{"seats": 2}'
curl -i -X POST localhost:8000/events/1/bookings -H "Content-Type: application/json" -H "Idempotency-Key: demo-1" -d '{"seats": 2}'
curl -i -X POST localhost:8000/events/1/bookings -H "Content-Type: application/json" -d '{"seats": 50}'

cd clients
python caller.py              # timeout, retry, circuit breaker demo
python rate_limit_demo.py     # 429 + Retry-After
python grpc_client.py --event-id 1 --seats 2
python grpc_client.py --event-id 99 --seats 1
python grpc_client.py --event-id 1 --seats 1 --deadline 0.5 --simulate-delay-ms 1500
python grpc_client.py --event-id 1 --seats 1 --idempotency-key <key printed above>   # safe retry: replayed
python compare_http_grpc.py   # same cases through http and grpc
python generate_traffic.py    # fills the grafana panels (~40s)
```

## Endpoints

| Method | Path | Notes |
|---|---|---|
| GET | `/events` | list events with seats left |
| GET | `/events/{event_id}` | one event |
| POST | `/events/{event_id}/bookings` | body `{"seats": n}` (1-10), optional `Idempotency-Key` header. Returns 201 for a new booking and 200 for a repeat. Rate limited |
| GET | `/bookings/{booking_id}` | one booking |
| POST | `/bookings/{booking_id}/cancel` | gives the seats back |
| GET | `/health`, `/metrics` | monitoring |
| POST | `/chaos/*` | **testing only**: simulated failures, slow requests, rate-limit reset |

Every error uses the same shape: `{"error": {"code": "NOT_ENOUGH_SEATS", "message": "...", "request_id": "..."}}`.

## Notes

- Data is stored in SQLite in the `ticket-data` Docker volume. It survives restarts and is deleted by `docker compose down -v`.
- The rate limit is 20 booking requests per 60 seconds per client IP. It lives in memory, so it only works for a single instance. All calls from the Mac host arrive through Docker's network gateway, so they share one limit.
- Fault injection is for testing only and is switched on in `docker-compose.yml`:
  - `HTTP_CHAOS=1` turns on the `/chaos/*` HTTP endpoints. Without it they answer 404.
  - `GRPC_CHAOS=1` lets a test client ask for a slow gRPC call through `x-simulate-delay-ms` metadata.
- The gRPC client always sends an idempotency key and prints it. After `DEADLINE_EXCEEDED`, the server may still have finished the booking, so retry with the same key.
- The gRPC part follows the course gRPC workshop (`labs/week1-midnight-launch/GRPC-WORKSHOP.md`). Code was written with AI assistance (Claude), as allowed for this assignment.
