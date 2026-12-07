import os
import time
import random
import threading
import uuid
from typing import List, Optional

from fastapi import FastAPI, APIRouter, Request, Header, Depends
from fastapi.exceptions import RequestValidationError
from fastapi.responses import Response, JSONResponse
from pydantic import BaseModel, Field
from starlette.exceptions import HTTPException as StarletteHTTPException
from prometheus_client import Counter, Gauge, Histogram, Summary, generate_latest, CONTENT_TYPE_LATEST

import db
import booking_logic
from booking_logic import BookingError
from json_logging import get_logger
from rate_limit import SlidingWindowRateLimiter

app = FastAPI(
    title="ticket booking app",
    version="2.0.0",
    description="event ticket booking api (esd assignment 2). every error uses the same "
                "format: {\"error\": {\"code\", \"message\", \"request_id\"}}.",
)

logger = get_logger("ticket-app")

# ---- chaos (testing only) ----
# the /chaos/* endpoints only work when HTTP_CHAOS=1 (set in docker-compose.yml),
# like GRPC_CHAOS for the grpc service. otherwise they answer 404.
HTTP_CHAOS = os.environ.get("HTTP_CHAOS", "0") == "1"
# a1 experiment e1: random slow requests
chaos_delay_enabled = False
chaos_delay_seconds = 0.5
cardinality_bomb_enabled = False
# a2: exact counters, so the reliability test is repeatable.
# "fail the next 2 booking requests" or "make the next 1 slow"
chaos_fail_next = 0
chaos_slow_next = 0
chaos_slow_seconds = 3.0
chaos_lock = threading.Lock()

# ---- rate limit: booking endpoint only ----
# 20 booking requests per 60 seconds, per client ip address
RATE_LIMIT_REQUESTS = int(os.environ.get("RATE_LIMIT_REQUESTS", "20"))
RATE_LIMIT_WINDOW = int(os.environ.get("RATE_LIMIT_WINDOW", "60"))
booking_limiter = SlidingWindowRateLimiter(RATE_LIMIT_REQUESTS, RATE_LIMIT_WINDOW)


# which http status to send for each error code from booking_logic
ERROR_STATUS = {
    "INVALID_SEATS": 400,
    "INVALID_IDEMPOTENCY_KEY": 400,
    "EVENT_NOT_FOUND": 404,
    "BOOKING_NOT_FOUND": 404,
    "NOT_ENOUGH_SEATS": 409,
    "ALREADY_CANCELLED": 409,
    "IDEMPOTENCY_KEY_REUSED": 409,
}

# ---- metrics ----

# counter: only ever goes up. counts every request by path, method, and status code
http_requests_total = Counter(
    "http_requests_total",
    "total number of http requests",
    ["method", "path", "status"],
)

# histogram: buckets request time so we can compute p95 / p99 later.
# a2: same buckets as grpc_server_handling_seconds (1ms to 5s), so the http and
# grpc p50/p95 panels are comparable. a1 started at 10ms, but a normal booking
# takes only a few ms, so most requests fell into the first bucket and the
# percentile was mostly guessed (interpolated) inside it.
http_request_duration_seconds = Histogram(
    "http_request_duration_seconds",
    "how long each request took, in seconds",
    ["method", "path"],
    buckets=[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0],
)

# business counters. interface label = "http" or "grpc" so we can compare both doors
tickets_booked_total = Counter(
    "tickets_booked_total",
    "total number of tickets booked",
    ["event_id", "interface"],
)

bookings_cancelled_total = Counter(
    "bookings_cancelled_total",
    "total number of bookings cancelled",
)

# gauge: goes up and down. tracks how many seats are currently booked across all events.
# in a2 it is read from the database when prometheus scrapes, so bookings made
# through grpc are counted too
seats_currently_booked = Gauge(
    "seats_currently_booked",
    "total seats currently booked across all events",
)

# summary: reports average booking processing time (python summaries have no percentiles,
# so we use the histogram above for p95/p99)
booking_processing_seconds = Summary(
    "booking_processing_seconds",
    "time taken to process a booking request",
)

# new in a2: how often the rate limiter says no
http_rate_limited_total = Counter(
    "http_rate_limited_total",
    "requests rejected with 429 by the rate limiter",
    ["path"],
)

# new in a2: how often a retry was caught by the idempotency key
booking_idempotent_replays_total = Counter(
    "booking_idempotent_replays_total",
    "booking requests that repeated an earlier idempotency key (no new seats booked)",
    ["interface"],
)

# demo counter for the cardinality experiment: request_id as a label is a bad practice,
# this metric exists ONLY to demonstrate why
demo_requests_total = Counter(
    "demo_requests_total",
    "demo counter with high-cardinality request_id label (for cardinality experiment only)",
    ["request_id"],
)


@app.on_event("startup")
def startup():
    # create the tables (if missing)
    db.init_db()


# this middleware runs around every single request, so it's where we record
# the counter and histogram for all endpoints in one place.
# it also gives every request a request_id: if the caller sent an X-Request-ID
# header we reuse it, otherwise we make a new one. we send it back in the
# response header too, so the caller can match its call to our logs.
@app.middleware("http")
async def track_requests(request: Request, call_next):
    request_id = request.headers.get("X-Request-ID")
    if not request_id or len(request_id) > 100:
        request_id = str(uuid.uuid4())
    request.state.request_id = request_id

    start_time = time.time()
    try:
        response = await call_next(request)
    except Exception:
        # a bug we did not expect: still answer in our error format and count it
        logger.exception("Unexpected server error", extra={"request_id": request_id})
        response = JSONResponse(status_code=500, content={"error": {
            "code": "INTERNAL_ERROR", "message": "unexpected server error", "request_id": request_id}})
    duration = time.time() - start_time

    response.headers["X-Request-ID"] = request_id

    # use the route template (e.g. /bookings/{booking_id}) instead of the real url
    # (e.g. /bookings/7). the real url makes a new time series for every booking id,
    # which is the same cardinality problem we showed in a1 experiment e2.
    route = request.scope.get("route")
    if route is not None:
        path = route.path
    else:
        path = "unmatched"  # 404s for unknown urls all share one label
    if path != "/metrics":  # don't count prometheus scraping itself
        http_requests_total.labels(method=request.method, path=path, status=response.status_code).inc()
        http_request_duration_seconds.labels(method=request.method, path=path).observe(duration)

    return response


# ---- one error format for every error ----
# every error the api sends looks like this:
# {"error": {"code": "NOT_ENOUGH_SEATS", "message": "not enough seats left", "request_id": "..."}}

def error_response(request, status_code, code, message, details=None, headers=None):
    body = {"error": {"code": code, "message": message, "request_id": request.state.request_id}}
    if details is not None:
        body["error"]["details"] = details
    return JSONResponse(status_code=status_code, content=body, headers=headers)


class RateLimited(Exception):
    def __init__(self, retry_after):
        self.retry_after = retry_after


class ChaosFailure(Exception):
    pass


@app.exception_handler(BookingError)
def handle_booking_error(request: Request, e: BookingError):
    return error_response(request, ERROR_STATUS[e.code], e.code, e.message)


@app.exception_handler(RateLimited)
def handle_rate_limited(request: Request, e: RateLimited):
    headers = {
        "Retry-After": str(e.retry_after),
        "X-RateLimit-Limit": str(RATE_LIMIT_REQUESTS),
        "X-RateLimit-Remaining": "0",
    }
    return error_response(request, 429, "RATE_LIMITED",
                          "too many booking requests, try again in " + str(e.retry_after) + " seconds",
                          headers=headers)


@app.exception_handler(ChaosFailure)
def handle_chaos_failure(request: Request, e: ChaosFailure):
    return error_response(request, 503, "SERVICE_UNAVAILABLE",
                          "booking service is temporarily unavailable (simulated failure)")


# bad input that fastapi/pydantic catches (wrong type, missing field, seats = 50, ...)
@app.exception_handler(RequestValidationError)
def handle_validation_error(request: Request, e: RequestValidationError):
    details = []
    for err in e.errors():
        parts = []
        for part in err["loc"]:
            parts.append(str(part))
        field = ".".join(parts)
        details.append({"field": field, "problem": err["msg"]})
    logger.warning("Request rejected: invalid input", extra={"request_id": request.state.request_id})
    return error_response(request, 422, "VALIDATION_ERROR", "request input is invalid", details)


# unknown url (404) or wrong method (405) also use our format instead of {"detail": ...}
@app.exception_handler(StarletteHTTPException)
def handle_http_error(request: Request, e: StarletteHTTPException):
    if e.status_code == 404:
        code = "NOT_FOUND"
    elif e.status_code == 405:
        code = "METHOD_NOT_ALLOWED"
    else:
        code = "HTTP_ERROR"
    return error_response(request, e.status_code, code, str(e.detail))


# ---- request and response models (these also become the openapi spec) ----

class BookingRequest(BaseModel):
    seats: int = Field(ge=1, le=booking_logic.MAX_SEATS_PER_BOOKING,
                       description="number of seats to book (1-10)", examples=[2])


class EventSummary(BaseModel):
    event_id: int
    name: str
    seats_left: int


class EventDetail(BaseModel):
    event_id: int
    name: str
    total_seats: int
    seats_left: int


class BookingCreated(BaseModel):
    booking_id: int
    event_id: int
    event: str
    seats: int
    status: str
    replayed: bool = Field(description="true if this was a repeat of an earlier idempotency key")


class BookingInfo(BaseModel):
    booking_id: int
    event_id: int
    seats: int
    status: str


class ErrorDetail(BaseModel):
    code: str = Field(examples=["NOT_ENOUGH_SEATS"])
    message: str = Field(examples=["not enough seats left"])
    request_id: str
    details: Optional[List[dict]] = None


class ErrorResponse(BaseModel):
    error: ErrorDetail


def err(description):
    return {"model": ErrorResponse, "description": description}


# ---- dependency: runs before the booking handler ----

def check_booking_rate_limit(request: Request):
    client = request.client.host if request.client else "unknown"
    allowed, remaining, retry_after = booking_limiter.check(client)
    if not allowed:
        http_rate_limited_total.labels(path="/events/{event_id}/bookings").inc()
        # the client ip is the rate-limit key, but it is not logged: an ip address
        # can count as personal data, and the request_id is enough to find the call
        logger.warning("Request rejected: rate limited",
                       extra={"request_id": request.state.request_id})
        raise RateLimited(retry_after)
    request.state.rate_remaining = remaining


# ---- endpoints ----

@app.get("/metrics", tags=["monitoring"])
def metrics():
    # read the real number from the database right before prometheus collects it
    seats_currently_booked.set(booking_logic.total_booked_seats())
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)


@app.get("/health", tags=["monitoring"])
def health():
    return {"status": "ok"}


@app.get("/events", tags=["events"], response_model=List[EventSummary])
def list_events():
    return booking_logic.list_events()


@app.get("/events/{event_id}", tags=["events"], response_model=EventDetail,
         responses={404: err("event not found")})
def get_event(event_id: int):
    return booking_logic.get_event(event_id)


@app.post(
    "/events/{event_id}/bookings",
    tags=["bookings"],
    status_code=201,
    response_model=BookingCreated,
    summary="Book seats for an event",
    description="Send an Idempotency-Key header so retries are safe: the same key "
                "always returns the same booking and never books seats twice. "
                "Rate limit: " + str(RATE_LIMIT_REQUESTS) + " requests per " +
                str(RATE_LIMIT_WINDOW) + " seconds per client ip.",
    responses={
        200: {"model": BookingCreated, "description": "repeat of an earlier Idempotency-Key, nothing new booked"},
        400: err("invalid seats or idempotency key"),
        404: err("event not found"),
        409: err("not enough seats left, or idempotency key reused for a different booking"),
        422: err("request body is invalid (missing seats, wrong type, out of range)"),
        429: err("rate limited, see the Retry-After header"),
        503: err("temporarily unavailable (simulated failure), safe to retry with the same key"),
    },
)
@booking_processing_seconds.time()
def create_booking(
    request: Request,
    response: Response,
    event_id: int,
    body: BookingRequest,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key", max_length=100,
                                            description="unique id for this booking attempt, reuse it on retries"),
    _limit: None = Depends(check_booking_rate_limit),
):
    global chaos_fail_next, chaos_slow_next
    request_id = request.state.request_id
    seats = body.seats
    if cardinality_bomb_enabled:
        demo_requests_total.labels(request_id=request_id).inc()

    # chaos injection: simulate a slow dependency on some requests (a1 experiment)
    if chaos_delay_enabled and random.random() < 0.2:  # 20% of requests
        time.sleep(chaos_delay_seconds)

    # chaos injection (a2): exact number of failing / slow requests
    fail_now = False
    slow_now = False
    with chaos_lock:
        if chaos_fail_next > 0:
            chaos_fail_next -= 1
            fail_now = True
        elif chaos_slow_next > 0:
            chaos_slow_next -= 1
            slow_now = True
    if fail_now:
        logger.warning("Booking failed: simulated failure (chaos)",
                       extra={"event_id": event_id, "seats": seats, "request_id": request_id})
        raise ChaosFailure()
    if slow_now:
        time.sleep(chaos_slow_seconds)  # the booking still happens, just late

    try:
        result = booking_logic.book_ticket(event_id, seats, idempotency_key)
    except BookingError as e:
        logger.warning(
            "Booking failed: " + e.message,
            extra={"event_id": event_id, "seats": seats, "request_id": request_id, "api": "http"},
        )
        raise  # the BookingError handler above turns it into our error format

    response.headers["X-RateLimit-Limit"] = str(RATE_LIMIT_REQUESTS)
    response.headers["X-RateLimit-Remaining"] = str(request.state.rate_remaining)
    response.headers["Location"] = "/bookings/" + str(result["booking_id"])

    if result["replayed"]:
        # safe repeat: same booking as before, nothing new booked, so 200 not 201
        booking_idempotent_replays_total.labels(interface="http").inc()
        response.status_code = 200
        response.headers["Idempotent-Replayed"] = "true"
        logger.info(
            "Booking repeat detected, returned existing booking",
            extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                   "booking_id": result["booking_id"], "api": "http"},
        )
        return result

    tickets_booked_total.labels(event_id=str(event_id), interface="http").inc(seats)
    logger.info(
        "Ticket booking successful",
        extra={"event_id": event_id, "seats": seats, "request_id": request_id,
               "booking_id": result["booking_id"], "api": "http"},
    )
    return result


@app.get("/bookings/{booking_id}", tags=["bookings"], response_model=BookingInfo,
         responses={404: err("booking not found")})
def get_booking(booking_id: int):
    return booking_logic.get_booking(booking_id)


@app.post("/bookings/{booking_id}/cancel", tags=["bookings"], response_model=BookingInfo,
          summary="Cancel a booking (gives the seats back)",
          responses={404: err("booking not found"), 409: err("booking is already cancelled")})
def cancel_booking(request: Request, booking_id: int):
    request_id = request.state.request_id

    try:
        result = booking_logic.cancel_booking(booking_id)
    except BookingError as e:
        logger.warning(
            "Cancel failed: " + e.message,
            extra={"request_id": request_id, "booking_id": booking_id},
        )
        raise

    bookings_cancelled_total.inc()

    logger.info(
        "Booking cancelled",
        extra={"event_id": result["event_id"], "seats": result["seats"], "request_id": request_id,
               "booking_id": booking_id},
    )

    return result


# ---- chaos endpoints: for tests only ----

def require_chaos():
    # turned off: behave as if the endpoint does not exist (our 404 error format)
    if not HTTP_CHAOS:
        raise StarletteHTTPException(status_code=404, detail="Not Found")


chaos_router = APIRouter(prefix="/chaos", tags=["chaos (testing only)"],
                         dependencies=[Depends(require_chaos)])


@chaos_router.post("/delay")
def toggle_delay(enabled: bool, delay: float = 0.5):
    global chaos_delay_enabled, chaos_delay_seconds
    chaos_delay_enabled = enabled
    chaos_delay_seconds = delay
    return {"chaos_delay_enabled": chaos_delay_enabled, "delay_seconds": chaos_delay_seconds}


@chaos_router.post("/cardinality")
def toggle_cardinality(enabled: bool):
    global cardinality_bomb_enabled
    cardinality_bomb_enabled = enabled
    return {"cardinality_bomb_enabled": cardinality_bomb_enabled}


@chaos_router.post("/inject", summary="Make the next N booking requests fail (503) or be slow")
def inject(fail_next: int = 0, slow_next: int = 0, slow_seconds: float = 3.0):
    global chaos_fail_next, chaos_slow_next, chaos_slow_seconds
    with chaos_lock:
        chaos_fail_next = fail_next
        chaos_slow_next = slow_next
        chaos_slow_seconds = slow_seconds
    return {"fail_next": fail_next, "slow_next": slow_next, "slow_seconds": slow_seconds}


@chaos_router.post("/reset-rate-limit")
def reset_rate_limit():
    booking_limiter.reset()
    return {"rate_limit": "reset"}


app.include_router(chaos_router)
