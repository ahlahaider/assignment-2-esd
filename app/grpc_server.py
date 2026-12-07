# grpc_server.py
# the grpc version of "book a ticket". it runs in its own container
# (booking-grpc) but calls the SAME booking_logic.py and the SAME sqlite file
# as the http app, so both doors follow the same rules and see the same seats.
#
# booking_pb2 / booking_pb2_grpc are generated from protos/booking.proto
# (the Dockerfile.grpc runs the generation command when the image is built).

import os
import time
import uuid
from concurrent import futures

import grpc
from prometheus_client import Counter, Gauge, Histogram, start_http_server

import booking_pb2
import booking_pb2_grpc
import db
import booking_logic
from booking_logic import BookingError
from json_logging import get_logger

GRPC_PORT = int(os.environ.get("GRPC_PORT", "50051"))
# testing only: when GRPC_CHAOS=1 a client can ask for a slow call by sending
# x-simulate-delay-ms metadata. used to fill the in-flight panel and show DEADLINE_EXCEEDED
GRPC_CHAOS = os.environ.get("GRPC_CHAOS", "0") == "1"
METRICS_PORT = int(os.environ.get("METRICS_PORT", "9101"))

logger = get_logger("booking-grpc")

# which grpc status to send for each error code from booking_logic
# (the http app maps the same codes to http statuses)
ERROR_STATUS = {
    "INVALID_SEATS": grpc.StatusCode.INVALID_ARGUMENT,
    "INVALID_IDEMPOTENCY_KEY": grpc.StatusCode.INVALID_ARGUMENT,
    "EVENT_NOT_FOUND": grpc.StatusCode.NOT_FOUND,
    "NOT_ENOUGH_SEATS": grpc.StatusCode.FAILED_PRECONDITION,
    "IDEMPOTENCY_KEY_REUSED": grpc.StatusCode.ALREADY_EXISTS,
}

# ---- metrics (prometheus scrapes these on port 9101) ----
# labels are all bounded: method names and status codes are a small fixed list

grpc_server_handled_total = Counter(
    "grpc_server_handled_total",
    "grpc calls finished on the server, by method and grpc status code",
    ["grpc_service", "grpc_method", "grpc_code"],
)

# measured at the SERVER: from when the handler starts until it returns.
# buckets from 1ms to 5s, because a normal booking takes a few ms
grpc_server_handling_seconds = Histogram(
    "grpc_server_handling_seconds",
    "time the server spent handling a grpc call, in seconds",
    ["grpc_service", "grpc_method"],
    buckets=[0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0],
)

grpc_server_in_flight = Gauge(
    "grpc_server_in_flight",
    "grpc calls being handled right now",
    ["grpc_service", "grpc_method"],
)

tickets_booked_total = Counter(
    "tickets_booked_total",
    "total number of tickets booked",
    ["event_id", "interface"],
)

booking_idempotent_replays_total = Counter(
    "booking_idempotent_replays_total",
    "booking requests that repeated an earlier idempotency key (no new seats booked)",
    ["interface"],
)


# ---- interceptor: like the http middleware, it wraps every grpc call ----
# so the metrics are recorded in one place for all methods

class MetricsInterceptor(grpc.ServerInterceptor):
    def intercept_service(self, continuation, handler_call_details):
        handler = continuation(handler_call_details)
        if handler is None or handler.unary_unary is None:
            return handler

        # "/booking.v1.BookingService/BookTicket" -> service and method
        full_name = handler_call_details.method
        parts = full_name.split("/")
        service_name = parts[1]
        method_name = parts[2]
        inner = handler.unary_unary

        def wrapper(request, context):
            grpc_server_in_flight.labels(service_name, method_name).inc()
            start = time.perf_counter()
            code_name = "OK"
            try:
                response = inner(request, context)
                if context.code() is not None:
                    code_name = context.code().name
                return response
            except Exception:
                # context.abort() raises an exception after setting the status code
                if context.code() is not None:
                    code_name = context.code().name
                else:
                    code_name = "UNKNOWN"
                raise
            finally:
                # the client's deadline ran out while we were still working: the
                # client already got DEADLINE_EXCEEDED, so count it that way too
                remaining = context.time_remaining()
                if code_name == "OK" and remaining is not None and remaining <= 0:
                    code_name = "DEADLINE_EXCEEDED"
                duration = time.perf_counter() - start
                grpc_server_handling_seconds.labels(service_name, method_name).observe(duration)
                grpc_server_handled_total.labels(service_name, method_name, code_name).inc()
                grpc_server_in_flight.labels(service_name, method_name).dec()

        return grpc.unary_unary_rpc_method_handler(
            wrapper,
            request_deserializer=handler.request_deserializer,
            response_serializer=handler.response_serializer,
        )


def get_simulated_delay(context):
    if not GRPC_CHAOS:
        return 0
    for key, value in context.invocation_metadata():
        if key == "x-simulate-delay-ms" and value.isdigit():
            return min(int(value), 5000) / 1000.0
    return 0


def get_request_id(context):
    # trace correlation: the client sends x-request-id as grpc metadata
    # (metadata is grpc's version of http headers). reuse it if present.
    for key, value in context.invocation_metadata():
        if key == "x-request-id" and 0 < len(value) <= 100:
            return value
    return str(uuid.uuid4())


class BookingService(booking_pb2_grpc.BookingServiceServicer):
    def BookTicket(self, request, context):
        request_id = get_request_id(context)
        event_id = request.event_id
        seats = request.seats
        # proto3 strings are "" when not set, treat that as "no key"
        idempotency_key = request.idempotency_key
        if idempotency_key == "":
            idempotency_key = None

        delay = get_simulated_delay(context)
        if delay > 0:
            time.sleep(delay)  # the booking still happens, just late

        try:
            result = booking_logic.book_ticket(event_id, seats, idempotency_key)
        except BookingError as e:
            status = ERROR_STATUS[e.code]
            logger.warning(
                "Booking failed: " + e.message,
                extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                       "api": "grpc", "grpc_method": "BookTicket", "grpc_code": status.name},
            )
            # send the request id and our error code back to the client as trailing metadata
            context.set_trailing_metadata((("x-request-id", request_id), ("error-code", e.code)))
            context.abort(status, e.message)
        except Exception:
            logger.exception("Unexpected server error",
                             extra={"request_id": request_id, "api": "grpc"})
            context.set_trailing_metadata((("x-request-id", request_id), ("error-code", "INTERNAL_ERROR")))
            context.abort(grpc.StatusCode.INTERNAL, "unexpected server error")

        context.set_trailing_metadata((("x-request-id", request_id),))

        if result["replayed"]:
            booking_idempotent_replays_total.labels(interface="grpc").inc()
            logger.info(
                "Booking repeat detected, returned existing booking",
                extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                       "booking_id": result["booking_id"], "api": "grpc",
                       "grpc_method": "BookTicket", "grpc_code": "OK"},
            )
        else:
            tickets_booked_total.labels(event_id=str(event_id), interface="grpc").inc(seats)
            logger.info(
                "Ticket booking successful",
                extra={"event_id": event_id, "seats": seats, "request_id": request_id,
                       "booking_id": result["booking_id"], "api": "grpc",
                       "grpc_method": "BookTicket", "grpc_code": "OK"},
            )

        return booking_pb2.BookTicketResponse(
            booking_id=result["booking_id"],
            event_id=result["event_id"],
            event_name=result["event"],
            seats=result["seats"],
            status=result["status"],
            replayed=result["replayed"],
        )


def serve():
    db.init_db()
    start_http_server(METRICS_PORT)  # /metrics for prometheus

    server = grpc.server(
        futures.ThreadPoolExecutor(max_workers=10),
        interceptors=[MetricsInterceptor()],
    )
    booking_pb2_grpc.add_BookingServiceServicer_to_server(BookingService(), server)
    server.add_insecure_port("0.0.0.0:" + str(GRPC_PORT))
    server.start()
    logger.info("gRPC booking service started on port " + str(GRPC_PORT)
                + ", metrics on port " + str(METRICS_PORT))
    server.wait_for_termination()


if __name__ == "__main__":
    serve()
