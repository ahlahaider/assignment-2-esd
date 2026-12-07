# test_api.py
# black-box tests: they call the RUNNING app (docker compose up) over http and grpc,
# exactly like a real client would.
#
# run from the project root:   python -m pytest tests -v

import os
import sys
import uuid

import grpc
import pytest
import requests

sys.path.append(os.path.join(os.path.dirname(__file__), "..", "clients"))
import booking_pb2          # noqa: E402
import booking_pb2_grpc     # noqa: E402

HTTP_URL = "http://localhost:8000"
GRPC_TARGET = "localhost:50051"


@pytest.fixture(autouse=True)
def clean_state():
    # every test starts with no chaos and an empty rate-limit window
    requests.post(HTTP_URL + "/chaos/reset-rate-limit", timeout=5)
    requests.post(HTTP_URL + "/chaos/inject?fail_next=0&slow_next=0", timeout=5)
    yield


def http_book(event_id, seats, key=None, request_id=None):
    headers = {}
    if key:
        headers["Idempotency-Key"] = key
    if request_id:
        headers["X-Request-ID"] = request_id
    return requests.post(HTTP_URL + "/events/" + str(event_id) + "/bookings",
                         json={"seats": seats}, headers=headers, timeout=5)


def cancel(booking_id):
    requests.post(HTTP_URL + "/bookings/" + str(booking_id) + "/cancel", timeout=5)


def seats_left(event_id):
    return requests.get(HTTP_URL + "/events/" + str(event_id), timeout=5).json()["seats_left"]


def grpc_book(event_id, seats, key="", request_id="test"):
    channel = grpc.insecure_channel(GRPC_TARGET)
    stub = booking_pb2_grpc.BookingServiceStub(channel)
    request = booking_pb2.BookTicketRequest(event_id=event_id, seats=seats, idempotency_key=key)
    try:
        return stub.BookTicket.with_call(request, timeout=2, metadata=[("x-request-id", request_id)])
    finally:
        channel.close()


def check_error_format(response, status, code):
    assert response.status_code == status
    body = response.json()
    assert body["error"]["code"] == code
    assert "message" in body["error"]
    assert body["error"]["request_id"] == response.headers["X-Request-ID"]


# ---------------- http ----------------

def test_list_events():
    r = requests.get(HTTP_URL + "/events", timeout=5)
    assert r.status_code == 200
    assert len(r.json()) == 3


def test_valid_booking_returns_201_and_location():
    r = http_book(3, 2, key=str(uuid.uuid4()))
    assert r.status_code == 201
    body = r.json()
    assert body["seats"] == 2 and body["status"] == "confirmed" and body["replayed"] is False
    assert r.headers["Location"] == "/bookings/" + str(body["booking_id"])
    cancel(body["booking_id"])


def test_invalid_seats_returns_422():
    check_error_format(http_book(3, 50), 422, "VALIDATION_ERROR")
    check_error_format(http_book(3, 0), 422, "VALIDATION_ERROR")


def test_missing_body_returns_422():
    r = requests.post(HTTP_URL + "/events/3/bookings", json={}, timeout=5)
    check_error_format(r, 422, "VALIDATION_ERROR")


def test_unknown_event_returns_404():
    check_error_format(http_book(99, 1), 404, "EVENT_NOT_FOUND")


def test_old_a1_url_is_gone():
    r = requests.post(HTTP_URL + "/book?event_id=1&seats=1", timeout=5)
    check_error_format(r, 404, "NOT_FOUND")


def test_repeated_request_same_key_does_not_double_book():
    key = str(uuid.uuid4())
    before = seats_left(3)
    first = http_book(3, 2, key=key)
    second = http_book(3, 2, key=key)
    assert first.status_code == 201
    assert second.status_code == 200
    assert second.headers["Idempotent-Replayed"] == "true"
    assert second.json()["booking_id"] == first.json()["booking_id"]
    assert seats_left(3) == before - 2   # only booked once
    cancel(first.json()["booking_id"])


def test_same_key_different_request_is_409():
    key = str(uuid.uuid4())
    first = http_book(3, 1, key=key)
    check_error_format(http_book(3, 3, key=key), 409, "IDEMPOTENCY_KEY_REUSED")
    cancel(first.json()["booking_id"])


def test_cancel_twice_returns_409():
    booking_id = http_book(3, 1).json()["booking_id"]
    r1 = requests.post(HTTP_URL + "/bookings/" + str(booking_id) + "/cancel", timeout=5)
    r2 = requests.post(HTTP_URL + "/bookings/" + str(booking_id) + "/cancel", timeout=5)
    assert r1.status_code == 200 and r1.json()["status"] == "cancelled"
    check_error_format(r2, 409, "ALREADY_CANCELLED")


def test_request_id_is_echoed():
    r = http_book(99, 1, request_id="my-trace-123")
    assert r.headers["X-Request-ID"] == "my-trace-123"
    assert r.json()["error"]["request_id"] == "my-trace-123"


def test_rate_limit_returns_429_with_retry_after():
    booked = []
    last = None
    for i in range(21):
        last = http_book(3, 1)
        if last.status_code == 201:
            booked.append(last.json()["booking_id"])
    check_error_format(last, 429, "RATE_LIMITED")
    assert int(last.headers["Retry-After"]) >= 1
    assert len(booked) == 20
    for booking_id in booked:
        cancel(booking_id)


def test_simulated_failure_returns_503():
    requests.post(HTTP_URL + "/chaos/inject?fail_next=1", timeout=5)
    check_error_format(http_book(3, 1), 503, "SERVICE_UNAVAILABLE")


# ---------------- grpc ----------------

def test_grpc_booking_ok_and_request_id_echoed():
    response, call = grpc_book(3, 1, key=str(uuid.uuid4()), request_id="grpc-trace-1")
    assert response.status == "confirmed" and response.seats == 1
    assert dict(call.trailing_metadata())["x-request-id"] == "grpc-trace-1"
    cancel(response.booking_id)


def test_grpc_unknown_event_is_not_found():
    with pytest.raises(grpc.RpcError) as e:
        grpc_book(99, 1)
    assert e.value.code() == grpc.StatusCode.NOT_FOUND


def test_grpc_invalid_seats_is_invalid_argument():
    with pytest.raises(grpc.RpcError) as e:
        grpc_book(3, 50)
    assert e.value.code() == grpc.StatusCode.INVALID_ARGUMENT


def test_grpc_and_http_share_the_same_database():
    before = seats_left(3)
    response, call = grpc_book(3, 2, key=str(uuid.uuid4()))
    assert seats_left(3) == before - 2          # http sees the grpc booking
    booking = requests.get(HTTP_URL + "/bookings/" + str(response.booking_id), timeout=5).json()
    assert booking["seats"] == 2
    cancel(response.booking_id)                 # and http can cancel it
    assert seats_left(3) == before


def test_grpc_repeat_key_is_replayed():
    key = str(uuid.uuid4())
    first, _ = grpc_book(3, 1, key=key)
    second, _ = grpc_book(3, 1, key=key)
    assert second.replayed is True
    assert second.booking_id == first.booking_id
    cancel(first.booking_id)
