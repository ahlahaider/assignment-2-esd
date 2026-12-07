# compare_http_grpc.py
# sends the same bookings through BOTH doors (http and grpc) and prints the
# status each one returns, side by side. used for the part b report table.
#
# run: python compare_http_grpc.py

import uuid

import requests

from grpc_client import book as grpc_book

HTTP_URL = "http://localhost:8000"
GRPC_TARGET = "localhost:50051"

cases = [
    ("success",              1, 2),
    ("event does not exist", 99, 1),
    ("too many seats (50)",  1, 50),
]


def http_book(event_id, seats, request_id):
    response = requests.post(HTTP_URL + "/events/" + str(event_id) + "/bookings",
                             json={"seats": seats},
                             headers={"X-Request-ID": request_id, "Idempotency-Key": str(uuid.uuid4())},
                             timeout=2)
    body = response.json()
    if "error" in body:
        return str(response.status_code) + " " + body["error"]["code"]
    return str(response.status_code) + " booking_id=" + str(body["booking_id"])


def main():
    for name, event_id, seats in cases:
        print("=== " + name + " (event_id=" + str(event_id) + ", seats=" + str(seats) + ") ===")

        request_id = "http-" + str(uuid.uuid4())[:8]
        print("  HTTP : " + http_book(event_id, seats, request_id) + "   request_id=" + request_id)

        request_id = "grpc-" + str(uuid.uuid4())[:8]
        result = grpc_book(GRPC_TARGET, event_id, seats, 2.0, request_id, str(uuid.uuid4()))
        if result["ok"]:
            text = "OK booking_id=" + str(result["booking_id"])
        else:
            text = result["status"] + " (" + result["error_code"] + ")"
        print("  gRPC : " + text + "   request_id=" + result["request_id"])
        print()

    events = requests.get(HTTP_URL + "/events", timeout=2).json()
    print("seats left after both (one shared database):")
    for event in events:
        print("  " + event["name"] + ": " + str(event["seats_left"]))


if __name__ == "__main__":
    main()
