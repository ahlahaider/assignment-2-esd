# generate_traffic.py
# makes a fixed, repeatable mix of successful and failing calls through
# BOTH http and grpc, so the grafana panels have data to show.
# successful bookings are cancelled again at the end of each round,
# so running this many times never runs the events out of seats.
#
# run: python generate_traffic.py            (8 rounds, about 40 seconds)
#      python generate_traffic.py --rounds 15

import argparse
import threading
import time
import uuid

import requests

from grpc_client import book as grpc_book

HTTP_URL = "http://localhost:8000"
GRPC_TARGET = "localhost:50051"
EVENT_ID = 3   # tech conference, 200 seats


def http_book(event_id, seats):
    response = requests.post(HTTP_URL + "/events/" + str(event_id) + "/bookings",
                             json={"seats": seats},
                             headers={"Idempotency-Key": str(uuid.uuid4())}, timeout=5)
    body = response.json()
    if response.status_code == 201:
        return response.status_code, body["booking_id"]
    return response.status_code, None


def grpc_call(event_id, seats, deadline=2.0, delay_ms=0):
    result = grpc_book(GRPC_TARGET, event_id, seats, deadline, "traffic-" + str(uuid.uuid4())[:8],
                       str(uuid.uuid4()), delay_ms)
    if result["ok"]:
        return result["status"], result["booking_id"]
    return result["status"], None


def slow_grpc_calls(count, delay_ms, results):
    # several slow calls at the same time, so "in flight" goes above 0
    threads = []
    for i in range(count):
        t = threading.Thread(target=lambda: results.append(grpc_call(EVENT_ID, 1, 5.0, delay_ms)))
        t.start()
        threads.append(t)
    return threads


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--rounds", type=int, default=8)
    args = parser.parse_args()

    # start with an empty rate-limit window, so earlier tests don't turn our
    # http calls into 429s (testing-only endpoint)
    requests.post(HTTP_URL + "/chaos/reset-rate-limit", timeout=5)
    requests.post(HTTP_URL + "/chaos/inject?fail_next=0&slow_next=0", timeout=5)

    totals = {}

    def count(name):
        totals[name] = totals.get(name, 0) + 1

    for round_number in range(1, args.rounds + 1):
        booked = []

        # http: 1 success + 1 failure (alternating 404 and 422). only 2 booking
        # calls per round so we stay under the rate limit (20 per 60s)
        status, booking_id = http_book(EVENT_ID, 1)
        count("HTTP " + str(status))
        if booking_id:
            booked.append(booking_id)
        if round_number % 2 == 0:
            status, _ = http_book(99, 1)
        else:
            status, _ = http_book(EVENT_ID, 50)
        count("HTTP " + str(status))

        # grpc: 2 successes + 2 failures
        for i in range(2):
            status, booking_id = grpc_call(EVENT_ID, 1)
            count("gRPC " + status)
            if booking_id:
                booked.append(booking_id)
        status, _ = grpc_call(99, 1)
        count("gRPC " + status)
        status, _ = grpc_call(EVENT_ID, 50)
        count("gRPC " + status)

        # every 2nd round: 3 slow grpc calls at once (fills the in-flight panel)
        # and one call whose deadline is shorter than the server delay
        slow_results = []
        threads = []
        if round_number % 2 == 1:
            threads = slow_grpc_calls(3, 2000, slow_results)
            status, booking_id = grpc_call(EVENT_ID, 1, deadline=0.5, delay_ms=1500)
            count("gRPC " + status + " (client side)")
        for t in threads:
            t.join()
        for status, booking_id in slow_results:
            count("gRPC " + status + " (slow)")
            if booking_id:
                booked.append(booking_id)

        # give the seats back so the event never fills up
        for booking_id in booked:
            requests.post(HTTP_URL + "/bookings/" + str(booking_id) + "/cancel", timeout=5)

        print("round " + str(round_number) + "/" + str(args.rounds) + " done")
        time.sleep(4)

    print("\nsummary of what was sent:")
    for name in sorted(totals):
        print("  " + name + ": " + str(totals[name]))
    print("\nnote: a call that hits its deadline is still finished (and booked) by the server,")
    print("so event 3 keeps 1 extra booked seat every 2nd round.")


if __name__ == "__main__":
    main()
