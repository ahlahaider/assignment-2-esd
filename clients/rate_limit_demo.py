# rate_limit_demo.py
# shows the rate limit on POST /events/{event_id}/bookings:
# sends requests quickly until the server answers 429, prints Retry-After,
# waits that long, and shows that calls are allowed again.
#
# run: python rate_limit_demo.py

import time
import uuid

import requests

URL = "http://localhost:8000"


def book():
    return requests.post(URL + "/events/3/bookings", json={"seats": 1},
                         headers={"Idempotency-Key": str(uuid.uuid4())}, timeout=5)


def main():
    # start with an empty window so the numbers are easy to read (testing-only endpoint)
    requests.post(URL + "/chaos/reset-rate-limit", timeout=5)
    requests.post(URL + "/chaos/inject?fail_next=0&slow_next=0", timeout=5)

    start = time.time()
    booked = []
    retry_after = None
    for i in range(1, 24):
        r = book()
        elapsed = format(time.time() - start, "4.1f")
        if r.status_code == 429:
            retry_after = int(r.headers["Retry-After"])
            print("[t=" + elapsed + "s] request " + str(i).rjust(2) + ": 429 " + r.json()["error"]["code"]
                  + "  Retry-After: " + str(retry_after) + "s")
        else:
            booked.append(r.json()["booking_id"])
            print("[t=" + elapsed + "s] request " + str(i).rjust(2) + ": " + str(r.status_code)
                  + "  X-RateLimit-Remaining: " + r.headers.get("X-RateLimit-Remaining"))

    if retry_after is not None:
        print("\nwaiting " + str(retry_after) + "s as the server told us (Retry-After)...")
        time.sleep(retry_after)
        r = book()
        elapsed = format(time.time() - start, "4.1f")
        print("[t=" + elapsed + "s] after waiting: " + str(r.status_code)
              + "  X-RateLimit-Remaining: " + r.headers.get("X-RateLimit-Remaining"))
        if r.status_code == 201:
            booked.append(r.json()["booking_id"])

    # give the seats back
    for booking_id in booked:
        requests.post(URL + "/bookings/" + str(booking_id) + "/cancel", timeout=5)
    print("\n(cancelled the " + str(len(booked)) + " test bookings again)")


if __name__ == "__main__":
    main()
