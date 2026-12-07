# caller.py
# pretends to be another service that books tickets through our http api.
# it shows three reliability ideas:
#
#   1. timeout         - never wait forever for an answer
#   2. retry + backoff - if the failure looks temporary, try again a few times,
#                        waiting a bit longer each time. we only retry because
#                        every booking sends an Idempotency-Key, so a repeat can
#                        never book seats twice.
#   3. circuit breaker - if the server keeps failing, stop calling it for a
#                        while (fail fast), then send one test call to see if
#                        it is back.
#
# run:  python caller.py                (runs the full demo against localhost:8000)
#       python caller.py --url http://localhost:8000

import argparse
import random
import time
import uuid

import requests

# ---- settings (these go in the report) ----
TIMEOUT_SECONDS = 2.0        # max wait for one attempt
MAX_ATTEMPTS = 3             # 1 first try + 2 retries
BACKOFF_BASE_SECONDS = 1.0   # waits 1s, then 2s (doubles each time) + small random jitter
MAX_RETRY_AFTER = 10         # if the server says 429 Retry-After, wait at most this long

BREAKER_FAILURE_THRESHOLD = 3   # this many failed attempts in a row opens the breaker
BREAKER_RECOVERY_SECONDS = 5.0  # how long the breaker stays open before a test call

# status codes that mean "temporary problem, trying again might work"
RETRYABLE_STATUS = [502, 503, 504]

start_time = time.time()


def log(message):
    # every line starts with the time since the script started, like a timeline
    elapsed = time.time() - start_time
    print("[t=" + format(elapsed, "5.1f") + "s] " + message)


class CircuitOpenError(Exception):
    pass


class CircuitBreaker:
    # states:
    #   CLOSED    - normal, calls go through
    #   OPEN      - too many failures, calls are blocked without contacting the server
    #   HALF_OPEN - recovery time passed, let ONE test call through
    def __init__(self, failure_threshold, recovery_seconds):
        self.failure_threshold = failure_threshold
        self.recovery_seconds = recovery_seconds
        self.state = "CLOSED"
        self.failures_in_a_row = 0
        self.opened_at = 0

    def before_call(self):
        if self.state == "OPEN":
            waited = time.time() - self.opened_at
            if waited >= self.recovery_seconds:
                self.state = "HALF_OPEN"
                log("  breaker: recovery time passed -> HALF_OPEN (sending one test call)")
            else:
                left = self.recovery_seconds - waited
                raise CircuitOpenError("circuit is OPEN, blocked without calling the server ("
                                       + format(left, ".1f") + "s until a test call is allowed)")

    def record_success(self):
        if self.state != "CLOSED":
            log("  breaker: test call worked -> CLOSED")
        self.state = "CLOSED"
        self.failures_in_a_row = 0

    def record_failure(self):
        self.failures_in_a_row += 1
        if self.state == "HALF_OPEN":
            self.state = "OPEN"
            self.opened_at = time.time()
            log("  breaker: test call failed -> OPEN again")
        elif self.failures_in_a_row >= self.failure_threshold and self.state == "CLOSED":
            self.state = "OPEN"
            self.opened_at = time.time()
            log("  breaker: " + str(self.failures_in_a_row) + " failures in a row -> OPEN")


class BookingCaller:
    def __init__(self, base_url):
        self.base_url = base_url
        self.breaker = CircuitBreaker(BREAKER_FAILURE_THRESHOLD, BREAKER_RECOVERY_SECONDS)

    def book(self, event_id, seats):
        # one "logical" booking. the idempotency key and request id are made once
        # and reused on every retry, so the server can tell it is the same booking
        idempotency_key = str(uuid.uuid4())
        request_id = str(uuid.uuid4())
        url = self.base_url + "/events/" + str(event_id) + "/bookings"
        headers = {"Idempotency-Key": idempotency_key, "X-Request-ID": request_id}

        log("book(event=" + str(event_id) + ", seats=" + str(seats) + ")  request_id=" + request_id[:8]
            + "  idempotency_key=" + idempotency_key[:8])

        attempt = 1
        while attempt <= MAX_ATTEMPTS:
            self.breaker.before_call()  # raises CircuitOpenError if the breaker is open

            problem = None
            wait_override = None
            try:
                response = requests.post(url, json={"seats": seats}, headers=headers, timeout=TIMEOUT_SECONDS)
            except requests.exceptions.Timeout:
                problem = "timeout after " + str(TIMEOUT_SECONDS) + "s"
            except requests.exceptions.ConnectionError:
                problem = "connection error (server down?)"
            else:
                if response.status_code in (200, 201):
                    self.breaker.record_success()
                    body = response.json()
                    note = ""
                    if body.get("replayed"):
                        note = "  <- replayed: server already had this booking, nothing booked twice"
                    log("  attempt " + str(attempt) + ": " + str(response.status_code) + " booking_id="
                        + str(body["booking_id"]) + note)
                    return body
                if response.status_code == 429:
                    # the server is fine, we are just too fast: wait as told, don't blame the server
                    retry_after = int(response.headers.get("Retry-After", "1"))
                    wait_override = min(retry_after, MAX_RETRY_AFTER)
                    problem = "429 rate limited (Retry-After " + str(retry_after) + "s)"
                elif response.status_code in RETRYABLE_STATUS:
                    problem = str(response.status_code) + " " + response.json()["error"]["code"]
                else:
                    # 400 / 404 / 409 / 422: our request is wrong, retrying won't help
                    self.breaker.record_success()  # the server answered properly, it is healthy
                    error = response.json()["error"]
                    log("  attempt " + str(attempt) + ": " + str(response.status_code) + " "
                        + error["code"] + " (not retrying, the request itself is wrong)")
                    return None

            # if we get here, the attempt failed in a way that might be temporary
            log("  attempt " + str(attempt) + ": FAILED - " + problem)
            if wait_override is None:
                self.breaker.record_failure()

            if attempt == MAX_ATTEMPTS:
                break
            if self.breaker.state == "OPEN":
                break  # no point retrying, the breaker just opened

            if wait_override is not None:
                wait = wait_override
            else:
                wait = BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)) + random.uniform(0, 0.3)
            log("  waiting " + format(wait, ".1f") + "s before retry")
            time.sleep(wait)
            attempt += 1

        log("  gave up on this booking")
        return None


def chaos(base_url, query):
    # tells the server to misbehave on purpose (test-only endpoint)
    requests.post(base_url + "/chaos/inject?" + query, timeout=5)


def safe_book(caller, event_id, seats):
    try:
        return caller.book(event_id, seats)
    except CircuitOpenError as e:
        log("  BLOCKED: " + str(e))
        return None


def run_demo(base_url):
    caller = BookingCaller(base_url)
    print("settings: timeout=" + str(TIMEOUT_SECONDS) + "s, max attempts=" + str(MAX_ATTEMPTS)
          + ", backoff=" + str(BACKOFF_BASE_SECONDS) + "s doubling + jitter, breaker opens after "
          + str(BREAKER_FAILURE_THRESHOLD) + " failures in a row, recovery=" + str(BREAKER_RECOVERY_SECONDS) + "s")
    # start from a clean state so the demo is repeatable
    chaos(base_url, "fail_next=0&slow_next=0")
    requests.post(base_url + "/chaos/reset-rate-limit", timeout=5)

    print("\n=== 1. normal calls: everything works ===")
    safe_book(caller, 1, 1)
    safe_book(caller, 1, 2)

    print("\n=== 2. short failure: server returns 503 twice, then recovers ===")
    chaos(base_url, "fail_next=2")
    safe_book(caller, 1, 1)

    print("\n=== 3. timeout: server is slow (2.5s) but still saves the booking ===")
    chaos(base_url, "slow_next=1&slow_seconds=2.5")
    safe_book(caller, 1, 1)

    print("\n=== 4. server keeps failing: breaker opens and blocks calls ===")
    chaos(base_url, "fail_next=100")
    safe_book(caller, 2, 1)
    safe_book(caller, 2, 1)
    safe_book(caller, 2, 1)

    print("\n=== 5. server fixed: wait for recovery, test call, breaker closes ===")
    chaos(base_url, "fail_next=0")
    log("server is healthy again, waiting " + str(BREAKER_RECOVERY_SECONDS) + "s for the breaker recovery period")
    time.sleep(BREAKER_RECOVERY_SECONDS)
    safe_book(caller, 2, 1)
    safe_book(caller, 2, 1)

    print("\nfinal breaker state: " + caller.breaker.state)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="reliable booking caller demo")
    parser.add_argument("--url", default="http://localhost:8000", help="base url of the ticket app")
    args = parser.parse_args()
    run_demo(args.url)
