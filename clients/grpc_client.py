# grpc_client.py
# calls the grpc booking service directly (no browser, no http).
# the generated stub (booking_pb2_grpc.BookingServiceStub) turns a normal
# python function call into a grpc message sent over the network.
#
# examples:
#   python grpc_client.py --event-id 1 --seats 2
#   python grpc_client.py --event-id 99 --seats 1            (fails: NOT_FOUND)
#   python grpc_client.py --event-id 1 --seats 1 --deadline 0.5 --simulate-delay-ms 1500   (DEADLINE_EXCEEDED)
#   python grpc_client.py --event-id 1 --seats 2 --idempotency-key my-key-1   (run twice: 2nd is replayed)
#
# every call sends an idempotency key (a new one is made if you don't pass one).
# this matters for DEADLINE_EXCEEDED: the client gave up, but the server may still
# have finished the booking. retrying with the SAME key (printed below) is safe,
# the server returns the existing booking instead of booking the seats again.

import argparse
import uuid

import grpc

import booking_pb2
import booking_pb2_grpc


def book(target, event_id, seats, deadline, request_id, idempotency_key, simulate_delay_ms=0):
    # returns a dict with what happened, so other scripts can reuse this
    channel = grpc.insecure_channel(target)
    stub = booking_pb2_grpc.BookingServiceStub(channel)
    request = booking_pb2.BookTicketRequest(event_id=event_id, seats=seats,
                                            idempotency_key=idempotency_key or "")
    # the request id goes in metadata, so the server logs it -> same id in kibana
    metadata = [("x-request-id", request_id)]
    if simulate_delay_ms > 0:
        # testing only: ask the server to be slow (works when the server has GRPC_CHAOS=1)
        metadata.append(("x-simulate-delay-ms", str(simulate_delay_ms)))

    try:
        # timeout = the deadline: if no answer within this many seconds, grpc gives up
        response, call = stub.BookTicket.with_call(request, timeout=deadline, metadata=metadata)
        trailing = dict(call.trailing_metadata() or [])
        result = {
            "ok": True,
            "status": "OK",
            "booking_id": response.booking_id,
            "event_name": response.event_name,
            "seats": response.seats,
            "replayed": response.replayed,
            "request_id": trailing.get("x-request-id", request_id),
        }
    except grpc.RpcError as e:
        trailing = {}
        try:
            trailing = dict(e.trailing_metadata() or [])
        except Exception:
            pass
        result = {
            "ok": False,
            "status": e.code().name,          # e.g. NOT_FOUND, DEADLINE_EXCEEDED
            "details": e.details(),           # the message from the server
            "error_code": trailing.get("error-code", "-"),
            "request_id": trailing.get("x-request-id", request_id),
        }
    finally:
        channel.close()
    return result


def main():
    parser = argparse.ArgumentParser(description="grpc booking client")
    parser.add_argument("--target", default="localhost:50051", help="grpc server host:port")
    parser.add_argument("--event-id", type=int, required=True)
    parser.add_argument("--seats", type=int, default=1)
    parser.add_argument("--deadline", type=float, default=2.0, help="seconds before giving up")
    parser.add_argument("--request-id", default=None, help="trace id (a new one is made if not given)")
    parser.add_argument("--idempotency-key", default=None,
                        help="reuse on retries to avoid double booking (a new one is made if not given)")
    parser.add_argument("--simulate-delay-ms", type=int, default=0, help="testing only: make the server slow")
    args = parser.parse_args()

    request_id = args.request_id or str(uuid.uuid4())
    idempotency_key = args.idempotency_key or str(uuid.uuid4())
    print("calling BookTicket(event_id=" + str(args.event_id) + ", seats=" + str(args.seats)
          + ") deadline=" + str(args.deadline) + "s request_id=" + request_id)
    print("idempotency_key=" + idempotency_key)

    result = book(args.target, args.event_id, args.seats, args.deadline, request_id, idempotency_key,
                  args.simulate_delay_ms)

    if result["ok"]:
        print("grpc status: OK")
        print("booking_id=" + str(result["booking_id"]) + " event=" + result["event_name"]
              + " seats=" + str(result["seats"]) + " replayed=" + str(result["replayed"]))
    else:
        print("grpc status: " + result["status"])
        print("details: " + str(result["details"]) + "   error-code: " + result["error_code"])
        if result["status"] in ("DEADLINE_EXCEEDED", "UNAVAILABLE"):
            print("the server may still have booked the seats. to retry safely, run again with:")
            print("  --idempotency-key " + idempotency_key)
    print("request_id echoed by server: " + result["request_id"])


if __name__ == "__main__":
    main()
