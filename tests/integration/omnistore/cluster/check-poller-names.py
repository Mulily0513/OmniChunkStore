#!/usr/bin/env python3
"""Check OSD poller names through its SPDK JSON-RPC socket."""
import argparse
import json
import socket


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("socket", help="path to the OSD's SPDK Unix socket")
    parser.add_argument("expected", nargs="+", help="required poller names")
    args = parser.parse_args()

    request = {"jsonrpc": "2.0", "id": 1, "method": "thread_get_pollers"}
    decoder = json.JSONDecoder()
    with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as connection:
        connection.settimeout(5)
        connection.connect(args.socket)
        connection.sendall(json.dumps(request).encode() + b"\n")
        with connection.makefile(encoding="utf-8") as stream:
            payload = ""
            for line in stream:
                payload += line
                try:
                    response, _ = decoder.raw_decode(payload.lstrip())
                    break
                except json.JSONDecodeError:
                    continue
            else:
                raise SystemExit("SPDK RPC closed without a complete response")

    if "error" in response:
        raise SystemExit(f"thread_get_pollers failed: {response['error']}")
    names = {
        poller["name"]
        for thread in response["result"]["threads"]
        for state in ("active_pollers", "timed_pollers", "paused_pollers")
        for poller in thread.get(state, ())
    }
    missing = sorted(set(args.expected) - names)
    if missing:
        raise SystemExit(f"Missing pollers: {', '.join(missing)}; observed: {', '.join(sorted(names))}")
    print("Observed expected pollers:", ", ".join(args.expected))


if __name__ == "__main__":
    main()
