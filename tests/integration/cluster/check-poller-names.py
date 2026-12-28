#!/usr/bin/env python3
"""Check OSD poller names through its SPDK JSON-RPC socket."""
import argparse
from collections import Counter
import json
import socket


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("socket", help="path to the OSD's SPDK Unix socket")
    parser.add_argument("expected", nargs="+", help="required poller names")
    parser.add_argument("--count", action="append", default=[], metavar="NAME=COUNT",
                        help="require an exact number of instances across all threads")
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
    names = Counter(
        poller["name"]
        for thread in response["result"]["threads"]
        for state in ("active_pollers", "timed_pollers", "paused_pollers")
        for poller in thread.get(state, ())
    )
    missing = sorted(set(args.expected) - names.keys())
    if missing:
        raise SystemExit(f"Missing pollers: {', '.join(missing)}; observed: {', '.join(sorted(names))}")
    for check in args.count:
        name, _, count = check.partition("=")
        if not name or not count.isdecimal():
            parser.error(f"invalid count check: {check}")
        if names[name] != int(count):
            raise SystemExit(f"{name}: expected {count} instances, found {names[name]}")
    print("Observed expected pollers:", ", ".join(args.expected + args.count))


if __name__ == "__main__":
    main()
