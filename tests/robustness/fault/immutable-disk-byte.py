import os
import sys

disk, phase = sys.argv[1:]
pattern = b"OMNI-DISK-CORRUPTION-FIXTURE-2026" * 128
damaged = bytearray(pattern)
damaged[0] ^= 1
if phase not in ("damage", "restore"):
    raise SystemExit(f"unexpected corruption phase: {phase}")
before, after = (pattern, damaged) if phase == "damage" else (damaged, pattern)
with open(disk, "r+b", buffering=0) as device:
    offset = 0
    carry = b""
    match = None
    while data := device.read(4 * 1024 * 1024):
        window = carry + data
        found = window.find(before)
        if found != -1:
            if match is not None or window.find(before, found + 1) != -1:
                raise SystemExit("test payload was found more than once; nothing modified")
            match = offset - len(carry) + found
        offset += len(data)
        carry = window[-(len(before) - 1):]
    if match is None:
        raise SystemExit("test payload not found; nothing modified")
    device.seek(match)
    if device.read(len(before)) != before:
        raise SystemExit("payload changed before fault injection")
    device.seek(match)
    if device.write(after[:1]) != 1:
        raise SystemExit("short disk write")
    os.fsync(device.fileno())
    device.seek(match)
    if device.read(len(after)) != after:
        raise SystemExit("persisted test payload differs from expected bytes")
    print(f"replica disk {phase}: byte offset {match}")
