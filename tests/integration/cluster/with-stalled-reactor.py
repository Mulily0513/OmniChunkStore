import ctypes
import os
from pathlib import Path
import subprocess
import sys


PTRACE_SEIZE = 0x4206
PTRACE_INTERRUPT = 0x4207
PTRACE_DETACH = 17
WAIT_ALL_THREADS = 0x40000000


def run_with_stalled_reactor(pid, cpu, command):
    task_dir = Path(f"/proc/{pid}/task")
    (thread_id,) = (
        int(entry.name)
        for entry in task_dir.iterdir()
        if (entry / "comm").read_text().strip() == f"reactor_{cpu}"
    )
    libc = ctypes.CDLL(None, use_errno=True)
    libc.ptrace.argtypes = (ctypes.c_uint, ctypes.c_int, ctypes.c_void_p, ctypes.c_void_p)
    libc.ptrace.restype = ctypes.c_long

    def ptrace(request):
        if libc.ptrace(request, thread_id, None, None) == -1:
            error = ctypes.get_errno()
            raise OSError(error, os.strerror(error), str(thread_id))

    ptrace(PTRACE_SEIZE)
    ptrace(PTRACE_INTERRUPT)
    _, status = os.waitpid(thread_id, WAIT_ALL_THREADS)
    if not os.WIFSTOPPED(status):
        raise RuntimeError(f"reactor {thread_id} did not stop: {status}")
    try:
        return subprocess.run(command, check=False).returncode
    finally:
        ptrace(PTRACE_DETACH)


if __name__ == "__main__":
    raise SystemExit(run_with_stalled_reactor(int(sys.argv[1]), int(sys.argv[2]), sys.argv[3:]))
