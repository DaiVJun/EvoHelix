"""Execute one code case passed on stdin inside a resource-bounded work directory."""
import json
from pathlib import Path
import resource
import subprocess
import sys
import tempfile
import time


def _apply_child_limits():
    """Guard against fork bombs and runaway memory growth inside the sandbox."""
    try:
        resource.setrlimit(resource.RLIMIT_NPROC, (32, 32))
    except (ValueError, OSError):
        pass
    try:
        limit_bytes = 128 * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (limit_bytes, limit_bytes))
    except (ValueError, OSError):
        pass


def main():
    case = json.load(sys.stdin)
    with tempfile.TemporaryDirectory(dir="/tmp") as directory:
        root = Path(directory)
        for name, content in case["files"].items():
            path = Path(name)
            if path.is_absolute() or ".." in path.parts:
                raise ValueError(f"expected a work-directory relative path: {name}")
            destination = root / path
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_text(content, encoding="utf-8")
        started = time.time_ns() // 1_000_000
        begin = time.monotonic_ns()
        try:
            proc = subprocess.run(
                case["command"],
                cwd=root,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                timeout=case["seconds"],
                preexec_fn=_apply_child_limits,
            )
            code, output, timed_out = proc.returncode, proc.stdout, False
        except subprocess.TimeoutExpired as err:
            code, output, timed_out = -1, err.stdout or b"", True
        print(json.dumps({
            "exit_code": code,
            "output": output.decode(errors="replace"),
            "timed_out": timed_out,
            "started_unix_ms": started,
            "duration_ms": (time.monotonic_ns() - begin) // 1_000_000,
        }))


if __name__ == "__main__":
    main()
