# Capture and apply one replication push

This example uses Python 3, chunkdb_server and chunk-cli. It starts two disposable, unauthenticated servers on loopback and removes their temporary directories when it finishes. For a running service, use authenticated connections as described in [Operate a follower table](REPLICATION.md).

The example reads the complete HELLO and WATCH replies before writing on a separate connection. It saves just the first replication push to a temporary `push.resp`, including the original RESP3 headers, binary payloads and line endings.

```sh docs-check-shell
python3 - <<'PY'
from contextlib import contextmanager
import os
from pathlib import Path
import re
import socket
import subprocess
import tempfile


@contextmanager
def local_server(directory):
    command = [os.environ.get("EXAMPLE_SERVER", "chunkdb_server"),
               "--host", "127.0.0.1", "--port", "0", "--auth", "none",
               "--data-dir", directory, "--workers", "2", "--feed-progress-ms", "60000"]
    with subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True) as server:
        startup = []
        try:
            for line in server.stdout:
                startup.append(line)
                ready = re.search(r" ready to accept connections .* port=(\d+)\b", line)
                if ready:
                    yield int(ready[1])
                    return
            raise RuntimeError("server never became ready:\n" + "".join(startup))
        finally:
            server.terminate()
            server.communicate(timeout=5)


def cql(port, *args):
    env = os.environ.copy()
    env.pop("CHUNKDB_PASSWORD", None)
    return subprocess.check_output(
        ["chunk-cli", "--uri", f"chunk://127.0.0.1:{port}/", *args], env=env, text=True, timeout=5)


def read_frame(stream):
    header = stream.readline()
    if len(header) < 3 or not header.endswith(b"\r\n") or header.startswith(b"-"):
        raise RuntimeError(f"missing frame or server error: {header!r}")
    kind = header[:1]
    if kind == b"$":
        size = int(header[1:-2])
        body = stream.read(size + 2)
        if len(body) != size + 2 or not body.endswith(b"\r\n"):
            raise RuntimeError("incomplete bulk frame")
        return header + body
    if kind in b"*%>":
        count = int(header[1:-2]) * (2 if kind == b"%" else 1)
        return header + b"".join(read_frame(stream) for _ in range(count))
    if kind in b"+:(_#,":
        return header
    raise RuntimeError(f"unexpected RESP3 frame type: {kind!r}")


with tempfile.TemporaryDirectory() as directory:
    root = Path(directory)
    with local_server(str(root / "primary")) as primary, local_server(str(root / "follower")) as follower:
        cql(primary, "CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH durability_mode = 'fsync-wal'")
        epoch = re.search(r"^epoch = ([0-9a-f]{32})$", cql(primary, "DESCRIBE world"), re.MULTILINE)[1]
        cql(follower, f"CREATE TABLE world (kind u8) CHUNK 2 x 2 WITH follower = '{epoch}'")
        with socket.create_connection(("127.0.0.1", primary), timeout=5) as watch, watch.makefile("rb") as stream:
            watch.sendall(b"HELLO 3\r\n")
            if not read_frame(stream).startswith(b"%"):
                raise RuntimeError("expected HELLO reply")
            watch.sendall(b"WATCH world REPLICATION\r\n")
            if not read_frame(stream).startswith(b"%"):
                raise RuntimeError("expected WATCH start reply")
            cql(primary, "SET BLOCK 0 0 IN world kind = 1")
            push = read_frame(stream)
            if not push.startswith(b">10\r\n$11\r\nreplication\r\n"):
                raise RuntimeError("expected a replication push")
        output = root / "push.resp"
        output.write_bytes(push)
        print(cql(follower, "--in", str(output), "APPLY $1"), end="")
        print(cql(follower, "GET BLOCK 0 0 FROM world"), end="")
PY
```

```output
applied
kind = 1
```
