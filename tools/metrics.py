"""Write a Prometheus textfile from one Yearwood service."""

import argparse
import json
import os
import socket
import ssl
import tempfile
import time
from pathlib import Path


def scrape(host, port):
    directory = os.getenv("YEARWOOD_TLS_DIR")
    with socket.create_connection((host, port), timeout=5) as raw:
        if directory is not None:
            tls = Path(directory)
            ctx = ssl.create_default_context(cafile=tls / "ca.crt")
            ctx.load_cert_chain(tls / "identity.crt", tls / "identity.key")
            stream = ctx.wrap_socket(raw, server_hostname=host)
        else:
            if host not in ("127.0.0.1", "::1"):
                raise ValueError("remote metrics require mutual TLS")
            stream = raw
        with stream, stream.makefile("rb") as reader:
            stream.sendall(b'{"op":"metrics"}\n')
            return json.loads(reader.readline(4096))["ok"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("host")
    parser.add_argument("port", type=int)
    parser.add_argument("dest", type=Path)
    args = parser.parse_args()
    lines = ["yearwood_up 0"]
    try:
        metrics = scrape(args.host, args.port)
        fields = (
            "local_version",
            "uptime_seconds",
            "requests_total",
            "errors_total",
            "worker_microseconds_total",
            "write_groups_total",
            "grouped_requests_total",
        )
        lines = ["yearwood_up 1"] + [f"yearwood_{key} {int(metrics[key])}" for key in fields]
    finally:
        lines.append(f"yearwood_scrape_timestamp_seconds {int(time.time())}")
        with tempfile.NamedTemporaryFile(mode="w", dir=args.dest.parent, delete=False) as file:
            file.write("\n".join(lines) + "\n")
        os.replace(file.name, args.dest)


if __name__ == "__main__":
    main()
