"""Crash two Linux guests with independent ext4 disks and a private virtual link."""

import argparse
import contextlib
import json
import os
import re
import select
import shutil
import socket
import subprocess
import tempfile
import time
from pathlib import Path

INIT = """#!/bin/sh
set -e
export PATH=/bin
/bin/busybox --install -s /bin
mount -t proc proc /proc
mount -t sysfs sys /sys
mount -t devtmpfs dev /dev
exec </dev/ttyS0 >/dev/ttyS0 2>&1
stty raw -echo
ip link set lo up
for m in /mods/*.ko; do test ! -f "$m" || insmod "$m"; done
ip link set eth0 up
ip addr add 192.0.2.$node/24 dev eth0
mount -t ext4 /dev/vda /data
cd /data
if test -f db; then
    yearwood verify db
fi
if test "$node" = 1; then
    test -f db || yearwood init db
    yearwood serve db 127.0.0.1:7400 >/ready &
    nc -lk -p 7401 -e /writer &
else
    test -f db || yearwood replica db
    nc -lk -p 7401 -s 127.0.0.1 -e /remote &
    yearwood follow db 127.0.0.1:7400 127.0.0.1:7401 >/ready 2>/log &
fi
while ! test -s /ready; do usleep 20000; done
echo READY
exec nc 127.0.0.1 7400
"""


def initrd(args, work):
    root = work / "root"
    for folder in ("bin", "dev", "proc", "sys", "data", "mods"):
        (root / folder).mkdir(parents=True)
    shutil.copy(args.busybox, root / "bin/busybox")
    (root / "bin/sh").symlink_to("busybox")
    shutil.copy(args.exe, root / "bin/yearwood")
    for lib in re.findall(r"/[^\s]+", subprocess.check_output(["ldd", args.exe], text=True)):
        dst = root / lib[1:]
        dst.parent.mkdir(parents=True, exist_ok=True)
        shutil.copy(lib, dst)
    modules = subprocess.check_output(["modprobe", "--show-depends", "virtio_net"], text=True)
    for i, line in enumerate(modules.splitlines()):
        if line.startswith("insmod "):
            src = Path(line.split()[1])
            target = root / f"mods/{i}.ko"
            if src.suffix == ".zst":
                target.write_bytes(subprocess.check_output(["zstd", "-dc", src]))
            else:
                shutil.copy(src, target)
    for name, script in {
        "init": INIT,
        "writer": "#!/bin/sh\nexec nc 127.0.0.1 7400\n",
        "remote": "#!/bin/sh\nexec nc 192.0.2.1 7401\n",
    }.items():
        (root / name).write_text(script)
        (root / name).chmod(0o755)
    with (work / "initrd").open("wb") as file:
        subprocess.run(
            ["cpio", "-o", "-H", "newc", "--quiet"],
            input="".join(str(p.relative_to(root)) + "\n" for p in root.rglob("*")),
            cwd=root,
            text=True,
            stdout=file,
            check=True,
        )


def line(process, timeout=12):
    data = bytearray()
    deadline = time.monotonic() + timeout
    while not data.endswith(b"\n"):
        if not select.select([process.stdout], [], [], max(0, deadline - time.monotonic()))[0]:
            raise TimeoutError(f"serial timeout {data[-200:]}")
        chunk = process.stdout.read(1)
        if not chunk:
            raise RuntimeError(f"guest stopped {data[-200:]}")
        data.extend(chunk)
    return data.strip()


@contextlib.contextmanager
def guest(args, work, node, ports):
    disk = work / f"disk{node}"
    if not disk.exists():
        with disk.open("wb") as file:
            file.truncate(256 * 1024 * 1024)
        subprocess.run(["mkfs.ext4", "-q", "-F", disk], check=True)
    network = f"socket,id=link,udp=127.0.0.1:{ports[2 - node]},localaddr=127.0.0.1:{ports[node - 1]}"
    cmd = [
        args.qemu,
        "-accel",
        "kvm",
        "-cpu",
        "host",
        "-m",
        "384M",
        "-display",
        "none",
        "-monitor",
        "none",
        "-serial",
        "stdio",
        "-no-reboot",
        "-kernel",
        args.kernel,
        "-initrd",
        work / "initrd",
        "-append",
        f"console=ttyS0 quiet panic=-1 node={node}",
        "-drive",
        f"file={disk},format=raw,if=virtio,cache=none",
        "-netdev",
        network,
        "-device",
        f"virtio-net-pci,netdev=link,mac=52:54:00:00:01:0{node},romfile=",
        "-qmp",
        f"unix:{work}/{node}.sock,server=on,wait=off",
    ]
    if args.bios:
        cmd.extend(["-L", args.bios])
    with subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, bufsize=0) as proc:
        try:
            while (data := line(proc)) != b"READY":
                print(node, data[:180], flush=True)
            print("ready", node, flush=True)
            yield proc
        finally:
            proc.kill()
            proc.wait()


def link(work, up):
    with socket.socket(socket.AF_UNIX) as qmp:
        qmp.settimeout(4)
        qmp.connect(str(work / "1.sock"))
        with qmp.makefile("rb") as reader:
            reader.readline()
            for cmd in [
                {"execute": "qmp_capabilities"},
                {"execute": "set_link", "arguments": {"name": "link", "up": up}},
            ]:
                qmp.sendall(json.dumps(cmd).encode() + b"\n")
                while "event" in (reply := json.loads(reader.readline())):
                    pass
                assert "return" in reply, reply


def ask(proc, request):
    proc.stdin.write(json.dumps(request).encode() + b"\n")
    result = json.loads(line(proc))
    assert "ok" in result, result
    return result["ok"]


def wait_for(reader, receipt, writer):
    keepalive = time.monotonic() + 10
    deadline = time.monotonic() + 240
    while time.monotonic() < deadline:
        if ask(reader, {"op": "cursor"}) == receipt:
            return
        if time.monotonic() >= keepalive:
            assert ask(writer, {"op": "cursor"}) == receipt
            keepalive = time.monotonic() + 10
        time.sleep(0.1)
    raise TimeoutError("replica did not converge")


def exercise(args, work):
    initrd(args, work)
    with socket.socket(type=socket.SOCK_DGRAM) as a, socket.socket(type=socket.SOCK_DGRAM) as b:
        for sock in (a, b):
            sock.bind(("127.0.0.1", 0))
        ports = [sock.getsockname()[1] for sock in (a, b)]

    def write(i):
        return {
            "op": "write_once",
            "branch": 0,
            "expected": 2 * i,
            "id": i,
            "commands": [{"op": "buyer", "id": i, "name": "Synthetic"}],
        }

    with guest(args, work, 1, ports) as writer, guest(args, work, 2, ports) as reader:
        first = ask(writer, write(0))
        wait_for(reader, first, writer)
        link(work, False)
        start = time.monotonic()
        # Check isolation throughout the outage and stay below the idle timeout.
        check_at = start + 10
        for i in range(1, args.count + 1):
            last = ask(writer, write(i))
            if time.monotonic() >= check_at:
                assert ask(reader, {"op": "cursor"}) == first
                check_at = time.monotonic() + 10
        elapsed = time.monotonic() - start
        assert ask(reader, {"op": "cursor"}) == first
        link(work, True)
        wait_for(reader, last, writer)
        ack = ask(writer, write(args.count + 1))
        writer.kill()
        reader.kill()
        print(
            f"{args.count} durable writes in {elapsed:.3f}s during partition, caught up and cut guest power", flush=True
        )
    with guest(args, work, 1, ports) as writer, guest(args, work, 2, ports) as reader:
        assert ask(writer, {"op": "cursor"}) == ack
        assert ask(writer, write(args.count + 1)) == ack
        wait_for(reader, ack, writer)
        print("Both disks verified after reboot and the last receipt matched")
        uncertain = write(args.count + 2)
        writer.stdin.write(json.dumps(uncertain).encode() + b"\n")
        writer.kill()
    with guest(args, work, 1, ports) as writer, guest(args, work, 2, ports) as reader:
        prior = ask(writer, {"op": "cursor"})
        assert prior == ack or prior[0] == ack[0] + 2
        retry = ask(writer, uncertain)
        assert retry[0] == ack[0] + 2 and retry == ask(writer, uncertain)
        wait_for(reader, retry, writer)
        print("Retry after loss of the reply produced exactly one complete batch")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("exe", type=Path)
    parser.add_argument("busybox", type=Path)
    parser.add_argument("--qemu", default="qemu-system-x86_64")
    parser.add_argument("--kernel", default=f"/usr/lib/modules/{os.uname().release}/vmlinuz")
    parser.add_argument("--bios")
    parser.add_argument("--count", type=int, default=200)
    args = parser.parse_args()
    if args.count < 1:
        parser.error("use a positive write count")
    with tempfile.TemporaryDirectory() as work:
        exercise(args, Path(work))
