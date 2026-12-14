# Exercise failures before serving traffic

Run these checks in a trusted Linux checkout with synthetic data. They start disposable services and leave the installed writer alone.

## Local services

Run `mise run check-operations` for the TLS access checks, agent isolation, partition migration, cluster failures and a live recovery drill. Install the [development tools](../README.md#development), Python 3.11 or later, uv, OpenSSL 3, etcd 3.6, bubblewrap, GNU timeout and prlimit. The agent test needs user namespaces. The cluster tests use temporary certificates and real etcd processes. Moto runs on loopback. The command never contacts a hosted bucket.

The included [transport tests](s3.md) corrupt the archive, replace a manifest and remove the newest recovery point. The [hosted check](s3.md#use-hetzner-object-storage) requires explicit credentials and a disposable bucket.

## Partition two virtual machines and cut power

Build the release binary. This test needs a Linux x86-64 host with KVM, a readable kernel image, QEMU, static BusyBox, cpio, mkfs.ext4, modprobe and zstd. The kernel must boot an initramfs with virtio PCI, virtio block, ext4 and a serial console. The script loads virtio networking modules from the running kernel. Use a matching kernel image. Give it a short temporary directory path for QEMU's control sockets.

```sh
cargo build --locked --release
python3 -B tools/test_vm.py target/release/yearwood /path/to/static/busybox --count 3000
```

The [test](../tools/test_vm.py) creates two independent Linux guests with separate 256 MiB ext4 disks and 384 MiB of guest RAM each. A private virtual Ethernet link runs over loopback UDP. The harness forwards replication traffic between the two guest loopback services. It controls the guests through serial consoles.

1. Write a batch and wait for the follower to confirm the same cursor.
2. Disable the writer's network link. Write more batches. Check the reader every ten seconds and at the end of the outage. Its cursor must stay unchanged.
3. Reconnect and verify the full digest. Write once more. Kill both QEMU processes as soon as the writer answers.
4. Boot from the same disks. Run `verify` before opening each service. Check the acknowledged cursor and retry receipt.
5. Send another write and kill the writer without reading its reply. Reboot and retry. Require exactly one complete batch and matching digests on both machines.

One run acknowledged 3,000 isolated writes in 59.552 seconds. A second run under concurrent load took 74.967 seconds. Both disks passed verification after restart. The second run also checked the follower every ten seconds and recovered a lost reply. A later run with paged replication completed 3,000 isolated writes in 81.140 seconds and passed both reboot checks. Serial I/O contributes to elapsed time. The guests share a physical host. Killing QEMU removes guest memory while the host storage stays powered. The test cannot establish durability through loss of controller power or a host filesystem failure.

## Recover a lost reply on two machines

At revision `d841c86`, a Linux writer and a macOS follower ran on separate physical machines. The follower accepted a loopback source, so a temporary proxy forwarded its replication requests over a TLS connection. The proxy pinned the test certificate. The Linux host initiated TCP because inbound connections timed out.

1. Commit a synthetic buyer with `write_once`. Confirm that both machines return version 2 and the same digest.
2. Disconnect the proxy and stop the follower. Commit a second buyer. After the writer responds to the relay, kill the writer process and drop the remote reply.
3. Verify and restart the writer. Retry the identical request. Check that the isolated follower still reports version 2.
4. Reconnect and restart the follower. Check both cursors, stop the follower and run `yearwood verify` on its file.

The retry and the recovered follower both returned version 4 and the same 32-byte digest. Both files passed verification. The machines stayed powered. This drill covers a lost reply, process restart and replica catch-up. It provides no evidence about physical power loss or a multi-host etcd election.

## Concurrent service workload

```sh
python3 -B tools/soak.py target/release/yearwood --clients 8 --batches 12500
```

Each client takes its own fork and sends one durable buyer creation per batch. Every tenth batch it retries the write and checks the stored command. Each client retries its first receipt again at the end. The [driver](../tools/soak.py) stops the server, verifies the file and checks the exact global version. Throughput includes retries and reads. Latency measures the first write round trip over plaintext loopback. File verification runs outside the timer.

On one Linux host, eight clients completed 100,000 durable batches in 470.614 seconds, or 212.5 batches per second. Median write latency was 31.656 ms. The 95th percentile was 50.873 ms and the 99th was 60.776 ms. The slowest response took 990.035 ms. The final file used 64,270,336 bytes and verified at version 200,008. Other integration tests and both virtual machines shared the host for part of this run. These figures describe a busy development machine with one writer.

### Concurrent write comparison

I alternated the release binary at `885388b` with the grouped writer on the same host. Each run used eight clients, 500 writes per branch and a fresh file. The three pairs went from 810.6 to 1,451.3, 196.0 to 515.8 and 190.2 to 767.2 batches per second. The 99th percentile went from 14.127 to 15.264 ms in the fastest pair. It fell from 92.340 to 22.184 ms and from 90.702 to 14.530 ms in the other two. Host load varied during compilation. All six files verified. These short runs measure independent branches. A single busy branch still requires a flush for each new request.

### Restore many small commits

The archive contained 1,000 separate buyer writes and 1,000 receipts. Restores took 1.608, 12.781 and 5.930 seconds with the release build at `885388b`. The same archive took 0.080, 0.197 and 0.246 seconds with deferred flushes during the private rebuild. Exporting each restored file reproduced the input archive byte for byte. Timings include opening the CLI and verifying the rebuilt history. They exclude the comparison export. Large batches have a different cost profile.

### Retry an unchanged booking

A repeated booking and a completed replay now return the recorded result without flushing an empty transaction. On one local plaintext service I created a buyer and a ten-seat show, booked one seat and repeated the same request over one connection. After ten warmups I timed 500 replies and checked each against the original. The head stayed at version 3. Median latency fell from 1.097 ms at `b30836a` to 0.037 ms. The 99th percentile fell from 2.942 to 0.126 ms.
