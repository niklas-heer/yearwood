+++
schema_version = 1
id = "01M9S14X04XHFWFKJV356RKWF8"
title = "Place tenants before accepting writes"
date = "2026-12-14"
status = "proposed"
tags = ["replication"]
related_to = ["01M9RZHA5S9VGFBQCR6BBN0Z4K"]
+++

## Decision

Assign each named tenant to one etcd group through a conditional directory write. Hash the tenant and candidate names only during initial placement.

## Why

Recomputing a route after adding a group could silently send writes to a new empty history.

## Consequences

- Adding capacity leaves existing assignments intact. Changing a recorded cluster ID stops the client.
- Resolving a tenant requires directory quorum. A transaction stays within one tenant.
- Protect the directory together with the underlying histories.
