+++
schema_version = 1
id = "01M9RT91X0V6BEV14W24QEQZ4M"
title = "Name the database Yearwood"
date = "2026-12-14"
status = "accepted"
tags = ["product"]
+++
## Decision

Call the database Yearwood and use “The database you won't outgrow” as its design goal.

## Why

A tree keeps its earlier growth in its rings. A developer should be able to start with a local file, trace earlier decisions and keep that history as the application grows.

## Consequences

- Test growth by moving real application data and checking that earlier versions still mean the same thing.
- Keep a small embedded starting point. Measure the extra work that serving and replication would impose on a local application.
- Describe which workloads work today and which still require experiments.
