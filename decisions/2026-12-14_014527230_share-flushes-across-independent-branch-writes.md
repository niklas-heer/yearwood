+++
schema_version = 1
id = "01M9S3KSXYTH3ET7PETVR64RJV"
title = "Share flushes across independent branch writes"
date = "2026-12-14"
status = "proposed"
+++

## Decision

Plan queued writes to distinct branches from a common snapshot. Chain their digests in request order and commit the file once before sending success replies.

## Why

A durable flush per small request limits concurrent clients. Each branch has a fixed parent, so writes to other branches cannot change its inputs.

## Consequences

- The archive and replica stream retain individual commit boundaries.
- A storage failure can leave several clients uncertain. Retrying each original request resolves it.
- A repeated branch ends the group. Concurrent readers can see the last committed snapshot until the whole group lands.
