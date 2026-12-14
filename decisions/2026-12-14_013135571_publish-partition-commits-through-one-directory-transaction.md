+++
schema_version = 1
id = "01M9S2TDRKEV8C4793KPVFPTSH"
title = "Publish partition commits through one directory transaction"
date = "2026-12-14"
status = "proposed"
tags = ["cluster"]
+++

## Decision

Stage immutable commits on independent groups. Publish all affected tips and the retry receipt in one conditional directory transaction. Compare the placement epoch on every move and write.

## Why

A client can stop between writes to separate groups. A shared visibility decision keeps partial results out of reads and lets a new client recover the outcome.

## Consequences

- The directory is required for every transaction.
- Failed uploads and retired placements retain data.
- The protocol serves new partitioned tables and keeps existing branch histories separate.
