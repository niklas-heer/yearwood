+++
schema_version = 1
id = "01M9S2B9CJ0BVREAJH93ZJ8FFG"
title = "Build ordered indexes at a versioned schema change"
date = "2026-12-14"
status = "proposed"
tags = ["storage"]
+++

## Decision

Add columns with immutable defaults and rebuild ordered indexes in the schema transaction. Project missing values at the read version.

## Why

Existing archives contain equality indexes. Their stored decisions must keep their original bytes while forks evolve independently.

## Consequences

- Changing a schema scans the visible table and adds index space.
- Old equality indexes support range queries by scanning until an alteration builds ordered postings.
