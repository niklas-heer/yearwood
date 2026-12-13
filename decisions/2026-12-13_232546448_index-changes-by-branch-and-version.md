+++
schema_version = 1
id = "01M9RVM1JGV9E142ZNA18Q0DK9"
title = "Index changes by branch and version"
date = "2026-12-13"
status = "proposed"
tags = ["storage"]
+++

## Decision

Try one immutable record per command and index only the rows it changes in the relational workload.

## Why

A four-byte snapshot could hold the original demo. Copying all shows, buyers and bookings at every fork would make the cost grow with the database.

## Consequences

- Rust checks references and capacity in both stores. Morrow decides the sale.
- A fork shares its parent's history through one version. Reads may visit every ancestor branch.
- Measure deep reads and write costs before choosing a permanent index.
