+++
schema_version = 1
id = "01MA8JSBR3EVQM3S4RC1SKDV95"
title = "Decouple history format from Morrow minor versions"
date = "2026-12-20"
status = "accepted"
tags = ["storage", "compatibility", "replay"]
+++

## Decision

Identify stored Yearwood histories by the Morrow 1.x compatibility family (morrow-lang/1 in yearwood/3 and morrow-lang 1 in Catalog) instead of a specific Morrow minor release.

## Why

Baking morrow-lang/1.1.0 into the format string and genesis digest forced every Morrow 1.x upgrade to either leave new files mislabeled or break genesis hashes. Morrow's 1.x compatibility contract keeps language behavior compatible across 1.x releases, so the format identity should track the major contract rather than minor or patch releases.

## Consequences

- New relational databases and archives use yearwood/3 morrow-lang/1 and reject older yearwood/2 morrow-lang/1.1.0 files explicitly instead of risking silent genesis-digest divergence.
- Future Morrow 1.x upgrades do not require format label churn.
- Catalog writes morrow-lang 1 and still reads legacy morrow-lang 1.1.0 histories because its runtime field is not hashed into a shared genesis cursor.
- Replaying stored Morrow source still recompiles on the active 1.x compiler; exact cross-release fuel invariance would require storing compiled MRBC bytecode alongside source.
