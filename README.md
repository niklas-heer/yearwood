# Yearwood

**The database you won't outgrow.**

Yearwood is an experimental embedded database written in Rust. The goal is to start with one local file and keep the same history as your application grows.

Imagine a ticket shop that accidentally lets one buyer take every seat. When you fix the booking rule, which other buyers would have received tickets? Yearwood explores how to answer that question by branching from an earlier version and replaying the same requests. You can compare the outcomes without changing the original sales.

The first workload is a ticket shop with three seats. General tables, a production server and replication are open research questions. Use disposable data only.

See the [design decisions](decisions/) for the reasoning behind the project.
