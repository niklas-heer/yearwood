# Query a table at any version

Give a table a string primary key and declare the columns you want to search. Each write keeps the previous row in history. A fork shares the table and all its indexes through the chosen version.

## Try a task list

Run these commands from the project root. The first batch creates a table and a task. The next two commands fork the database and finish the task on the new branch.

```sh
cargo build --locked
yw=target/debug/yearwood
db="$(mktemp -d)/tasks.db"
"$yw" init "$db"
"$yw" run "$db" '{"op":"write","branch":0,"commands":[{"op":"create_table","table":"tasks","schema":{"columns":{"done":"boolean","title":"text"},"indexes":["done"]}},{"op":"put","table":"tasks","key":"a","values":{"title":"Ship","done":false}}]}'
"$yw" run "$db" '{"op":"fork","from":2}'
"$yw" run "$db" '{"op":"write","branch":3,"commands":[{"op":"put","table":"tasks","key":"a","values":{"title":"Ship","done":true}}]}'
"$yw" run "$db" '{"op":"select","table":"tasks","version":2,"filter":{"column":"done","value":false}}'
"$yw" run "$db" '{"op":"select","table":"tasks","version":4,"filter":{"column":"done","value":false}}'
```

The first query returns task `a`. The second returns an empty page. Delete the task on the fork and inspect the earlier version.

```sh
"$yw" run "$db" '{"op":"write","branch":3,"commands":[{"op":"delete","table":"tasks","key":"a"}]}'
"$yw" run "$db" '{"op":"get","table":"tasks","key":"a","version":5}'
"$yw" run "$db" '{"op":"get","table":"tasks","key":"a","version":4}'
"$yw" run "$db" '{"op":"schema","table":"tasks","version":2}'
```

At version 5, `get` returns `null`. Version 4 still returns the complete record, including the version that wrote the row. Deletion leaves earlier values in the archive and on replicas. Use synthetic data.

## Read and write rules

- Use the same JSON with the [local service](service.md). In Rust, pass `Command::CreateTable`, `Put` and `Delete` to `write` on `Memory` or `Database`. You can include [ticket commands](relational.md) in the same atomic batch.
- Table and column names take 1 to 64 ASCII letters, digits or `_` characters. A primary key takes 1 to 256 UTF-8 bytes. The key is separate from the columns.
- Declare 1 to 64 columns of type `text`, `boolean` or signed 64-bit `integer`. Every `put` inserts or replaces one complete row. Its compact JSON command can use up to 32 KiB. A missing row on `delete`, a type mismatch or a duplicate table aborts the batch.
- Use `select` without a filter to list rows in key order by UTF-8 bytes. A filter matches one indexed column by exact value. Each page contains up to `limit` records (1 to 256, default 50). Pass the returned `next` as `after` with the same version and filter. Stop when `next` is null.
- Use [schema changes and indexed joins](#change-a-schema-and-join-older-rows) on the disk store. Only primary keys enforce uniqueness. [Morrow functions](functions.md) can read cells across tables and update existing rows.

redb stores pointers to row versions for each primary key and indexed value. Reads merge candidate keys from each ancestor up to its fork point, then check the latest visible row. Many edits to the same values can make a short page expensive. The in-memory model scans history. Restore and replication rebuild indexes from the commands. Run `yearwood verify DB` to check every pointer.

Use the [migration guide](migration.md) for older relational files. Upgrade all readers before writing a table. Older binaries cannot decode the new commands.

## Reproduce the indexed reads

Run `cargo run --locked --release --example tables`. The [example](../examples/tables.rs) inserts 100,000 synthetic tasks in batches of 1,000. It moves one group of 100 tasks on a fork, reopens the file and checks the updated groups. It then reads all 1,000 groups at the original version and checks each returned version in key order. A full verification follows the timed reads.

A pre-migration SQLite run used a 256 MB memory limit with swap disabled. Inserts took 1.22 seconds. The 1,000 historical queries and their checks took 1.67 seconds. The process peaked at 27,584 KiB RSS. The main database file used 17,838,080 bytes after reopening. This run used a warm filesystem cache and one indexed integer column. It says little about workloads with heavy updates or large text values.

On redb, one local run under the same memory cap took 1.04 seconds to insert and 313 ms to query and check those rows. Peak RSS reached 39,740 KiB. The file occupied 35,655,680 bytes by length, including unused space.

## Change a schema and join older rows

Use `alter_table` in a write batch. Supply the complete new schema and a typed default for each new column. Existing columns keep their types and historical defaults. You can add or remove indexes. For example, a sales table already has a text customer key and an integer price.

```json
{"op":"alter_table","table":"sales","schema":{"columns":{"person":"text","price":"integer","paid":"boolean"},"indexes":["price","paid"]},"defaults":{"paid":false}}
```

Reads at the new version fill in missing values. Earlier versions and sibling branches keep the old schema. The original decision stays intact in `at`. New writes supply every column. Altering a table builds ordered indexes over its visible rows in the same transaction. Budget for a scan and extra index space. Forks alone still copy no rows.

```json
{"op":"range","version":9,"table":"sales","column":"price","lower":-10,"upper":100,"join":{"column":"person","table":"people"},"limit":20}
```

Rust callers pass a `RangeQuery` to `Database::range` and receive a `RangePage` of typed rows. The bounds are inclusive. Equal values sort by primary key. Pass the returned `next` pair as `after` at the same version until it returns null. The optional left join looks up a text key in the other table at that version. A missing match gives `joined: null`. New files use one ordered index for equality and range queries from the first write. Older files scan the original equality index until a schema change builds ordered entries. To upgrade all existing tables, export the history, restore to a fresh file and verify the result. Earlier binaries reject the new local file format. They can still restore archives containing commands they understand.

Run `python3 -B tools/ranges.py target/release/yearwood` to read ten rows near the end of 10,000 indexed integers. Add `--previous PATH` to compare with a pre-change development binary that supports schema changes. The test compares exports byte for byte and checks that the earlier binary can restore the new archive.

On one Linux host we timed 50 warm requests before any schema change. Median latency fell from 22.71 ms at `1d77bf7` to 0.114 ms. After reapplying the same schema, the medians were 0.169 and 0.117 ms. The two files occupied 4,354,048 and 3,690,496 bytes respectively. These numbers include loopback and JSON processing.

## Cost of looking up a schema

Yearwood resolves each table definition once per pinned read or write plan. A later query starts with an empty cache so it can see a different branch or schema. The [table workload](../examples/tables.rs) read 1,000 indexed pages in 658, 1,274 and 844 ms before caching. The corresponding runs took 373, 309 and 1,224 ms with caching. All six files had the same size. Host load varied enough that one pair regressed. Use the example on your own workload before setting a latency budget.
