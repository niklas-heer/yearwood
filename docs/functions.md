# Recalculate a charge on a branch

A Morrow function reads typed values and computes a new value for a cell. In one transaction you can read several tables, change several rows and feed the result of one call into another. A failed call aborts the transaction.

## A pricing mistake

The original function charges the full price. The replacement gives each customer 20 cents off. Start in an empty directory with the Yearwood binary on your path.

```sh
yearwood init shop.db
yearwood run shop.db '{"op":"write","branch":0,"commands":[
  {"op":"create_table","table":"orders","schema":{"columns":{"paid":"integer"}}},
  {"op":"put","table":"orders","key":"A","values":{"paid":0}},
  {"op":"function","name":"charge","source":"pub pure fn apply(price: Int) -> Int { price }"},
  {"op":"call","call":{"function":"charge","args":[240],"target":{"table":"orders","key":"A","column":"paid"}}}
]}'
yearwood run shop.db '{"op":"start_replay","from":2,"tip":4,"replacement":{"op":"function","name":"charge","source":"pub pure fn apply(price: Int) -> Int { price - 20 }"}}'
yearwood run shop.db '{"op":"resume_replay","branch":5,"limit":100}'
yearwood run shop.db '{"op":"diff","left":4,"right":9,"table":"orders"}'
```

The original charge is 240 cents. The new one is 220. Inspect either with `get` at the corresponding version. Each applied call records the function revision, arguments, target and resulting row. Reading, restoring and replicating that result never invoke the function.

## Function contract

A function exports `apply` with up to 32 arguments. Each argument is a literal or a cell reference such as `{"table":"prices","key":"item","column":"cents"}`. Replay resolves references again on the new branch. Use literals to record external inputs. The target must already exist and the result must match its column type.

Yearwood uses Morrow 1.1.0, an empty host linker and 1,024 units of execution fuel per call. Source can use up to 16 KiB. Each saved call and its resulting row must fit in 32 KiB of compact JSON. Use trusted code. Fuel limits execution and does not isolate compilation or memory use.

## Large histories

Use `start_replay` with a replacement `function` or booking `rule`. Keep its returned branch ID. Repeat `resume_replay` until `through` equals `tip`. Each page commits its checkpoint with the recalculated rows. Restarting after a lost reply continues from the latest checkpoint. The final call is safe to repeat. Starting again creates a separate branch.

The source tip stays fixed. Replay skips sibling writes, old receipts, checkpoints and definitions of the function being replaced. Other definitions run in their original order. Pick commit boundaries for the endpoints if you need whole transactions. Between endpoints, replay keeps each source transaction together. The page size targets 256 global versions by default and accepts 1 to 10,000. One larger transaction can exceed the target. When a page has no eligible commands, Yearwood keeps looking for work for up to 10,000 source versions. It finishes the transaction it reaches at that boundary. Working memory depends on page contents and fork depth. Earlier pages remain visible if a later page fails. Writing directly to the replay branch replaces its checkpoint and ends resumability.

For `diff`, pass two versions where the table exists. Each change includes the key and both row values. A missing row appears as null. Pass `next` as `after` until it is null, including after an empty page. The limit controls input keys per side. Inspect function revisions with `at` when two equal rows came from different code.

The [replay example](../examples/replay.rs) runs one million calls and closes the file halfway through replay. It checks both totals and verifies all indexes. Put temporary data on disk when testing under a memory limit. A memory-backed temporary directory also consumes that budget.

```sh
mkdir -p scratch
TMPDIR="$PWD/scratch" cargo run --locked --release --example replay
```

A local Linux run used a 256 MB memory limit with swap disabled. It replayed 1,000,000 calls over 1,001 pages in 25.48 seconds. The counter ended at 1,000,000 on the original branch and 2,000,000 on the replay branch. The process peaked at 43,748 KiB RSS. Verification ran after the timer stopped. The same test ran out of memory when the temporary file lived on tmpfs.

## Abort a batch on a failed condition

Install a function such as `pub pure fn apply(n: Int) -> Bool { n > 0 }` under the name `positive`. Put this command after the writes it should check.

```json
{"op":"require","function":"positive","args":[{"table":"sales","key":"a","column":"price"}]}
```

The function can read pending cells across tables and literal arguments. Only boolean true lets the batch proceed. A false result, wrong return type or trap rolls back the entire batch. Success records the arguments and function revision. Replay evaluates the condition again against the replay branch.
