# Branch a ticket shop

A branch shares every earlier decision through one version. A booking changes the number sold for a show and the number owned by that buyer at that show. A declined request keeps its receipt and leaves both counts alone.

The [Rust API](../src/relational/mod.rs) offers a small in-memory model and a persistent SQLite adapter. Both use the same Rust transaction planner. The SQLite adapter commits the records, row indexes, branch head and a SHA-256 digest together. A record carries a checksum so a historical read can reject damaged data. Opening a file checks the format and tail. It does not scan every row.

- Branch zero starts empty at version zero. Each command creates a global version. A fork's version is also its new branch ID.
- A write accepts up to 10,000 commands on one branch. The whole batch succeeds or fails together. A later command can use earlier rows in that batch. Historical reads can inspect each command after commit.
- Show and buyer IDs are unsigned 32-bit integers. Each booking needs an existing show and buyer, a positive quantity and an unsigned 64-bit request ID. A successful booking uses that ID as its key.
- Repeating a booking returns the original record. Changing its payload conflicts. A fork inherits only requests through its base. Other operations lack retry keys.
- A rule command records and activates a Morrow source file on its branch. The default is [fixed.mr](../fixed.mr). The function reads owned seats, group size and free seats. It returns 0 for a sale, 1 for a full show or 2 for a buyer limit. Rust rejects overselling even if the rule approves it. Invalid inputs and VM errors abort the batch.
- Replay creates a fork, installs one replacement rule and applies up to 9,999 source commands in order. It skips source rule changes and fork markers. Reads use recorded decisions without executing Morrow.

The [adapter](../src/relational/sqlite.rs) indexes each changed row by branch, key and version. A fork writes a parent reference and metadata. No show, buyer, booking or index entries from the parent need copying. An inherited row can require a lookup per ancestor branch. Deep forks cost more to read.

Use synthetic labels. Earlier names and rule sources stay in history. This experiment has fixed tables, one writer at a time and no access controls.
