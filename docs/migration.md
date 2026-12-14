# Move a database from SQLite to redb

Use the old binary to export a consistent archive. Keep the original file and its sidecars until you have checked the new copy. Stop services before using file commands. Use a fresh destination on a local filesystem with hard links.

```sh
old-yearwood verify old.db
old-yearwood export old.db original.ywa
yearwood restore original.ywa new.db
yearwood verify new.db
yearwood export new.db restored.ywa
cmp original.ywa restored.ywa
```

A successful comparison checks every serialized command, outcome, parent, branch, version and commit digest. Restore builds the indexes again. Use `replica` and `sync` to recreate read-only copies. Restore creates a writable file even when the archive came from a replica.

The [last SQLite revision](https://github.com/niklas-heer/yearwood/tree/4c38f8e) has the old CLI and its tests. For the separate four-byte paging experiment, run that revision's `to-log` command and inspect the resulting native log with `yearwood inspect`. It only accepts the two bundled ticket rules. The relational archive and the ticket log are distinct formats.

The new engine locks the database file for the lifetime of the last cloned handle. In Rust, share a database with `db.clone()`. Separate applications can connect to one server. Close the handles before opening the same path again.
