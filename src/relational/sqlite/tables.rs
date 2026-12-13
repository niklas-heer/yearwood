use super::*;
use crate::relational::tables::{self, Selection};

const CREATE: &str = "CREATE TABLE IF NOT EXISTS postings(
 b INTEGER, tbl TEXT, col TEXT, val BLOB, k TEXT, v INTEGER,
 PRIMARY KEY(b,tbl,col,val,k,v)) WITHOUT ROWID";

fn index(filter: Option<&Filter>) -> Result<(&str, Vec<u8>)> {
    match filter {
        Some(f) => Ok((&f.column, serde_json::to_vec(&f.value)?)),
        None => Ok(("", Vec::new())),
    }
}

impl TableHistory for Connection {
    fn local_row(
        &self,
        branch: i64,
        cutoff: i64,
        table: &str,
        key: &str,
    ) -> Result<Option<Record>> {
        if key.is_empty() && !self.table_exists(None, "postings")? {
            return Ok(None);
        }
        let v: Option<i64> = self
            .prepare_cached(
                "SELECT v FROM postings WHERE b=? AND tbl=? AND col='' AND val=x'' AND k=? AND v<=?
              ORDER BY v DESC LIMIT 1",
            )?
            .query_row(params![branch, table, key, cutoff], |row| row.get(0))
            .optional()?;
        v.map(|v| {
            let record = self.record(v)?;
            ensure!(
                record.branch == branch && record.row_address() == Some((table, key)),
                "bad primary index"
            );
            Ok(record)
        })
        .transpose()
    }
    fn candidates(
        &self,
        branch: i64,
        cutoff: i64,
        q: &Selection<'_>,
        after: &str,
    ) -> Result<Vec<String>> {
        let (col, val) = index(q.filter)?;
        let mut stmt = self.prepare_cached(
            "SELECT DISTINCT k FROM postings WHERE b=? AND tbl=? AND col=? AND val=? AND k>? AND v<=?
             ORDER BY k LIMIT ?",
        )?;
        Ok(stmt
            .query_map(
                params![
                    branch,
                    q.table,
                    col,
                    val,
                    after,
                    cutoff,
                    i64::try_from(q.count)?
                ],
                |row| row.get(0),
            )?
            .collect::<rusqlite::Result<_>>()?)
    }
}

// Rebuild or verify the very same pointers from a commit. Never trust a
// client to supply an index entry. Each commit belongs to one branch.
#[derive(Default)]
pub(super) struct Projection {
    schemas: HashMap<String, Schema>,
}
impl Projection {
    pub fn visit(&mut self, conn: &Connection, r: &Record, verify: bool) -> Result<i64> {
        let Some((table, key)) = r.row_address() else {
            return Ok(0);
        };
        if matches!(r.command, Some(Command::CreateTable { .. })) && !verify {
            conn.execute_batch(CREATE)?;
        }
        let mut statement = conn.prepare_cached(if verify {
            "SELECT 1 FROM postings WHERE b=? AND tbl=? AND col=? AND val=? AND k=? AND v=?"
        } else {
            "INSERT INTO postings VALUES(?,?,?,?,?,?)"
        })?;
        let mut count = 0;
        let mut post = |col: &str, val: &[u8]| -> Result<()> {
            let args = params![r.branch, table, col, val, key, r.version];
            if verify {
                ensure!(
                    statement.exists(args)?,
                    "missing table index at {}",
                    r.version
                );
            } else {
                statement.execute(args)?;
            }
            count += 1;
            Ok(())
        };
        post("", &[])?;
        if let Some(Command::Put { values, .. }) = &r.command {
            let schema = match self.schemas.entry(table.to_owned()) {
                std::collections::hash_map::Entry::Vacant(slot) => {
                    slot.insert(Lineage::default().schema(conn, r.parent, table)?)
                }
                std::collections::hash_map::Entry::Occupied(slot) => slot.into_mut(),
            };
            for col in &schema.indexes {
                post(
                    col,
                    &serde_json::to_vec(values.get(col).context("missing indexed column")?)?,
                )?;
            }
        }
        Ok(count)
    }
}

impl Database {
    pub fn schema(&self, v: Version, table: &str) -> Result<Schema> {
        let tx = self.conn.unchecked_transaction()?;
        Lineage::default().schema(&*tx, v, table)
    }
    pub fn get(&self, v: Version, table: &str, key: &str) -> Result<Option<Record>> {
        let tx = self.conn.unchecked_transaction()?;
        tables::get(&*tx, v, table, key)
    }
    pub fn select(
        &self,
        v: Version,
        table: &str,
        filter: Option<&Filter>,
        after: &str,
        limit: usize,
    ) -> Result<Page> {
        let tx = self.conn.unchecked_transaction()?;
        tables::select(&*tx, v, table, filter, after, limit)
    }
}
