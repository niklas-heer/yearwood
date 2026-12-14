//! New files use a single ordered index for equality and range predicates.
use super::*;
use std::collections::BTreeMap;

pub(super) fn ordered(v: &Value) -> Vec<u8> {
    match v {
        Value::Integer(n) => (*n as u64 ^ (1 << 63)).to_be_bytes().to_vec(),
        Value::Text(s) => s.as_bytes().to_vec(),
        Value::Boolean(b) => vec![*b as u8],
    }
}
pub(super) fn index(
    post: &mut impl FnMut(Posting<'_>) -> Result<()>,
    r: &Record,
    (table, key): (&str, &str),
    ordered_only: bool,
    schema: &Schema,
    defaults: Option<&Row>,
    values: &Row,
) -> Result<()> {
    for col in &schema.indexes {
        let v = values
            .get(col)
            .or_else(|| defaults?.get(col))
            .context("missing indexed column")?;
        if !ordered_only {
            post((
                r.branch,
                table,
                col,
                &serde_json::to_vec(v)?,
                key,
                r.version,
            ))?;
        }
        if ordered_only || defaults.is_some() {
            post((
                r.branch,
                table,
                &format!("!{col}"),
                &ordered(v),
                key,
                r.version,
            ))?;
        }
    }
    Ok(())
}

#[derive(Deserialize, Serialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct RangeQuery {
    pub version: Version,
    pub table: String,
    pub column: String,
    pub lower: Value,
    pub upper: Value,
    pub after: Option<(Value, String)>,
    pub limit: Option<usize>,
    pub join: Option<Join>,
}
#[derive(Deserialize, Serialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Join {
    pub column: String,
    pub table: String,
}

#[derive(Serialize, Debug, PartialEq, Eq)]
pub struct RangePage {
    pub rows: Vec<JoinedRow>,
    pub next: Option<(Value, String)>,
}
#[derive(Serialize, Debug, PartialEq, Eq)]
pub struct JoinedRow {
    pub key: String,
    pub values: Row,
    pub joined: Option<Row>,
}

impl Database {
    /// Inclusive range, then primary key. A missing right-hand row yields null.
    pub fn range(&self, q: &RangeQuery) -> Result<RangePage> {
        let limit = q.limit.unwrap_or(50);
        ensure!((1..=256).contains(&limit), "limit must be 1 to 256");
        let s = self.snapshot()?;
        let mut lineage = Lineage::default();
        let v = q.version;
        let t = q.table.as_str();
        let schema = lineage.schema(&s, v, t)?;
        ensure!(schema.indexes.contains(&q.column), "column has no index");
        for val in [&q.lower, &q.upper] {
            schema.check_value(&q.column, val)?;
        }
        ensure!(q.lower <= q.upper, "reversed bounds");
        if let Some((a, _)) = &q.after {
            schema.check_value(&q.column, a)?;
        }
        if let Some(j) = &q.join {
            ensure!(
                schema.columns.get(&j.column) == Some(&Column::Text),
                "join needs a text key"
            );
            lineage.schema(&s, v, &j.table)?;
        }
        let built = s.ordered
            || matches!(
                lineage.row(&s, v, t, "")?.and_then(|r| r.command),
                Some(Command::AlterTable { .. })
            );
        let col = if built {
            format!("!{}", q.column)
        } else {
            q.column.clone()
        };
        // Seek past every posting of the last returned (value, primary key).
        // Legacy JSON values are not in comparison order, so scan those.
        let (lo, start_key, start_version) = match &q.after {
            Some((v, k)) if built && v >= &q.lower => (ordered(v), k.as_str(), Version::MAX),
            _ if built => (ordered(&q.lower), "", 0),
            _ => (vec![], "", 0),
        };
        let hi = ordered(&q.upper);
        let mut rows = BTreeMap::new();
        let mut depth = 0;
        while let Some((b, cutoff)) = lineage.segment(&s, v, depth)? {
            depth += 1;
            let mut last_post = None;
            let mut boundary: Option<(Vec<u8>, String)> = None;
            for entry in s
                .postings
                .range((b, t, col.as_str(), lo.as_slice(), start_key, start_version)..)?
            {
                let (p, _) = entry?;
                let (branch, table, c, bytes, k, version) = p.value();
                if (branch, table, c) != (b, t, col.as_str()) || (built && bytes > hi.as_slice()) {
                    break;
                }
                if boundary
                    .as_ref()
                    .is_some_and(|(v, key)| (bytes, k) >= (v.as_slice(), key.as_str()))
                {
                    break;
                }
                if version > cutoff
                    || last_post
                        .as_ref()
                        .is_some_and(|(v, key): &(Vec<u8>, String)| v == bytes && key == k)
                {
                    continue;
                }
                // All versions of this posting resolve to the same visible row.
                last_post = Some((bytes.to_vec(), k.to_owned()));
                let Some(row) = lineage.row(&s, v, t, k)? else {
                    continue;
                };
                let Some(value) = row.values().and_then(|r| r.get(&q.column)) else {
                    continue;
                };
                if value < &q.lower || value > &q.upper || (built && ordered(value) != bytes) {
                    continue;
                }
                let key = (value.clone(), k.to_owned());
                if q.after.as_ref().is_some_and(|a| &key <= a) {
                    continue;
                }
                rows.insert(key, row);
                if rows.len() > limit + 1 {
                    rows.pop_last();
                }
                if built && rows.len() > limit {
                    boundary = rows
                        .last_key_value()
                        .map(|((v, k), _)| (ordered(v), k.clone()));
                }
            }
        }
        let mut next = None;
        if rows.len() > limit {
            rows.pop_last();
            next = rows.last_key_value().map(|(key, _)| key.clone());
        }
        let mut results = vec![];
        for ((_, key), r) in rows {
            let values = r.values().context("missing values")?;
            let joined = if let Some(j) = &q.join
                && let Some(Value::Text(fk)) = values.get(&j.column)
                && !fk.is_empty()
            {
                lineage
                    .row(&s, v, &j.table, fk)?
                    .and_then(|r| r.values().cloned())
            } else {
                None
            };
            results.push(JoinedRow {
                key,
                values: values.clone(),
                joined,
            });
        }
        Ok(RangePage {
            rows: results,
            next,
        })
    }
}
