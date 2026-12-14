//! Ordered indexes are opt-in through alter_table, keeping existing files readable.
use super::*;
use std::collections::BTreeMap;

fn ordered(v: &Value) -> Vec<u8> {
    match v {
        Value::Integer(n) => (*n as u64 ^ (1 << 63)).to_be_bytes().to_vec(),
        Value::Text(s) => s.as_bytes().to_vec(),
        Value::Boolean(b) => vec![*b as u8],
    }
}
pub(super) fn index(
    post: &mut impl FnMut(Posting<'_>) -> Result<()>,
    r: &Record,
    table: &str,
    key: &str,
    schema: &Schema,
    defaults: Option<&Row>,
    values: &Row,
) -> Result<()> {
    for col in &schema.indexes {
        let v = values
            .get(col)
            .or_else(|| defaults?.get(col))
            .context("missing indexed column")?;
        post((
            r.branch,
            table,
            col,
            &serde_json::to_vec(v)?,
            key,
            r.version,
        ))?;
        if defaults.is_some() {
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

#[derive(Deserialize, Debug)]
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
#[derive(Deserialize, Debug)]
#[serde(deny_unknown_fields)]
pub struct Join {
    pub column: String,
    pub table: String,
}

impl Database {
    /// Inclusive range, then primary key. A missing right-hand row yields null.
    pub fn range(&self, q: &RangeQuery) -> Result<serde_json::Value> {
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
        let built = matches!(
            lineage.row(&s, v, t, "")?.and_then(|r| r.command),
            Some(Command::AlterTable { .. })
        );
        let col = if built {
            format!("!{}", q.column)
        } else {
            q.column.clone()
        };
        let lo = if built { ordered(&q.lower) } else { vec![] };
        let hi = ordered(&q.upper);
        let mut rows = BTreeMap::new();
        let mut depth = 0;
        while let Some((b, cutoff)) = lineage.segment(&s, v, depth)? {
            depth += 1;
            for entry in s
                .postings
                .range((b, t, col.as_str(), lo.as_slice(), "", 0)..)?
            {
                let (p, _) = entry?;
                let (branch, table, c, bytes, k, version) = p.value();
                if (branch, table, c) != (b, t, col.as_str()) || (built && bytes > hi.as_slice()) {
                    break;
                }
                if version > cutoff {
                    continue;
                }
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
                rows.insert(key, row.clone());
                if rows.len() > limit + 1 {
                    rows.pop_last();
                }
                if built
                    && rows.len() > limit
                    && rows
                        .last_key_value()
                        .is_some_and(|((x, k2), _)| (x, k2.as_str()) <= (value, k))
                {
                    break;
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
            results.push(serde_json::json!({"key":key,"values":values,"joined":joined}));
        }
        Ok(serde_json::json!({"rows":results,"next":next}))
    }
}
