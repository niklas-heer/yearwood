//! Pin grants to the authenticated leaf certificate, never to request fields.
use super::*;
use serde::Deserialize;
use std::collections::{BTreeMap, BTreeSet};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Grant {
    #[serde(default)]
    admin: bool,
    #[serde(default)]
    monitor: bool,
    #[serde(default)]
    replicate: bool,
    #[serde(default)]
    branches: BTreeSet<i64>,
    #[serde(default)]
    read: BTreeSet<String>,
    #[serde(default)]
    write: BTreeSet<String>,
}
pub type Policy = Arc<BTreeMap<String, Arc<Grant>>>;
pub fn load(tls: bool) -> Result<Option<Policy>> {
    let Some(file) = std::env::var_os("YEARWOOD_ACL") else {
        return Ok(None);
    };
    ensure!(tls, "YEARWOOD_ACL requires mutual TLS");
    let grants: BTreeMap<String, Grant> = serde_json::from_slice(&std::fs::read(file)?)?;
    ensure!(
        !grants.is_empty()
            && grants.keys().all(|k| k.len() == 64
                && k.bytes()
                    .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))),
        "expected lowercase SHA-256 certificate fingerprints"
    );
    Ok(Some(Arc::new(
        grants.into_iter().map(|(k, v)| (k, Arc::new(v))).collect(),
    )))
}
impl Grant {
    fn contains(set: &BTreeSet<String>, v: &Value) -> bool {
        v.as_str().is_some_and(|s| set.contains(s))
    }
    pub fn allows(&self, db: &Database, q: &Value) -> bool {
        if self.admin {
            return true;
        }
        let branch = q["branch"]
            .as_i64()
            .is_some_and(|b| self.branches.contains(&b));
        match q["op"].as_str() {
            Some("identity") => true,
            Some("metrics") => self.monitor,
            Some("cursor" | "changes" | "confirmed") => self.replicate,
            Some("head") => branch,
            Some("get" | "schema" | "select" | "range") => {
                Self::contains(&self.read, &q["table"])
                    && (q["join"].is_null() || Self::contains(&self.read, &q["join"]["table"]))
                    && q["version"]
                        .as_i64()
                        .and_then(|v| {
                            if v == 0 {
                                Some(0)
                            } else {
                                db.at(v).ok().map(|r| r.branch)
                            }
                        })
                        .is_some_and(|b| self.branches.contains(&b))
            }
            Some("write_once") => {
                branch
                    && q["commands"].as_array().is_some_and(|commands| {
                        !commands.is_empty()
                            && commands.iter().all(|cmd| {
                                matches!(cmd["op"].as_str(), Some("put" | "delete"))
                                    && Self::contains(&self.write, &cmd["table"])
                            })
                    })
            }
            _ => false,
        }
    }
    // A computed row can contain a call with literals and references to other tables.
    pub fn restrict(&self, q: &Value, v: &mut Value) {
        if self.admin {
            return;
        }
        fn redact(r: &mut Value) {
            if r["command"]["op"] == "applied" {
                let c = &mut r["command"];
                *c = json!({"op":"put","key":c["call"]["target"]["key"],"table":c["call"]["target"]["table"],"values":c["values"]});
            }
        }
        match q["op"].as_str() {
            Some("get") => redact(v),
            Some("select") => {
                if let Some(rows) = v["rows"].as_array_mut() {
                    for r in rows {
                        redact(r)
                    }
                }
            }
            _ => {}
        }
    }
}
