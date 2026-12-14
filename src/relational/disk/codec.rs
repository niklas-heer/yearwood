use super::*;
pub(super) const FORMAT: &str = "yearwood/2 morrow-lang/1.1.0 book(int,int,int) fuel=1024";

pub(super) fn key_parts(key: Key) -> (u8, u64) {
    match key {
        Key::Show(id) => (1, id.into()),
        Key::Buyer(id) => (2, id.into()),
        Key::Rule => (3, 0),
        Key::Sold(id) => (4, id.into()),
        Key::Owned(show, buyer) => (5, (u64::from(show) << 32) | u64::from(buyer)),
        Key::Request(id) => (6, id),
        Key::Write(id) => (7, id),
    }
}

// Use a fixed-width encoding for the hot path. Setup and fork commands are JSON.
pub(super) fn encode(record: &Record) -> Result<Vec<u8>> {
    if let (
        Some(Command::Book {
            id,
            show,
            buyer,
            quantity,
        }),
        Some(o),
    ) = (&record.command, record.outcome)
    {
        let mut bytes = Vec::with_capacity(37);
        bytes.push(match o.decision {
            Decision::Sold => 1,
            Decision::Full => 2,
            Decision::Limit => 3,
        });
        bytes.extend(id.to_le_bytes());
        for v in [*show, *buyer, *quantity, o.sold, o.owned] {
            bytes.extend(v.to_le_bytes());
        }
        bytes.extend(o.rule.to_le_bytes());
        Ok(bytes)
    } else {
        Ok(serde_json::to_vec(&record.command)?)
    }
}

pub(super) fn checksum(v: i64, b: i64, p: i64, bytes: &[u8]) -> u32 {
    let mut h = crc32fast::Hasher::new();
    for n in [v, b, p] {
        h.update(&n.to_le_bytes());
    }
    h.update(bytes);
    h.finalize()
}
pub(super) fn decode(version: i64, data: &[u8]) -> Result<Record> {
    let (branch, parent) = checked_header(version, data)?;
    unpack(version, branch, parent, &data[20..])
}

// Keep the checksum check even for records outside the selected lineage.
pub(super) fn checked_header(version: i64, data: &[u8]) -> Result<(i64, i64)> {
    ensure!(data.len() >= 20, "short record");
    let branch = i64::from_le_bytes(data[..8].try_into()?);
    let parent = i64::from_le_bytes(data[8..16].try_into()?);
    let crc = u32::from_le_bytes(data[16..20].try_into()?);
    ensure!(
        checksum(version, branch, parent, &data[20..]) == crc,
        "damaged record {version}"
    );
    Ok((branch, parent))
}
pub(super) fn unpack(version: i64, branch: i64, parent: i64, bytes: &[u8]) -> Result<Record> {
    ensure!(
        version > 0 && (0..version).contains(&parent) && (0..=version).contains(&branch),
        "damaged record {version}"
    );
    let (command, outcome) = if bytes.len() == 37 && matches!(bytes[0], 1..=3) {
        let field =
            |i: usize| -> Result<u32> { Ok(u32::from_le_bytes(bytes[i..i + 4].try_into()?)) };
        (
            Some(Command::Book {
                id: u64::from_le_bytes(bytes[1..9].try_into()?),
                show: field(9)?,
                buyer: field(13)?,
                quantity: field(17)?,
            }),
            Some(Outcome {
                decision: match bytes[0] {
                    1 => Decision::Sold,
                    2 => Decision::Full,
                    _ => Decision::Limit,
                },
                sold: field(21)?,
                owned: field(25)?,
                rule: i64::from_le_bytes(bytes[29..].try_into()?),
            }),
        )
    } else {
        (serde_json::from_slice(bytes)?, None)
    };
    ensure!(
        (branch == version) == command.is_none()
            && matches!(command, Some(Command::Book { .. })) == outcome.is_some(),
        "invalid record"
    );
    Ok(Record {
        version,
        branch,
        parent,
        command,
        outcome,
    })
}
pub(super) fn hash_record(digest: &mut Sha256, r: &Record, bytes: &[u8]) -> Result<()> {
    for n in [r.version, r.branch, r.parent, i64::try_from(bytes.len())?] {
        digest.update(n.to_le_bytes());
    }
    digest.update(bytes);
    Ok(())
}
pub(super) fn genesis() -> [u8; 32] {
    Sha256::new()
        .chain_update(FORMAT)
        .chain_update(FIXED)
        .finalize()
        .into()
}
