//! Append-only storage. Each successful append is a durability boundary.
use anyhow::{Result, ensure};

use std::{
    fs::File,
    io::{Read, Seek, Write},
    path::Path,
};

pub trait Store {
    fn load(&mut self) -> Result<Vec<Vec<u8>>>;
    fn commit(&mut self, seq: usize, data: &[u8]) -> Result<()>;
}

pub trait Disk {
    fn contents(&mut self) -> Result<Vec<u8>>;
    fn truncate(&mut self, len: usize) -> Result<()>;
    fn append_sync(&mut self, data: &[u8]) -> Result<()>;
}
impl Disk for File {
    fn contents(&mut self) -> Result<Vec<u8>> {
        self.rewind()?;
        let mut bytes = Vec::new();
        self.read_to_end(&mut bytes)?;
        Ok(bytes)
    }
    fn truncate(&mut self, len: usize) -> Result<()> {
        self.set_len(len.try_into()?)?;
        self.sync_all()?;
        Ok(())
    }
    fn append_sync(&mut self, data: &[u8]) -> Result<()> {
        self.write_all(data)?;
        self.sync_all()?;
        Ok(())
    }
}

pub struct Log<D>(pub D);
impl Log<File> {
    pub fn file(path: &Path, new: bool) -> Result<Self> {
        let file = File::options()
            .read(true)
            .append(true)
            .create_new(new)
            .open(path)?;
        file.try_lock()?;
        Ok(Self(file))
    }
}
const MAGIC: &[u8; 4] = b"MRL1";
const HEADER: usize = 16;
const MAX_RECORD: usize = 64 * 1024;
fn checksum(seq: usize, data: &[u8]) -> Result<u32> {
    let mut crc = crc32fast::Hasher::new();
    crc.update(&u64::try_from(seq)?.to_le_bytes());
    crc.update(data);
    Ok(crc.finalize())
}
pub fn frame(seq: usize, data: &[u8]) -> Result<Vec<u8>> {
    ensure!(data.len() <= MAX_RECORD, "record too large");
    let len = u32::try_from(data.len())?;
    let mut bytes = Vec::with_capacity(HEADER + data.len());
    bytes.extend(MAGIC);
    bytes.extend(len.to_le_bytes());
    bytes.extend((!len).to_le_bytes());
    bytes.extend(checksum(seq, data)?.to_le_bytes());
    bytes.extend(data);
    Ok(bytes)
}
fn frame_len(header: &[u8], pos: usize) -> Result<usize> {
    ensure!(&header[..4] == MAGIC, "unknown frame at {pos}");
    let len = u32::from_le_bytes(header[4..8].try_into()?);
    ensure!(
        (!len).to_le_bytes() == header[8..12],
        "invalid length at {pos}"
    );
    let len = usize::try_from(len)?;
    ensure!(len <= MAX_RECORD, "invalid size at {pos}");
    Ok(len)
}

// Read-only comparison on complete files. Recovery of a short tail stays in load().
pub(crate) fn read_frame(reader: &mut impl Read, seq: usize, buf: &mut Vec<u8>) -> Result<()> {
    let mut header = [0; HEADER];
    reader.read_exact(&mut header)?;
    let len = frame_len(&header, seq)?;
    buf.resize(len, 0);
    reader.read_exact(buf)?;
    ensure!(
        checksum(seq, buf)?.to_le_bytes() == header[12..16],
        "bad checksum for record {seq}"
    );
    Ok(())
}
impl<D: Disk> Store for Log<D> {
    fn load(&mut self) -> Result<Vec<Vec<u8>>> {
        let bytes = self.0.contents()?;
        let mut records = Vec::new();
        let mut pos = 0;
        while bytes.len() - pos >= HEADER {
            let header = &bytes[pos..pos + HEADER];
            let len = frame_len(header, pos)?;
            let Some(data) = bytes[pos + HEADER..].get(..len) else {
                break;
            };
            ensure!(
                checksum(records.len(), data)?.to_le_bytes() == header[12..16],
                "corrupt frame at {pos}"
            );
            records.push(data.to_vec());
            pos += HEADER + len;
        }
        // Only a short final append is repairable. Never drop a full bad frame.
        if pos < bytes.len() {
            ensure!(pos > 0, "incomplete database header");
            self.0.truncate(pos)?;
        }
        Ok(records)
    }
    fn commit(&mut self, seq: usize, data: &[u8]) -> Result<()> {
        self.0.append_sync(&frame(seq, data)?)
    }
}
