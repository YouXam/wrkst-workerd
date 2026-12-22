// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! Importing a namespace's objects from before cluster mode into the bucket.
//!
//! An instance kept a namespace's Durable Objects on its own disk
//! (`durableObjectStorage.localDisk`); the command line's `import-durable-objects`
//! (`cli/import.rs`) copies them into the cluster's bucket.
//!
//! Each object goes in as the state a claim recovers: a snapshot of its databases as session 1
//! (`log::snapshot_file`), then a `leader.json` with no leader, at epoch 1, open at it
//! (`LeaderRecord::imported`). The first claim takes the object over at epoch 2, recovering 1,
//! and opening it replaces the snapshot with one of its own session (`leader.rs`); nothing else
//! in the cluster changes.
//!
//! Two things a local store holds besides the databases: its alarms (`metadata.sqlite`'s
//! `_cf_ALARM`, which the old scheduler woke actors by) and the fact that the directory is the
//! cluster's now (`.cluster`, `actor.rs`'s `claim_directory`). The import indexes the alarms
//! under [`NODE`], a node no instance is, whose alarms an instance adopts (`alarms.rs`'s
//! `orphans`), and writes the marker last, once every object is in the bucket.

use std::collections::BTreeMap;
use std::path::Path;
use std::path::PathBuf;

use crate::Bucket;
use crate::Error;
use crate::Guard;
use crate::Result;
use crate::alarms;
use crate::leadership::LeaderRecord;
use crate::leadership::leader_key;
use crate::log;
use crate::namespace_hash;
use crate::object_prefix;

/// The node an import's alarms are indexed under. No instance takes this name, so the alarms
/// loop finds its entries without a node record, and a survivor adopts them.
const NODE: &str = "import";

/// The session the epoch an imported object is at holds: 1, so that its claim's epoch is 2, and
/// the epoch it recovers is not the none of 0.
const SESSION: u32 = 1;

/// One Durable Object's files in a namespace directory from before cluster mode.
#[derive(Clone, Debug)]
pub struct Object {
    /// The actor's key: the hex of its id, which the namespace files it under
    /// (`actor_id_key`).
    pub key: String,
    /// Each database, the root's first, with the lane the cluster files it under: `db` for the
    /// root, and for a facet the names of its path from the root and `db` (`log::facet_prefix`).
    pub databases: Vec<(String, PathBuf)>,
}

/// What importing an object found.
#[derive(Debug, PartialEq, Eq)]
pub enum Outcome {
    /// The object's state, as session 1 of its log, and its leader record: a claim recovers it.
    Imported,
    /// The bucket already holds the object: an earlier import, or its own first claim. Nothing
    /// was written.
    Present,
    /// Every one of the object's databases is empty: it never stored anything, so its first
    /// claim opens it empty, which importing nothing leaves the same.
    Empty,
}

/// The objects `dir`, a namespace directory from before cluster mode, holds, by key. Its
/// `metadata.sqlite` (alarms, see [`alarms`]) and `.workerd-lease` (its old instance's) are not
/// objects.
pub fn objects(dir: &Path) -> Result<Vec<Object>> {
    #[derive(Default)]
    struct Held {
        root: Option<PathBuf>,
        facets: BTreeMap<u32, PathBuf>,
    }
    let mut held: BTreeMap<String, Held> = BTreeMap::new();
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else {
            continue;
        };
        let Some((key, facet)) = database(name) else {
            continue;
        };
        let held = held.entry(key.to_owned()).or_default();
        match facet {
            Some(n) => drop(held.facets.insert(n, entry.path())),
            None => held.root = Some(entry.path()),
        }
    }
    held.into_iter()
        .map(|(key, held)| {
            let mut databases = Vec::new();
            if let Some(root) = held.root {
                databases.push((log::DB.to_owned(), root));
            }
            if !held.facets.is_empty() {
                let path = dir.join(format!("{key}.facets"));
                let bytes = match std::fs::read(&path) {
                    Ok(bytes) => bytes,
                    Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                        return Err(Error::Import(format!(
                            "{}: has facet databases, but no {key}.facets to name them",
                            dir.display()
                        )));
                    }
                    Err(e) => return Err(e.into()),
                };
                let index = facet_index(&bytes)?;
                if let Some(id) = held.facets.keys().find(|id| **id as usize > index.len()) {
                    return Err(Error::Import(format!(
                        "{}/{}: no entry in {key}.facets",
                        dir.display(),
                        database_name(&key, Some(*id))
                    )));
                }
                for (id, path) in held.facets {
                    let names = facet_names(id, &index)?;
                    let lane = log::facet_prefix(names.iter().map(String::as_str)) + log::DB;
                    databases.push((lane, path));
                }
            }
            Ok(Object { key, databases })
        })
        .collect()
}

/// The key and facet number of a namespace directory's file `name`, when it is one of an
/// object's databases: `<key>.sqlite` for a root's, `<key>.<n>.sqlite` for a facet's. A key is
/// 64 lowercase hex digits, the text of an actor id.
fn database(name: &str) -> Option<(&str, Option<u32>)> {
    let stem = name.strip_suffix(".sqlite")?;
    let (key, facet) = match stem.split_once('.') {
        Some((key, n)) => (key, Some(n.parse().ok()?)),
        None => (stem, None),
    };
    let is_key = key.len() == 64
        && key
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
    is_key.then_some((key, facet))
}

fn database_name(key: &str, facet: Option<u32>) -> String {
    match facet {
        Some(n) => format!("{key}.{n}.sqlite"),
        None => format!("{key}.sqlite"),
    }
}

/// What a facet tree index (`<key>.facets`) starts with, little-endian.
const MAGIC: [u8; 8] = 0xc4cd_ce5b_c5b0_ef57u64.to_le_bytes();

/// The facets `<key>.facets`, one object's index, numbers, by number from 1 (`FacetTreeIndex`'s
/// file): each one's parent's number and its name. A corrupt tail is dropped, as the C++ reader
/// drops it.
fn facet_index(bytes: &[u8]) -> Result<Vec<(u32, String)>> {
    let mut index: Vec<(u32, String)> = Vec::new();
    let Some((magic, mut rest)) = bytes.split_at_checked(8) else {
        return Ok(index);
    };
    if magic != MAGIC {
        return Err(Error::Import(
            "unknown magic number on facet tree index".into(),
        ));
    }
    while let Some((header, tail)) = rest.split_at_checked(4) {
        let parent = u32::from(u16::from_le_bytes([header[0], header[1]]));
        let length = usize::from(u16::from_le_bytes([header[2], header[3]]));
        let Some((name, tail)) = tail.split_at_checked(length) else {
            break;
        };
        // An empty name is invalid, and a parent must be a facet numbered before.
        if length == 0 || parent as usize > index.len() {
            break;
        }
        let Ok(name) = std::str::from_utf8(name) else {
            break;
        };
        // A duplicate entry is invalid.
        if index.contains(&(parent, name.to_owned())) {
            break;
        }
        index.push((parent, name.to_owned()));
        rest = tail;
    }
    Ok(index)
}

/// The names of facet `id`'s path from the root.
fn facet_names(id: u32, index: &[(u32, String)]) -> Result<Vec<String>> {
    let mut names = Vec::new();
    let mut at = id;
    while at != 0 {
        let (parent, name) = index
            .get((at - 1) as usize)
            .ok_or_else(|| Error::Import(format!("facet tree index: no facet numbered {at}")))?;
        names.push(name.clone());
        at = *parent;
    }
    names.reverse();
    Ok(names)
}

/// Imports `object` into the bucket as part of namespace `unique_key`, `settle` folding each of
/// its databases' WAL into it first (failing with why not): a database must hold everything it
/// committed.
pub async fn object(
    bucket: &Bucket,
    unique_key: &str,
    object: Object,
    settle: impl Fn(&Path) -> std::result::Result<(), String> + Send + 'static,
) -> Result<Outcome> {
    let prefix = object_prefix(unique_key, &object.key);
    let record = leader_key(unique_key, &object.key);
    if bucket.get(&record).await?.is_some() {
        return Ok(Outcome::Present);
    }
    let scratch = Scratch::new(&object.key)?;
    let staging = scratch.directory.clone();
    let staged = crate::blocking(move || {
        for (_, path) in &object.databases {
            settle(path).map_err(Error::Import)?;
        }
        let (file, _) = log::snapshot_file(&object.databases, &staging, SESSION)?;
        Ok(file.map(|file| (file, staging.join(file.name()))))
    })
    .await?;
    let Some((file, path)) = staged else {
        return Ok(Outcome::Empty);
    };
    // The state first, then the record: a claim that finds the record finds what it recovers.
    log::Log::new(bucket.at(&format!("{}{prefix}", bucket.prefix())))
        .put(&file, &path)
        .await?;
    let body = serde_json::to_vec(&LeaderRecord::imported(u64::from(SESSION)))?;
    match bucket.put_if(&record, body, Guard::Absent).await? {
        Some(_) => Ok(Outcome::Imported),
        // Another import of the same object landed first.
        None => Ok(Outcome::Present),
    }
}

/// One actor's alarm, as a namespace's local `metadata.sqlite` holds it.
pub struct Alarm {
    /// The actor's key.
    pub actor: String,
    /// When the alarm runs, in milliseconds since the epoch.
    pub at_ms: u64,
    /// The actor's `idFromName()` name, empty for none.
    pub name: String,
}

/// Indexes `rows`, the alarms namespace `unique_key`'s local store held, under [`NODE`]: the
/// first alarms round of the cluster the import leaves adopts them. Answers how many were
/// indexed.
pub async fn alarms(bucket: &Bucket, unique_key: &str, rows: &[Alarm]) -> Result<usize> {
    let alarms = alarms::Alarms::new(bucket.clone());
    let namespace = namespace_hash(unique_key);
    for (n, row) in rows.iter().enumerate() {
        let entry = alarms::Entry {
            at_ms: row.at_ms,
            namespace: namespace.clone(),
            actor: row.actor.clone(),
            seq: n as u64 + 1,
        };
        let name = (!row.name.is_empty()).then_some(row.name.as_str());
        alarms.put(NODE, &entry, name).await?;
    }
    Ok(rows.len())
}

/// Makes `dir`, a namespace directory the import filled the bucket from, the cluster's
/// (`claim_directory`) — last, so that a start before the import ends still refuses it.
pub fn mark(dir: &Path) -> Result<()> {
    let file = dir.join(crate::MARKER);
    {
        let f = std::fs::File::create(&file)?;
        f.sync_all()?;
    }
    #[cfg(unix)]
    std::fs::File::open(dir)?.sync_all()?;
    Ok(())
}

/// Fails if any instance is live: it would claim the objects as the import writes them.
pub async fn assert_stopped(bucket: &Bucket, now_ms: u64) -> Result<()> {
    let mut live = Vec::new();
    for entry in bucket.list("nodes/").await? {
        let Some((body, _)) = bucket.get(&entry.key).await? else {
            continue;
        };
        let record: crate::NodeRecord = serde_json::from_slice(&body)?;
        if record.expires_ms > now_ms {
            live.push(record.node);
        }
    }
    if !live.is_empty() {
        live.sort();
        return Err(Error::Import(format!(
            "{} instance(s) are live ({}), and would claim the objects as they are imported: \
             stop the cluster first (an instance that left without deregistering keeps its \
             record until its lease runs out)",
            live.len(),
            live.join(", ")
        )));
    }
    Ok(())
}

/// The old instance's lease on `dir`, a namespace directory from before cluster mode.
///
/// It takes the lease while it serves the namespace (`.workerd-lease`); an import holds it, so
/// that none is running against the directory, and releases it when its guard drops.
pub struct Lease {
    _file: std::fs::File,
}

pub fn lease(dir: &Path) -> Result<Lease> {
    let path = dir.join(".workerd-lease");
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(&path)?;
    match file.try_lock() {
        Ok(()) => Ok(Lease { _file: file }),
        Err(std::fs::TryLockError::WouldBlock) => Err(Error::Import(format!(
            "{}: an instance from before cluster mode is serving this namespace, and holds its \
             lease: stop it first",
            dir.display()
        ))),
        Err(std::fs::TryLockError::Error(e)) => Err(e.into()),
    }
}

/// A directory of its own under the system's temporary one, removed when dropped: where an
/// object's snapshot is written before it goes to the bucket.
struct Scratch {
    directory: PathBuf,
}

impl Scratch {
    fn new(key: &str) -> Result<Self> {
        let root = std::env::var_os("TEST_TMPDIR").map_or_else(std::env::temp_dir, PathBuf::from);
        let directory = root.join(format!("workerd-import-{}-{key}", std::process::id()));
        let _ = std::fs::remove_dir_all(&directory);
        std::fs::create_dir_all(&directory)?;
        Ok(Self { directory })
    }
}

impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

#[cfg(test)]
#[path = "import-test.rs"]
mod tests;
