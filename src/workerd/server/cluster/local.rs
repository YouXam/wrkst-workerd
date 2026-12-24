// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! The store of a `bucket` service without a cluster: a directory on local
//! disk, with S3's semantics.
//!
//! For development and tests, not production: see the last paragraph.
//!
//! - `objects/<md5 of key>`: an object's key, size, `ETag`, version, time,
//!   content headers, user metadata and blobs, as JSON. Named by digest: a
//!   key may be longer than a file name, and S3 holds `a` and `a/b` at
//!   once, which a file tree cannot. Read on each call, so processes may
//!   share the directory; a listing reads them all.
//! - `uploads/<id>`: a multipart upload's key, headers, metadata and parts.
//! - `blobs/<id>`: an object's or a part's bytes. A blob is never rewritten:
//!   a write takes a new one and removes the old. A multipart object is its
//!   parts' blobs in order, so completing one copies nothing.
//!
//! Every file is written to `tmp/` first and renamed in, so a reader never
//! sees a partial one. A version is random, so a guard naming an object's
//! version fails once it is rewritten, even with the same bytes.
//!
//! A call that reads before it writes (a guarded write, a delete, a part)
//! holds `lock` meanwhile, so it is atomic across processes. A read that
//! finds a blob gone, its object rewritten meanwhile, reads the object again.
//! Metadata lives in a key tree: `tree/<encoded key segment>/.../m`, one directory per key
//! component, so a prefix listing descends to that prefix's subtree. Long segments are
//! encoded with a hash and a bounded prefix, since a path component has a length limit.
//!
//! Disk I/O runs on the blocking pool, so a large write or read does not hold
//! the event loop; a body is copied a block at a time rather than through
//! memory, and calls of this process serialize on a mutex beside the file
//! lock (a flock on one open file does not exclude another thread of this
//! process). That suits `workerd serve` and tests; a production store is the
//! cluster's bucket.

use std::collections::BTreeMap;
use std::collections::VecDeque;
use std::io::Read;
use std::io::Seek;
use std::io::Write;
use std::ops::Bound;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;
#[cfg(test)]
use std::sync::atomic::AtomicUsize;
#[cfg(test)]
use std::sync::atomic::Ordering;

use bytes::Bytes;
use futures::StreamExt;
use serde_json::Value as Json;
use serde_json::json;

use super::Body;
use super::Entry;
use super::Error;
use super::Guard;
use super::Headers;
use super::Md5;
use super::Object;
use super::Page;
use super::Payload;
use super::Range;
use super::Result;
use super::Store;
use super::Version;
use super::Written;
use super::blocking;
use super::hex;
use super::md5;
use super::refused;

/// An upload no part has reached for this long is abandoned.
const STALE: std::time::Duration = std::time::Duration::from_hours(24);

/// An object, as its file in `objects/` holds it.
#[derive(Clone)]
struct Meta {
    key: String,
    object: Object,
    /// Its bytes: blobs and their sizes, in order.
    blobs: Vec<(String, u64)>,
    /// A small object's bytes, base64, kept in the metadata file so a write needs no blob file
    /// and no blob directory sync.
    inline: Option<String>,
}

/// A part of an upload: its `ETag`, size and blob.
type Part = (String, u64, String);

/// A multipart upload, as its file in `uploads/` holds it.
struct Upload {
    key: String,
    headers: Headers,
    metadata: Vec<(String, String)>,
    parts: BTreeMap<u32, Part>,
}

/// The object files a read's body streams: each opened and seeked, and how
/// many bytes of it is left.
type Blobs = Vec<(std::fs::File, u64)>;

/// An object's bytes, either inline in its metadata file or in blobs.
enum Contents {
    Inline(Vec<u8>),
    Files(Blobs),
}

/// The largest body kept inline in an object's metadata file.
const INLINE_MAX: u64 = 4096;

/// The blocks a copy or a body stream moves at a time.
const BLOCK: usize = 64 << 10;

/// The blocks a body stream reads before its reader takes one.
const AHEAD: usize = 4;

/// Whether a key tree directory named `name` could hold a segment starting with `prefix`.
fn segment_may_start_with(name: &str, prefix: &str) -> bool {
    if name == "x" {
        return prefix.is_empty();
    }
    if let Some(rest) = name.strip_prefix('z') {
        let Some((hex_prefix, _)) = rest.split_once('_') else {
            return false;
        };
        let Some(bytes) = super::unhex(hex_prefix) else {
            return false;
        };
        return bytes.starts_with(prefix.as_bytes()) || prefix.as_bytes().starts_with(&bytes);
    }
    super::unhex(name).is_some_and(|bytes| bytes.starts_with(prefix.as_bytes()))
}

#[derive(Clone)]
pub struct Local {
    root: PathBuf,
    /// The least size of a part but the last, at completion.
    min_part: u64,
    lock: Arc<LocalLock>,
    #[cfg(test)]
    hook: Arc<TestHook>,
}

/// Records the durable-commit steps, and optionally fails at a chosen one, for tests.
#[cfg(test)]
#[derive(Default)]
pub struct TestHook {
    pub events: Mutex<Vec<String>>,
    /// An event (prefix) at which the store fails instead of continuing.
    pub fail_at: Mutex<Option<String>>,
    /// How many file and directory syncs a write did.
    pub dir_syncs: AtomicUsize,
    pub file_syncs: AtomicUsize,
    /// Called at each commit step, for tests that watch where steps run.
    pub on_step: Mutex<Option<Box<dyn Fn(&str) + Send + Sync>>>,
    /// Metadata files read while listing.
    pub listing_meta_reads: AtomicUsize,
}

#[cfg(test)]
impl TestHook {
    pub fn fail_at(&self, event: &str) {
        *self
            .fail_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(event.to_owned());
    }
    pub fn clear_fail(&self) {
        *self
            .fail_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }
    pub fn on_step(&self, f: impl Fn(&str) + Send + Sync + 'static) {
        *self
            .on_step
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(f));
    }
}

#[cfg(test)]
type OpenHook = Arc<TestHook>;
#[cfg(not(test))]
type OpenHook = ();

/// A lock a store's calls hold: a mutex of this process, since a `flock` is
/// held on the open file description, which calls of this process share, and
/// a file locked against other processes.
struct LockFile {
    process: Mutex<()>,
    file: std::fs::File,
}

impl LockFile {
    fn new(file: std::fs::File) -> Self {
        Self {
            process: Mutex::new(()),
            file,
        }
    }

    fn acquire(&self) -> Result<Held<'_>> {
        let process = self
            .process
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.file.lock()?;
        Ok(Held {
            lock: self,
            _process: process,
        })
    }

    fn lock<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let _held = self.acquire()?;
        f()
    }

    /// Whether this lock is free right now (for tests watching the lock's scope).
    #[cfg(test)]
    fn is_free(&self) -> bool {
        let Ok(_process) = self.process.try_lock() else {
            return false;
        };
        matches!(self.file.try_lock(), Ok(()))
    }
}

/// A held lock; dropping it releases both parts.
struct Held<'a> {
    lock: &'a LockFile,
    _process: std::sync::MutexGuard<'a, ()>,
}

impl Drop for Held<'_> {
    fn drop(&mut self) {
        let _ = self.lock.file.unlock();
    }
}

/// How many stripes the per-key locks are split into.
const STRIPES: usize = 64;

struct LocalLock {
    /// Held around open-time work over the whole store (`sweep`, `migrate`),
    /// which every keyed call also excludes: it takes all the stripes.
    global: LockFile,
    /// Held around each read-then-write of one key's objects and uploads,
    /// against that key's other calls, in this process and others. Calls on
    /// other keys run side by side.
    stripes: Vec<LockFile>,
}

fn random() -> String {
    hex(&rand::random::<[u8; 16]>())
}

fn headers_json(headers: &Headers) -> Json {
    let set = headers.named().into_iter();
    Json::Object(
        set.filter_map(|(n, v)| Some((n.to_owned(), Json::from(v?))))
            .collect(),
    )
}

fn headers_of(json: &Json) -> Headers {
    Headers::from_fn(|name| json.get(name)?.as_str().map(str::to_owned))
}

fn metadata_of(json: &Json) -> Vec<(String, String)> {
    serde_json::from_value(json.clone()).unwrap_or_default()
}

fn text(json: &Json, name: &str) -> String {
    json[name].as_str().unwrap_or_default().to_owned()
}

impl Meta {
    fn to_json(&self) -> Json {
        let o = &self.object;
        let mut json = json!({
            "key": self.key, "size": o.size, "etag": o.etag, "version": o.version.as_str(),
            "modified": o.modified_ms, "headers": headers_json(&o.headers),
            "metadata": o.metadata, "blobs": self.blobs,
        });
        if let Some(inline) = &self.inline {
            json["inline"] = Json::String(inline.clone());
        }
        json
    }

    fn of(json: &Json) -> Option<Self> {
        Some(Self {
            key: json["key"].as_str()?.to_owned(),
            object: Object {
                size: json["size"].as_u64()?,
                version: Version::new(text(json, "version")),
                etag: text(json, "etag"),
                modified_ms: json["modified"].as_u64()?,
                headers: headers_of(&json["headers"]),
                metadata: metadata_of(&json["metadata"]),
                range: None,
            },
            blobs: serde_json::from_value(json["blobs"].clone()).ok()?,
            inline: json["inline"].as_str().map(str::to_owned),
        })
    }
}

impl Upload {
    fn to_json(&self) -> Json {
        let parts: BTreeMap<_, _> = self.parts.iter().map(|(n, p)| (n.to_string(), p)).collect();
        json!({
            "key": self.key, "headers": headers_json(&self.headers),
            "metadata": self.metadata, "parts": parts,
        })
    }

    fn of(json: &Json) -> Option<Self> {
        let parts: BTreeMap<String, Part> = serde_json::from_value(json["parts"].clone()).ok()?;
        Some(Self {
            key: json["key"].as_str()?.to_owned(),
            headers: headers_of(&json["headers"]),
            metadata: metadata_of(&json["metadata"]),
            parts: parts
                .into_iter()
                .filter_map(|(n, p)| Some((n.parse().ok()?, p)))
                .collect(),
        })
    }
}

impl Local {
    /// The store in the directory `root`, made if missing.
    pub fn open(root: &Path, min_part: u64) -> Result<Self> {
        #[cfg(test)]
        let hook = Arc::new(TestHook::default());
        #[cfg(not(test))]
        let hook = ();
        Self::open_impl(root, min_part, hook)
    }

    #[cfg(test)]
    fn open_with_hook(root: &Path, min_part: u64, hook: Arc<TestHook>) -> Result<Self> {
        Self::open_impl(root, min_part, hook)
    }

    #[cfg_attr(
        not(test),
        expect(unused_variables, reason = "the test hook exists only under cfg(test)")
    )]
    fn open_impl(root: &Path, min_part: u64, hook: OpenHook) -> Result<Self> {
        for dir in ["objects", "tree", "uploads", "blobs", "tmp"] {
            std::fs::create_dir_all(root.join(dir))?;
        }
        let locks_dir = root.join("locks");
        std::fs::create_dir_all(&locks_dir)?;
        let stripes = (0..STRIPES)
            .map(|i| std::fs::File::create(locks_dir.join(i.to_string())).map(LockFile::new))
            .collect::<std::io::Result<Vec<_>>>()?;
        let store = Self {
            root: root.to_owned(),
            min_part,
            lock: Arc::new(LocalLock {
                global: LockFile::new(std::fs::File::create(root.join("lock"))?),
                stripes,
            }),
            #[cfg(test)]
            hook,
        };
        store.sweep()?;
        store.locked_all(|| store.migrate())?;
        Ok(store)
    }

    /// Drops uploads no part has reached in `STALE`, and their parts, and
    /// files a write left in `tmp/`: a store has no lifecycle rule to.
    fn sweep(&self) -> Result<()> {
        self.locked_all(|| {
            for dir in ["uploads", "tmp"] {
                // Another process may rename a file away mid-scan, and a
                // future mtime is fresh, so skip what can't be aged.
                for file in std::fs::read_dir(self.root.join(dir))?.flatten() {
                    let age = file.metadata().and_then(|m| m.modified());
                    if age.map_or(true, |t| t.elapsed().map_or(true, |a| a < STALE)) {
                        continue;
                    }
                    let json = (dir == "uploads")
                        .then(|| std::fs::read(file.path()).ok())
                        .flatten()
                        .and_then(|json| serde_json::from_slice::<Json>(&json).ok());
                    match json.as_ref().and_then(Upload::of) {
                        Some(upload) => self.forget(&file.file_name().to_string_lossy(), &upload),
                        None => drop(std::fs::remove_file(file.path())),
                    }
                }
            }
            Ok(())
        })
    }

    /// `key`'s stripe.
    fn stripe(&self, key: &str) -> &LockFile {
        let digest = md5(key.as_bytes());
        let index = usize::from(u16::from_le_bytes([digest[0], digest[1]]));
        &self.lock.stripes[index % self.lock.stripes.len()]
    }

    /// `f`, with no other call on `key` between its reads and its writes: of
    /// this process (on the blocking pool, calls run side by side), or another
    /// process's. Calls on other keys do not wait. `f` never awaits.
    fn locked_key<T>(&self, key: &str, f: impl FnOnce() -> Result<T>) -> Result<T> {
        self.stripe(key).lock(f)
    }

    /// `f`, with no keyed call of this or another process between its reads
    /// and its writes: for open-time work over the whole store. `f` never
    /// awaits.
    fn locked_all<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        self.lock.global.lock(|| {
            let _held = self
                .lock
                .stripes
                .iter()
                .map(LockFile::acquire)
                .collect::<Result<Vec<_>>>()?;
            f()
        })
    }

    /// The object `key`, as its file holds it now.
    fn meta(&self, key: &str) -> Result<Option<Meta>> {
        let json = match std::fs::read(self.meta_path(key)) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            json => json?,
        };
        let meta = serde_json::from_slice(&json).ok();
        Ok(meta.as_ref().and_then(Meta::of).filter(|m| m.key == key))
    }

    /// A segment name of a key path component: filesystem-safe and unique. Short segments are
    /// hex-encoded; longer ones keep a hex prefix of their bytes and a digest, so a path
    /// component stays within the filesystem's name limit.
    fn segment_name(segment: &str) -> String {
        const PREFIX: usize = 80;
        if segment.is_empty() {
            return "x".to_owned();
        }
        let bytes = segment.as_bytes();
        if bytes.len() <= PREFIX {
            return hex(bytes);
        }
        format!("z{}_{}", hex(&bytes[..PREFIX]), hex(&md5(bytes)))
    }

    /// The segments of `key` (split on `/`), each encoded.
    fn segments(key: &str) -> Vec<String> {
        key.split('/').map(Self::segment_name).collect()
    }

    /// The directory holding `key`'s metadata in the key tree.
    fn key_dir(&self, key: &str) -> PathBuf {
        let mut dir = self.root.join("tree");
        for segment in Self::segments(key) {
            dir.push(segment);
        }
        dir
    }

    /// `key`'s metadata file.
    fn meta_path(&self, key: &str) -> PathBuf {
        self.key_dir(key).join("m")
    }

    /// Every object under `prefix`, by key, reading metadata only for keys that match: the
    /// tree splits keys at `/`, so a listing descends to the prefix's directory and walks only
    /// that subtree, and reads a metadata file only for the keys it yields.
    fn index(&self, prefix: &str) -> Result<BTreeMap<String, Meta>> {
        let mut index = BTreeMap::new();
        let (dir_part, name_prefix, complete) = match prefix.rfind('/') {
            Some(at) => (&prefix[..at], &prefix[at + 1..], true),
            None => ("", prefix, false),
        };
        let mut dir = self.root.join("tree");
        let mut read_meta = |path: &Path| -> Result<()> {
            #[cfg(test)]
            self.hook.listing_meta_reads.fetch_add(1, Ordering::Relaxed);
            let json = std::fs::read(path.join("m"))?;
            if let Some(meta) = serde_json::from_slice(&json)
                .ok()
                .as_ref()
                .and_then(Meta::of)
                && meta.key.starts_with(prefix)
            {
                index.insert(meta.key.clone(), meta);
            }
            Ok(())
        };
        if complete {
            // Every segment is whole: descend to its directory, and all keys below match.
            for segment in Self::segments(dir_part) {
                dir.push(segment);
            }
            if !dir.is_dir() {
                return Ok(index);
            }
            Self::walk(&dir, &mut read_meta)?;
        } else {
            // A first-segment prefix: only segments that may start with it match.
            let entries = match std::fs::read_dir(&dir) {
                Ok(entries) => entries,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(index),
                Err(e) => return Err(e.into()),
            };
            let mut matching = Vec::new();
            for entry in entries {
                let entry = entry?;
                let name = entry.file_name();
                let name = name.to_string_lossy();
                if segment_may_start_with(&name, name_prefix) {
                    matching.push(entry.path());
                }
            }
            for path in matching {
                Self::walk(&path, &mut read_meta)?;
            }
        }
        Ok(index)
    }

    /// Walks the key subtree at `dir`, calling `f` for each directory holding an object (`m`).
    fn walk(dir: &Path, f: &mut impl FnMut(&Path) -> Result<()>) -> Result<()> {
        let entries = match std::fs::read_dir(dir) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let mut children = Vec::new();
        let mut has_meta = false;
        for entry in entries {
            let entry = entry?;
            if entry.file_name() == "m" {
                has_meta = true;
            } else if entry.path().is_dir() {
                children.push(entry.path());
            }
        }
        if has_meta {
            f(dir)?;
        }
        for child in children {
            Self::walk(&child, f)?;
        }
        Ok(())
    }

    /// Moves objects in the old flat layout (`objects/<md5>`) into the key tree, once, on open.
    /// The caller holds the store lock, so no commit or conditional write interleaves with the
    /// migration. Each moved metadata file is synced before its rename and its tree directory is
    /// synced after, before the flat source directory is synced at the end; a crash resumes the
    /// remaining files, and a copy already in the tree is kept (it is the same or a newer
    /// version, written after the flat copy was left behind).
    fn migrate(&self) -> Result<()> {
        let objects = self.root.join("objects");
        let entries = match std::fs::read_dir(&objects) {
            Ok(entries) => entries,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let mut moves = Vec::new();
        for entry in entries {
            let entry = entry?;
            let Ok(json) = std::fs::read(entry.path()) else {
                continue;
            };
            let Some(meta) = serde_json::from_slice(&json)
                .ok()
                .as_ref()
                .and_then(Meta::of)
            else {
                continue;
            };
            moves.push((entry.path(), meta.key));
        }
        moves.sort_by(|a, b| a.1.cmp(&b.1));
        for (from, key) in moves {
            let target = self.meta_path(&key);
            let parent = target.parent().ok_or_else(|| {
                Error::Io(std::io::Error::other(format!("no parent for key {key}")))
            })?;
            if target.exists() {
                self.step(&format!("migrate:discard:{key}"))?;
                if let Err(e) = std::fs::remove_file(&from)
                    && e.kind() != std::io::ErrorKind::NotFound
                {
                    return Err(e.into());
                }
                continue;
            }
            self.ensure_tree_dir_durable(parent)?;
            let source = std::fs::File::open(&from)?;
            #[cfg(test)]
            self.hook.file_syncs.fetch_add(1, Ordering::Relaxed);
            self.step(&format!("migrate:sync-file:{key}"))?;
            source.sync_all()?;
            self.step(&format!("migrate:before-rename:{key}"))?;
            std::fs::rename(&from, &target)?;
            self.step(&format!("migrate:renamed:{key}"))?;
            self.sync_path_dir(parent, &format!("tree-migrate/{key}"))?;
            self.step(&format!("migrate:published:{key}"))?;
        }
        self.sync_dir("objects")?;
        Ok(())
    }

    /// Creates `dir` in the key tree if missing, and syncs the directory entries of the tree
    /// chain down to it so the new directories are durable before files are renamed into them.
    fn ensure_tree_dir_durable(&self, dir: &Path) -> Result<()> {
        let existed = dir.exists();
        std::fs::create_dir_all(dir)?;
        if existed {
            return Ok(());
        }
        let tree = self.root.join("tree");
        let rel = dir.strip_prefix(&tree).map_err(|e| {
            Error::Io(std::io::Error::other(format!(
                "{} is not in the key tree: {e}",
                dir.display()
            )))
        })?;
        let mut current = tree;
        self.sync_path_dir(
            &current,
            &current
                .strip_prefix(&self.root)
                .unwrap_or(&current)
                .to_string_lossy(),
        )?;
        for component in rel.components() {
            current.push(component);
            self.sync_path_dir(
                &current,
                &current
                    .strip_prefix(&self.root)
                    .unwrap_or(&current)
                    .to_string_lossy(),
            )?;
        }
        Ok(())
    }

    fn path(&self, dir: &str, name: &str) -> PathBuf {
        self.root.join(dir).join(name)
    }

    /// A durable commit step, recorded for tests.
    #[cfg_attr(
        not(test),
        expect(
            clippy::unused_self,
            clippy::unnecessary_wraps,
            reason = "a commit step does nothing outside tests"
        )
    )]
    fn step(&self, event: &str) -> Result<()> {
        #[cfg(test)]
        {
            self.hook
                .events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(event.to_owned());
            let fail = self
                .hook
                .fail_at
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_deref()
                .is_some_and(|pattern| event == pattern || event.starts_with(pattern));
            if let Some(on_step) = self
                .hook
                .on_step
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
            {
                on_step(event);
            }
            if fail {
                return Err(Error::Io(std::io::Error::other(format!(
                    "injected crash at {event}"
                ))));
            }
        }
        #[cfg(not(test))]
        let _ = event;
        Ok(())
    }

    /// Syncs directory `dir`'s entries.
    fn sync_dir(&self, dir: &str) -> Result<()> {
        self.sync_path_dir(&self.root.join(dir), dir)
    }

    fn sync_path_dir(&self, path: &Path, label: &str) -> Result<()> {
        #[cfg(test)]
        self.hook.dir_syncs.fetch_add(1, Ordering::Relaxed);
        self.step(&format!("sync-dir:{label}"))?;
        #[cfg(unix)]
        std::fs::File::open(path)?.sync_all()?;
        #[cfg(not(unix))]
        let _ = (path, label);
        Ok(())
    }

    /// Writes `body` to `dir/name` durably, by way of `tmp/`: the file is synced before it is
    /// renamed into place and the directory is synced after, so a reader (or a crash) sees the
    /// whole old file or the whole new one, never a partial or a vanished one.
    fn save(&self, dir: &str, name: &str, body: &[u8]) -> Result<()> {
        self.save_in(&self.root.join(dir), name, dir, body)
    }

    /// Writes `body` to a temporary file in `tmp/` and syncs it: the file half of `save_in`,
    /// which needs no lock (nothing sees the file until it is renamed into place).
    fn stage(&self, label: &str, body: &[u8]) -> Result<PathBuf> {
        let temp = self.path("tmp", &random());
        let mut file = std::fs::File::create(&temp)?;
        file.write_all(body)?;
        file.sync_all()?;
        #[cfg(test)]
        self.hook.file_syncs.fetch_add(1, Ordering::Relaxed);
        self.step(&format!("before-publish:{label}"))?;
        Ok(temp)
    }

    /// Renames `temp` into `dir/name`; the caller holds the lock that guards the name.
    fn publish(temp: &Path, dir: &Path, name: &str) -> Result<()> {
        std::fs::rename(temp, dir.join(name))?;
        Ok(())
    }

    /// Syncs `dir` after a publish into it, and records it durable. Needs no lock: a later
    /// publish into the same directory does not depend on this sync having happened first for
    /// readers, and a crash before it loses only writes not yet acknowledged.
    fn published(&self, dir: &Path, name: &str, label: &str) -> Result<()> {
        #[cfg(test)]
        self.hook.dir_syncs.fetch_add(1, Ordering::Relaxed);
        self.step(&format!("sync-dir:{label}"))?;
        #[cfg(unix)]
        std::fs::File::open(dir)?.sync_all()?;
        self.step(&format!("published:{label}/{name}"))?;
        Ok(())
    }

    /// `save` into the directory `dir` itself (which must exist), its commit steps recorded
    /// under `label`.
    fn save_in(&self, dir: &Path, name: &str, label: &str, body: &[u8]) -> Result<()> {
        let temp = self.stage(label, body)?;
        Self::publish(&temp, dir, name)?;
        self.published(dir, name, label)
    }

    /// Writes `body` to a new blob, answering its ID.
    fn put_blob(&self, body: &[u8]) -> Result<String> {
        let id = random();
        self.save("blobs", &id, body)?;
        Ok(id)
    }

    /// Copies the file `from` to a new blob, answering its ID, its MD5 and
    /// its size, a block at a time.
    fn put_blob_file(&self, from: &Path) -> Result<(String, [u8; 16], u64)> {
        let id = random();
        let temp = self.path("tmp", &random());
        let copied = (|| -> std::io::Result<([u8; 16], u64)> {
            let mut source = std::fs::File::open(from)?;
            let mut out = std::fs::File::create(&temp)?;
            let mut md5 = Md5::new();
            let mut buf = vec![0; BLOCK];
            let mut size = 0;
            loop {
                let n = match source.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e),
                };
                md5.update(&buf[..n]);
                out.write_all(&buf[..n])?;
                size += n as u64;
            }
            out.sync_all()?;
            drop(out);
            std::fs::rename(&temp, self.path("blobs", &id))?;
            Ok((md5.finish(), size))
        })();
        match copied {
            Ok((digest, size)) => {
                self.sync_dir("blobs")?;
                Ok((id, digest, size))
            }
            Err(e) => {
                let _ = std::fs::remove_file(&temp);
                Err(e.into())
            }
        }
    }

    fn drop_blob(&self, id: &str) {
        #[cfg(test)]
        {
            let _ = self.step(&format!("delete:blobs/{id}"));
        }
        let _ = std::fs::remove_file(self.path("blobs", id));
    }

    fn drop_blobs(&self, blobs: &[(String, u64)]) {
        for (id, _) in blobs {
            self.drop_blob(id);
        }
    }

    /// Writes `blobs` at `key` if `guard` holds; otherwise drops them. The staged file and
    /// its sync happen without the lock, and the directory sync after the rename too: the lock
    /// is held only to check the guard and rename into place.
    fn commit(
        &self,
        key: &str,
        mut object: Object,
        blobs: &[(String, u64)],
        inline: Option<String>,
        guard: Option<&Guard>,
    ) -> Result<Option<Object>> {
        object.version = Version::new(random());
        object.modified_ms = super::now_ms();
        let meta = Meta {
            key: key.to_owned(),
            object: object.clone(),
            blobs: blobs.to_vec(),
            inline,
        };
        let json = meta.to_json().to_string();
        let temp = self.stage("objects", json.as_bytes())?;
        let dir = self.key_dir(key);
        let current = self.locked_key(key, || {
            let current = self.meta(key)?;
            let holds = match (guard, &current) {
                (None, _) | (Some(Guard::Absent), None) => true,
                (Some(Guard::Match(version)), Some(meta)) => *version == meta.object.version,
                _ => false,
            };
            if !holds {
                return Ok(None);
            }
            std::fs::create_dir_all(&dir)?;
            Self::publish(&temp, &dir, "m")?;
            Ok(Some(current))
        });
        let old = match current {
            Ok(Some(old)) => old,
            Ok(None) => {
                let _ = std::fs::remove_file(&temp);
                self.drop_blobs(blobs);
                return Ok(None);
            }
            Err(e) => {
                let _ = std::fs::remove_file(&temp);
                return Err(e);
            }
        };
        self.published(&dir, "m", "objects")?;
        if let Some(old) = old {
            self.drop_blobs(&old.blobs);
        }
        Ok(Some(object))
    }

    /// `commit` for a caller that holds `key`'s lock (`complete_locked`), which cannot take
    /// the lock again.
    fn commit_holding_lock(
        &self,
        key: &str,
        mut object: Object,
        blobs: Vec<(String, u64)>,
        guard: Option<&Guard>,
    ) -> Result<Option<Object>> {
        let current = self.meta(key)?;
        let holds = match (guard, &current) {
            (None, _) | (Some(Guard::Absent), None) => true,
            (Some(Guard::Match(version)), Some(meta)) => *version == meta.object.version,
            _ => false,
        };
        if !holds {
            self.drop_blobs(&blobs);
            return Ok(None);
        }
        object.version = Version::new(random());
        object.modified_ms = super::now_ms();
        let meta = Meta {
            key: key.to_owned(),
            object: object.clone(),
            blobs,
            inline: None,
        };
        let json = meta.to_json().to_string();
        let dir = self.key_dir(key);
        std::fs::create_dir_all(&dir)?;
        self.save_in(&dir, "m", "objects", json.as_bytes())?;
        if let Some(old) = current {
            self.drop_blobs(&old.blobs);
        }
        Ok(Some(object))
    }

    /// Upload `id` of `key`. An ID is user input (`resumeMultipartUpload`),
    /// so one `begin` couldn't have made is refused before it is a path.
    fn upload(&self, key: &str, id: &str) -> Result<Upload> {
        let ours = id.len() == 32 && id.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'));
        let json = ours
            .then(|| std::fs::read(self.path("uploads", id)).ok())
            .flatten();
        let json: Option<Json> = json.and_then(|j| serde_json::from_slice(&j).ok());
        let upload = json.as_ref().and_then(Upload::of).filter(|u| u.key == key);
        upload.ok_or_else(|| refused(format!("UPLOAD {key}"), 404, "NoSuchUpload"))
    }

    /// The object `key` and its bytes in `range`, the blobs opened now, so a
    /// write that replaces the object meanwhile doesn't change what they hold.
    /// A blob gone is most likely an object rewritten since its file was
    /// read; reading it again finds the new one.
    fn snapshot(&self, key: &str, range: Option<Range>) -> Result<Option<(Object, Contents)>> {
        let gone = |r: &Result<_>| matches!(r, Err(Error::Io(e)) if e.kind() == std::io::ErrorKind::NotFound);
        let mut read = self.open_blobs(key, range);
        for _ in 0..2 {
            if !gone(&read) {
                break;
            }
            read = self.open_blobs(key, range);
        }
        read
    }

    /// Opens the blobs of `key` in `range`: one try of `snapshot`.
    fn open_blobs(&self, key: &str, range: Option<Range>) -> Result<Option<(Object, Contents)>> {
        use base64::Engine;
        let Some(Meta {
            mut object,
            blobs,
            inline,
            ..
        }) = self.meta(key)?
        else {
            return Ok(None);
        };
        let (offset, length) = match range {
            None => (0, object.size),
            Some(range) => range
                .of(object.size)
                .ok_or_else(|| refused(format!("GET {key}"), 416, "InvalidRange"))?,
        };
        object.range = range.map(|_| (offset, length));
        let (start, end) = (offset as usize, (offset + length) as usize);
        if let Some(inline) = inline {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(inline)
                .map_err(|e| Error::Io(std::io::Error::other(format!("inline body: {e}"))))?;
            let slice = bytes.get(start..end).unwrap_or_default().to_vec();
            return Ok(Some((object, Contents::Inline(slice))));
        }
        let (mut files, mut at, end) = (Vec::new(), 0, offset + length);
        for (id, size) in blobs {
            let (from, to) = (offset.max(at), end.min(at + size));
            if from < to {
                let mut file = std::fs::File::open(self.path("blobs", &id))?;
                file.seek(std::io::SeekFrom::Start(from - at))?;
                files.push((file, to - from));
            }
            at += size;
        }
        Ok(Some((object, Contents::Files(files))))
    }

    /// `write` on the blocking pool: hashes and copies the body to a new blob,
    /// then commits it under the lock.
    fn write_sync(
        &self,
        key: &str,
        body: Payload,
        guard: Option<&Guard>,
        headers: &Headers,
        metadata: &[(String, String)],
    ) -> Result<Option<Written>> {
        use base64::Engine;
        let (inline, blob, etag, size) = match body {
            Payload::Bytes(bytes) => {
                let etag = hex(&md5(&bytes));
                let size = bytes.len() as u64;
                if size <= INLINE_MAX {
                    let inline = base64::engine::general_purpose::STANDARD.encode(&bytes);
                    (Some(inline), None, etag, size)
                } else {
                    (None, Some(self.put_blob(&bytes)?), etag, size)
                }
            }
            Payload::File(path) => {
                let len = std::fs::metadata(&path)?.len();
                if len <= INLINE_MAX {
                    let bytes = std::fs::read(&path)?;
                    let etag = hex(&md5(&bytes));
                    let size = bytes.len() as u64;
                    let inline = base64::engine::general_purpose::STANDARD.encode(&bytes);
                    (Some(inline), None, etag, size)
                } else {
                    let (id, digest, size) = self.put_blob_file(&path)?;
                    (None, Some(id), hex(&digest), size)
                }
            }
        };
        let blobs = blob.map(|b| (b, size)).into_iter().collect::<Vec<_>>();
        let object = new_object(size, etag, headers, metadata);
        let stored = self.commit(key, object, &blobs, inline, guard)?;
        Ok(stored.map(|o| Written {
            version: Some(o.version),
            etag: o.etag,
            modified_ms: Some(o.modified_ms),
        }))
    }

    /// `page` on the blocking pool.
    fn page_sync(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        delimiter: Option<&str>,
        max: usize,
        token: Option<&str>,
    ) -> Result<Page> {
        let after = start_after.max(token).unwrap_or("");
        let index = self.index(prefix)?;
        let from = if after >= prefix && !after.is_empty() {
            Bound::Excluded(after)
        } else {
            Bound::Included(prefix)
        };
        let mut page = Page::default();
        let mut last: Option<String> = None;
        let later = index.range::<str, _>((from, Bound::Unbounded));
        for (key, meta) in later.take_while(|(key, _)| key.starts_with(prefix)) {
            let rest = &key[prefix.len()..];
            let common = delimiter
                .filter(|d| !d.is_empty())
                .and_then(|d| Some(format!("{prefix}{}", &rest[..rest.find(d)? + d.len()])));
            if let Some(common) = &common
                && (common.as_str() <= after || last.as_ref() == Some(common))
            {
                continue;
            }
            if page.entries.len() + page.prefixes.len() == max {
                page.token = last;
                break;
            }
            if let Some(common) = common {
                page.prefixes.push(common.clone());
                last = Some(common);
            } else {
                let o = &meta.object;
                page.entries.push(Entry {
                    key: key.clone(),
                    size: o.size,
                    etag: o.etag.clone(),
                    version: o.version.clone(),
                    modified_ms: o.modified_ms,
                });
                last = Some(key.clone());
            }
        }
        Ok(page)
    }

    fn save_upload(&self, id: &str, upload: &Upload) -> Result<()> {
        self.save("uploads", id, upload.to_json().to_string().as_bytes())
    }

    /// Drops upload `id` and its parts.
    fn forget(&self, id: &str, upload: &Upload) {
        for (_, _, blob) in upload.parts.values() {
            self.drop_blob(blob);
        }
        let _ = std::fs::remove_file(self.path("uploads", id));
    }
}

/// The next block of `files`' bytes, from where each is; `None` at their
/// end. An error empties `files`: it ends the body.
fn next_chunk(files: &mut VecDeque<(std::fs::File, u64)>) -> Option<Result<Bytes>> {
    let (file, left) = files.front_mut()?;
    let n = usize::try_from(*left).map_or(BLOCK, |n| n.min(BLOCK));
    let mut chunk = vec![0; n];
    if let Err(e) = file.read_exact(&mut chunk) {
        files.clear();
        return Some(Err(Error::Io(e)));
    }
    *left -= n as u64;
    if *left == 0 {
        files.pop_front();
    }
    Some(Ok(Bytes::from(chunk)))
}

/// An inline body's bytes, or its files', as a queue of chunks.
enum Chunked {
    Inline(VecDeque<u8>),
    Files(VecDeque<(std::fs::File, u64)>),
}

impl Chunked {
    fn next(&mut self) -> Option<Result<Bytes>> {
        match self {
            Self::Inline(bytes) => {
                if bytes.is_empty() {
                    return None;
                }
                let n = bytes.len().min(BLOCK);
                let chunk: Vec<u8> = bytes.drain(..n).collect();
                Some(Ok(Bytes::from(chunk)))
            }
            Self::Files(files) => next_chunk(files),
        }
    }
}

/// The chunks of each file's bytes, from where it is, in turn. With a
/// runtime, a blocking task reads them, so the disk does not hold the event
/// loop; without one (the single-threaded tests), the body reads in its poll.
fn chunks(contents: Contents) -> Body {
    let chunked = match contents {
        Contents::Inline(bytes) => Chunked::Inline(bytes.into_iter().collect()),
        Contents::Files(files) => Chunked::Files(files.into()),
    };
    if tokio::runtime::Handle::try_current().is_err() {
        let read = |mut chunked: Chunked| async move {
            let chunk = chunked.next();
            chunk.map(|chunk| (chunk, chunked))
        };
        return futures::stream::unfold(chunked, read).boxed_local();
    }
    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes>>(AHEAD);
    tokio::task::spawn_blocking(move || {
        let mut chunked = chunked;
        while let Some(chunk) = chunked.next() {
            let failed = chunk.is_err();
            if sender.blocking_send(chunk).is_err() || failed {
                return;
            }
        }
    });
    futures::stream::unfold(receiver, |mut receiver| async move {
        receiver.recv().await.map(|item| (item, receiver))
    })
    .boxed_local()
}

/// Writes `contents`' bytes, from where each is, into `out`.
fn copy_files(contents: Contents, out: &mut impl Write) -> Result<()> {
    match contents {
        Contents::Inline(bytes) => out.write_all(&bytes)?,
        Contents::Files(files) => {
            let mut buf = vec![0; BLOCK];
            for (mut file, mut left) in files {
                while left > 0 {
                    let n = usize::try_from(left).map_or(BLOCK, |n| n.min(BLOCK));
                    file.read_exact(&mut buf[..n])?;
                    out.write_all(&buf[..n])?;
                    left -= n as u64;
                }
            }
        }
    }
    Ok(())
}

fn new_object(size: u64, etag: String, headers: &Headers, metadata: &[(String, String)]) -> Object {
    Object {
        size,
        version: Version::new(String::new()),
        etag,
        modified_ms: 0,
        headers: headers.clone(),
        metadata: metadata.to_vec(),
        range: None,
    }
}

#[async_trait::async_trait(?Send)]
impl Store for Local {
    async fn get(&self, key: &str, to: Option<&Path>) -> Result<Option<(Vec<u8>, Version)>> {
        let (me, key, to) = (self.clone(), key.to_owned(), to.map(Path::to_owned));
        blocking(move || {
            let Some((object, files)) = me.snapshot(&key, None)? else {
                return Ok(None);
            };
            let body = if let Some(to) = to {
                let mut out = std::fs::File::create(to)?;
                copy_files(files, &mut out)?;
                Vec::new()
            } else {
                let mut body = Vec::new();
                copy_files(files, &mut body)?;
                body
            };
            Ok(Some((body, object.version)))
        })
        .await
    }

    async fn put(
        &self,
        key: &str,
        body: Payload,
        guard: Option<Guard>,
        metadata: &[(&str, String)],
    ) -> Result<Option<Version>> {
        let metadata: Vec<_> = metadata
            .iter()
            .map(|(n, v)| ((*n).to_owned(), v.clone()))
            .collect();
        let written = self
            .write(key, body, guard, &Headers::default(), &metadata)
            .await?;
        Ok(written.and_then(|w| w.version))
    }

    async fn list(&self, prefix: &str) -> Result<Vec<Entry>> {
        Ok(self
            .page(prefix, None, None, usize::MAX, None)
            .await?
            .entries)
    }

    async fn delete(&self, key: &str) -> Result<()> {
        let (me, key) = (self.clone(), key.to_owned());
        blocking(move || {
            me.locked_key(&key, || {
                if let Some(meta) = me.meta(&key)? {
                    let path = me.meta_path(&key);
                    let dir = me.key_dir(&key);
                    std::fs::remove_file(&path)?;
                    let _ = std::fs::remove_dir(&dir);
                    #[cfg(test)]
                    {
                        let _ = me.step("delete:objects");
                    }
                    me.drop_blobs(&meta.blobs);
                }
                Ok(())
            })
        })
        .await
    }

    async fn head(&self, key: &str) -> Result<Option<Object>> {
        let (me, key) = (self.clone(), key.to_owned());
        blocking(move || Ok(me.meta(&key)?.map(|meta| meta.object))).await
    }

    async fn read(&self, key: &str, range: Option<Range>) -> Result<Option<(Object, Body)>> {
        let (me, key) = (self.clone(), key.to_owned());
        let found = blocking(move || me.snapshot(&key, range)).await?;
        Ok(found.map(|(object, files)| (object, chunks(files))))
    }

    /// A token is the last key or common prefix of its page.
    async fn page(
        &self,
        prefix: &str,
        start_after: Option<&str>,
        delimiter: Option<&str>,
        max: usize,
        token: Option<&str>,
    ) -> Result<Page> {
        let (me, prefix) = (self.clone(), prefix.to_owned());
        let (start_after, delimiter, token) = (
            start_after.map(str::to_owned),
            delimiter.map(str::to_owned),
            token.map(str::to_owned),
        );
        blocking(move || {
            me.page_sync(
                &prefix,
                start_after.as_deref(),
                delimiter.as_deref(),
                max,
                token.as_deref(),
            )
        })
        .await
    }

    async fn write(
        &self,
        key: &str,
        body: Payload,
        guard: Option<Guard>,
        headers: &Headers,
        metadata: &[(String, String)],
    ) -> Result<Option<Written>> {
        let (me, key) = (self.clone(), key.to_owned());
        let (headers, metadata) = (headers.clone(), metadata.to_vec());
        blocking(move || me.write_sync(&key, body, guard.as_ref(), &headers, &metadata)).await
    }

    async fn begin(
        &self,
        key: &str,
        headers: &Headers,
        metadata: &[(String, String)],
    ) -> Result<String> {
        let (me, key) = (self.clone(), key.to_owned());
        let (headers, metadata) = (headers.clone(), metadata.to_vec());
        blocking(move || {
            let id = random();
            let upload = Upload {
                key,
                headers,
                metadata,
                parts: BTreeMap::new(),
            };
            me.save_upload(&id, &upload)?;
            Ok(id)
        })
        .await
    }

    async fn part(&self, key: &str, upload: &str, n: u32, body: Bytes) -> Result<String> {
        if !(1..=10_000).contains(&n) {
            return Err(refused(format!("PART {key}"), 400, "InvalidArgument"));
        }
        let (me, key, upload) = (self.clone(), key.to_owned(), upload.to_owned());
        blocking(move || {
            let etag = hex(&md5(&body));
            let blob = me.put_blob(&body)?;
            let part = (etag.clone(), body.len() as u64, blob);
            let old = me.locked_key(&key, || {
                let mut state = me.upload(&key, &upload)?;
                let old = state.parts.insert(n, part.clone());
                me.save_upload(&upload, &state)?;
                Ok(old)
            });
            match old {
                Ok(old) => old.map(|(_, _, old)| me.drop_blob(&old)),
                Err(e) => {
                    me.drop_blob(&part.2);
                    return Err(e);
                }
            };
            Ok(etag)
        })
        .await
    }

    async fn complete(&self, key: &str, upload: &str, parts: &[(u32, String)]) -> Result<Written> {
        let (me, key, upload, parts) = (
            self.clone(),
            key.to_owned(),
            upload.to_owned(),
            parts.to_vec(),
        );
        blocking(move || me.locked_key(&key, || me.complete_locked(&key, &upload, &parts))).await
    }

    async fn abort(&self, key: &str, upload: &str) -> Result<()> {
        let (me, key, upload) = (self.clone(), key.to_owned(), upload.to_owned());
        blocking(move || {
            me.locked_key(&key, || {
                let state = me.upload(&key, &upload)?;
                me.forget(&upload, &state);
                Ok(())
            })
        })
        .await
    }

    async fn parts(&self, key: &str, upload: &str) -> Result<Vec<(u32, String, u64)>> {
        let (me, key, upload) = (self.clone(), key.to_owned(), upload.to_owned());
        blocking(move || {
            let state = me.upload(&key, &upload)?;
            Ok(state
                .parts
                .into_iter()
                .map(|(n, (etag, size, _))| (n, etag, size))
                .collect())
        })
        .await
    }
}

impl Local {
    fn complete_locked(&self, key: &str, upload: &str, parts: &[(u32, String)]) -> Result<Written> {
        let what = || format!("COMPLETE {key}");
        let state = self.upload(key, upload)?;
        if parts.is_empty() {
            return Err(refused(what(), 400, "MalformedXML"));
        }
        if parts.windows(2).any(|w| w[0].0 >= w[1].0) {
            return Err(refused(what(), 400, "InvalidPartOrder"));
        }
        let mut chosen = Vec::new();
        for (i, (n, etag)) in parts.iter().enumerate() {
            let part = state.parts.get(n).filter(|p| p.0 == etag.trim_matches('"'));
            let Some((etag, size, blob)) = part else {
                return Err(refused(what(), 400, "InvalidPart"));
            };
            if i + 1 < parts.len() && *size < self.min_part {
                return Err(refused(what(), 400, "EntityTooSmall"));
            }
            chosen.push((etag, *size, blob));
        }
        let digests = chosen
            .iter()
            .flat_map(|p| super::unhex(p.0).unwrap_or_default());
        let etag = format!(
            "{}-{}",
            hex(&md5(&digests.collect::<Vec<_>>())),
            parts.len()
        );
        let size = chosen.iter().map(|p| p.1).sum();
        let blobs = chosen.iter().map(|p| (p.2.clone(), p.1)).collect();
        let object = new_object(size, etag.clone(), &state.headers, &state.metadata);
        let stored = self.commit_holding_lock(key, object, blobs, None)?;
        // The object now holds the chosen parts' blobs; the rest go.
        let mut state = state;
        state
            .parts
            .retain(|n, _| !parts.iter().any(|(p, _)| p == n));
        self.forget(upload, &state);
        Ok(Written {
            version: stored.as_ref().map(|o| o.version.clone()),
            etag,
            modified_ms: stored.map(|o| o.modified_ms),
        })
    }
}

#[cfg(test)]
#[path = "local-test.rs"]
mod tests;

#[cfg(test)]
impl Local {
    pub fn hook(&self) -> Arc<TestHook> {
        Arc::clone(&self.hook)
    }
    pub fn events(&self) -> Vec<String> {
        self.hook
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
    pub fn fail_at(&self, event: &str) {
        self.hook.fail_at(event);
    }
    pub fn clear_fail(&self) {
        self.hook.clear_fail();
    }
    fn lock_held(&self, key: &str) -> bool {
        !self.stripe(key).is_free()
    }
    pub fn clear_events(&self) {
        self.hook
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }
}
