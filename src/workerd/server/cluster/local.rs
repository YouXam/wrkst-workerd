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
/// many bytes of it are left.
type Blobs = Vec<(std::fs::File, u64)>;

/// The blocks a copy or a body stream moves at a time.
const BLOCK: usize = 64 << 10;

/// The blocks a body stream reads before its reader takes one.
const AHEAD: usize = 4;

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
}

struct LocalLock {
    /// Serializes calls of this process: a `flock` is held on the open file
    /// description, which the store's calls share.
    process: Mutex<()>,
    /// Locked around each read-then-write, against other processes.
    file: std::fs::File,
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
        json!({
            "key": self.key, "size": o.size, "etag": o.etag, "version": o.version.as_str(),
            "modified": o.modified_ms, "headers": headers_json(&o.headers),
            "metadata": o.metadata, "blobs": self.blobs,
        })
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
        for dir in ["objects", "uploads", "blobs", "tmp"] {
            std::fs::create_dir_all(root.join(dir))?;
        }
        let store = Self {
            root: root.to_owned(),
            min_part,
            lock: Arc::new(LocalLock {
                process: Mutex::new(()),
                file: std::fs::File::create(root.join("lock"))?,
            }),
            #[cfg(test)]
            hook: Arc::new(TestHook::default()),
        };
        store.sweep()?;
        Ok(store)
    }

    /// Drops uploads no part has reached in `STALE`, and their parts, and
    /// files a write left in `tmp/`: a store has no lifecycle rule to.
    fn sweep(&self) -> Result<()> {
        self.locked(|| {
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

    /// `f`, with no other call's between its reads and its writes: of this
    /// process (on the blocking pool, calls run side by side), or another
    /// process's. `f` never awaits.
    fn locked<T>(&self, f: impl FnOnce() -> Result<T>) -> Result<T> {
        let _process = self
            .lock
            .process
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        self.lock.file.lock()?;
        let out = f();
        self.lock.file.unlock()?;
        out
    }

    /// The object `key`, as its file holds it now.
    fn meta(&self, key: &str) -> Result<Option<Meta>> {
        let json = match std::fs::read(self.path("objects", &Self::object_file(key))) {
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(None),
            json => json?,
        };
        let meta = serde_json::from_slice(&json).ok();
        Ok(meta.as_ref().and_then(Meta::of).filter(|m| m.key == key))
    }

    /// Every object, by key.
    fn index(&self) -> Result<BTreeMap<String, Meta>> {
        let mut index = BTreeMap::new();
        for file in std::fs::read_dir(self.root.join("objects"))? {
            // A file gone since the listing is an object deleted meanwhile.
            let Ok(json) = std::fs::read(file?.path()) else {
                continue;
            };
            if let Some(meta) = serde_json::from_slice(&json)
                .ok()
                .as_ref()
                .and_then(Meta::of)
            {
                index.insert(meta.key.clone(), meta);
            }
        }
        Ok(index)
    }

    fn path(&self, dir: &str, name: &str) -> PathBuf {
        self.root.join(dir).join(name)
    }

    /// A durable commit step, recorded for tests.
    fn step(&self, event: &str) -> Result<()> {
        #[cfg(test)]
        {
            self.hook
                .events
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(event.to_owned());
            if self
                .hook
                .fail_at
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_deref()
                .is_some_and(|pattern| event == pattern || event.starts_with(pattern))
            {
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
        #[cfg(test)]
        self.hook.dir_syncs.fetch_add(1, Ordering::Relaxed);
        self.step(&format!("sync-dir:{dir}"))?;
        #[cfg(unix)]
        std::fs::File::open(self.root.join(dir))?.sync_all()?;
        #[cfg(not(unix))]
        let _ = dir;
        Ok(())
    }

    /// Writes `body` to `dir/name` durably, by way of `tmp/`: the file is synced before it is
    /// renamed into place and the directory is synced after, so a reader (or a crash) sees the
    /// whole old file or the whole new one, never a partial or a vanished one.
    fn save(&self, dir: &str, name: &str, body: &[u8]) -> Result<()> {
        let temp = self.path("tmp", &random());
        {
            let mut file = std::fs::File::create(&temp)?;
            file.write_all(body)?;
            file.sync_all()?;
        }
        #[cfg(test)]
        self.hook.file_syncs.fetch_add(1, Ordering::Relaxed);
        self.step(&format!("before-publish:{dir}"))?;
        std::fs::rename(&temp, self.path(dir, name))?;
        #[cfg(test)]
        self.hook.dir_syncs.fetch_add(1, Ordering::Relaxed);
        self.step(&format!("sync-dir:{dir}"))?;
        #[cfg(unix)]
        std::fs::File::open(self.root.join(dir))?.sync_all()?;
        self.step(&format!("published:{dir}/{name}"))?;
        Ok(())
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

    fn object_file(key: &str) -> String {
        hex(&md5(key.as_bytes()))
    }

    /// Writes `blobs` at `key` if `guard` holds; otherwise drops them. The
    /// caller holds the lock.
    fn commit(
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
        };
        let json = meta.to_json().to_string();
        self.save("objects", &Self::object_file(key), json.as_bytes())?;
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
    fn snapshot(&self, key: &str, range: Option<Range>) -> Result<Option<(Object, Blobs)>> {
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
    fn open_blobs(&self, key: &str, range: Option<Range>) -> Result<Option<(Object, Blobs)>> {
        let Some(Meta {
            mut object, blobs, ..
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
        Ok(Some((object, files)))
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
        let (blob, etag, size) = match body {
            Payload::Bytes(bytes) => {
                let id = self.put_blob(&bytes)?;
                (id, hex(&md5(&bytes)), bytes.len() as u64)
            }
            Payload::File(path) => {
                let (id, digest, size) = self.put_blob_file(&path)?;
                (id, hex(&digest), size)
            }
        };
        let blobs = vec![(blob, size)];
        let object = new_object(size, etag, headers, metadata);
        let stored = self.locked(|| self.commit(key, object, blobs, guard))?;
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
        let index = self.index()?;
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

/// The chunks of each file's bytes, from where it is, in turn. With a
/// runtime, a blocking task reads them, so the disk does not hold the event
/// loop; without one (the single-threaded tests), the body reads in its poll.
fn chunks(files: Blobs) -> Body {
    if tokio::runtime::Handle::try_current().is_err() {
        let read = |mut files: VecDeque<_>| async move {
            next_chunk(&mut files).map(|chunk| (chunk, files))
        };
        return futures::stream::unfold(files.into_iter().collect(), read).boxed_local();
    }
    let (sender, receiver) = tokio::sync::mpsc::channel::<Result<Bytes>>(AHEAD);
    tokio::task::spawn_blocking(move || {
        let mut files: VecDeque<_> = files.into();
        while let Some(chunk) = next_chunk(&mut files) {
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

/// Writes `files`' bytes, from where each is, into `out`.
fn copy_files(files: Blobs, out: &mut impl Write) -> Result<()> {
    let mut buf = vec![0; BLOCK];
    for (mut file, mut left) in files {
        while left > 0 {
            let n = usize::try_from(left).map_or(BLOCK, |n| n.min(BLOCK));
            file.read_exact(&mut buf[..n])?;
            out.write_all(&buf[..n])?;
            left -= n as u64;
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
            me.locked(|| {
                if let Some(meta) = me.meta(&key)? {
                    std::fs::remove_file(me.path("objects", &Self::object_file(&key)))?;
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
            let old = me.locked(|| {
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
        blocking(move || me.locked(|| me.complete_locked(&key, &upload, &parts))).await
    }

    async fn abort(&self, key: &str, upload: &str) -> Result<()> {
        let (me, key, upload) = (self.clone(), key.to_owned(), upload.to_owned());
        blocking(move || {
            me.locked(|| {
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
        let stored = self.commit(key, object, blobs, None)?;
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
    pub fn clear_events(&self) {
        self.hook
            .events
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear();
    }
}
