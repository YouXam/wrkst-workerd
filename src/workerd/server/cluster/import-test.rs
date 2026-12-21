// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! The import against files a pre-cluster instance would have left on a disk, and a memory
//! bucket: what it reads, what it writes, and the log a claim then restores.

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::Mutex;

use super::*;
use crate::Bucket;
use crate::log;
use crate::namespace_hash;
use crate::object_prefix;

fn scratch(name: &str) -> PathBuf {
    static NEXT: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
    let n = NEXT.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let root = std::env::var_os("TEST_TMPDIR").map_or_else(std::env::temp_dir, PathBuf::from);
    let dir = root.join(format!("import-{name}-{}-{n}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
}

/// A key as a namespace files an actor: 64 hex digits.
fn key(n: u8) -> String {
    format!("{n:02x}").repeat(32)
}

fn write(path: PathBuf, bytes: &[u8]) {
    std::fs::write(path, bytes).unwrap();
}

/// A facet index (`FacetTreeIndex`'s file) of `(parent, name)` entries, in id order.
fn facets(entries: &[(u16, &str)]) -> Vec<u8> {
    let mut bytes = super::MAGIC.to_vec();
    for (parent, name) in entries {
        bytes.extend(parent.to_le_bytes());
        bytes.extend(u16::try_from(name.len()).unwrap().to_le_bytes());
        bytes.extend(name.as_bytes());
    }
    bytes
}

/// Imports `object` into `bucket` as namespace `ns`, answering the outcome and the databases
/// `settle` was called for.
fn import(bucket: &Bucket, object: &super::Object) -> (Result<Outcome>, Vec<PathBuf>) {
    let settled = Arc::new(Mutex::new(Vec::new()));
    let seen = Arc::clone(&settled);
    let outcome = runtime().block_on(super::object(bucket, "ns", object.clone(), move |path| {
        seen.lock().unwrap().push(path.to_owned());
        Ok(())
    }));
    let settled = settled.lock().unwrap().clone();
    (outcome, settled)
}

#[test]
fn objects_are_the_root_database_and_its_facets() {
    let dir = scratch("objects");
    let k = key(1);
    write(dir.join(format!("{k}.sqlite")), b"root");
    write(dir.join(format!("{k}.1.sqlite")), b"one");
    write(dir.join(format!("{k}.2.sqlite")), b"two");
    write(
        dir.join(format!("{k}.facets")),
        &facets(&[(0, "a"), (1, "b")]),
    );
    // None of these is an object.
    write(dir.join("metadata.sqlite"), b"alarms");
    write(dir.join(".workerd-lease"), b"");
    write(dir.join(format!("{k}.sqlite-wal")), b"wal");
    write(dir.join(format!("{k}.sqlite-shm")), b"shm");

    let objects = objects(&dir).unwrap();
    assert_eq!(objects.len(), 1);
    assert_eq!(objects[0].key, k);
    let lanes: Vec<&str> = objects[0]
        .databases
        .iter()
        .map(|(lane, _)| lane.as_str())
        .collect();
    assert_eq!(lanes, ["db", "a/db", "a/b/db"]);
}

#[test]
fn a_facet_database_without_an_index_is_refused() {
    let dir = scratch("no-facets");
    let k = key(2);
    write(dir.join(format!("{k}.1.sqlite")), b"one");
    let error = objects(&dir).unwrap_err();
    assert!(error.to_string().contains(".facets"), "{error}");
}

#[test]
fn a_corrupt_facet_index_tail_is_dropped() {
    let dir = scratch("corrupt-facets");
    let k = key(3);
    write(dir.join(format!("{k}.1.sqlite")), b"one");
    let mut index = facets(&[(0, "a")]);
    // An entry whose parent is not a facet numbered before it.
    index.extend(9u16.to_le_bytes());
    index.extend(1u16.to_le_bytes());
    index.extend(b"x");
    write(dir.join(format!("{k}.facets")), &index);
    let objects = objects(&dir).unwrap();
    // The one entry before the tail, and no other.
    assert_eq!(objects[0].databases.len(), 1);
    assert_eq!(objects[0].databases[0].0, "a/db");
}

#[test]
fn a_facet_index_that_does_not_number_a_database_is_refused() {
    let dir = scratch("unnumbered");
    let k = key(4);
    write(dir.join(format!("{k}.1.sqlite")), b"one");
    write(dir.join(format!("{k}.2.sqlite")), b"two");
    write(dir.join(format!("{k}.facets")), &facets(&[(0, "a")]));
    let error = objects(&dir).unwrap_err();
    assert!(
        error.to_string().contains(&format!("{k}.2.sqlite")),
        "{error}"
    );
}

#[test]
fn an_imported_object_restores_to_its_databases() {
    let dir = scratch("restore");
    let k = key(5);
    let root = vec![b'r'; 200];
    let facet = vec![b'f'; 300];
    write(dir.join(format!("{k}.sqlite")), &root);
    write(dir.join(format!("{k}.1.sqlite")), &facet);
    write(dir.join(format!("{k}.facets")), &facets(&[(0, "one")]));
    let object = objects(&dir).unwrap().remove(0);

    let bucket = Bucket::memory("");
    let (outcome, settled) = import(&bucket, &object);
    assert_eq!(outcome.unwrap(), Outcome::Imported);
    // Every database had its WAL folded in, the facets' too.
    assert_eq!(settled.len(), 2);
    assert_eq!(settled[0], dir.join(format!("{k}.sqlite")));

    // The record: no leader, at epoch 1, open at it.
    let record = runtime()
        .block_on(bucket.get(&leader_key("ns", &k)))
        .unwrap()
        .unwrap()
        .0;
    let record: serde_json::Value = serde_json::from_slice(&record).unwrap();
    assert_eq!(
        record,
        serde_json::json!({"node": "", "epoch": 1, "from": 1})
    );

    // The state, as the session a claim of the object recovers.
    let log = log::Log::new(bucket.at(&format!("{}{}", bucket.prefix(), object_prefix("ns", &k))));
    let files = runtime().block_on(log.files(1)).unwrap();
    assert_eq!(files.len(), 1);
    assert!(files[0].snapshot);
    let (end, lanes) = runtime()
        .block_on(log::restore(&log, 1, &scratch("spool")))
        .unwrap();
    assert_eq!(end, 0);
    let restored: BTreeMap<String, Vec<u8>> = lanes
        .into_iter()
        .map(|(lane, path)| (lane, std::fs::read(path).unwrap()))
        .collect();
    assert_eq!(restored["db"], root);
    assert_eq!(restored["one/db"], facet);

    // A second import finds the record, and writes nothing.
    let (outcome, settled) = import(&bucket, &object);
    assert_eq!(outcome.unwrap(), Outcome::Present);
    assert!(settled.is_empty());
    assert_eq!(runtime().block_on(log.files(1)).unwrap(), files);
}

#[test]
fn an_object_that_never_stored_anything_writes_nothing() {
    let dir = scratch("empty");
    let k = key(6);
    write(dir.join(format!("{k}.sqlite")), b"tiny");

    let bucket = Bucket::memory("");
    let (outcome, _) = import(&bucket, &objects(&dir).unwrap().remove(0));
    assert_eq!(outcome.unwrap(), Outcome::Empty);
    assert!(runtime().block_on(bucket.list("do/")).unwrap().is_empty());
}

#[test]
fn alarms_are_indexed_under_the_import_node() {
    let bucket = Bucket::memory("");
    let rows = [
        Alarm {
            actor: key(7),
            at_ms: 1234,
            name: "one".into(),
        },
        Alarm {
            actor: key(8),
            at_ms: 5678,
            name: String::new(),
        },
    ];
    let indexed = runtime().block_on(alarms(&bucket, "ns", &rows)).unwrap();
    assert_eq!(indexed, 2);
    let keys: Vec<String> = runtime()
        .block_on(bucket.list("alarms/"))
        .unwrap()
        .into_iter()
        .map(|entry| entry.key)
        .collect();
    assert_eq!(keys.len(), 2);
    // `alarms/import/<time>/<namespace>/<actor>/<seq>`: the time ascending, then the seq.
    let one = format!(
        "alarms/import/{}/{}/{}/a1",
        log::ascending(1234),
        namespace_hash("ns"),
        key(7)
    );
    assert!(keys.contains(&one), "{keys:?}");
    let body = runtime().block_on(bucket.get(&one)).unwrap().unwrap().0;
    assert_eq!(body, b"one");
}

#[test]
fn a_live_instance_refuses_an_import() {
    let bucket = Bucket::memory("");
    let record = crate::NodeRecord {
        node: "a".into(),
        address: "127.0.0.1:1".into(),
        expires_ms: 2000,
        instance: 1,
        namespaces: Vec::new(),
        draining: false,
        write: 0,
    };
    let body = serde_json::to_vec(&record).unwrap();
    runtime()
        .block_on(bucket.put("nodes/a.json", body, &[]))
        .unwrap();
    let live = runtime().block_on(assert_stopped(&bucket, 1000));
    assert!(live.is_err(), "{live:?}");
    runtime()
        .block_on(assert_stopped(&bucket, 3000))
        .expect("a lease that expired is no instance");
}

#[test]
fn the_lease_is_the_old_instances() {
    let dir = scratch("lease");
    let held = lease(&dir).unwrap();
    assert!(lease(&dir).is_err());
    drop(held);
    lease(&dir).expect("the lease gone, the directory is free");
    mark(&dir).unwrap();
    assert!(dir.join(crate::MARKER).exists());
}

#[test]
fn a_key_is_64_lowercase_hex_digits() {
    assert_eq!(
        database(&format!("{}.sqlite", key(1))),
        Some((key(1).as_str(), None))
    );
    assert_eq!(
        database(&format!("{}.3.sqlite", key(1))),
        Some((key(1).as_str(), Some(3)))
    );
    assert_eq!(database("metadata.sqlite"), None);
    assert_eq!(database(&format!("{}.sqlite-wal", key(1))), None);
    assert_eq!(database("README"), None);
    let upper = "AB".repeat(32);
    assert_eq!(database(&format!("{upper}.sqlite")), None);
}

#[test]
fn an_unsupported_facet_index_is_refused() {
    let error = facet_index(&0u64.to_le_bytes()).unwrap_err();
    assert!(error.to_string().contains("magic"), "{error}");
    assert!(facet_index(b"short").unwrap().is_empty());
}
