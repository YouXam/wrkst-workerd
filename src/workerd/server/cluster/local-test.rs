// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

#![allow(clippy::unwrap_used)]

use futures::executor::block_on;

use super::*;
use crate::Bucket;

/// The least size of a part but the last, as S3's.
const MIN_PART: u64 = 5 << 20;

fn dir() -> PathBuf {
    let base = std::env::var_os("TEST_TMPDIR").map_or_else(std::env::temp_dir, PathBuf::from);
    base.join(format!("bucket-{}", random()))
}

fn local(dir: &Path, min_part: u64) -> Bucket {
    Bucket::new(Local::open(dir, min_part).unwrap(), "p")
}

/// Rewrites a store's key tree as the old flat `objects/<md5 of key>` layout.
fn flatten_to_legacy(dir: &Path) {
    let flat = dir.join("objects");
    std::fs::create_dir_all(&flat).unwrap();
    let mut stack = vec![dir.join("tree")];
    while let Some(d) = stack.pop() {
        for entry in std::fs::read_dir(&d).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                stack.push(path);
            } else if path.file_name().unwrap() == "m" {
                let bytes = std::fs::read(&path).unwrap();
                let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
                let key = json["key"].as_str().unwrap();
                std::fs::write(flat.join(hex(&md5(key.as_bytes()))), &bytes).unwrap();
            }
        }
    }
    std::fs::remove_dir_all(dir.join("tree")).unwrap();
    std::fs::create_dir_all(dir.join("tree")).unwrap();
}

#[test]
fn keys_a_file_tree_cannot_hold_and_a_reopened_store() {
    block_on(async {
        let dir = dir();
        let bucket = local(&dir, MIN_PART);
        for key in ["a", "a/b", "/a//b", "../x", ""] {
            bucket.put(key, key.as_bytes().to_vec(), &[]).await.unwrap();
        }
        drop(bucket);
        let bucket = local(&dir, MIN_PART);
        for key in ["a", "a/b", "/a//b", "../x", ""] {
            let (body, _) = bucket.get(key).await.unwrap().unwrap();
            assert_eq!(body, key.as_bytes());
        }
        bucket.delete("a").await.unwrap();
        bucket.delete("a").await.unwrap();
        let keys: Vec<_> = bucket.list("").await.unwrap();
        let keys: Vec<_> = keys.into_iter().map(|e| e.key).collect();
        assert_eq!(keys, ["", "../x", "/a//b", "a/b"]);
        // Small payloads are inline in the metadata: no blobs, none in `tmp`.
        let count = |d: &str| std::fs::read_dir(dir.join(d)).unwrap().count();
        assert_eq!((count("blobs"), count("tmp")), (0, 0));
    });
}

#[test]
fn a_small_payload_is_inline_in_metadata_and_a_write_syncs_only_the_metadata() {
    block_on(async {
        let dir = dir();
        let store = Local::open(&dir, MIN_PART).unwrap();
        let hook = store.hook();
        let bucket = Bucket::new(store, "p");
        hook.events.lock().unwrap().clear();
        let hook0 = (
            hook.file_syncs.load(Ordering::Relaxed),
            hook.dir_syncs.load(Ordering::Relaxed),
        );
        bucket.put("k", b"small".to_vec(), &[]).await.unwrap();
        let events = hook.events.lock().unwrap().clone();
        let fsyncs = (
            hook.file_syncs.load(Ordering::Relaxed) - hook0.0,
            hook.dir_syncs.load(Ordering::Relaxed) - hook0.1,
        );
        assert_eq!(fsyncs, (1, 1), "one file sync and one dir sync: {events:?}");
        assert!(
            !events.iter().any(|e| e.contains("blobs")),
            "no blob written: {events:?}"
        );
        assert_eq!(std::fs::read_dir(dir.join("blobs")).unwrap().count(), 0);
        let meta = serde_json::from_slice::<serde_json::Value>(
            &std::fs::read(store_meta_path(&dir, "p/k")).unwrap(),
        )
        .unwrap();
        assert_eq!(meta["inline"].as_str(), Some("c21hbGw="));
        assert_eq!(meta["blobs"].as_array().unwrap().len(), 0);
        let (body, _) = bucket.get("k").await.unwrap().unwrap();
        assert_eq!(body, b"small");
        // A range reads within the inline bytes.
        let (_, range) = bucket
            .read(
                "k",
                Some(Range::From {
                    offset: 1,
                    length: Some(3),
                }),
            )
            .await
            .unwrap()
            .unwrap();
        let range: Vec<u8> = range
            .collect::<Vec<_>>()
            .await
            .into_iter()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
            .concat();
        assert_eq!(range, b"mal");
    });
}

#[test]
fn a_store_reads_inline_and_blob_entries_and_keeps_both() {
    block_on(async {
        let dir = dir();
        {
            let bucket = local(&dir, 1);
            // Inline.
            bucket.put("small", b"tiny".to_vec(), &[]).await.unwrap();
            // Blob-backed, written by a small multipart (parts stay blobs).
            let upload = bucket
                .begin("parted", &Headers::default(), &[])
                .await
                .unwrap();
            let p1 = bucket
                .part("parted", &upload, 1, "ab".into())
                .await
                .unwrap();
            let p2 = bucket
                .part("parted", &upload, 2, "cd".into())
                .await
                .unwrap();
            bucket
                .complete("parted", &upload, &[(1, p1), (2, p2)])
                .await
                .unwrap();
            // A blob-backed entry with metadata that has no `inline` field at all.
            let legacy_meta = serde_json::json!({
                "key": "p/legacy", "size": 3, "etag": "x", "version": "v1",
                "modified": 1, "headers": {}, "metadata": [], "blobs": [["deadbeef", 3]],
            });
            let mut key_dir = dir.join("tree");
            for segment in Local::segments("p/legacy") {
                key_dir.push(segment);
            }
            std::fs::create_dir_all(&key_dir).unwrap();
            std::fs::write(dir.join("blobs").join("deadbeef"), b"old").unwrap();
            std::fs::write(key_dir.join("m"), serde_json::to_vec(&legacy_meta).unwrap()).unwrap();
        }
        let bucket = local(&dir, 1);
        assert_eq!(bucket.get("small").await.unwrap().unwrap().0, b"tiny");
        assert_eq!(bucket.get("parted").await.unwrap().unwrap().0, b"abcd");
        assert_eq!(bucket.get("legacy").await.unwrap().unwrap().0, b"old");
        // The legacy entry keeps its blob; the inline one has none.
        let blobs = std::fs::read_dir(dir.join("blobs")).unwrap().count();
        assert_eq!(blobs, 3);
    });
}

#[test]
fn a_small_write_crashes_at_each_step_keep_the_last_acknowledged_version() {
    block_on(async {
        let dir = dir();
        let store = Local::open(&dir, MIN_PART).unwrap();
        let hook = store.hook();
        let bucket = Bucket::new(store, "p");
        bucket.put("k", b"one".to_vec(), &[]).await.unwrap();
        // Failing before the rename leaves the previous version in place.
        hook.fail_at("before-publish:objects");
        assert!(bucket.put("k", b"two".to_vec(), &[]).await.is_err());
        hook.clear_fail();
        assert_eq!(bucket.get("k").await.unwrap().unwrap().0, b"one");
        assert_eq!(
            local(&dir, MIN_PART).get("k").await.unwrap().unwrap().0,
            b"one"
        );
        // Failing after the rename: the write is not acknowledged, and a reader (and a
        // reopened store) sees either the old version or the whole new one, never truncation.
        for step in ["sync-dir:objects", "published:objects/m"] {
            hook.fail_at(step);
            assert!(
                bucket.put("k", b"two".to_vec(), &[]).await.is_err(),
                "{step}"
            );
            hook.clear_fail();
            let seen = bucket.get("k").await.unwrap().unwrap().0;
            assert!(seen == b"one" || seen == b"two", "{step}: {seen:?}");
            assert_eq!(
                local(&dir, MIN_PART).get("k").await.unwrap().unwrap().0,
                seen
            );
            bucket.put("k", b"one".to_vec(), &[]).await.unwrap();
        }
        bucket.put("k", b"two".to_vec(), &[]).await.unwrap();
        assert_eq!(
            local(&dir, MIN_PART).get("k").await.unwrap().unwrap().0,
            b"two"
        );
    });
}

/// The metadata file of `key` in a store at `dir`.
fn store_meta_path(dir: &Path, key: &str) -> PathBuf {
    let mut path = dir.join("tree");
    for segment in Local::segments(key) {
        path.push(segment);
    }
    path.join("m")
}

#[test]
fn a_smaller_least_part_and_parts_dropped() {
    block_on(async {
        let dir = dir();
        let bucket = local(&dir, 2);
        let upload = bucket.begin("k", &Headers::default(), &[]).await.unwrap();
        let e1 = bucket.part("k", &upload, 1, "a".into()).await.unwrap();
        let small = [(1, e1), (2, String::new())];
        let small = bucket.complete("k", &upload, &small).await;
        assert!(matches!(small, Err(Error::Refused { .. })));
        // A part sent again replaces the first.
        let e1 = bucket.part("k", &upload, 1, "ab".into()).await.unwrap();
        let e2 = bucket.part("k", &upload, 2, "c".into()).await.unwrap();
        bucket.part("k", &upload, 3, "unused".into()).await.unwrap();
        let parts = [(1, e1), (2, e2)];
        bucket.complete("k", &upload, &parts).await.unwrap();
        let (body, _) = bucket.get("k").await.unwrap().unwrap();
        assert_eq!(body, b"abc");
        // The object is its two parts' blobs, uncopied; the unused part's is
        // gone. A range reads across them.
        let count = |d: &str| std::fs::read_dir(dir.join(d)).unwrap().count();
        assert_eq!((count("blobs"), count("tmp")), (2, 0));
        let range = Some(Range::From {
            offset: 1,
            length: Some(2),
        });
        let (_, body) = bucket.read("k", range).await.unwrap().unwrap();
        let body: Vec<_> = body.collect().await;
        let body: Vec<u8> = body
            .into_iter()
            .map(Result::unwrap)
            .collect::<Vec<_>>()
            .concat();
        assert_eq!(body, b"bc");
        // A rewrite drops them both; a small payload is inline, so no blob replaces them.
        bucket.put("k", b"x".to_vec(), &[]).await.unwrap();
        assert_eq!(count("blobs"), 0);
    });
}

#[test]
fn an_upload_id_begin_could_not_have_made_is_no_upload() {
    block_on(async {
        let dir = dir();
        let bucket = local(&dir, MIN_PART);
        let upload = bucket.begin("k", &Headers::default(), &[]).await.unwrap();
        // A copy of the upload record outside `uploads/`, which a path
        // built from the ID would reach.
        let record = std::fs::read(dir.join("uploads").join(&upload)).unwrap();
        std::fs::write(dir.join("outside"), record).unwrap();
        let absolute = dir.join("outside").display().to_string();
        for id in ["../outside", &absolute, &upload.to_uppercase()] {
            let refused = bucket.parts("k", id).await;
            assert!(
                matches!(&refused, Err(Error::Refused { status: 404, code, .. }) if code == "NoSuchUpload"),
                "{id}: {refused:?}"
            );
        }
        assert!(bucket.parts("k", &upload).await.unwrap().is_empty());
    });
}

#[test]
fn stores_of_one_directory_share_it() {
    block_on(async {
        let dir = dir();
        let (a, b) = (local(&dir, MIN_PART), local(&dir, MIN_PART));
        a.put("k", b"one".to_vec(), &[]).await.unwrap();
        let (body, seen) = b.get("k").await.unwrap().unwrap();
        assert_eq!(body, b"one");
        // A read under way keeps the bytes it began with.
        let (_, reading) = a.read("k", None).await.unwrap().unwrap();
        b.put("k", b"two".to_vec(), &[]).await.unwrap();
        let read: Vec<_> = reading.collect::<Vec<_>>().await;
        assert_eq!(
            read.into_iter()
                .map(Result::unwrap)
                .collect::<Vec<_>>()
                .concat(),
            b"one"
        );
        // Each sees the other's writes, guards included.
        assert_eq!(a.get("k").await.unwrap().unwrap().0, b"two");
        let stale = a.put_if("k", b"three".to_vec(), Guard::Match(seen)).await;
        assert_eq!(stale.unwrap(), None);
        assert_eq!(b.put_if("k", vec![], Guard::Absent).await.unwrap(), None);
        b.put("l", vec![], &[]).await.unwrap();
        let keys: Vec<_> = a
            .list("")
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(keys, ["k", "l"]);
        b.delete("k").await.unwrap();
        assert!(a.get("k").await.unwrap().is_none());
    });
}

#[test]
fn an_upload_completes_once_across_stores() {
    block_on(async {
        let dir = dir();
        let (a, b) = (local(&dir, 1), local(&dir, 1));
        let upload = a.begin("k", &Headers::default(), &[]).await.unwrap();
        let parts = [(1, a.part("k", &upload, 1, "ab".into()).await.unwrap())];
        b.complete("k", &upload, &parts).await.unwrap();
        let again = a.complete("k", &upload, &parts).await;
        assert!(matches!(again, Err(Error::Refused { .. })), "{again:?}");
        assert_eq!(a.get("k").await.unwrap().unwrap().0, b"ab");
        // A part for an upload that is gone keeps no blob.
        let late = b.part("k", &upload, 2, "c".into()).await;
        assert!(matches!(late, Err(Error::Refused { .. })), "{late:?}");
        let blobs = std::fs::read_dir(dir.join("blobs")).unwrap().count();
        assert_eq!(blobs, 1);
    });
}

#[test]
fn an_abandoned_upload_is_swept_when_a_store_opens() {
    block_on(async {
        let dir = dir();
        let bucket = local(&dir, 1);
        let old = bucket.begin("k", &Headers::default(), &[]).await.unwrap();
        bucket.part("k", &old, 1, "ab".into()).await.unwrap();
        let live = bucket.begin("k", &Headers::default(), &[]).await.unwrap();
        let day_ago = std::time::SystemTime::now() - STALE - std::time::Duration::from_mins(1);
        let touch = |id: &str, t| {
            let file = std::fs::File::options()
                .write(true)
                .open(dir.join("uploads").join(id));
            file.unwrap().set_modified(t).unwrap();
        };
        touch(&old, day_ago);
        touch(&live, std::time::SystemTime::now() + STALE);
        let bucket = local(&dir, 1);
        let count = |d: &str| std::fs::read_dir(dir.join(d)).unwrap().count();
        assert_eq!((count("uploads"), count("blobs")), (1, 0));
        assert!(bucket.parts("k", &old).await.is_err());
        assert!(bucket.parts("k", &live).await.unwrap().is_empty());
    });
}

#[test]
fn a_file_streams_through_the_store() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    runtime.block_on(async {
        let dir = dir();
        std::fs::create_dir_all(&dir).unwrap();
        let bucket = local(&dir, MIN_PART);
        let source = dir.join("source");
        let dest = dir.join("dest");
        // Sizes around the copy and read blocks, and the MD5 block.
        for size in [0usize, 1, 55, 64, 64 << 10, (64 << 10) + 1, 1 << 20] {
            let bytes: Vec<u8> = (0..size).map(|i| (i * 31 % 251) as u8).collect();
            std::fs::write(&source, &bytes).unwrap();
            bucket.put_file("k", &source, &[]).await.unwrap();
            let head = bucket.head("k").await.unwrap().unwrap();
            assert_eq!(head.size, size as u64);
            assert_eq!(head.etag, hex(&md5(&bytes)));
            assert_eq!(bucket.get("k").await.unwrap().unwrap().0, bytes);
            assert!(bucket.get_file("k", &dest).await.unwrap());
            assert_eq!(std::fs::read(&dest).unwrap(), bytes);
            let mut stream = bucket.read("k", None).await.unwrap().unwrap().1;
            let mut streamed = Vec::new();
            while let Some(chunk) = stream.next().await {
                streamed.extend_from_slice(&chunk.unwrap());
            }
            assert_eq!(streamed, bytes);
        }
        let count = |d: &str| std::fs::read_dir(dir.join(d)).unwrap().count();
        assert_eq!((count("blobs"), count("tmp")), (1, 0));
    });
}

#[test]
fn a_write_syncs_its_blob_before_publishing_metadata_and_drops_old_blobs_after() {
    block_on(async {
        let dir = dir();
        let store = Local::open(&dir, MIN_PART).unwrap();
        let hook = store.hook();
        let bucket = Bucket::new(store, "p");
        let large = |fill: u8| vec![fill; (INLINE_MAX + 1) as usize];
        bucket.put("k", large(b'1'), &[]).await.unwrap();
        let old_blob = std::fs::read_dir(dir.join("blobs"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .file_name()
            .to_string_lossy()
            .into_owned();
        hook.events.lock().unwrap().clear();
        bucket.put("k", large(b'2'), &[]).await.unwrap();
        let events = hook.events.lock().unwrap().clone();
        let blob_published = events
            .iter()
            .position(|e| e.starts_with("published:blobs/"))
            .expect("blob published");
        let blob_dir = events
            .iter()
            .position(|e| e == "sync-dir:blobs")
            .expect("blobs dir synced");
        let meta_published = events
            .iter()
            .position(|e| e.starts_with("published:objects/"))
            .expect("metadata published");
        let old_deleted = events
            .iter()
            .position(|e| e == &format!("delete:blobs/{old_blob}"))
            .expect("old blob deleted");
        let meta_dir = events
            .iter()
            .position(|e| e == "sync-dir:objects")
            .expect("objects dir synced");
        assert!(
            blob_dir < blob_published
                && blob_published < meta_dir
                && meta_dir < meta_published
                && meta_published < old_deleted,
            "{events:?}"
        );
        assert!(meta_published < old_deleted, "{events:?}");
        assert!(hook.file_syncs.load(Ordering::Relaxed) > 0);
        assert!(hook.dir_syncs.load(Ordering::Relaxed) > 0);
        // The new write survived a reopen, and only its blob remains.
        drop(bucket);
        assert_eq!(std::fs::read_dir(dir.join("blobs")).unwrap().count(), 1);
        let reopened = local(&dir, MIN_PART);
        assert_eq!(reopened.get("k").await.unwrap().unwrap().0, large(b'2'));
    });
}

#[test]
fn a_crash_while_publishing_metadata_keeps_the_previous_version_and_its_blob() {
    block_on(async {
        let dir = dir();
        let store = Local::open(&dir, MIN_PART).unwrap();
        let hook = store.hook();
        let bucket = Bucket::new(store, "p");
        bucket.put("k", b"one".to_vec(), &[]).await.unwrap();
        let (v1, _) = bucket.get("k").await.unwrap().unwrap();
        // Fail after the blob is durable and before the metadata is published.
        hook.fail_at("before-publish:objects");
        let failed = bucket.put("k", b"two".to_vec(), &[]).await;
        assert!(failed.is_err());
        hook.clear_fail();
        // The previous version and its blob are intact.
        assert_eq!(bucket.get("k").await.unwrap().unwrap().0, b"one");
        // The next write works; the crashed write's blob is an unreferenced orphan.
        bucket.put("k", b"three".to_vec(), &[]).await.unwrap();
        assert_eq!(bucket.get("k").await.unwrap().unwrap().0, b"three");
        assert!(std::fs::read_dir(dir.join("blobs")).unwrap().count() <= 2);
        let _ = (v1, hook);
    });
}

#[test]
fn narrow_lists_read_only_their_prefix() {
    block_on(async {
        let dir = dir();
        let store = Local::open(&dir, MIN_PART).unwrap();
        let hook = store.hook();
        let bucket = Bucket::new(store, "p");
        // Many unrelated objects in a different subtree.
        for i in 0..300 {
            bucket
                .put(&format!("other/{i:04}"), b"x".to_vec(), &[])
                .await
                .unwrap();
        }
        for i in 0..4 {
            bucket
                .put(&format!("do/ns/a{i:02}/leader.json"), b"{}".to_vec(), &[])
                .await
                .unwrap();
        }
        hook.listing_meta_reads.store(0, Ordering::Relaxed);
        let listed = bucket.list("do/ns/a01/").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert!(
            hook.listing_meta_reads.load(Ordering::Relaxed) <= 2,
            "read {} metadata files",
            hook.listing_meta_reads.load(Ordering::Relaxed)
        );
        hook.listing_meta_reads.store(0, Ordering::Relaxed);
        let listed = bucket.list("do/").await.unwrap();
        assert_eq!(listed.len(), 4);
        assert!(hook.listing_meta_reads.load(Ordering::Relaxed) <= 6);
        // A single-object recovery reads its own metadata only.
        hook.listing_meta_reads.store(0, Ordering::Relaxed);
        assert_eq!(
            bucket
                .get("do/ns/a01/leader.json")
                .await
                .unwrap()
                .unwrap()
                .0,
            b"{}"
        );
        assert_eq!(hook.listing_meta_reads.load(Ordering::Relaxed), 0);
    });
}

#[test]
fn long_key_segments_are_stored_and_listed() {
    block_on(async {
        let dir = dir();
        let bucket = local(&dir, MIN_PART);
        let long = format!("w/{}", "x".repeat(900));
        bucket.put(&long, b"long".to_vec(), &[]).await.unwrap();
        bucket.put("w/other", b"short".to_vec(), &[]).await.unwrap();
        assert_eq!(
            bucket.get(&long).await.unwrap().unwrap().0,
            b"long".to_vec()
        );
        let listed: Vec<_> = bucket
            .list("w/")
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(listed, vec!["w/other".to_owned(), long.clone()]);
        bucket.delete(&long).await.unwrap();
        assert!(bucket.get(&long).await.unwrap().is_none());
    });
}

#[test]
fn migration_syncs_file_before_rename_and_tree_dir_before_source_dir() {
    block_on(async {
        let dir = dir();
        let keys = ["a/1", "a/2", "b/1"];
        {
            let bucket = local(&dir, MIN_PART);
            for key in keys {
                bucket.put(key, key.as_bytes().to_vec(), &[]).await.unwrap();
            }
        }
        flatten_to_legacy(&dir);
        let hook = Arc::new(TestHook::default());
        let _store = Local::open_with_hook(&dir, MIN_PART, hook.clone()).unwrap();
        let events = hook.events.lock().unwrap().clone();
        let position = |event: &str| {
            events
                .iter()
                .position(|e| e == event)
                .unwrap_or_else(|| panic!("missing {event} in {events:?}"))
        };
        let key = "p/a/1";
        let sync_file = position(&format!("migrate:sync-file:{key}"));
        let before_rename = position(&format!("migrate:before-rename:{key}"));
        let renamed = position(&format!("migrate:renamed:{key}"));
        let tree_sync = position(&format!("sync-dir:tree-migrate/{key}"));
        let published = position(&format!("migrate:published:{key}"));
        let objects_sync = events
            .iter()
            .rposition(|e| e == "sync-dir:objects")
            .unwrap();
        assert!(
            sync_file < before_rename
                && before_rename < renamed
                && renamed < tree_sync
                && tree_sync < published
                && published < objects_sync,
            "{events:?}"
        );
        assert!(hook.file_syncs.load(Ordering::Relaxed) >= keys.len());
        assert!(hook.dir_syncs.load(Ordering::Relaxed) > 0);
    });
}

#[test]
fn concurrent_opens_migrate_legacy_objects_safely() {
    block_on(async {
        let dir = dir();
        let keys: Vec<String> = (0..80).map(|i| format!("nodes/{i:04}.json")).collect();
        {
            let bucket = local(&dir, MIN_PART);
            for key in &keys {
                bucket
                    .put(key, format!("v-{key}").into_bytes(), &[])
                    .await
                    .unwrap();
            }
        }
        flatten_to_legacy(&dir);
        let barrier = Arc::new(std::sync::Barrier::new(8));
        let mut threads = Vec::new();
        for _ in 0..8 {
            let (dir, barrier) = (dir.clone(), Arc::clone(&barrier));
            threads.push(std::thread::spawn(move || {
                barrier.wait();
                Local::open(&dir, MIN_PART).map(|_| ())
            }));
        }
        for thread in threads {
            thread.join().unwrap().unwrap();
        }
        assert_eq!(std::fs::read_dir(dir.join("objects")).unwrap().count(), 0);
        let bucket = local(&dir, MIN_PART);
        for key in &keys {
            assert_eq!(
                bucket.get(key).await.unwrap().unwrap().0,
                format!("v-{key}").into_bytes()
            );
        }
        let mut listed: Vec<_> = bucket
            .list("nodes/")
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.key)
            .collect();
        listed.sort();
        assert_eq!(listed, keys);
        assert_eq!(bucket.list("").await.unwrap().len(), keys.len());
    });
}

#[test]
fn crash_mid_migration_resumes_and_keeps_every_object() {
    block_on(async {
        let dir = dir();
        let keys = ["a/1", "a/2", "b/1", "b/2"];
        {
            let bucket = local(&dir, MIN_PART);
            for key in keys {
                bucket
                    .put(key, format!("v-{key}").into_bytes(), &[])
                    .await
                    .unwrap();
            }
        }
        flatten_to_legacy(&dir);
        let hook = Arc::new(TestHook::default());
        hook.fail_at("migrate:renamed:");
        assert!(Local::open_with_hook(&dir, MIN_PART, hook).is_err());
        // The first object was renamed into the tree before the crash; the rest are still
        // flat. Reopening finishes the migration without losing or duplicating any object.
        let bucket = local(&dir, MIN_PART);
        assert_eq!(std::fs::read_dir(dir.join("objects")).unwrap().count(), 0);
        for key in keys {
            assert_eq!(
                bucket.get(key).await.unwrap().unwrap().0,
                format!("v-{key}").into_bytes()
            );
        }
        let mut listed: Vec<_> = bucket
            .list("")
            .await
            .unwrap()
            .into_iter()
            .map(|entry| entry.key)
            .collect();
        listed.sort();
        assert_eq!(listed, keys.to_vec());
    });
}

#[test]
fn old_flat_objects_are_migrated_on_open() {
    block_on(async {
        let dir = dir();
        let bucket = local(&dir, MIN_PART);
        bucket.put("a/b", b"v".to_vec(), &[]).await.unwrap();
        drop(bucket);
        // Move the tree's metadata back to the old flat layout.
        let flat = dir.join("objects");
        std::fs::create_dir_all(&flat).unwrap();
        let meta_name = Bucket::new(Local::open(&dir, MIN_PART).unwrap(), "p")
            .get("a/b")
            .await
            .unwrap()
            .map(|_| ());
        let _ = meta_name;
        // Find the tree file and copy it to the flat location.
        let mut stack = vec![dir.join("tree")];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).unwrap() {
                let p = e.unwrap().path();
                if p.is_dir() {
                    stack.push(p);
                } else if p.file_name().unwrap() == "m" {
                    std::fs::copy(&p, flat.join(hex(&md5(b"a/b")))).unwrap();
                    std::fs::remove_dir_all(&dir.join("tree")).unwrap();
                }
            }
        }
        std::fs::create_dir_all(dir.join("tree")).unwrap();
        let reopened = local(&dir, MIN_PART);
        assert_eq!(reopened.get("a/b").await.unwrap().unwrap().0, b"v");
        let keys: Vec<_> = reopened
            .list("")
            .await
            .unwrap()
            .into_iter()
            .map(|e| e.key)
            .collect();
        assert_eq!(keys, ["a/b"]);
    });
}

#[test]
fn calls_on_different_keys_do_not_wait_for_each_other() {
    use std::sync::mpsc;
    let dir = dir();
    let store = Local::open(&dir, MIN_PART).unwrap();
    // Two keys on different stripes.
    let a = "a";
    let b = (0..1000)
        .map(|i| format!("b{i}"))
        .find(|k| !std::ptr::eq(store.stripe(k), store.stripe(a)))
        .unwrap();
    let (inside_tx, inside_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let held = store.clone();
    let holder = std::thread::spawn(move || {
        held.locked_key(a, || {
            inside_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });
    inside_rx.recv().unwrap();
    // A call on another key proceeds while `a` is held.
    let other = store.clone();
    let (done_tx, done_rx) = mpsc::channel();
    let b_owned = b.clone();
    let caller = std::thread::spawn(move || {
        other
            .locked_key(&b_owned, || {
                done_tx.send(()).unwrap();
                Ok(())
            })
            .unwrap();
    });
    done_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .expect("a call on another key waited for a held key");
    caller.join().unwrap();
    // A second call on `a` waits for the first.
    let (same_tx, same_rx) = mpsc::channel();
    let same = store.clone();
    let waiter = std::thread::spawn(move || {
        same.locked_key(a, || {
            same_tx.send(()).unwrap();
            Ok(())
        })
        .unwrap();
    });
    assert!(
        same_rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err(),
        "two calls on one key ran at once"
    );
    release_tx.send(()).unwrap();
    holder.join().unwrap().unwrap();
    same_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    waiter.join().unwrap();
}

#[test]
fn open_time_work_excludes_keyed_calls() {
    use std::sync::mpsc;
    let dir = dir();
    let store = Local::open(&dir, MIN_PART).unwrap();
    let (inside_tx, inside_rx) = mpsc::channel();
    let (release_tx, release_rx) = mpsc::channel::<()>();
    let held = store.clone();
    let holder = std::thread::spawn(move || {
        held.locked_all(|| {
            inside_tx.send(()).unwrap();
            release_rx.recv().unwrap();
            Ok(())
        })
    });
    inside_rx.recv().unwrap();
    let (done_tx, done_rx) = mpsc::channel();
    let caller = store.clone();
    let waiter = std::thread::spawn(move || {
        caller
            .locked_key("k", || {
                done_tx.send(()).unwrap();
                Ok(())
            })
            .unwrap();
    });
    assert!(
        done_rx
            .recv_timeout(std::time::Duration::from_millis(100))
            .is_err(),
        "a keyed call ran during open-time work"
    );
    release_tx.send(()).unwrap();
    holder.join().unwrap().unwrap();
    done_rx
        .recv_timeout(std::time::Duration::from_secs(5))
        .unwrap();
    waiter.join().unwrap();
}

#[test]
fn a_commit_does_not_sync_while_holding_the_key_lock() {
    block_on(async {
        let dir = dir();
        let store = Local::open(&dir, MIN_PART).unwrap();
        let hook = store.hook();
        let bucket = Bucket::new(store.clone(), "p");
        bucket.put("k", b"one".to_vec(), &[]).await.unwrap();
        let held: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
        let (store2, held2) = (store.clone(), Arc::clone(&held));
        hook.on_step(move |event| {
            if store2.lock_held("k") {
                held2.lock().unwrap().push(event.to_owned());
            }
        });
        bucket.put("k", b"two".to_vec(), &[]).await.unwrap();
        let held = held.lock().unwrap().clone();
        assert!(
            held.is_empty(),
            "commit steps ran while holding the key lock: {held:?}"
        );
    });
}
