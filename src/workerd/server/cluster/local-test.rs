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
        // Only live blobs remain: one per object, none in `tmp`.
        let count = |d: &str| std::fs::read_dir(dir.join(d)).unwrap().count();
        assert_eq!((count("blobs"), count("tmp")), (4, 0));
    });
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
        // A rewrite drops them both.
        bucket.put("k", b"x".to_vec(), &[]).await.unwrap();
        assert_eq!(count("blobs"), 1);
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
        bucket.put("k", b"one".to_vec(), &[]).await.unwrap();
        let old_blob = std::fs::read_dir(dir.join("blobs"))
            .unwrap()
            .next()
            .unwrap()
            .unwrap()
            .file_name()
            .to_string_lossy()
            .into_owned();
        hook.events.lock().unwrap().clear();
        bucket.put("k", b"two".to_vec(), &[]).await.unwrap();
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
        assert_eq!(reopened.get("k").await.unwrap().unwrap().0, b"two");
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
