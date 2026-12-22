// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! The alarm index: which node wakes which Durable Object, and by when.
//!
//! An object's alarm lives in its own database, which moves with it. The
//! index lets survivors find the alarms of a leader that died with its
//! objects idle. An entry `alarms/<node>/<time>/<namespace>/<actor>/<seq>`
//! says `node` wakes `actor` no later than `time`: it may be early or stale,
//! but never late, since waking an object whose alarm moved or went is a
//! no-op. Its body is the actor's name, if it has one, for `ctx.id.name`.
//! `seq` numbers a node's entries, so that deleting a stale one never
//! deletes a later one for the same object and time.

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::BTreeMap;
use std::collections::BTreeSet;

use futures::StreamExt;
use futures::stream;

use crate::Bucket;
use crate::Guard;
use crate::Registry;
use crate::Result;
use crate::log::ascending;
use crate::log::parse;
use crate::sha256;

/// One object's alarm, under some node.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Entry {
    pub at_ms: u64,
    /// The namespace's hash (`namespace_hash`).
    pub namespace: String,
    pub actor: String,
    pub seq: u64,
}

impl Entry {
    fn key(&self, node: &str) -> String {
        let (at, seq) = (ascending(self.at_ms), ascending(self.seq));
        format!("alarms/{node}/{at}/{}/{}/{seq}", self.namespace, self.actor)
    }
}

pub struct Alarms {
    bucket: Bucket,
}

impl Alarms {
    pub fn new(bucket: Bucket) -> Self {
        Self { bucket }
    }

    pub async fn put(&self, node: &str, entry: &Entry, name: Option<&str>) -> Result<()> {
        let body = name.unwrap_or_default().as_bytes().to_vec();
        self.bucket.put(&entry.key(node), body, &[]).await
    }

    pub async fn delete(&self, node: &str, entry: &Entry) -> Result<()> {
        self.bucket.delete(&entry.key(node)).await
    }

    /// The nodes with entries.
    pub async fn nodes(&self) -> Result<Vec<String>> {
        let listed = self.bucket.prefixes("alarms/").await?;
        let nodes = listed
            .iter()
            .filter_map(|p| p.strip_prefix("alarms/")?.strip_suffix('/'));
        Ok(nodes.map(str::to_owned).collect())
    }

    /// `node`'s entries, earliest first.
    pub async fn list(&self, node: &str) -> Result<Vec<Entry>> {
        let under = format!("alarms/{node}/");
        let listed = self.bucket.list(&under).await?;
        Ok(listed
            .iter()
            .filter_map(|e| {
                let mut parts = e.key.strip_prefix(&under)?.split('/');
                let at_ms = parse(parts.next()?, true)?;
                let namespace = parts.next()?.to_owned();
                let actor = parts.next()?.to_owned();
                let seq = parse(parts.next()?, true)?;
                parts.next().is_none().then_some(Entry {
                    at_ms,
                    namespace,
                    actor,
                    seq,
                })
            })
            .collect())
    }

    /// The name `node`'s entry carries: none without one, or once it is
    /// gone.
    pub async fn name(&self, node: &str, entry: &Entry) -> Result<Option<String>> {
        let got = self.bucket.get(&entry.key(node)).await?;
        Ok(got
            .map(|(body, _)| String::from_utf8_lossy(&body).into_owned())
            .filter(|name| !name.is_empty()))
    }
}

/// Entries a node writes, deletes or adopts at once.
const CONCURRENCY: usize = 32;

/// An object, as the index keys it: namespace hash and actor.
type Key = (String, String);

/// Each object's earliest entry for a namespace, as `(node, entry)`.
type Earliest = BTreeMap<String, (String, Entry)>;

/// One object's alarm on this node: the entry this node has in the
/// bucket, and the alarm the entry should be for.
#[derive(Default)]
struct Armed {
    indexed: Option<Entry>,
    want: Option<u64>,
    name: Option<String>,
}

impl Armed {
    /// Wants the object's alarm `at_ms` at the earliest, with `name` if it has none yet.
    fn aim(&mut self, name: Option<&str>, at_ms: u64) {
        if self.name.is_none() {
            self.name = name.map(str::to_owned);
        }
        self.want = Some(self.want.map_or(at_ms, |w| w.min(at_ms)));
    }
}

/// An alarm this node took over from a dead one, to schedule here.
#[derive(Debug, PartialEq, Eq)]
pub struct Adopted {
    pub namespace: String,
    pub actor: String,
    pub name: Option<String>,
    pub at_ms: u64,
}

/// This node's side of the index.
pub struct Index {
    alarms: Alarms,
    node: String,
    armed: RefCell<BTreeMap<Key, Armed>>,
    /// Entries of this node's to delete.
    stale: RefCell<Vec<Entry>>,
    /// The last entry's `seq`.
    seq: Cell<u64>,
    /// Objects whose alarm fired here while another node led them: that
    /// leader, and when this node first found it there.
    elsewhere: RefCell<BTreeMap<Key, (String, u64)>>,
    /// How long a leader must outlive that before this node's entry goes:
    /// past its lease, had it died before indexing the alarm itself.
    grace_ms: u64,
    /// How often expired adoption claims are cleaned up, and when next.
    claims_every_ms: u64,
    claims_at: Cell<u64>,
}

impl Index {
    pub fn new(bucket: Bucket, node: &str, grace_ms: u64, claims_every_ms: u64) -> Self {
        Self {
            alarms: Alarms::new(bucket),
            node: node.to_owned(),
            armed: RefCell::default(),
            stale: RefCell::default(),
            seq: Cell::default(),
            elsewhere: RefCell::default(),
            grace_ms,
            claims_every_ms,
            claims_at: Cell::default(),
        }
    }

    /// One round of the alarms loop: take this node's share of the alarms
    /// of nodes that do not hold their namespace (dead ones, or live ones
    /// that no longer hold it), handing `adopted` each to schedule here,
    /// among the namespace's live, non-draining holders; then bring this
    /// node's entries in line with its alarms (`tidy`). Entries of a node
    /// that still holds their namespace, and entries of a namespace with no
    /// holder, stay where they are.
    pub async fn round(&self, registry: &Registry, now_ms: u64, adopted: impl FnMut(Adopted)) {
        let sources: Vec<String> = match self.alarms.nodes().await {
            Ok(nodes) => nodes.into_iter().filter(|n| n != &self.node).collect(),
            Err(e) => {
                tracing::warn!("listing the nodes with alarms: {e}");
                return;
            }
        };
        if now_ms >= self.claims_at.get() {
            self.claims_at
                .set(now_ms.saturating_add(self.claims_every_ms.max(1)));
            self.cleanup_claims(now_ms).await;
        }
        self.adopt(registry, now_ms, &sources, adopted).await;
        self.tidy().await;
    }

    fn entry(&self, key: &Key, at_ms: u64) -> Entry {
        self.seq.set(self.seq.get() + 1);
        Entry {
            at_ms,
            namespace: key.0.clone(),
            actor: key.1.clone(),
            seq: self.seq.get(),
        }
    }

    /// Index an object's alarm, `None` once cleared. Resolves once the
    /// bucket holds a new or earlier alarm, so that the commit setting it
    /// is acknowledged after. A later or cleared alarm waits for `tidy`,
    /// its entry early meanwhile, which costs at most a wake.
    pub async fn arm(
        &self,
        namespace: &str,
        actor: &str,
        name: Option<&str>,
        at_ms: Option<u64>,
    ) -> Result<()> {
        self.arm_with(namespace, actor, name, |_| at_ms).await
    }

    /// Index the alarm an object came with as it opened here: only ever
    /// earlier, as adopting does, since an alarm the object set since is
    /// newer, whichever write lands first.
    pub async fn opened(
        &self,
        namespace: &str,
        actor: &str,
        name: Option<&str>,
        at_ms: u64,
    ) -> Result<()> {
        let earlier = |want: Option<u64>| Some(want.map_or(at_ms, |w| w.min(at_ms)));
        self.arm_with(namespace, actor, name, earlier).await
    }

    /// `arm`, the alarm wanted being `want` of the one wanted so far.
    async fn arm_with(
        &self,
        namespace: &str,
        actor: &str,
        name: Option<&str>,
        want: impl FnOnce(Option<u64>) -> Option<u64>,
    ) -> Result<()> {
        let key = (namespace.to_owned(), actor.to_owned());
        self.elsewhere.borrow_mut().remove(&key);
        let (at_ms, indexed) = {
            let mut armed = self.armed.borrow_mut();
            let armed = armed.entry(key.clone()).or_default();
            armed.want = want(armed.want);
            armed.name = name.map(str::to_owned);
            (armed.want, armed.indexed.as_ref().map(|i| i.at_ms))
        };
        let Some(at_ms) = at_ms.filter(|&at| indexed.is_none_or(|i| at < i)) else {
            return Ok(());
        };
        self.put(key, at_ms, name).await
    }

    /// Put this node's entry for `key` at `at_ms`, and keep it unless an
    /// earlier one landed meanwhile.
    async fn put(&self, key: Key, at_ms: u64, name: Option<&str>) -> Result<()> {
        let entry = self.entry(&key, at_ms);
        self.alarms.put(&self.node, &entry, name).await?;
        let mut armed = self.armed.borrow_mut();
        let armed = armed.entry(key).or_default();
        let stale = match &armed.indexed {
            Some(i) if i.at_ms <= at_ms => Some(entry),
            _ => armed.indexed.replace(entry),
        };
        self.stale.borrow_mut().extend(stale);
        Ok(())
    }

    /// Bring this node's entries in line with what `arm` asked for: move
    /// later alarms' entries later, delete cleared ones, and write again
    /// those whose write failed.
    pub async fn tidy(&self) {
        let moves: Vec<_> = {
            let mut armed = self.armed.borrow_mut();
            armed.retain(|_, a| a.indexed.is_some() || a.want.is_some());
            armed
                .iter()
                .filter(|(_, a)| a.indexed.as_ref().map(|i| i.at_ms) != a.want)
                .map(|(key, a)| (key.clone(), a.indexed.clone(), a.want, a.name.clone()))
                .collect()
        };
        stream::iter(moves)
            .for_each_concurrent(CONCURRENCY, |(key, indexed, want, name)| {
                self.move_entry(key, indexed, want, name)
            })
            .await;
        let stale = std::mem::take(&mut *self.stale.borrow_mut());
        stream::iter(stale)
            .for_each_concurrent(CONCURRENCY, |entry| async move {
                if self.alarms.delete(&self.node, &entry).await.is_err() {
                    self.stale.borrow_mut().push(entry);
                }
            })
            .await;
    }

    /// Index `key` at `want`, in place of `indexed`.
    async fn move_entry(
        &self,
        key: Key,
        indexed: Option<Entry>,
        want: Option<u64>,
        name: Option<String>,
    ) {
        let next = want.map(|want| self.entry(&key, want));
        if let Some(next) = &next
            && self
                .alarms
                .put(&self.node, next, name.as_deref())
                .await
                .is_err()
        {
            return;
        }
        let mut armed = self.armed.borrow_mut();
        let Some(a) = armed.get_mut(&key) else {
            return;
        };
        let stale = if a.indexed == indexed && a.want == want {
            std::mem::replace(&mut a.indexed, next)
        } else {
            // Armed meanwhile: the next tidy moves what this did not.
            next
        };
        self.stale.borrow_mut().extend(stale);
        if a.indexed.is_none() && a.want.is_none() {
            armed.remove(&key);
        }
    }

    /// An alarm of this node's fired for an object `leader` leads. That node
    /// indexed the alarm when it opened the object, unless it died first,
    /// which its lease hides for a while: this node keeps its entry until
    /// the same leader has outlived the grace since this node first found it
    /// there. Answers whether to look again later.
    pub async fn elsewhere(
        &self,
        namespace: &str,
        actor: &str,
        leader: &str,
        now_ms: u64,
    ) -> Result<bool> {
        let key = (namespace.to_owned(), actor.to_owned());
        let first = {
            let mut elsewhere = self.elsewhere.borrow_mut();
            let seen = elsewhere
                .entry(key)
                .or_insert_with(|| (leader.to_owned(), now_ms));
            if seen.0 != leader {
                *seen = (leader.to_owned(), now_ms);
            }
            seen.1
        };
        if now_ms < first + self.grace_ms {
            return Ok(true);
        }
        self.arm(namespace, actor, None, None).await?;
        Ok(false)
    }

    /// Takes over the alarm index entries of `namespace` that no live holder keeps, so that the
    /// namespace's holders schedule them: entries under this node are kept, entries from other
    /// nodes that still hold the namespace stay with them, and the rest go to the holder that
    /// deterministic assignment picks for each object (this node if it is picked). Hands
    /// `adopted` each object's earliest entry to schedule here.
    #[expect(
        clippy::too_many_lines,
        reason = "collects entries, reconciles this node's own, and moves the rest"
    )]
    pub async fn adopt_namespace(
        &self,
        namespace: &str,
        registry: &Registry,
        now_ms: u64,
        mut adopted: impl FnMut(Adopted),
    ) {
        let nodes = match self.alarms.nodes().await {
            Ok(nodes) => nodes,
            Err(e) => {
                tracing::warn!("listing the nodes with alarms: {e}");
                return;
            }
        };
        let mut earliest: Earliest = BTreeMap::new();
        let mut superseded: Vec<(String, String, Entry)> = Vec::new();
        for node in nodes {
            let entries = match self.alarms.list(&node).await {
                Ok(entries) => entries,
                Err(e) => {
                    tracing::warn!("listing {node}'s alarms: {e}");
                    continue;
                }
            };
            if node != self.node && registry.holds(&node, namespace, now_ms) {
                continue;
            }
            for entry in entries.into_iter().filter(|e| e.namespace == namespace) {
                match earliest.get(&entry.actor) {
                    Some((_, kept)) if kept.at_ms <= entry.at_ms => {
                        superseded.push((entry.actor.clone(), node.clone(), entry));
                    }
                    _ => {
                        if let Some((old_node, old)) =
                            earliest.insert(entry.actor.clone(), (node.clone(), entry.clone()))
                        {
                            superseded.push((entry.actor.clone(), old_node, old));
                        }
                    }
                }
            }
        }
        let mut moved = Vec::new();
        let mut handled = BTreeSet::new();
        for (actor, (node, entry)) in &earliest {
            let name = match self.alarms.name(node, entry).await {
                Ok(name) => name,
                Err(e) => {
                    tracing::warn!("reading {node}'s alarm: {e}");
                    None
                }
            };
            let key = (entry.namespace.clone(), entry.actor.clone());
            if node == &self.node {
                handled.insert(actor.clone());
                let mut armed = self.armed.borrow_mut();
                let a = armed.entry(key).or_default();
                match &a.indexed {
                    Some(i) if i.at_ms <= entry.at_ms => {
                        if i.seq != entry.seq {
                            moved.push((node.clone(), entry.clone()));
                        }
                    }
                    Some(_) => {
                        if let Some(old) = a.indexed.replace(entry.clone()) {
                            self.stale.borrow_mut().push(old);
                        }
                    }
                    None => a.indexed = Some(entry.clone()),
                }
                a.aim(name.as_deref(), entry.at_ms);
            } else {
                let holders = registry.holders(namespace, now_ms);
                if assignee(&holders, entry) != Some(self.node.as_str()) {
                    continue;
                }
                match self.adopt_one(node, entry.clone(), now_ms).await {
                    Ok(Some(_)) => {}
                    Ok(None) => continue,
                    Err(e) => {
                        tracing::warn!("indexing {namespace}'s alarm here: {e}");
                        continue;
                    }
                }
                handled.insert(actor.clone());
                moved.push((node.clone(), entry.clone()));
            }
            adopted(Adopted {
                namespace: entry.namespace.clone(),
                actor: actor.clone(),
                name,
                at_ms: entry.at_ms,
            });
        }
        moved.extend(
            superseded
                .into_iter()
                .filter(|(actor, _, _)| handled.contains(actor))
                .map(|(_, node, entry)| (node, entry)),
        );
        for (node, entry) in moved {
            let kept = node == self.node
                && self
                    .armed
                    .borrow()
                    .get(&(entry.namespace.clone(), entry.actor.clone()))
                    .and_then(|a| a.indexed.as_ref())
                    .is_some_and(|i| i.seq == entry.seq && i.at_ms == entry.at_ms);
            if !kept && let Err(e) = self.alarms.delete(&node, &entry).await {
                tracing::warn!("deleting {node}'s adopted alarm: {e}");
            }
        }
    }

    /// The alarm this node has armed for `key`, at its earliest time, with the name it carries.
    pub fn armed(&self, namespace: &str, actor: &str) -> Option<(u64, Option<String>)> {
        let key = (namespace.to_owned(), actor.to_owned());
        let armed = self.armed.borrow();
        let armed = armed.get(&key)?;
        Some((armed.want?, armed.name.clone()))
    }

    /// Forgets the alarm this node indexed for `key` and deletes its entry now, for an object
    /// handed off after the target took the alarm over.
    pub async fn clear(&self, namespace: &str, actor: &str) -> Result<()> {
        let key = (namespace.to_owned(), actor.to_owned());
        self.elsewhere.borrow_mut().remove(&key);
        let indexed = self.armed.borrow_mut().remove(&key).and_then(|a| a.indexed);
        if let Some(entry) = indexed {
            self.alarms.delete(&self.node, &entry).await?;
        }
        Ok(())
    }

    /// Forgets what this node has indexed and armed for `namespace`, which a removed Worker left:
    /// the entries in the bucket stay for whoever serves the namespace next, and this node writes
    /// nothing more for it.
    pub fn forget_namespace(&self, namespace: &str) {
        self.armed.borrow_mut().retain(|(ns, _), _| ns != namespace);
        self.elsewhere
            .borrow_mut()
            .retain(|(ns, _), _| ns != namespace);
        self.stale
            .borrow_mut()
            .retain(|entry| entry.namespace != namespace);
    }

    /// The nodes with entries other than `known`.
    #[cfg(test)]
    pub async fn unknown(&self, known: &[String]) -> Result<Vec<String>> {
        let mut nodes = self.alarms.nodes().await?;
        nodes.retain(|n| !known.contains(n));
        Ok(nodes)
    }

    /// Take over this node's share of `sources`' alarms among each
    /// namespace's live, non-draining holders: each entry of a source that
    /// still holds its namespace is left with it, and of the rest only the
    /// holder deterministic assignment picks adopts it. Each is indexed
    /// here before it goes from the source, so it is never in neither.
    /// Hands `adopted` every one to schedule here as it goes, whatever this
    /// node knows of the object: its index says what it wakes, not that its
    /// scheduler still holds it, since a wake that finds no alarm consumes
    /// the one but not the other. An entry that fails stays where it is,
    /// for the next round; one whose namespace has no holder stays too.
    pub async fn adopt(
        &self,
        registry: &Registry,
        now_ms: u64,
        sources: &[String],
        mut adopted: impl FnMut(Adopted),
    ) {
        for node in sources {
            if node == &self.node {
                continue;
            }
            let entries = match self.alarms.list(node).await {
                Ok(entries) => entries,
                Err(e) => {
                    tracing::warn!("listing {node}'s alarms: {e}");
                    continue;
                }
            };
            let mine: Vec<_> = entries
                .into_iter()
                .filter(|entry| {
                    if registry.holds(node, &entry.namespace, now_ms) {
                        return false;
                    }
                    let holders = registry.holders(&entry.namespace, now_ms);
                    assignee(&holders, entry) == Some(self.node.as_str())
                })
                .collect();
            let mut results = stream::iter(mine)
                .map(|e| self.adopt_one(node, e, now_ms))
                .buffer_unordered(CONCURRENCY);
            while let Some(result) = results.next().await {
                match result {
                    Ok(Some(a)) => adopted(a),
                    Ok(None) => {}
                    Err(e) => tracing::warn!("adopting {node}'s alarm: {e}"),
                }
            }
        }
    }

    fn claim_key(node: &str, entry: &Entry) -> String {
        let key = entry.key(node);
        let rest = key.strip_prefix("alarms/").unwrap_or(&key);
        format!("alarm-claims/{rest}")
    }

    fn claim_body(&self, now_ms: u64) -> Vec<u8> {
        let expires = now_ms.saturating_add(self.grace_ms.max(1));
        format!("{} {expires}", self.node).into_bytes()
    }

    /// Claims the right to adopt `node`'s `entry` at `now_ms`: one node wins
    /// the conditional write of the claim, and the others skip the entry
    /// until the claim expires, so concurrent adopters never move it twice.
    async fn claim(&self, node: &str, entry: &Entry, now_ms: u64) -> Result<bool> {
        let key = Self::claim_key(node, entry);
        let body = self.claim_body(now_ms);
        for _ in 0..2 {
            match self.alarms.bucket.get(&key).await? {
                None => {
                    if self
                        .alarms
                        .bucket
                        .put_if(&key, body.clone(), Guard::Absent)
                        .await?
                        .is_some()
                    {
                        return Ok(true);
                    }
                }
                Some((current, version)) => {
                    let expires = String::from_utf8_lossy(&current)
                        .split_whitespace()
                        .nth(1)
                        .and_then(|value| value.parse::<u64>().ok())
                        .unwrap_or(0);
                    if expires > now_ms {
                        return Ok(false);
                    }
                    if self
                        .alarms
                        .bucket
                        .put_if(&key, body.clone(), Guard::Match(version))
                        .await?
                        .is_some()
                    {
                        return Ok(true);
                    }
                }
            }
        }
        Ok(false)
    }

    /// Deletes expired adoption claims.
    async fn cleanup_claims(&self, now_ms: u64) {
        let listed = match self.alarms.bucket.list("alarm-claims/").await {
            Ok(listed) => listed,
            Err(e) => {
                tracing::warn!("listing alarm adoption claims: {e}");
                return;
            }
        };
        for item in listed {
            let key = item.key;
            let Ok(Some((body, _))) = self.alarms.bucket.get(&key).await else {
                continue;
            };
            let expires = String::from_utf8_lossy(&body)
                .split_whitespace()
                .nth(1)
                .and_then(|value| value.parse::<u64>().ok())
                .unwrap_or(0);
            if expires <= now_ms
                && let Err(e) = self.alarms.bucket.delete(&key).await
            {
                tracing::warn!("deleting an expiry of an alarm claim: {e}");
            }
        }
    }

    async fn release_claim(&self, node: &str, entry: &Entry) {
        let key = Self::claim_key(node, entry);
        if let Err(e) = self.alarms.bucket.delete(&key).await {
            tracing::warn!("releasing an alarm adoption claim: {e}");
        }
    }

    /// Index `entry` here, then delete it from `node`. `armed` changes only
    /// once the entry is indexed, so a failure leaves it to adopt again.
    async fn adopt_one(&self, node: &str, entry: Entry, now_ms: u64) -> Result<Option<Adopted>> {
        if !self.claim(node, &entry, now_ms).await? {
            return Ok(None);
        }
        let name = match self.alarms.name(node, &entry).await {
            Ok(name) => name,
            Err(e) => {
                self.release_claim(node, &entry).await;
                return Err(e);
            }
        };
        let key = (entry.namespace.clone(), entry.actor.clone());
        let indexed = {
            let armed = self.armed.borrow();
            armed
                .get(&key)
                .and_then(|a| a.indexed.as_ref().map(|i| i.at_ms))
        };
        if indexed.is_none_or(|i| entry.at_ms < i)
            && let Err(e) = self.put(key.clone(), entry.at_ms, name.as_deref()).await
        {
            self.release_claim(node, &entry).await;
            return Err(e);
        }
        // Only ever earlier, as the scheduler takes it, so that `tidy` never
        // moves the entry past the alarm; read after the put, which an arm
        // may have raced.
        {
            let mut armed = self.armed.borrow_mut();
            let armed = armed.entry(key).or_default();
            armed.want = Some(armed.want.map_or(entry.at_ms, |w| w.min(entry.at_ms)));
            if armed.name.is_none() {
                armed.name.clone_from(&name);
            }
        }
        if let Err(e) = self.alarms.delete(node, &entry).await {
            tracing::warn!("deleting {node}'s adopted alarm: {e}");
            self.release_claim(node, &entry).await;
        }
        Ok(Some(Adopted {
            namespace: entry.namespace,
            actor: entry.actor,
            name,
            at_ms: entry.at_ms,
        }))
    }
}

/// Which of the `live` nodes adopts `entry` from a dead one: the one with
/// the highest hash of node and object (rendezvous hashing). Every node
/// agrees without talking, and a node's death moves only its share.
pub fn assignee<'a>(live: &'a [String], entry: &Entry) -> Option<&'a str> {
    live.iter()
        .max_by_key(|node| {
            let data = format!("{node}\0{}\0{}", entry.namespace, entry.actor);
            sha256(data.as_bytes())
        })
        .map(String::as_str)
}

#[cfg(test)]
#[path = "alarms-test.rs"]
mod tests;
