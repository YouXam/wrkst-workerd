// Copyright (c) 2026 Cloudflare, Inc.
// Licensed under the Apache 2.0 license found in the LICENSE file or at:
//     https://opensource.org/licenses/Apache-2.0

//! One instance's view of the cluster: what the server calls.
//!
//! Runs on the server's loop thread, inside its tokio `current_thread`
//! runtime, but for the lease, which a thread of its own keeps
//! (`keeper.rs`).

use std::cell::Cell;
use std::cell::RefCell;
use std::collections::HashMap;
use std::path::Path;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;
use std::time::SystemTime;
use std::time::UNIX_EPOCH;

use cluster_logic::Membership;
use cluster_logic::lease::Timing;
use tokio::time::timeout;

use crate::Bucket;
use crate::Claim;
use crate::Error;
use crate::Guard;
use crate::Leadership;
use crate::Registry;
use crate::Result;
use crate::Version;
use crate::alarms::Adopted;
use crate::alarms::Index;
use crate::gcs::Gcs;
use crate::hmac_sha256;
use crate::http::Repeat;
use crate::http::prompt;
use crate::keeper;
use crate::keeper::Fence;
#[cfg(test)]
use crate::keeper::Keeper;
use crate::keeper::Lessee;
use crate::keeper::Progress;
use crate::keeper::Within;
use crate::leader::Layout;
use crate::leader::Leaders;
use crate::leadership::Led;
use crate::local::Local;
use crate::namespace_hash;
use crate::registry::NamespaceSet;
use crate::registry::Unreachable;
use crate::s3::S3;

/// The bucket layout's version, the last element of every key's prefix.
const FORMAT: &str = "v1";

/// Claims a new object retries when another node opened it first.
const FRESH_ATTEMPTS: usize = 3;

/// How often each node cleans up expired alarm-adoption claims.
const CLAIMS_EVERY_MS: u64 = 60 * 60 * 1000;

/// How often `peer_unreachable` reads an unreachable peer's record while it waits for the record
/// to become endable.
const UNREACHABLE_POLL_MS: u64 = 250;

pub struct Setup {
    /// `s3://<bucket>/<prefix>` or `gs://<bucket>/<prefix>`.
    pub url: String,
    /// `name=value` bucket options (see `S3::new` and `Gcs::new`).
    pub options: Vec<String>,
    /// This instance's identity, fresh per process.
    pub node: String,
    /// Where peers reach this instance: `host:port`.
    pub address: String,
    /// This instance's lease: `Timing::DEFAULT`, unless a test shortens it.
    pub timing: Timing,
    /// The cluster secret: MACs every peer call.
    pub key: Vec<u8>,
}

/// Where a Durable Object runs.
pub enum Route {
    /// Here, at this leadership epoch: take it over with `restore_actor`.
    Led(u64),
    /// On another instance. `stale`: the record names a node that looks
    /// dead, so the caller should `refresh_route` in the background.
    Remote {
        node: String,
        address: String,
        stale: bool,
    },
    /// Here at this epoch, but this instance drains: `release_actor`, then
    /// route the request again, to whoever claims the object.
    Releasing(u64),
}

pub struct Cluster {
    registry: Rc<Registry>,
    leadership: Leadership,
    leaders: Leaders,
    /// Claims won but not yet taken over, for `restore_actor`.
    claims: RefCell<HashMap<String, Led>>,
    bucket: Bucket,
    key: Vec<u8>,
    lessee: Lessee,
    timing: Timing,
    /// When the registration, `join`'s renewal, answered.
    registered: Cell<Option<u64>>,
    alarms: Index,
}

impl Cluster {
    /// This instance's part in the cluster `setup` names, its lease kept on
    /// a thread of its own, which runs `within` the process's setup for its
    /// threads. `fence` ends the process once the lease cannot be kept, or
    /// once the loop it watches (`watch`) makes no progress.
    pub fn new(setup: Setup, fence: Fence, within: Within) -> Result<Rc<Self>> {
        let bucket = open_bucket(&setup.url, &setup.options)?;
        // The lease thread's client is its own: a bucket's client belongs
        // to the thread that made it.
        let (url, options) = (setup.url.clone(), setup.options.clone());
        let open = move || open_bucket(&url, &options);
        Self::threaded(bucket, open, setup, fence, within)
    }

    /// Over `bucket`, its lease kept on a thread of its own over the bucket
    /// `open` opens there.
    fn threaded(
        bucket: Bucket,
        open: impl FnOnce() -> Result<Bucket> + Send + 'static,
        setup: Setup,
        fence: Fence,
        within: Within,
    ) -> Result<Rc<Self>> {
        let namespaces = NamespaceSet::default();
        let lessee = Lessee::Thread(keeper::Thread::spawn(
            open,
            setup.node.clone(),
            setup.address.clone(),
            Arc::clone(&namespaces),
            setup.timing,
            fence,
            within,
        )?);
        Ok(Self::with(bucket, setup, &namespaces, |_| lessee))
    }

    /// Over `bucket`, not the one `setup` names, its lease kept by whoever
    /// calls `renew`.
    #[cfg(test)]
    pub(crate) fn over(bucket: Bucket, setup: Setup) -> Rc<Self> {
        let timing = setup.timing;
        let namespaces = NamespaceSet::default();
        Self::with(bucket.clone(), setup, &namespaces, |registry| {
            Lessee::Here(Keeper::new(bucket, Rc::clone(registry), timing))
        })
    }

    fn with(
        bucket: Bucket,
        setup: Setup,
        namespaces: &NamespaceSet,
        lessee: impl FnOnce(&Rc<Registry>) -> Lessee,
    ) -> Rc<Self> {
        let registry = Registry::new(
            bucket.clone(),
            &setup.node,
            &setup.address,
            setup.timing.lease_ms,
        );
        let registry = Rc::new(
            registry
                .contended_pause(ms(setup.timing.contended_pause_ms))
                .suspect_ms(setup.timing.suspect_ms)
                .started_ms(now_ms())
                .shared_namespaces(Arc::clone(namespaces)),
        );
        Rc::new(Self {
            alarms: Index::new(
                bucket.clone(),
                &setup.node,
                2 * setup.timing.lease_ms,
                CLAIMS_EVERY_MS,
            ),
            leaders: Leaders::new(bucket.clone()),
            leadership: Leadership::new(bucket.clone(), registry.clone()),
            lessee: lessee(&registry),
            bucket,
            registry,
            claims: RefCell::new(HashMap::new()),
            key: setup.key,
            timing: setup.timing,
            registered: Cell::new(None),
        })
    }

    /// The bucket below `<prefix>services/<path>/`, apart from the cluster's
    /// own state (`ClusterBucket` in workerd.capnp).
    pub fn services(&self, path: &str) -> Bucket {
        self.bucket
            .at(&format!("{}services/{path}", self.bucket.prefix()))
    }

    pub fn node(&self) -> &str {
        self.registry.node()
    }

    /// Adds `namespace` (its hash) to what this node's record advertises.
    pub fn add_namespace_assignment(&self, namespace: &str) {
        self.registry.add_namespace(namespace);
    }

    /// Drops `namespace` (its hash) from what this node's record advertises.
    pub fn remove_namespace_assignment(&self, namespace: &str) {
        self.registry.remove_namespace(namespace);
    }

    /// Renews this node's record now, then lists the peers: publishes the
    /// namespaces it holds and refreshes the listing of who holds which.
    pub async fn publish(&self) {
        self.lessee.publish().await;
        let timing = self.timing;
        let _ = self.list_round(&timing).await;
    }

    /// The live, non-draining nodes holding `namespace` (its hash), as of
    /// this node's last listing.
    pub fn holders(&self, namespace: &str, now_ms: u64) -> Vec<String> {
        self.registry.holders(namespace, now_ms)
    }

    /// Whether `node` is a live, non-draining holder of `namespace`.
    pub fn is_holder(&self, node: &str, namespace: &str, now_ms: u64) -> bool {
        self.registry.holds(node, namespace, now_ms)
    }

    /// Whether `node` is live and advertises `namespace` (its hash), draining
    /// or not: a draining node still leads the objects it holds.
    pub fn advertises(&self, node: &str, namespace: &str, now_ms: u64) -> bool {
        self.registry.advertises(node, namespace, now_ms)
    }

    /// Whether `node` is live and advertises `namespace` (its hash) now: from
    /// the last listing when it shows `node` so, else from `node`'s record read
    /// now, which the listing may predate (a node that has just joined or
    /// published the namespace). A record found is kept in the listing.
    pub async fn advertises_now(&self, node: &str, namespace: &str, now_ms: u64) -> bool {
        if self.registry.advertises(node, namespace, now_ms) {
            return true;
        }
        self.registry
            .live_now(node, now_ms)
            .await
            .ok()
            .flatten()
            .is_some_and(|record| {
                record.expires_ms > now_ms && record.namespaces.iter().any(|ns| ns == namespace)
            })
    }

    /// The holder of `namespace` that `object` hashes to, other than
    /// `excluding`; none when there is none.
    pub fn holder_node(
        &self,
        namespace: &str,
        object: &str,
        excluding: &str,
        now_ms: u64,
    ) -> Option<String> {
        let holders = self.registry.holders(namespace, now_ms);
        cluster_logic::handoff::successor(
            object,
            holders
                .iter()
                .map(String::as_str)
                .filter(|node| *node != excluding),
        )
        .map(str::to_owned)
    }

    /// The address of the holder of `namespace` that `object` hashes to,
    /// other than `excluding`; none when there is none.
    pub fn holder_address(
        &self,
        namespace: &str,
        object: &str,
        excluding: &str,
        now_ms: u64,
    ) -> Option<String> {
        let node = self.holder_node(namespace, object, excluding, now_ms)?;
        self.registry.address(&node)
    }

    /// The node the object's leader record names, without claiming or routing:
    /// none when there is no record, or it names no leader.
    pub async fn leader_node(&self, namespace: &str, actor: &str) -> Result<Option<String>> {
        self.leadership.leader_node(namespace, actor).await
    }

    /// Whether the live, non-draining instance at `address` advertises
    /// `namespace`.
    pub fn address_holds(&self, address: &str, namespace: &str, now_ms: u64) -> bool {
        self.registry.address_holds(address, namespace, now_ms)
    }

    /// Renews this node's record as of `now_ms`, on this thread.
    #[cfg(test)]
    pub(crate) async fn renew(&self, now_ms: u64) -> Result<u64> {
        self.registry.renew(now_ms).await
    }

    /// Expires this instance's membership: it renews its lease no more,
    /// and peers take over what it still leads and adopt its alarms.
    pub async fn deregister(&self) -> Result<()> {
        self.registry.leave();
        self.lessee.deregister().await
    }

    /// Live peers' records, as the bucket lists them now.
    pub async fn peers(&self, now_ms: u64) -> Result<Vec<crate::NodeRecord>> {
        self.registry.peers(now_ms).await
    }

    /// Where `node` listens, while the listing has it live.
    pub fn address(&self, node: &str, now_ms: u64) -> Option<String> {
        self.registry
            .listed_live(node, now_ms)
            .then(|| self.registry.address(node))?
    }

    /// The live instance advertising `address`, from the listing when it has one, else after a
    /// fresh listing.
    pub async fn node_at(&self, address: &str, now_ms: u64) -> Option<String> {
        if let Some(node) = self.registry.node_at(address, now_ms) {
            return Some(node);
        }
        self.peers(now_ms).await.ok()?;
        self.registry.node_at(address, now_ms)
    }

    pub async fn acquire_or_route(&self, ns: &str, actor: &str, now_ms: u64) -> Result<Route> {
        let mut claim = self.leadership.acquire_or_route(ns, actor, now_ms).await?;
        // Named open here, but not open here. Evicted here with the bucket
        // holding the epoch: resume it (`take_over`); a stale leader that
        // writes on cannot acknowledge, since every acknowledgement rereads
        // leader.json. Otherwise, dropped after a failure or evicted before its
        // upload completed: recover it at the next epoch.
        if let Claim::Led(led) = &claim
            && led.recover.is_none()
            && !self.leaders.holds(ns, actor)
            && self.leaders.dormant(ns, actor) != Some(led.epoch)
        {
            let next = self.leadership.advance(ns, actor, led.epoch).await?;
            // Changed meanwhile, by another claim here: claim what it left.
            claim = match next {
                Some(next) => Claim::Led(next),
                None => self.leadership.acquire_or_route(ns, actor, now_ms).await?,
            };
        }
        // A new object opens here, where losing the race still routes.
        for _ in 0..FRESH_ATTEMPTS {
            let Claim::Led(led) = &claim else { break };
            if led.recover.is_none_or(|from| from != 0)
                || self
                    .leaders
                    .open_fresh(&self.leadership, ns, actor, led)
                    .await?
            {
                break;
            }
            claim = self.leadership.acquire_or_route(ns, actor, now_ms).await?;
        }
        if matches!(claim, Claim::Led(_)) && !self.leadership.may_claim_in(ns) {
            return Err(crate::Error::NotHere(format!(
                "{ns}/{actor}: this node is draining"
            )));
        }
        Ok(match claim {
            Claim::Led(led) => {
                let epoch = led.epoch;
                let key = format!("{ns}/{actor}");
                self.claims.borrow_mut().insert(key, led);
                Route::Led(epoch)
            }
            Claim::Route {
                node,
                address,
                stale,
            } => Route::Remote {
                node,
                address,
                stale,
            },
            Claim::Releasing(epoch) => Route::Releasing(epoch),
        })
    }

    /// Hand off an object this draining instance stopped, whose capture
    /// `close_actor` closed: upload what the bucket lacks, then write the
    /// leader record as leaderless (`Leadership::release`). Nothing writes the
    /// object here any more, so no write can follow the release; the next
    /// leader's epoch fences anything else. Answers whether it was released.
    pub async fn hand_off_actor(&self, ns: &str, actor: &str, epoch: u64) -> Result<bool> {
        self.leaders.retire(ns, actor);
        self.leaders.evict(ns, actor, epoch).await;
        self.release_actor(ns, actor, epoch).await
    }

    /// Hand off an object this draining instance leads but does not serve,
    /// once no capture, eviction or compaction of it is in flight here: the
    /// next leader reads the files a compaction deletes. The caller bounds
    /// the wait.
    pub async fn release_actor(&self, ns: &str, actor: &str, epoch: u64) -> Result<bool> {
        self.await_idle(ns, actor).await;
        let released = self.leadership.release(ns, actor, epoch).await?;
        if released {
            self.leaders.forget(ns, actor);
            tracing::info!("cluster: {ns}/{actor} epoch {epoch} handed off");
        }
        Ok(released)
    }

    /// Hands off an object this instance stopped to `target` specifically: upload what the
    /// bucket lacks, then write the leader record naming `target` at the next epoch, which
    /// recovers this one. The target opens the object from the bucket when a request reaches
    /// it, and this instance routes there rather than claiming it again. Answers whether the
    /// record was written.
    pub async fn hand_off_actor_to(
        &self,
        ns: &str,
        actor: &str,
        epoch: u64,
        target: &str,
    ) -> Result<bool> {
        self.leaders.retire(ns, actor);
        self.leaders.evict(ns, actor, epoch).await;
        self.await_idle(ns, actor).await;
        let moved = self.leadership.transfer(ns, actor, epoch, target).await?;
        if moved {
            self.leaders.forget(ns, actor);
            tracing::info!("cluster: {ns}/{actor} epoch {epoch} moved to {target}");
        }
        Ok(moved)
    }

    /// Waits until no capture, eviction or compaction of the object is in flight here: the
    /// next leader reads the files a compaction deletes.
    async fn await_idle(&self, ns: &str, actor: &str) {
        while self.leaders.busy(ns, actor) {
            tokio::time::sleep(BUSY_POLL).await;
        }
    }

    /// Gives up on handing off an object this draining instance failed to
    /// release (`Leadership::abandon`).
    pub fn abandon_actor(&self, ns: &str, actor: &str) {
        self.leadership.abandon(ns, actor);
    }

    /// Take a claimed object over: recover what earlier epochs committed
    /// into the databases `layout` places, and open the claimed epoch.
    pub async fn restore_actor(
        &self,
        ns: &str,
        actor: &str,
        epoch: u64,
        layout: &dyn Layout,
    ) -> Result<()> {
        let claim = self.claims.borrow_mut().remove(&format!("{ns}/{actor}"));
        let led = claim.filter(|led| led.epoch == epoch).ok_or_else(|| {
            crate::Error::Replica(format!("{ns}/{actor}: no claim at epoch {epoch}"))
        })?;
        self.leaders
            .take_over(&self.leadership, ns, actor, &led, layout)
            .await
    }

    /// Make an object's captured commits durable in the bucket. A commit that fails may leave
    /// this node's database ahead of the bucket, so the object is never resumable from it.
    pub async fn sync_actor(&self, ns: &str, actor: &str) -> Result<()> {
        let synced = self.leaders.commit(&self.leadership, ns, actor).await;
        if synced.is_err() {
            self.leaders.fail(ns, actor);
        }
        synced
    }

    /// Stop capturing an object that left this node.
    pub fn close_actor(&self, ns: &str, actor: &str) {
        self.leaders.retire(ns, actor);
    }

    /// Whether a commit on `ns`/`actor` failed, leaving the local database possibly ahead of
    /// the bucket.
    pub fn actor_failed(&self, ns: &str, actor: &str) -> bool {
        self.leaders.failed(ns, actor)
    }

    /// Forgets an object's dormant entry and copies of its log.
    pub fn forget_dormant_actor(&self, ns: &str, actor: &str) {
        self.leaders.forget(ns, actor);
    }

    /// Test hook: marks an open object's capture lost, so that its next commit
    /// fails to be acknowledged.
    pub fn lose_capture_actor(&self, ns: &str, actor: &str) -> bool {
        self.leaders.lose_capture(ns, actor)
    }

    /// Capture the database at `path` of an object's facet, lane
    /// `lane`, before it opens.
    pub fn open_lane(&self, ns: &str, actor: &str, path: &str, lane: &str) -> Result<()> {
        self.leaders.open_lane(ns, actor, Path::new(path), lane)
    }

    /// An object's facet with lane prefix `prefix` and its
    /// descendants were deleted.
    pub fn delete_lanes(&self, ns: &str, actor: &str, prefix: &str) -> Result<()> {
        self.leaders.delete_lanes(ns, actor, prefix)
    }

    /// An object's facet with lane prefix `dst` and its descendants
    /// were replaced by copies of the facet with prefix `src`'s.
    pub fn clone_lanes(
        &self,
        ns: &str,
        actor: &str,
        src: &str,
        dst: &str,
        layout: &dyn Layout,
    ) -> Result<()> {
        self.leaders.clone_lanes(ns, actor, src, dst, layout)
    }

    /// One of namespace `ns`'s databases was deleted, before anything
    /// writes a new one.
    pub fn database_reset(&self, ns: &str, file: &str) {
        let (actor, file) = object_file(file);
        self.leaders.database_reset(ns, actor, file);
    }

    /// A write SQLite made to a WAL file in namespace `ns`'s storage.
    pub fn wal_write(&self, ns: &str, file: &str, offset: u64, data: &[u8]) {
        if let Some(db) = file.strip_suffix("-wal") {
            let (actor, db) = object_file(db);
            self.leaders.wal_write(ns, actor, db, offset, data);
        }
    }

    /// Compact the logs of objects led here in the bucket.
    pub async fn tier(&self) {
        self.leaders.tier().await;
    }

    /// Keep an object workerd evicted, uploading what the bucket lacks.
    pub async fn evict_actor(&self, ns: &str, actor: &str, epoch: u64) {
        self.leaders.evict(ns, actor, epoch).await;
    }

    /// Index an object's alarm, `None` once cleared, so that peers
    /// wake the object if this node dies (`alarms::Index::arm`).
    pub async fn arm_alarm(
        &self,
        ns: &str,
        actor: &str,
        name: Option<&str>,
        at_ms: Option<u64>,
    ) -> Result<()> {
        self.alarms
            .arm(&namespace_hash(ns), actor, name, at_ms)
            .await
    }

    /// Index the alarm an object came with as it opened here
    /// (`alarms::Index::opened`).
    pub async fn opened_alarm(
        &self,
        ns: &str,
        actor: &str,
        name: Option<&str>,
        at_ms: u64,
    ) -> Result<()> {
        self.alarms
            .opened(&namespace_hash(ns), actor, name, at_ms)
            .await
    }

    /// The alarm this node has armed for `actor` of `ns` (`alarms::Index::armed`).
    pub fn armed_alarm(&self, ns: &str, actor: &str) -> Option<(u64, Option<String>)> {
        self.alarms.armed(&namespace_hash(ns), actor)
    }

    /// Forgets this node's alarm index entry for `actor` of `ns`, once a move took it over.
    pub async fn clear_alarm(&self, ns: &str, actor: &str) -> Result<()> {
        self.alarms.clear(&namespace_hash(ns), actor).await
    }

    /// An indexed alarm fired here for an object `leader` leads:
    /// whether to fire it again later (`alarms::Index::elsewhere`).
    pub async fn alarm_elsewhere(
        &self,
        ns: &str,
        actor: &str,
        leader: &str,
        now_ms: u64,
    ) -> Result<bool> {
        self.alarms
            .elsewhere(&namespace_hash(ns), actor, leader, now_ms)
            .await
    }

    /// One round of the alarms loop (`alarms::Index::round`).
    pub async fn alarms_round(&self, now_ms: u64, adopted: impl FnMut(Adopted)) {
        self.alarms.round(&self.registry, now_ms, adopted).await;
    }

    /// Takes over the alarm index entries of `ns` (its `namespace_hash`) that no live
    /// holder keeps, for the holders that now serve it (`alarms::Index::adopt_namespace`).
    pub async fn adopt_alarms(&self, ns: &str, now_ms: u64, adopted: impl FnMut(Adopted)) {
        self.alarms
            .adopt_namespace(&namespace_hash(ns), &self.registry, now_ms, adopted)
            .await;
    }

    /// Lets go of the alarm index entries of `ns` (its `namespace_hash`), which a removed
    /// Worker's namespace had here (`alarms::Index::forget_namespace`).
    pub fn forget_alarms(&self, ns: &str) {
        self.alarms.forget_namespace(&namespace_hash(ns));
    }

    pub async fn refresh_route(&self, ns: &str, actor: &str, now_ms: u64) -> Result<()> {
        self.leadership.refresh_route(ns, actor, now_ms).await
    }

    /// `node` answered that it does not serve the object (`Leadership::forget_route`).
    pub fn forget_route(&self, ns: &str, actor: &str, node: &str) {
        self.leadership.forget_route(ns, actor, node);
    }

    /// This instance could not reach `node`. Ends its lease once its record has gone unrenewed
    /// for `Timing::suspect_ms`, waiting for that if the record is still recent, so that the
    /// node's objects are claimed now rather than when its lease would have run out
    /// (`Registry::expire_unreachable`). A record renewed while waiting is a node that is
    /// alive, and unreachable from here rather than gone: this answers false at once.
    pub async fn peer_unreachable(&self, node: &str) -> bool {
        let mut endable_at = None;
        loop {
            let now = now_ms();
            match self.registry.expire_unreachable(node, now).await {
                Ok(Unreachable::Ended) => {
                    tracing::warn!("{node} is unreachable and not renewing; ended its lease");
                    return true;
                }
                Ok(Unreachable::At(at)) => {
                    if endable_at.is_some_and(|was| was != at) {
                        return false;
                    }
                    endable_at = Some(at);
                    tokio::time::sleep(ms(at.saturating_sub(now).min(UNREACHABLE_POLL_MS))).await;
                }
                Err(e) => {
                    tracing::warn!("ending an unreachable peer's lease ({node}): {e}");
                    return false;
                }
            }
        }
    }

    /// The MAC a peer call carries. The cluster key is used only through
    /// labelled derivations, so no two uses share a key: this, with each
    /// message labelled, and the channel token key.
    pub fn mac(&self, data: &[u8]) -> Vec<u8> {
        hmac_sha256(&self.key, data)
    }
}

impl Cluster {
    /// Starts keeping this node's lease, for the life of the process: the
    /// lease thread renews it from here on, and ends the process once it
    /// cannot (`keeper::Fence`).
    fn keep_lease(&self) {
        match &self.lessee {
            Lessee::Thread(thread) => thread.maintain(),
            #[cfg(test)]
            Lessee::Here(_) => {}
        }
    }

    /// Lists the peers every `Timing::list_ms` until this instance
    /// leaves the cluster. When a round fails to reach the bucket or times
    /// out, cached routes stay valid until a later listing succeeds
    /// (`Registry::stalled`); failures are logged, never fatal. Never
    /// returns.
    pub async fn list_loop(&self) {
        let timing = self.timing;
        loop {
            if self.registry.left() {
                std::future::pending::<()>().await;
            }
            match self.list_round(&timing).await {
                Ok(Ok(_)) => {}
                Ok(Err(e)) => tracing::warn!("listing the cluster failed: {e}"),
                Err(_) => tracing::warn!("listing the cluster timed out"),
            }
            tokio::time::sleep(ms(timing.list_ms)).await;
        }
    }

    /// Compacts the logs of objects led here. Never returns.
    pub async fn tier_loop(&self) {
        loop {
            tokio::time::sleep(TIER_INTERVAL).await;
            self.tier().await;
        }
    }

    /// Stops claiming before the claim reaches the bucket. The lease is
    /// still renewed, so that the objects this instance leads stay where
    /// they are until it hands them off; then `deregister`.
    pub fn start_draining(&self) {
        self.leadership.may_claim.set(false);
        self.lessee.start_draining();
    }

    /// Stops claiming objects of `namespace`, whose Worker is being removed
    /// here, as `start_draining` does for all: its objects are let go, and
    /// routed to their next leader.
    pub fn stop_claiming(&self, namespace: &str) {
        self.leadership.stop_claiming(namespace);
    }

    /// Claims objects of `namespace` again, once its removal is over.
    pub fn resume_claiming(&self, namespace: &str) {
        self.leadership.resume_claiming(namespace);
    }

    /// Publishes that this instance drains, so that peers choose it for no
    /// object or alarm, and lists the peers, so that it chooses none that
    /// drains too. Peers that list it before learn of it from its answers.
    pub async fn announce_draining(&self) {
        self.lessee.announce_draining().await;
        let timing = self.timing;
        let _ = self.list_round(&timing).await;
    }

    /// A listing of the peers bounded by `Timing::list_timeout_ms`, its
    /// stalled requests sent again as a lease round's renewal's are
    /// (`Keeper::renew_round`), after a shorter wait. Its deletions may be:
    /// it deletes only long-dead node records, whose node ids no process
    /// takes again (`Registry::fetch`).
    async fn list_round(
        &self,
        timing: &Timing,
    ) -> std::result::Result<Result<Vec<crate::NodeRecord>>, tokio::time::error::Elapsed> {
        let seq = self.registry.start_list();
        let repeat = &[Repeat::Read, Repeat::Delete];
        let peers = self.registry.peers_seq(now_ms(), seq);
        let result = timeout(
            ms(timing.list_timeout_ms),
            prompt(ms(timing.list_attempt_ms), repeat, peers),
        )
        .await;
        if result.is_err() {
            self.registry.list_timed_out(seq);
        }
        result
    }

    /// Whether `start_draining` ran: this node claims nothing more.
    pub fn is_draining(&self) -> bool {
        !self.leadership.may_claim.get()
    }

    /// The first renewal, before the node links its services, and the
    /// start of the rounds that keep the lease (`keep_lease`). Linking opens
    /// every namespace's storage, which opens only under a lease, and on a
    /// slow disk takes longer than one: the lease thread renews it
    /// meanwhile, whatever turns linking takes.
    pub async fn join(&self) -> Result<()> {
        let probe = format!("nodes/{}.probe", self.node());
        check_conditional_writes(&self.bucket, &probe, ms(self.timing.contended_pause_ms)).await?;
        self.lessee.take_lease().await?;
        self.registered.set(Some(now_ms()));
        self.keep_lease();
        Ok(())
    }

    /// From here on, the lease thread watches the event loop that
    /// `progress` counts, and fences the node once it makes no progress for
    /// `Timing::stall_ms`. For once the node serves: linking, after `join`,
    /// runs in turns as long as itself.
    pub fn watch(&self, progress: Progress) {
        self.lessee.watch(progress);
    }

    /// Whether this node's lease holds now: an actor database opens only
    /// while it does.
    pub fn lease_holds(&self) -> bool {
        self.lessee.held().holds(now_ms())
    }

    /// What this node knows of the membership, for what routes by it.
    pub fn membership(&self) -> Membership {
        Membership {
            listing: self.registry.listing(),
            registered: self.registered.get(),
            lease_until: self.lessee.held().holds_until(),
            draining: self.is_draining(),
        }
    }
}

/// How often the logs of objects led here are checked for compaction.
const TIER_INTERVAL: Duration = Duration::from_secs(2);
/// How often a release checks whether an object's eviction ended.
const BUSY_POLL: Duration = Duration::from_millis(10);

/// The least size of a multipart upload's part but the last, as S3's: a
/// `file://` store keeps uploads for the R2 calls but makes none.
const PART_SIZE: u64 = 5 << 20;

/// The cluster's part of the bucket `url` names, under the layout's version.
///
/// `url` is `s3://<bucket>/<prefix>` (`s3.rs`), `gs://<bucket>/<prefix>`
/// (`gcs.rs`) or `file://<directory>` (`local.rs`, a directory on this
/// machine's disks, made if missing); every key of the layout is relative to
/// what this answers. `options` are `name=value` (see `S3::new` and
/// `Gcs::new`); the other schemes take none.
pub fn open_bucket(url: &str, options: &[String]) -> Result<Bucket> {
    let options: Vec<_> = options
        .iter()
        .filter_map(|option| option.split_once('='))
        .map(|(key, value)| (key.to_owned(), value.to_owned()))
        .collect();
    if let Some(directory) = url.strip_prefix("file://") {
        let expected = Error::Config(format!(
            "{url}: expected file:///<absolute directory>, a directory on this machine"
        ));
        if !options.is_empty() {
            return Err(Error::Config(format!(
                "{url}: a file:// bucket takes no bucketOptions, but {} is set",
                options[0].0
            )));
        }
        if !Path::new(directory).is_absolute() {
            return Err(expected);
        }
        let store = Local::open(Path::new(directory), PART_SIZE)?;
        return Ok(Bucket::new(store, FORMAT));
    }
    if url.starts_with("gs://") {
        let (gcs, prefix) = Gcs::new(url, &options)?;
        return Ok(Bucket::new(gcs, &format!("{prefix}/{FORMAT}")));
    }
    if !url.starts_with("s3://") {
        return Err(Error::Config(format!(
            "{url}: expected s3://<bucket>/<prefix>, gs://<bucket>/<prefix> or \
             file:///<absolute directory>"
        )));
    }
    let (s3, prefix) = S3::new(url, &options)?;
    Ok(Bucket::new(s3, &format!("{prefix}/{FORMAT}")))
}

const fn ms(ms: u64) -> Duration {
    Duration::from_millis(ms)
}

/// The object and file name of a database file, `<actor>.sqlite` or a
/// facet's `<actor>.<n>.sqlite`, under whatever directory SQLite was given.
fn object_file(path: &str) -> (&str, &str) {
    let name = path.rsplit(['/', '\\']).next().unwrap_or(path);
    (name.split('.').next().unwrap_or(name), name)
}

pub fn now_ms() -> u64 {
    let since = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    u64::try_from(since.as_millis()).unwrap_or(u64::MAX)
}

/// Refuse a store that ignores write preconditions: fencing and the
/// deployment catalog rest on them. GCS's S3 API, for one, ignores
/// `If-Match` on a PUT. `key` is an object only this check writes. Each
/// write's body differs, so that no two writes could share an S3 `ETag`,
/// and so that what the object holds says which write an unknown outcome
/// was (`Bucket::put_if_settled`, which waits `pause` to write again).
pub(crate) async fn check_conditional_writes(
    bucket: &Bucket,
    key: &str,
    pause: Duration,
) -> Result<()> {
    let put = |body: &[u8], guard| bucket.put_if_settled(key, body.to_vec(), guard, pause);
    // A write refused each time while its condition held, as far as the
    // reads after them tell, is refused.
    let held = |written: Result<Option<Version>>| match written {
        Err(Error::OutcomeUnknown(_)) => Ok(None),
        written => written,
    };
    let created = held(put(b"1", Guard::Absent).await)?;
    let again = held(put(b"2", Guard::Absent).await)?;
    let (replaced, stale) = match &created {
        Some(first) => {
            let replaced = held(put(b"3", Guard::Match(first.clone())).await)?;
            let stale = held(put(b"4", Guard::Match(first.clone())).await)?;
            (replaced, stale)
        }
        None => (None, None),
    };
    bucket.delete(key).await?;
    if again.is_some() || stale.is_some() {
        return Err(Error::Config(
            "the bucket ignores conditional writes (If-None-Match and If-Match on S3, \
             x-goog-if-generation-match on Cloud Storage)"
                .into(),
        ));
    }
    // A store that compares versions as it should, but answers ones that
    // never match: a weak `ETag` (`W/"..."`) fails `If-Match`'s strong
    // comparison.
    if created.is_none() || replaced.is_none() {
        return Err(Error::Config(
            "the bucket refused a conditional write whose condition held: creating an absent \
             object, or replacing the version the bucket had just answered for it"
                .into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
#[path = "cluster-test.rs"]
mod tests;
