//! The flight recorder's firmware loop: what a sensor node does every tick.
//!
//! Each tick (the recorder's clock) it:
//!
//! 1. commits a **frame**, the four sensor readings plus any alarm event,
//!    as one [`WriteBatch`], so a power cut never leaves half a frame;
//! 2. writes a **debug trace** with a time-to-live, which reads as gone
//!    once expired and which compaction then drops for good;
//! 3. every 1000 ticks, **purges** a window of readings a sensor glitch
//!    corrupted, with one range delete, and checks that a snapshot taken
//!    just before still sees them;
//! 4. does one bounded **compaction** step, and every 250 ticks
//!    **archives** tables older than the hot window to object storage.
//!
//! When the database needs room (a full memtable, WAL or level 0) the
//! error says what to do, and [`Recorder::make_room`] does it.

use std::collections::BTreeSet;

use horton::{ArchivePlan, BlockDevice, Error, TableRef, WriteBatch};

use crate::archive::{holds, object_key, upload};
use crate::cloud::ObjectStore;
use crate::{
    BOOT_KEY, EVENT_EVERY, HOT_TICKS, KEY_MAX, LEVELS, PURGE_EVERY, RECORDING_KEY,
    RecorderCompaction, RecorderDb, RecorderRevScan, Recording, SENSORS, TTL_TICKS, VAL_MAX,
    block_on, key, purge_window, tick_of, value,
};

/// Counters for the report.
#[derive(Debug, Default, Clone, Copy)]
pub struct Stats {
    pub ticks: u64,
    pub flushes: u64,
    pub compaction_steps: u64,
    pub purges: u64,
    pub snapshot_checks: u64,
    pub ttl_checks: u64,
    pub archived_tables: u64,
    pub archived_bytes: u64,
    pub archive_refusals: u64,
}

/// The recorder: its compaction scratch, its store, and what it has done.
pub struct Recorder<'s> {
    scratch: Box<RecorderCompaction>,
    store: &'s mut dyn ObjectStore,
    recording: Recording,
    /// Objects the archive held at the start. The name alone does not
    /// prove one is our table, so each is compared before it counts.
    found: BTreeSet<String>,
    /// Objects known to be this flash's tables.
    uploaded: BTreeSet<String>,
    snapshot: Option<u64>,
    pub stats: Stats,
}

/// A failure that stops the recorder, with the operation that hit it.
#[derive(Debug)]
pub struct Stop(pub String);

fn stop<E: core::fmt::Debug>(what: &str) -> impl Fn(E) -> Stop + '_ {
    move |e| Stop(format!("{what}: {e:?}"))
}

impl<'s> Recorder<'s> {
    /// A recorder that archives the tables of `recording` to `store`.
    pub fn new(store: &'s mut dyn ObjectStore, recording: Recording) -> Result<Self, Stop> {
        let found = store
            .list("tables/")
            .map_err(stop("listing the archive"))?
            .into_iter()
            .collect();
        Ok(Self {
            scratch: Box::new(RecorderCompaction::new()),
            store,
            recording,
            found,
            uploaded: BTreeSet::new(),
            snapshot: None,
            stats: Stats::default(),
        })
    }

    pub fn location(&self) -> String {
        self.store.location()
    }

    /// The store tables are archived to.
    pub fn store(&self) -> &dyn ObjectStore {
        &*self.store
    }

    /// Forgets what a reboot loses: snapshots live only in RAM.
    pub const fn rebooted(&mut self) {
        self.snapshot = None;
    }

    /// Runs ticks `from..to`, calling `each` after every tick.
    pub fn run<D: BlockDevice>(
        &mut self,
        db: &mut RecorderDb<D>,
        from: u64,
        to: u64,
        each: &mut dyn FnMut(u64, &Self, &RecorderDb<D>),
    ) -> Result<(), Stop>
    where
        D::Error: core::fmt::Debug,
    {
        for t in from..to {
            self.tick(db, t)?;
            each(t, self, db);
        }
        Ok(())
    }

    /// One tick of the firmware loop.
    pub fn tick<D: BlockDevice>(&mut self, db: &mut RecorderDb<D>, t: u64) -> Result<(), Stop>
    where
        D::Error: core::fmt::Debug,
    {
        let phase = t % PURGE_EVERY;
        // A snapshot pins the view just before the glitch purge.
        if phase == 495 && self.snapshot.is_none() {
            self.snapshot = Some(db.snapshot().map_err(stop("snapshot"))?);
        }
        if phase == 500 && t >= PURGE_EVERY / 2 {
            let (a, b) = purge_window(t / PURGE_EVERY);
            self.retry(db, t, |db| {
                block_on(db.delete_range(&key(a, 0, 0), &key(b, 0, 0)))
            })?;
            self.stats.purges += 1;
        }
        if phase == 505 {
            self.check_snapshot(db, t)?;
        }

        // The frame: every sensor and any alarm, atomically.
        let mut frame = WriteBatch::<KEY_MAX, VAL_MAX, 5>::new();
        for s in 0..SENSORS {
            let k = key(t, b'r', s);
            frame
                .put(&k, &value(&k))
                .map_err(Error::widen::<D::Error>)
                .map_err(stop("frame"))?;
        }
        if t.is_multiple_of(EVENT_EVERY) {
            let k = key(t, b'e', u8::try_from(t / EVENT_EVERY % 7).expect("below 7"));
            frame
                .put(&k, &value(&k))
                .map_err(Error::widen::<D::Error>)
                .map_err(stop("frame"))?;
        }
        self.retry(db, t, |db| block_on(db.write(&frame)))?;

        // A debug trace that expires TTL_TICKS later.
        let k = key(t, b'd', 0);
        self.retry(db, t, |db| {
            block_on(db.put_with_ttl(&k, &value(&k), t + TTL_TICKS))
        })?;
        if t.is_multiple_of(50) && t > TTL_TICKS + 1 {
            self.check_ttl(db, t)?;
        }

        // Bounded background work: one compaction step, and now and then
        // a sweep of cold tables to the archive.
        if db.compaction_pending() {
            self.scratch.purge_before = t;
            match block_on(db.compact_step(&mut self.scratch)) {
                Ok(_) => self.stats.compaction_steps += 1,
                Err(Error::RegionFull) => {
                    self.archive_cold(db, t)?;
                }
                Err(e) => return Err(Stop(format!("compact_step at tick {t}: {e:?}"))),
            }
        }
        if t % 250 == 125 {
            self.archive_cold(db, t)?;
        }
        self.stats.ticks += 1;
        Ok(())
    }

    /// Runs `op`, making room and retrying whenever the error asks for it.
    pub fn retry<D: BlockDevice, T>(
        &mut self,
        db: &mut RecorderDb<D>,
        t: u64,
        mut op: impl FnMut(&mut RecorderDb<D>) -> Result<T, Error<D::Error>>,
    ) -> Result<T, Stop>
    where
        D::Error: core::fmt::Debug,
    {
        for _ in 0..64 {
            match op(db) {
                Ok(v) => return Ok(v),
                Err(e) => self.make_room(db, t, e)?,
            }
        }
        Err(Stop(format!(
            "tick {t}: no progress after 64 attempts to make room"
        )))
    }

    /// Does what a capacity error asks: flush, compact, or archive.
    fn make_room<D: BlockDevice>(
        &mut self,
        db: &mut RecorderDb<D>,
        t: u64,
        e: Error<D::Error>,
    ) -> Result<(), Stop>
    where
        D::Error: core::fmt::Debug,
    {
        match e {
            // The memtable or the WAL is full: move the memtable to a table.
            Error::TableFull | Error::ArenaFull | Error::WalFull => match block_on(db.flush()) {
                Ok(()) => {
                    self.stats.flushes += 1;
                    Ok(())
                }
                Err(e) => self.make_room(db, t, e),
            },
            // Level 0 is full, or no slot is free until tables merge.
            Error::NeedsCompaction => self.compact_all(db, t),
            // Nothing merges into free space: move cold tables away.
            Error::RegionFull => {
                if self.archive_cold(db, t)? == 0 {
                    return Err(Stop(format!(
                        "tick {t}: region full and nothing is cold enough to archive"
                    )));
                }
                Ok(())
            }
            e => Err(Stop(format!("tick {t}: {e:?}"))),
        }
    }

    fn compact_all<D: BlockDevice>(&mut self, db: &mut RecorderDb<D>, t: u64) -> Result<(), Stop>
    where
        D::Error: core::fmt::Debug,
    {
        self.scratch.purge_before = t;
        while db.compaction_pending() {
            match block_on(db.compact_step(&mut self.scratch)) {
                Ok(_) => self.stats.compaction_steps += 1,
                Err(Error::RegionFull) => {
                    if self.archive_cold(db, t)? == 0 {
                        return Err(Stop(format!(
                            "tick {t}: region full and nothing is cold enough to archive"
                        )));
                    }
                }
                Err(e) => return Err(Stop(format!("compaction at tick {t}: {e:?}"))),
            }
        }
        Ok(())
    }

    /// Archives every table that holds only ticks older than the hot
    /// window: upload it, then commit it away. Returns how many went.
    pub fn archive_cold<D: BlockDevice>(
        &mut self,
        db: &mut RecorderDb<D>,
        t: u64,
    ) -> Result<u64, Stop>
    where
        D::Error: core::fmt::Debug,
    {
        let Some(horizon) = t.checked_sub(HOT_TICKS) else {
            return Ok(0);
        };
        let horizon = key(horizon, 0, 0);
        let mut moved = 0;
        for level in (0..LEVELS).rev() {
            let cold: Vec<TableRef<KEY_MAX>> = db
                .level_tables(level)
                .unwrap_or(&[])
                .iter()
                .filter(|t| t.last_key.as_slice() < horizon.as_slice())
                .copied()
                .collect();
            for table in cold {
                let Some(plan) = db.archive_plan(level, table.id) else {
                    continue;
                };
                // 1. Upload.
                self.store_table(db, &plan)?;
                // 2. Only then forget it locally.
                match block_on(db.archive_commit(level, table.id)) {
                    Ok(true) => {
                        moved += 1;
                        self.stats.archived_tables += 1;
                    }
                    Ok(false) => {}
                    // Its range tombstone still hides data here; compaction
                    // will merge it first.
                    Err(Error::WouldResurrect { .. }) => self.stats.archive_refusals += 1,
                    Err(e) => return Err(Stop(format!("archive_commit at tick {t}: {e:?}"))),
                }
            }
        }
        Ok(moved)
    }

    /// Makes sure the archive holds the table: uploads it, unless a run
    /// that was cut before the commit already did.
    fn store_table<D: BlockDevice>(
        &mut self,
        db: &RecorderDb<D>,
        plan: &ArchivePlan<KEY_MAX>,
    ) -> Result<(), Stop>
    where
        D::Error: core::fmt::Debug,
    {
        let name = object_key(self.recording, plan.table.id);
        if self.uploaded.contains(&name) {
            return Ok(());
        }
        if !self.found.contains(&name) {
            self.stats.archived_bytes += upload(db, plan, self.store, &name)
                .map_err(|e| Stop(format!("upload {name}: {e}")))?;
        } else if !holds(db, plan, self.store, &name)
            .map_err(|e| Stop(format!("checking {name}: {e}")))?
        {
            return Err(Stop(format!(
                "the archive at {} already has a different table as {name}, \
                 from another flash or another copy of this one. The table \
                 is still on this flash; archive it somewhere else",
                self.store.location()
            )));
        }
        self.uploaded.insert(name);
        Ok(())
    }

    /// The snapshot taken before the purge still sees the purged readings;
    /// the live view does not.
    fn check_snapshot<D: BlockDevice>(&mut self, db: &mut RecorderDb<D>, t: u64) -> Result<(), Stop>
    where
        D::Error: core::fmt::Debug,
    {
        let Some(snap) = self.snapshot.take() else {
            return Ok(());
        };
        let (a, _) = purge_window(t / PURGE_EVERY);
        let k = key(a, b'r', 0);
        let mut buf = [0u8; VAL_MAX];
        // The snapshot read is clock-aware too: readings never expire, so
        // the tick changes nothing here, but debug traces would.
        let before = block_on(db.get_at_with_time(&k, &mut buf, snap, t))
            .map_err(stop("get_at_with_time"))?;
        let now = block_on(db.get(&k, &mut buf)).map_err(stop("get"))?;
        db.release_snapshot(snap);
        // A window already archived before the snapshot is not local; only
        // judge windows the snapshot saw.
        if before.is_some() && now.is_some() {
            return Err(Stop(format!(
                "tick {t}: purged reading {a} is still visible"
            )));
        }
        self.stats.snapshot_checks += u64::from(before.is_some());
        Ok(())
    }

    /// A recent debug trace reads back; an expired one reads as gone.
    fn check_ttl<D: BlockDevice>(&mut self, db: &RecorderDb<D>, t: u64) -> Result<(), Stop>
    where
        D::Error: core::fmt::Debug,
    {
        let mut buf = [0u8; VAL_MAX];
        let fresh = key(t - 10, b'd', 0);
        let stale = key(t - TTL_TICKS - 1, b'd', 0);
        let fresh_seen =
            block_on(db.get_with_time(&fresh, &mut buf, t)).map_err(stop("get_with_time"))?;
        let stale_seen =
            block_on(db.get_with_time(&stale, &mut buf, t)).map_err(stop("get_with_time"))?;
        if stale_seen.is_some() {
            return Err(Stop(format!(
                "tick {t}: debug trace {} outlived its TTL",
                t - TTL_TICKS - 1
            )));
        }
        // A fresh trace may be missing only if it sits in a purged window.
        if fresh_seen.is_some() {
            self.stats.ttl_checks += 1;
        }
        Ok(())
    }
}

/// The newest tick in the database, from a reverse scan.
pub fn latest_tick<D: BlockDevice>(db: &RecorderDb<D>) -> Result<Option<u64>, Stop>
where
    D::Error: core::fmt::Debug,
{
    let mut scan = Box::new(RecorderRevScan::new(db));
    // Every data key starts with a tick below 2^56: its first byte is 0.
    block_on(scan.seek_prev(&[0x01], None, u64::MAX)).map_err(stop("seek_prev"))?;
    let mut k = [0u8; KEY_MAX];
    let mut v = [0u8; VAL_MAX];
    Ok(block_on(scan.prev(&mut k, &mut v))
        .map_err(stop("prev"))?
        .map(|(kl, _)| tick_of(&k[..kl])))
}

/// The recording on this flash. A blank flash starts one: `new_id` becomes
/// its id, stored before the first frame. A flash that has booted without
/// an id predates them and stays unnamed, so it finds its archive again.
pub fn recording<D: BlockDevice>(
    db: &mut RecorderDb<D>,
    new_id: impl FnOnce() -> u64,
) -> Result<Recording, Stop>
where
    D::Error: core::fmt::Debug,
{
    let mut buf = [0u8; VAL_MAX];
    if block_on(db.get(RECORDING_KEY, &mut buf))
        .map_err(stop("get the recording id"))?
        .is_some()
    {
        return Ok(Recording::Id(u64::from_le_bytes(buf)));
    }
    if block_on(db.get(BOOT_KEY, &mut buf))
        .map_err(stop("get the boot count"))?
        .is_some()
    {
        return Ok(Recording::Unnamed);
    }
    let id = new_id();
    block_on(db.put(RECORDING_KEY, &id.to_le_bytes())).map_err(stop("put the recording id"))?;
    Ok(Recording::Id(id))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cloud::MemBucket;
    use crate::flash::SimFlash;
    use crate::verify::{ArchiveIndex, Coverage, check, scan};
    use crate::{Chip, SECTORS, config};

    type Flash = Box<RecorderDb<Chip>>;

    fn power_on(chip: SimFlash) -> Flash {
        let mut db = Box::new(RecorderDb::new(Chip::new(chip, 0), config()));
        block_on(db.open()).expect("open");
        db
    }

    fn reboot(db: Flash) -> Flash {
        power_on(db.into_device().into_flash())
    }

    /// Records `ticks` on `db`, restarting before tick `restart`: that
    /// moves the flushes, so two recordings cut their tables differently
    /// under the same ids.
    fn record(
        mut db: Flash,
        bucket: &mut MemBucket,
        recording: Recording,
        restart: Option<u64>,
        ticks: u64,
    ) -> Result<Flash, Stop> {
        let mut rec = Recorder::new(bucket, recording)?;
        for t in 0..ticks {
            if restart == Some(t) {
                rec.rebooted();
                db = reboot(db);
                // As `record` does at every start.
                block_on(db.put(BOOT_KEY, &2u64.to_le_bytes())).expect("put");
            }
            rec.tick(&mut db, t)?;
        }
        Ok(db)
    }

    /// What is missing from `db` and its own recording's archive together.
    fn problems(db: &RecorderDb<Chip>, bucket: &MemBucket, recording: Recording) -> Vec<String> {
        let mut problems = Vec::new();
        let mut local = Coverage::default();
        scan(db, &mut local, &mut problems);
        let mut index = ArchiveIndex::new(recording);
        index.refresh(bucket, &mut problems);
        assert!(index.objects() > 0, "recorded long enough to archive");
        check(&local, &index.coverage, None, &mut problems);
        problems
    }

    fn objects(bucket: &MemBucket) -> Vec<(String, Vec<u8>)> {
        let names = bucket.list("tables/").expect("list");
        names
            .into_iter()
            .map(|n| (n.clone(), bucket.get(&n).expect("listed")))
            .collect()
    }

    /// Issue #145: a new flash numbers its tables from the start again, so
    /// it met objects of the same name and dropped its tables unarchived.
    #[test]
    fn a_new_flash_keeps_clear_of_an_old_archive() {
        let mut bucket = MemBucket::default();
        let mut start = |restart, id| {
            let mut db = power_on(SimFlash::ram(SECTORS));
            let recording = recording(&mut db, || id).expect("recording");
            let db = record(db, &mut bucket, recording, restart, 4000).expect("record");
            (db, recording, objects(&bucket))
        };
        let (old, old_recording, before) = start(Some(1), 7);
        let (new, new_recording, after) = start(None, 8);
        assert_eq!(problems(&old, &bucket, old_recording), [""; 0]);
        assert_eq!(problems(&new, &bucket, new_recording), [""; 0]);
        assert!(
            before.iter().all(|object| after.contains(object)),
            "the old recording's objects are untouched"
        );
    }

    /// Two flashes under one name (from before ids, or a copied image):
    /// the second stops with its table still on flash.
    #[test]
    fn a_different_table_under_our_name_stops_the_recorder() {
        let mut bucket = MemBucket::default();
        let chip = || power_on(SimFlash::ram(SECTORS));
        record(chip(), &mut bucket, Recording::Unnamed, Some(1), 4000).expect("first");
        let before = objects(&bucket);

        let mut db = chip();
        let mut rec = Recorder::new(&mut bucket, Recording::Unnamed).expect("list");
        let (t, Stop(msg)) = (0..4000)
            .find_map(|t| rec.tick(&mut db, t).err().map(|e| (t, e)))
            .expect("the names collide");
        assert!(msg.contains("a different table"), "{msg}");
        assert_eq!(objects(&bucket), before);

        let db = reboot(db);
        let mut problems = Vec::new();
        let mut local = Coverage::default();
        scan(&db, &mut local, &mut problems);
        check(&local, &Coverage::default(), Some(t), &mut problems);
        assert_eq!(problems, [""; 0], "every frame is still on flash");
    }

    /// A power cut between the upload and the commit: the next run finds
    /// its own object, does not store it twice, and commits.
    #[test]
    fn an_upload_cut_before_its_commit_is_finished() {
        let id = Recording::Id(7);
        let mut bucket = MemBucket::default();
        let mut db = power_on(SimFlash::ram(SECTORS));
        // Upload every table that will be cold at tick 4000, uncommitted.
        let mut rec = Recorder::new(&mut bucket, id).expect("list");
        for t in 0..3000 {
            rec.tick(&mut db, t).expect("tick");
        }
        drop(rec);
        let mut stored = 0;
        for level in 0..LEVELS {
            for table in db.level_tables(level).unwrap_or(&[]) {
                let plan = db.archive_plan(level, table.id).expect("live table");
                upload(&db, &plan, &mut bucket, &object_key(id, table.id)).expect("upload");
                stored += 1;
            }
        }
        assert!(stored > 0);

        let mut db = reboot(db);
        let mut rec = Recorder::new(&mut bucket, id).expect("list");
        let moved = rec.archive_cold(&mut db, 10_000).expect("archive");
        assert!(moved > 0);
        assert_eq!(rec.stats.archived_bytes, 0, "nothing is stored twice");
        drop(rec);
        assert_eq!(objects(&bucket).len(), stored);
    }

    #[test]
    fn a_flash_keeps_its_recording() {
        let mut db = power_on(SimFlash::ram(SECTORS));
        assert_eq!(recording(&mut db, || 7).expect("new"), Recording::Id(7));
        let mut db = reboot(db);
        assert_eq!(recording(&mut db, || 8).expect("kept"), Recording::Id(7));

        // A flash from before recordings had ids.
        let mut db = power_on(SimFlash::ram(SECTORS));
        block_on(db.put(BOOT_KEY, &1u64.to_le_bytes())).expect("put");
        assert_eq!(recording(&mut db, || 8).expect("old"), Recording::Unnamed);
    }

    #[test]
    fn object_names_carry_their_recording() {
        for (recording, name) in [
            (Recording::Unnamed, "tables/0000000049.hrt"),
            (
                Recording::Id(0x1f),
                "tables/000000000000001f-0000000049.hrt",
            ),
            (
                Recording::Id(u64::MAX),
                "tables/ffffffffffffffff-0000000049.hrt",
            ),
        ] {
            assert_eq!(object_key(recording, 49), name);
            assert_eq!(Recording::of(name), recording);
        }
    }
}
