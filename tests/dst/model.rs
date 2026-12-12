//! The oracle: every mutation the store acknowledged, and what a read
//! must therefore return. The visibility rule is the crate's own
//! executable model, [`horton::model::model_visible_value`].

use std::collections::BTreeMap;

use horton::model::{VersionTtl, model_visible_value};

/// One mutation's effect on the keyspace.
#[derive(Debug, Clone)]
pub enum Effect {
    Put {
        key: Vec<u8>,
        val: Vec<u8>,
        expire_at: u64,
    },
    Delete {
        key: Vec<u8>,
    },
    DeleteRange {
        start: Vec<u8>,
        end: Vec<u8>,
    },
}

#[derive(Debug, Clone)]
struct Version {
    seq: u64,
    tombstone: bool,
    val: Vec<u8>,
    expire_at: u64,
}

/// Every acknowledged mutation, by sequence number.
#[derive(Debug, Clone, Default)]
pub struct Model {
    versions: BTreeMap<Vec<u8>, Vec<Version>>,
    rdels: Vec<(Vec<u8>, Vec<u8>, u64)>,
}

impl Model {
    /// Applies `effects`, numbered from `base` up, as one atomic write.
    pub fn apply(&mut self, base: u64, effects: &[Effect]) {
        for (i, e) in effects.iter().enumerate() {
            let seq = base + i as u64;
            match e {
                Effect::Put {
                    key,
                    val,
                    expire_at,
                } => {
                    self.versions.entry(key.clone()).or_default().push(Version {
                        seq,
                        tombstone: false,
                        val: val.clone(),
                        expire_at: *expire_at,
                    });
                }
                Effect::Delete { key } => {
                    self.versions.entry(key.clone()).or_default().push(Version {
                        seq,
                        tombstone: true,
                        val: Vec::new(),
                        expire_at: 0,
                    });
                }
                Effect::DeleteRange { start, end } => {
                    self.rdels.push((start.clone(), end.clone(), seq));
                }
            }
        }
    }

    /// What a read of `key` at `max_seq` and clock `now` must return.
    pub fn expect(&self, key: &[u8], max_seq: u64, now: u64) -> Option<Vec<u8>> {
        let chain = self.versions.get(key).map_or(&[][..], Vec::as_slice);
        let vs: Vec<VersionTtl> = chain
            .iter()
            .map(|v| VersionTtl {
                seq: v.seq,
                tombstone: v.tombstone,
                expire_at: v.expire_at,
            })
            .collect();
        let covering: Vec<u64> = self
            .rdels
            .iter()
            .filter(|(lo, hi, _)| lo.as_slice() <= key && key < hi.as_slice())
            .map(|(_, _, q)| *q)
            .collect();
        if !model_visible_value(&vs, &covering, max_seq, now) {
            return None;
        }
        chain
            .iter()
            .filter(|v| v.seq <= max_seq)
            .max_by_key(|v| v.seq)
            .map(|v| v.val.clone())
    }

    /// Drops point versions no read can reach any more: below the newest
    /// version at or under `floor`, the oldest watermark a read may use.
    pub fn prune(&mut self, floor: u64) {
        for chain in self.versions.values_mut() {
            if let Some(keep_from) = chain.iter().filter(|v| v.seq <= floor).map(|v| v.seq).max() {
                chain.retain(|v| v.seq >= keep_from);
            }
        }
    }
}
