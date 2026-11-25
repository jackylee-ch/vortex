// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Session extension for multi-file scanning, providing a shared footer cache.

use std::any::Any;
use std::fmt;
use std::fmt::Debug;
use std::hash::BuildHasher;
use std::hash::RandomState;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::Weak;

use parking_lot::RwLock;
use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_io::filesystem::FileCacheKey;
use vortex_io::filesystem::FileVersion;
use vortex_session::SessionExt;
use vortex_session::SessionGuard;
use vortex_session::SessionVar;
use vortex_session::VortexSession;

use crate::footer::Footer;
use crate::footer::PreparedFooter;
use crate::open::INITIAL_READ_SIZE;

const FOOTER_CACHE_KIB: u64 = 100 * 1024;
const HINT_CACHE_KIB: u64 = 1024;
// Bound speculative I/O if a file is replaced with a shorter encoded footer.
const MAX_HINT_BYTES: usize = 256 * 1024;

// An index miss or collision only changes the first read length. Avoid a second weighted
// cache and allocating path strings on a scan through previously unseen files.
#[derive(Default)]
struct HintSlot {
    fingerprint: u64,
    current: Weak<CachedFooter>,
    previous: Weak<CachedFooter>,
}

struct WideFooters {
    hash: RandomState,
    slots: Box<[RwLock<HintSlot>]>,
}

impl Default for WideFooters {
    fn default() -> Self {
        Self {
            hash: RandomState::new(),
            slots: (0..1024).map(|_| RwLock::default()).collect(),
        }
    }
}

impl WideFooters {
    fn slot(&self, path: &str) -> (u64, &RwLock<HintSlot>) {
        let hash = self.hash.hash_one(path);
        (hash, &self.slots[(hash as usize) % self.slots.len()])
    }

    fn remember(&self, path: &str, cached: &Arc<CachedFooter>) {
        let (hash, slot) = self.slot(path);
        let mut slot = slot.write();
        let next = Arc::downgrade(cached);
        if slot.fingerprint == hash && slot.current.ptr_eq(&next) {
            return;
        }
        slot.previous = if slot.fingerprint == hash {
            std::mem::take(&mut slot.current)
        } else {
            Weak::new()
        };
        slot.fingerprint = hash;
        slot.current = next;
    }

    fn forget(&self, path: &str) {
        let (hash, slot) = self.slot(path);
        let mut slot = slot.write();
        if slot.fingerprint == hash {
            *slot = HintSlot::default();
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) struct FooterHint<'a> {
    pub(crate) path: &'a str,
    pub(crate) initial_read_size: usize,
    pub(crate) replacing: bool,
}

pub(crate) struct CachedFooter {
    pub(crate) footer: PreparedFooter,
    proof: Option<(u64, ByteBuffer)>,
}

impl CachedFooter {
    pub(crate) fn proof(&self, file_size: u64) -> Option<&ByteBuffer> {
        self.proof
            .as_ref()
            .and_then(|(size, bytes)| (*size == file_size).then_some(bytes))
    }
}

#[derive(Clone, Eq, Hash, PartialEq)]
enum FooterKey {
    Version(FileCacheKey, FileVersion),
    Encoded { file_size: u64, bytes: ByteBuffer },
}

fn footer_weight_kib(bytes: usize) -> u32 {
    let kib = bytes.div_ceil(1024).max(1);
    u32::try_from(kib).unwrap_or(u32::MAX)
}

/// Session state for multi-file scanning.
///
/// Provides a shared, in-memory footer cache so that repeated scans over the same files
/// avoid redundant footer I/O. The cache is bounded by estimated size and lives as long as
/// the [`VortexSession`](vortex_session::VortexSession).
///
/// [`VortexOpenOptions::with_footer_cache`](crate::VortexOpenOptions::with_footer_cache)
/// also reuses verified footer tables when the file must be read to establish its identity.
#[derive(Clone)]
pub struct MultiFileSession {
    footer_cache: moka::sync::Cache<FooterKey, Arc<CachedFooter>>,
    // Names select a read length. Only exact equality with the current bytes proves a hit.
    wide_footers: Arc<OnceLock<WideFooters>>,
}

impl Default for MultiFileSession {
    fn default() -> Self {
        Self {
            footer_cache: moka::sync::Cache::builder()
                .max_capacity(FOOTER_CACHE_KIB - HINT_CACHE_KIB)
                .weigher(|key: &FooterKey, cached: &Arc<CachedFooter>| {
                    let key_bytes = match key {
                        FooterKey::Version(key, version) => {
                            key.path().len()
                                + version.as_str().len()
                                + cached.proof.as_ref().map_or(0, |(_, bytes)| bytes.len())
                        }
                        FooterKey::Encoded { bytes, .. } => bytes.len(),
                    };
                    footer_weight_kib(cached.footer.approx_byte_size.saturating_add(key_bytes))
                })
                .build(),
            wide_footers: Arc::default(),
        }
    }
}

impl Debug for MultiFileSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MultiFileSession")
            .field("footer_cache_entry_count", &self.footer_cache.entry_count())
            .finish()
    }
}

impl MultiFileSession {
    /// Retrieve a cached footer only if it belongs to the supplied file version.
    pub fn get_footer(
        &self,
        path: &FileCacheKey,
        version: &FileVersion,
        session: &VortexSession,
    ) -> VortexResult<Option<Footer>> {
        self.footer_cache
            .get(&FooterKey::Version(path.to_owned(), version.clone()))
            .map(|cached| cached.footer.bind(None, session))
            .transpose()
    }

    pub(crate) fn put_version(
        &self,
        path: &FileCacheKey,
        version: &FileVersion,
        cached: Arc<CachedFooter>,
    ) {
        self.footer_cache
            .insert(FooterKey::Version(path.to_owned(), version.clone()), cached);
    }

    pub(crate) fn wide_footer(
        &self,
        path: &str,
    ) -> Option<(Arc<CachedFooter>, Weak<CachedFooter>)> {
        let (hash, slot) = self.wide_footers.get()?.slot(path);
        let slot = slot.read();
        if slot.fingerprint != hash {
            return None;
        }
        Some((slot.current.upgrade()?, Weak::clone(&slot.previous)))
    }

    pub(crate) fn prepare(
        &self,
        file_size: u64,
        bytes: ByteBuffer,
        hint: Option<FooterHint<'_>>,
        prepare: impl FnOnce() -> VortexResult<PreparedFooter>,
    ) -> VortexResult<Arc<CachedFooter>> {
        // The key alone exceeds the entire budget. Avoid hashing or copying it.
        if u64::from(footer_weight_kib(bytes.len())) >= FOOTER_CACHE_KIB - HINT_CACHE_KIB {
            if let Some(hint) = hint.filter(|hint| hint.replacing)
                && let Some(index) = self.wide_footers.get()
            {
                index.forget(hint.path);
            }
            return Ok(Arc::new(CachedFooter {
                footer: prepare()?,
                proof: None,
            }));
        }
        let probe = FooterKey::Encoded {
            file_size,
            bytes: bytes.clone(),
        };
        let cached = if let Some(cached) = self.footer_cache.get(&probe) {
            cached
        } else {
            // A small footer may be a slice of a much larger initial read. Retain only its bytes.
            let retained = ByteBuffer::copy_from(bytes.as_slice());
            let key = FooterKey::Encoded {
                file_size,
                bytes: retained.clone(),
            };
            self.footer_cache.try_get_with(key, || -> VortexResult<_> {
                Ok(Arc::new(CachedFooter {
                    footer: prepare()?,
                    proof: (retained.len() > INITIAL_READ_SIZE && retained.len() <= MAX_HINT_BYTES)
                        .then_some((file_size, retained)),
                }))
            })?
        };
        if let Some(hint) = hint {
            if cached.proof.is_some() && bytes.len() > hint.initial_read_size {
                self.wide_footers
                    .get_or_init(WideFooters::default)
                    .remember(hint.path, &cached);
            } else if hint.replacing
                && let Some(index) = self.wide_footers.get()
            {
                index.forget(hint.path);
            }
        }
        Ok(cached)
    }
}

impl SessionVar for MultiFileSession {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn as_any_mut(&mut self) -> &mut dyn Any {
        self
    }
}

/// Extension trait for accessing the [`MultiFileSession`] from a session.
pub(super) trait MultiFileSessionExt: SessionExt {
    /// Returns a reference to the [`MultiFileSession`] state.
    fn multi_file(&self) -> SessionGuard<'_, MultiFileSession> {
        self.get::<MultiFileSession>()
    }
}

impl<S: SessionExt> MultiFileSessionExt for S {}

#[cfg(test)]
mod tests {
    use super::footer_weight_kib;

    #[test]
    fn small_footers_count_toward_capacity() {
        assert_eq!(footer_weight_kib(100), 1);
        assert_eq!(footer_weight_kib(1025), 2);
    }
}
