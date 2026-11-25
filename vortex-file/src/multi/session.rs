// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Session extension for multi-file scanning, providing a shared footer cache.

use std::any::Any;
use std::fmt;
use std::fmt::Debug;

use vortex_buffer::ByteBuffer;
use vortex_error::VortexResult;
use vortex_io::filesystem::FileCacheKey;
use vortex_io::filesystem::FileVersion;
use vortex_session::SessionExt;
use vortex_session::SessionGuard;
use vortex_session::SessionVar;
use vortex_utils::aliases::DefaultHashBuilder;

use crate::footer::Footer;

const FOOTER_CACHE_KIB: u64 = 100 * 1024;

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
/// also reuses decoded footers when the file must be read to establish its identity.
#[derive(Clone)]
pub struct MultiFileSession {
    footer_cache: moka::sync::Cache<FooterKey, Footer, DefaultHashBuilder>,
}

impl Default for MultiFileSession {
    fn default() -> Self {
        Self {
            footer_cache: moka::sync::Cache::builder()
                .max_capacity(FOOTER_CACHE_KIB)
                .weigher(|key: &FooterKey, footer: &Footer| {
                    let key_bytes = match key {
                        FooterKey::Version(key, version) => {
                            key.path().len() + version.as_str().len()
                        }
                        FooterKey::Encoded { bytes, .. } => bytes.len(),
                    };
                    footer_weight_kib(
                        footer
                            .approx_byte_size()
                            .unwrap_or(10 * 1024)
                            .saturating_add(key_bytes),
                    )
                })
                .build_with_hasher(DefaultHashBuilder::default()),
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
    pub fn get_footer(&self, path: &FileCacheKey, version: &FileVersion) -> Option<Footer> {
        self.footer_cache
            .get(&FooterKey::Version(path.to_owned(), version.clone()))
    }

    /// Store a footer under the given file path and version.
    pub(crate) fn put_footer(&self, path: &FileCacheKey, footer: Footer, version: &FileVersion) {
        self.footer_cache
            .insert(FooterKey::Version(path.to_owned(), version.clone()), footer);
    }

    pub(crate) fn decode(
        &self,
        file_size: u64,
        bytes: ByteBuffer,
        decode: impl FnOnce() -> VortexResult<Footer>,
    ) -> VortexResult<Footer> {
        // The key alone exceeds the entire budget. Avoid hashing or copying it.
        if u64::from(footer_weight_kib(bytes.len())) >= FOOTER_CACHE_KIB {
            return decode();
        }
        let probe = FooterKey::Encoded {
            file_size,
            bytes: bytes.clone(),
        };
        if let Some(footer) = self.footer_cache.get(&probe) {
            return Ok(footer);
        }
        // A small footer may be a slice of a much larger initial read. Retain only its bytes.
        let key = FooterKey::Encoded {
            file_size,
            bytes: ByteBuffer::copy_from(bytes.as_slice()),
        };
        Ok(self.footer_cache.try_get_with(key, decode)?)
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
