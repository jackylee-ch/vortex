// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! A filesystem abstraction for discovering and opening Vortex files.
//!
//! [`FileSystem`] provides a storage-agnostic interface for listing files under a prefix
//! and opening them for reading. Implementations can target local filesystems, object stores,
//! or any other storage backend.

mod glob;
mod prefix;

use std::fmt::Debug;
use std::sync::Arc;

use async_trait::async_trait;
use futures::stream::BoxStream;
use vortex_error::VortexResult;
use vortex_error::vortex_ensure;

use crate::VortexReadAt;
#[cfg(feature = "object_store")]
use crate::object_store::StoreIdentity;

/// Identifies a file across opens within one cache. Versions are compared separately.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub struct FileCacheKey {
    path: Arc<str>,
    #[cfg(feature = "object_store")]
    store: Option<StoreIdentity>,
}

impl FileCacheKey {
    /// Create a key from a path qualified with its backing storage namespace.
    pub fn new(qualified_path: impl Into<Arc<str>>) -> Self {
        Self {
            path: qualified_path.into(),
            #[cfg(feature = "object_store")]
            store: None,
        }
    }

    #[cfg(feature = "object_store")]
    pub(crate) fn in_store(path: &str, store: StoreIdentity) -> Self {
        Self {
            path: Arc::from(path),
            store: Some(store),
        }
    }

    /// The path within this key's storage namespace.
    pub fn path(&self) -> &str {
        &self.path
    }
}

/// An opaque identifier for a particular version of a file's contents.
///
/// The identifier must change whenever the contents change. File size and modification timestamps
/// alone are not strong enough to establish a version.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct FileVersion(String);

impl FileVersion {
    /// Creates a version from a storage-provided strong identity token.
    pub fn new(version: impl Into<String>) -> Self {
        Self(version.into())
    }

    /// Returns the storage-provided version identifier.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

/// A file discovered during listing, with its available metadata.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileListing {
    /// The file path (relative to the filesystem root).
    pub path: String,
    /// The file size in bytes, if known from the listing metadata.
    pub size: Option<u64>,
    /// A strong identifier for the file version, if the filesystem provides one.
    pub version: Option<FileVersion>,
}

/// A reference-counted handle to a file system.
pub type FileSystemRef = Arc<dyn FileSystem>;

/// A storage-agnostic filesystem interface for discovering and reading Vortex files.
///
/// Implementations handle the details of a particular storage backend (local disk, S3, GCS, etc.)
/// while consumers work through this uniform interface.
///
/// # Paths
///
/// Path strings are *literal* object keys / file paths: the characters are used verbatim, with no
/// shell-style `~` expansion (`~` is a literal tilde, not the home directory) and no
/// percent-encoding or -decoding applied by this layer (`%20` is the three characters `%`, `2`,
/// `0`, not a space). A path produced by [`list`](FileSystem::list) or [`head`](FileSystem::head)
/// is the object's actual key, so it can be passed straight back to
/// [`open_read`](FileSystem::open_read) — including when it contains characters such as `~`, `%`,
/// `[`, `]`, or `#`.
///
/// # Future Work
///
/// An `open_write` method will be added once [`VortexWrite`](crate::VortexWrite) is
/// object-safe (it currently uses `impl Future` return types which prevent trait-object usage).
#[async_trait]
pub trait FileSystem: Debug + Send + Sync {
    /// Recursively list files whose paths start with `prefix`.
    ///
    /// When `prefix` is empty, all files are listed. Implementations must recurse into
    /// subdirectories so that the returned stream contains every file reachable under the prefix.
    ///
    /// Returns a stream of [`FileListing`] entries. The stream may yield entries in any order;
    /// callers should sort if deterministic ordering is required.
    fn list(&self, prefix: &str) -> BoxStream<'_, VortexResult<FileListing>>;

    /// Fetch metadata for the file at the exact `path`, if it exists.
    ///
    /// Unlike [`list`](FileSystem::list), which enumerates files *under* a prefix on a
    /// path-segment basis and never yields the prefix itself, `head` looks up the object at
    /// exactly `path`. It is the correct primitive for confirming that a single known file
    /// exists and reading its size.
    ///
    /// Returns `Ok(Some(_))` with the file's [`FileListing`] when it exists, `Ok(None)` when no
    /// file exists at `path`, and `Err(_)` for any other failure (I/O or permission errors, etc.).
    async fn head(&self, path: &str) -> VortexResult<Option<FileListing>>;

    /// Open the current file at a literal path.
    async fn open_read(&self, path: &str) -> VortexResult<Arc<dyn VortexReadAt>>;

    /// Open a listed file for reading.
    ///
    /// When `file.version` is present, the returned source must read that version or fail rather
    /// than silently reading a later replacement.
    async fn open_listing(&self, file: &FileListing) -> VortexResult<Arc<dyn VortexReadAt>> {
        vortex_ensure!(
            file.version.is_none(),
            "This filesystem cannot pin a file version"
        );
        self.open_read(&file.path).await
    }

    /// Returns the length guaranteed by the reader for this listing, if known without I/O.
    /// A mutable path can change after listing. A pinned revision or a fixed-size handle
    /// can supply a length before the reader is opened.
    fn known_size(&self, file: &FileListing) -> Option<u64> {
        file.version.as_ref().and(file.size)
    }

    /// Returns a cache key that uniquely identifies this file within a session.
    ///
    /// The key must include the filesystem's identity, since relative paths can collide across
    /// filesystems. Returning `None` requires readers to validate footer bytes on each open.
    fn cache_key(&self, file: &FileListing) -> Option<FileCacheKey> {
        let _ = file;
        None
    }

    async fn delete(&self, path: &str) -> VortexResult<()>;
}
