// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

//! Builder for constructing a [`MultiLayoutDataSource`] from multiple Vortex files.

mod session;
mod uri;

use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt;
use futures::TryStreamExt;
use futures::stream;
pub(crate) use session::FooterHint;
pub use session::MultiFileSession;
use session::MultiFileSessionExt;
use tracing::debug;
pub use uri::parse_uri_or_path;
use vortex_error::VortexError;
use vortex_error::VortexResult;
use vortex_error::vortex_bail;
use vortex_io::VortexReadAt;
use vortex_io::filesystem::FileCacheKey;
use vortex_io::filesystem::FileListing;
use vortex_io::filesystem::FileSystem;
use vortex_io::filesystem::FileSystemRef;
use vortex_io::filesystem::FileVersion;
use vortex_layout::LayoutReaderRef;
use vortex_layout::scan::multi::LayoutReaderFactory;
use vortex_layout::scan::multi::MultiLayoutDataSource;
use vortex_scan::DataSource;
use vortex_session::VortexSession;

use crate::OpenOptionsSessionExt;
use crate::VortexFile;
use crate::VortexOpenOptions;

pub(crate) type VersionedFile<'a> = (&'a FileCacheKey, &'a FileVersion);

/// A builder that discovers multiple Vortex files from glob patterns and constructs a
/// [`MultiLayoutDataSource`] to scan them as a single data source.
///
/// The primary interface is [`Self::with_glob`], which accepts a glob pattern and an optional
/// filesystem. For non-local filesystems (S3, GCS, etc.), callers must provide a [`FileSystemRef`].
/// For local files, pass `None` and a local filesystem will be created automatically.
///
/// # Examples
///
/// ```ignore
/// // Local files — filesystem is auto-created:
/// let ds = MultiFileDataSource::new(session)
///     .with_glob("/data/warehouse/*.vortex", None)
///     .build()
///     .await?;
///
/// // S3 — caller provides the filesystem:
/// let ds = MultiFileDataSource::new(session)
///     .with_glob("prefix/*.vortex", Some(s3_fs))
///     .build()
///     .await?;
///
/// // Mixed filesystems — multiple globs with different filesystems:
/// let ds = MultiFileDataSource::new(session)
///     .with_glob("bucket-a/*.vortex", Some(s3_fs.clone()))
///     .with_glob("bucket-b/*.vortex", Some(s3_fs))
///     .with_glob("gcs-bucket/*.vortex", Some(gcs_fs))
///     .build()
///     .await?;
/// ```
pub struct MultiFileDataSource {
    session: VortexSession,
    /// List of (glob, optional filesystem) pairs to resolve.
    /// When the filesystem is None, a local filesystem will be created in build().
    glob_sources: Vec<(String, Option<FileSystemRef>)>,
    open_options_fn: Arc<dyn Fn(VortexOpenOptions) -> VortexOpenOptions + Send + Sync>,
}

/// In-flight glob resolutions in [`MultiFileDataSource::build`]. Callers like the JNI data
/// source add one exact path per glob source, where each resolution is a single remote
/// metadata lookup; resolving them concurrently avoids one round trip of latency per file.
const GLOB_RESOLUTION_CONCURRENCY: usize = 16;

impl MultiFileDataSource {
    /// Create a new [`MultiFileDataSource`] builder.
    pub fn new(session: VortexSession) -> Self {
        Self {
            session,
            glob_sources: Vec::new(),
            open_options_fn: Arc::new(|opts| opts),
        }
    }

    /// Add a path glob for file discovery.
    ///
    /// The glob path should be relative to the filesystem's base URL. Pass `None` for the
    /// filesystem to use the local filesystem (auto-created in [`Self::build`]).
    ///
    /// Relative paths are resolved against the process working directory.
    pub fn with_glob(mut self, glob: impl Into<String>, fs: Option<FileSystemRef>) -> Self {
        let glob = glob.into();
        let glob = if fs.is_none() && std::path::Path::new(&glob).is_relative() {
            std::env::current_dir()
                .map(|cwd| cwd.join(&glob).to_string_lossy().into_owned())
                .unwrap_or(glob)
                .trim_start_matches('/')
                .to_string()
        } else {
            glob.trim_start_matches('/').to_string()
        };
        self.glob_sources.push((glob, fs));
        self
    }

    /// Customize [`VortexOpenOptions`] applied to each file.
    ///
    /// Use this to configure segment caches, metrics registries, or other per-file options.
    pub fn with_open_options(
        mut self,
        f: impl Fn(VortexOpenOptions) -> VortexOpenOptions + Send + Sync + 'static,
    ) -> Self {
        self.open_options_fn = Arc::new(f);
        self
    }

    /// Build the [`DataSource`].
    ///
    /// Discovers files via glob, opens the first file eagerly to determine the schema,
    /// and creates lazy factories for the remaining files.
    pub async fn build(self) -> VortexResult<MultiLayoutDataSource> {
        if self.glob_sources.is_empty() {
            vortex_bail!("MultiFileDataSource requires at least one glob pattern");
        }

        // Create local filesystem lazily if needed (only if any glob lacks a filesystem).
        let local_fs: Option<FileSystemRef> = self
            .glob_sources
            .iter()
            .any(|(_, fs)| fs.is_none())
            .then(|| create_local_filesystem(&self.session))
            .transpose()?;

        let globs: Vec<String> = self.glob_sources.iter().map(|(g, _)| g.clone()).collect();

        // Resolve glob sources concurrently while preserving their order, since the order
        // determines partition indices and which file is opened eagerly for the schema.
        let resolved: Vec<Vec<(FileListing, FileSystemRef)>> =
            stream::iter(self.glob_sources.into_iter().map(|(glob, maybe_fs)| {
                // Use the provided filesystem, or fall back to the local filesystem.
                // We know local_fs is Some when maybe_fs is None (by construction above).
                let fs = maybe_fs
                    .or_else(|| local_fs.as_ref().map(Arc::clone))
                    .unwrap_or_else(|| {
                        unreachable!("local_fs is set when any glob lacks a filesystem")
                    });
                async move {
                    let files: Vec<FileListing> = fs.glob(&glob)?.try_collect().await?;
                    Ok::<_, VortexError>(
                        files
                            .into_iter()
                            .map(|file| (file, Arc::clone(&fs)))
                            .collect(),
                    )
                }
            }))
            .buffered(GLOB_RESOLUTION_CONCURRENCY)
            .try_collect()
            .await?;
        let all_files: Vec<(FileListing, FileSystemRef)> = resolved.into_iter().flatten().collect();

        if all_files.is_empty() {
            vortex_bail!("No files matched the glob pattern(s): {:?}", globs);
        }

        let file_count = all_files.len();
        debug!(file_count, glob = ?globs, "discovered files");

        // Open first file eagerly for dtype.
        let (first_file_listing, first_fs) = &all_files[0];
        let open_fn = self.open_options_fn.as_ref();
        let first_file = open_listed_file(
            first_fs.as_ref(),
            first_file_listing,
            &self.session,
            open_fn,
        )
        .await?;
        let first_reader = first_file.layout_reader()?;

        let byte_sizes = std::iter::once(first_file.opened_size)
            .chain(all_files[1..].iter().map(|(file, fs)| fs.known_size(file)))
            .collect();

        let factories: Vec<Arc<dyn LayoutReaderFactory>> = all_files[1..]
            .iter()
            .map(|(file, fs)| {
                Arc::new(VortexFileReaderFactory {
                    fs: Arc::clone(fs),
                    file: file.clone(),
                    session: self.session.clone(),
                    open_options_fn: Arc::clone(&self.open_options_fn),
                }) as Arc<dyn LayoutReaderFactory>
            })
            .collect();

        let inner = MultiLayoutDataSource::new_with_first(
            first_reader,
            factories,
            byte_sizes,
            &self.session,
        );

        debug!(file_count, dtype = %inner.dtype(), "built MultiFileDataSource");

        Ok(inner)
    }
}

/// Creates a local filesystem backed by `object_store::local::LocalFileSystem`.
// TODO(ngates): create a native file system without an object_store dependency.
//  Turns out it's not a trivial change because we have always used object_store with its own
//  coalescing and concurrency configs, so we need to re-tune for local disk.
#[cfg(feature = "object_store")]
fn create_local_filesystem(session: &VortexSession) -> VortexResult<FileSystemRef> {
    use vortex_io::object_store::ObjectStoreFileSystem;
    use vortex_io::session::RuntimeSessionExt;

    let store = Arc::new(object_store::local::LocalFileSystem::default());
    let fs: FileSystemRef = Arc::new(ObjectStoreFileSystem::new(store, session.handle()));
    Ok(fs)
}

#[cfg(not(feature = "object_store"))]
fn create_local_filesystem(_session: &VortexSession) -> VortexResult<FileSystemRef> {
    vortex_bail!(
        "The 'object_store' feature is required for automatic local filesystem creation. \
             Either enable the feature or provide a filesystem via .with_filesystem()."
    );
}

/// Open a listed file, honoring its storage version and sharing footer tables within the session.
pub async fn open_listed_file(
    fs: &dyn FileSystem,
    file: &FileListing,
    session: &VortexSession,
    open_options_fn: &(dyn Fn(VortexOpenOptions) -> VortexOpenOptions + Send + Sync),
) -> VortexResult<VortexFile> {
    tracing::trace!(path = %file.path, "opening vortex file");

    let source = fs.open_listing(file).await?;
    let cache_key = file.version.as_ref().and_then(|_| fs.cache_key(file));
    open_cached_with_version(
        session,
        source,
        fs.known_size(file),
        None,
        cache_key.as_ref().zip(file.version.as_ref()),
        open_options_fn,
    )
    .await
}

/// Open the current object at a literal path, returning the metadata observed for this open.
#[cfg(feature = "object_store")]
pub async fn open_current_object(
    fs: &vortex_io::object_store::ObjectStoreFileSystem,
    path: &str,
    session: &VortexSession,
    open_options_fn: &(dyn Fn(VortexOpenOptions) -> VortexOpenOptions + Send + Sync),
) -> VortexResult<(VortexFile, FileListing)> {
    let (file, source) = fs.open_current(path).await?;
    let key = file.version.as_ref().and_then(|_| fs.cache_key(&file));
    let opened = open_cached_with_version(
        session,
        Arc::new(source),
        file.size,
        None,
        key.as_ref().zip(file.version.as_ref()),
        open_options_fn,
    )
    .await?;
    Ok((opened, file))
}

/// Open a Vortex file, validating the serialized footer before reusing its segment tables.
///
/// "key" is the optional cache key provided by user. If it's not found,
/// source.uri() is probed. If there's no uri(), this function errors.
///
/// Use [`open_listed_file`] when a strong file version is available to skip footer I/O.
pub async fn open_cached(
    session: &VortexSession,
    key: Option<&str>,
    source: Arc<dyn VortexReadAt>,
    file_size: Option<u64>,
    open_options_fn: &(dyn Fn(VortexOpenOptions) -> VortexOpenOptions + Send + Sync),
) -> VortexResult<VortexFile> {
    if key.is_none() && source.uri().is_none() {
        vortex_bail!("Missing cache key");
    }
    open_cached_with_version(session, source, file_size, key, None, open_options_fn).await
}

/// Open a Vortex file, reusing its session-cached footer only for the same file version.
///
/// Supply a storage-qualified key and a version pinned by the reader to skip footer I/O on a hit.
/// Otherwise the opener validates the serialized footer against the bytes of the current source.
async fn open_cached_with_version(
    session: &VortexSession,
    source: Arc<dyn VortexReadAt>,
    file_size: Option<u64>,
    path: Option<&str>,
    versioned_key: Option<VersionedFile<'_>>,
    open_options_fn: &(dyn Fn(VortexOpenOptions) -> VortexOpenOptions + Send + Sync),
) -> VortexResult<VortexFile> {
    let mut options = open_options_fn(session.open_options());
    if let Some(size) = file_size {
        options = options.with_file_size(size);
    }
    if !options.can_share_footer() || cfg!(target_arch = "wasm32") {
        return options.open(source).await;
    }

    let session = options.session();
    if let Some((key, version)) = versioned_key
        && let Some(footer) = session.multi_file().get_footer(key, version, session)?
    {
        return options.with_footer(footer).open(source).await;
    }

    options
        .with_footer_cache()
        .open_read_with_key(source, path, versioned_key)
        .await
}

/// A [`LayoutReaderFactory`] that lazily opens a single Vortex file and returns its layout reader.
struct VortexFileReaderFactory {
    fs: FileSystemRef,
    file: FileListing,
    session: VortexSession,
    open_options_fn: Arc<dyn Fn(VortexOpenOptions) -> VortexOpenOptions + Send + Sync>,
}

#[async_trait]
impl LayoutReaderFactory for VortexFileReaderFactory {
    async fn open(&self) -> VortexResult<Option<LayoutReaderRef>> {
        let file = open_listed_file(
            self.fs.as_ref(),
            &self.file,
            &self.session,
            self.open_options_fn.as_ref(),
        )
        .await?;

        Ok(Some(file.layout_reader()?))
    }
}

#[cfg(test)]
mod tests {
    use std::any::Any;
    use std::fmt;
    use std::ops::Range;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use futures::future::BoxFuture;
    use rstest::rstest;
    use vortex_array::IntoArray;
    use vortex_array::arrays::StructArray;
    use vortex_array::buffer::BufferHandle;
    use vortex_array::dtype::Nullability;
    use vortex_array::stats::Precision;
    use vortex_buffer::Alignment;
    use vortex_buffer::ByteBuffer;
    use vortex_buffer::ByteBufferMut;
    use vortex_buffer::buffer;
    use vortex_expr::Expression;
    use vortex_expr::pack;
    use vortex_io::VortexReadAt;
    use vortex_io::session::RuntimeSession;
    use vortex_layout::LayoutBuildContext;
    use vortex_layout::LayoutDeserialization;
    use vortex_layout::LayoutId;
    use vortex_layout::LayoutPlugin;
    use vortex_layout::LayoutPluginRef;
    use vortex_layout::LayoutRef;
    use vortex_layout::session::LayoutSession;
    use vortex_layout::session::LayoutSessionExt;
    use vortex_scan::ScanRequest;
    use vortex_session::VortexSession;

    use super::*;
    use crate::WriteOptionsSessionExt;

    async fn cached_file_fixture() -> VortexResult<(VortexSession, ByteBuffer)> {
        let session = VortexSession::empty()
            .with::<RuntimeSession>()
            .with::<LayoutSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);
        let mut data = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut data, buffer![11u32, 12].into_array().to_array_stream())
            .await?;
        Ok((session, data.freeze()))
    }

    #[tokio::test]
    async fn rejected_footer_is_not_published_by_version() -> VortexResult<()> {
        let (session, bytes) = cached_file_fixture().await?;
        let file = session.open_options().open_buffer(bytes.clone())?;
        let segment = file.footer().segment_map()[0];
        let mut spec = segment.offset.to_le_bytes().to_vec();
        spec.extend(segment.length.to_le_bytes());
        let mut bytes = bytes.to_vec();
        let offset = bytes
            .windows(spec.len())
            .rposition(|s| s == spec)
            .expect("segment in footer")
            + size_of::<u64>();
        bytes[offset..offset + size_of::<u32>()].copy_from_slice(&u32::MAX.to_le_bytes());
        let source: Arc<dyn VortexReadAt> = Arc::new(ByteBuffer::from(bytes));
        let key = FileCacheKey::new("file");
        let version = FileVersion::new("v1");
        for _ in 0..2 {
            let opened = open_cached_with_version(
                &session,
                Arc::clone(&source),
                None,
                None,
                Some((&key, &version)),
                &|opts| opts,
            )
            .await;
            assert!(
                opened
                    .err()
                    .is_some_and(|e| e.to_string().contains("past the end")
                        || e.to_string().contains("out of bounds"))
            );
        }
        assert!(
            session
                .multi_file()
                .get_footer(&key, &version, &session)?
                .is_none()
        );
        Ok(())
    }

    #[tokio::test]
    async fn cached_layout_is_released_with_the_session() -> VortexResult<()> {
        let (session, data) = cached_file_fixture().await?;
        let mut roots = Vec::new();
        for cached in [false, true] {
            let opts = session.open_options();
            let opts = if cached {
                opts.with_footer_cache()
            } else {
                opts
            };
            let file = opts.open(Arc::new(data.clone())).await?;
            roots.push(Arc::downgrade(file.footer().layout()));
        }
        drop(session);
        assert!(
            roots[0].upgrade().is_none(),
            "uncached root outlived its session"
        );
        assert!(
            roots[1].upgrade().is_none(),
            "cached root outlived its session"
        );
        Ok(())
    }

    #[derive(Debug)]
    struct Alias(LayoutId, LayoutPluginRef);
    impl LayoutPlugin for Alias {
        fn as_any(&self) -> &dyn Any {
            self
        }
        fn id(&self) -> LayoutId {
            self.0
        }
        fn deserialize(
            &self,
            mut parts: LayoutDeserialization<'_>,
            ctx: &LayoutBuildContext<'_>,
        ) -> VortexResult<LayoutRef> {
            parts.serialized_id = self.1.id();
            self.1.deserialize(parts, ctx)
        }
    }

    async fn file_with_aliased_root() -> VortexResult<(VortexSession, ByteBuffer, Alias)> {
        let (session, data) = cached_file_fixture().await?;
        let known = session.open_options().open(Arc::new(data.clone())).await?;
        let root = known.footer().layout().encoding_id();
        let plugin = session
            .layouts()
            .registry()
            .get(&root)
            .expect("registered builtin");
        let alias = root.as_str().replacen("vortex", "custom", 1);
        assert_ne!(alias, root.as_str());
        let mut data = data.as_slice().to_vec();
        let pos = data
            .windows(root.as_str().len())
            .rposition(|name| name == root.as_str().as_bytes())
            .expect("root layout spec");
        data[pos..pos + alias.len()].copy_from_slice(alias.as_bytes());
        #[expect(clippy::disallowed_methods, reason = "the alias comes from the file")]
        let alias = Alias(LayoutId::new(&alias), plugin);
        Ok((session, ByteBuffer::from(data), alias))
    }

    #[tokio::test]
    async fn version_hit_uses_the_open_options_session() -> VortexResult<()> {
        let (session, bytes, alias) = file_with_aliased_root().await?;
        session
            .layouts()
            .register(LayoutPluginRef::new_arc(Arc::new(alias)));
        let other = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>();
        crate::register_default_encodings(&other);
        let fs = MetadataFileSystem { bytes };
        let listing = fs.head("metadata.vortex").await?.expect("file exists");
        for warm in [false, true] {
            if warm {
                open_listed_file(&fs, &listing, &session, &|opts| opts)
                    .await?
                    .layout_reader()?;
            }
            let result = open_listed_file(&fs, &listing, &session, &|_| other.open_options()).await;
            assert!(
                result
                    .err()
                    .is_some_and(|err| err.to_string().contains("Invalid encoding ID"))
            );
        }
        Ok(())
    }

    #[rstest]
    #[case::by_contents(false)]
    #[case::by_version(true)]
    #[tokio::test]
    async fn reopened_file_uses_the_newly_registered_root_plugin(
        #[case] versioned: bool,
    ) -> VortexResult<()> {
        let (session, data, alias) = file_with_aliased_root().await?;
        session.allow_unknown();
        let version = FileVersion::new("v1");
        let key = FileCacheKey::new("plugin.vortex");
        let open = || {
            open_cached_with_version(
                &session,
                Arc::new(data.clone()),
                Some(data.len() as u64),
                None,
                versioned.then_some((&key, &version)),
                &|options| options,
            )
        };
        let placeholder = open().await?;
        assert!(placeholder.layout_reader().is_err());
        let alias = Arc::new(alias);
        let session_plugin = Arc::downgrade(&alias);
        session.layouts().register(LayoutPluginRef::new_arc(alias));
        let fresh = session.open_options().open(Arc::new(data.clone())).await?;
        fresh.layout_reader()?;
        let cached = open().await?;
        cached.layout_reader()?;
        drop((placeholder, fresh, cached, session));
        assert!(session_plugin.upgrade().is_none());
        Ok(())
    }

    #[derive(Clone)]
    struct CountingReadAt {
        bytes: ByteBuffer,
        reads: Arc<AtomicUsize>,
    }

    impl VortexReadAt for CountingReadAt {
        fn concurrency(&self) -> usize {
            1
        }

        fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
            self.bytes.size()
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: Alignment,
        ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.bytes.read_at(offset, length, alignment)
        }
    }

    struct MetadataFileSystem {
        bytes: ByteBuffer,
    }

    impl fmt::Debug for MetadataFileSystem {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("MetadataFileSystem").finish()
        }
    }

    #[async_trait]
    impl FileSystem for MetadataFileSystem {
        fn list(&self, _prefix: &str) -> stream::BoxStream<'_, VortexResult<FileListing>> {
            stream::empty().boxed()
        }

        async fn head(&self, path: &str) -> VortexResult<Option<FileListing>> {
            Ok((path == "metadata.vortex").then_some(FileListing {
                path: path.to_string(),
                size: Some(self.bytes.len() as u64),
                version: Some(FileVersion::new("metadata-v1")),
            }))
        }

        async fn open_read(&self, _path: &str) -> VortexResult<Arc<dyn VortexReadAt>> {
            Ok(Arc::new(self.bytes.clone()))
        }

        async fn open_listing(&self, file: &FileListing) -> VortexResult<Arc<dyn VortexReadAt>> {
            self.open_read(&file.path).await
        }

        fn cache_key(&self, file: &FileListing) -> Option<FileCacheKey> {
            Some(FileCacheKey::new(format!("metadata:{}", file.path)))
        }

        async fn delete(&self, _path: &str) -> VortexResult<()> {
            Ok(())
        }
    }

    async fn assert_cached_footer_metadata_order(default_first: bool) -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);

        let expected = ByteBuffer::copy_from(b"cached metadata");
        let mut output = ByteBufferMut::empty();
        session
            .write_options()
            .with_metadata_segment("key", expected.clone())
            .write(&mut output, buffer![1u32].into_array().to_array_stream())
            .await?;
        let fs: FileSystemRef = Arc::new(MetadataFileSystem {
            bytes: ByteBuffer::from(output),
        });
        let listing = FileListing {
            path: "metadata.vortex".to_string(),
            size: None,
            version: Some(FileVersion::new("metadata-v1")),
        };
        let default_options = |options: VortexOpenOptions| options;
        let metadata_options = |options: VortexOpenOptions| options.include_metadata();

        if default_first {
            let default =
                open_listed_file(fs.as_ref(), &listing, &session, &default_options).await?;
            assert!(default.metadata_segment("key").is_none());
            let included =
                open_listed_file(fs.as_ref(), &listing, &session, &metadata_options).await?;
            assert_eq!(
                included.metadata_segment("key").map(ByteBuffer::as_slice),
                Some(expected.as_slice())
            );
        } else {
            let included =
                open_listed_file(fs.as_ref(), &listing, &session, &metadata_options).await?;
            assert_eq!(
                included.metadata_segment("key").map(ByteBuffer::as_slice),
                Some(expected.as_slice())
            );
            let default =
                open_listed_file(fs.as_ref(), &listing, &session, &default_options).await?;
            assert!(default.metadata_segment("key").is_none());
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_cached_footer_default_then_metadata_is_order_independent() -> VortexResult<()> {
        assert_cached_footer_metadata_order(true).await
    }

    #[tokio::test]
    async fn test_cached_footer_metadata_then_default_is_order_independent() -> VortexResult<()> {
        assert_cached_footer_metadata_order(false).await
    }

    #[tokio::test]
    async fn test_open_cached_reuses_only_matching_file_version() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);

        let mut before = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut before, buffer![1u32].into_array().to_array_stream())
            .await?;
        let before = ByteBuffer::from(before);
        let reads = Arc::new(AtomicUsize::new(0));
        let source = Arc::new(CountingReadAt {
            bytes: before.clone(),
            reads: Arc::clone(&reads),
        }) as Arc<dyn VortexReadAt>;
        let version = FileVersion::new("version-1");
        let key = FileCacheKey::new("versioned.vortex");
        let file = open_cached_with_version(
            &session,
            Arc::clone(&source),
            Some(before.len() as u64),
            None,
            Some((&key, &version)),
            &|options| options,
        )
        .await?;
        assert_eq!(file.row_count(), 1);
        let first_reads = reads.load(Ordering::SeqCst);
        assert!(first_reads > 0);

        let file = open_cached_with_version(
            &session,
            source,
            Some(before.len() as u64),
            None,
            Some((&key, &version)),
            &|options| options,
        )
        .await?;
        assert_eq!(file.row_count(), 1);
        assert_eq!(reads.load(Ordering::SeqCst), first_reads);

        let mut after = ByteBufferMut::empty();
        session
            .write_options()
            .write(
                &mut after,
                buffer![2u32, 3u32].into_array().to_array_stream(),
            )
            .await?;
        let after = ByteBuffer::from(after);
        let file = open_cached_with_version(
            &session,
            Arc::new(after.clone()),
            Some(after.len() as u64),
            None,
            Some((&key, &FileVersion::new("version-2"))),
            &|options| options,
        )
        .await?;
        assert_eq!(file.row_count(), 2);
        Ok(())
    }

    #[tokio::test]
    async fn wide_footer_reopens_in_one_read_and_rejects_a_changed_schema() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);
        let name = "a".repeat(70_000);
        let array = StructArray::from_fields(&[(&name, buffer![1u32].into_array())])?.into_array();
        let mut output = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut output, array.to_array_stream())
            .await?;
        let bytes = output.freeze();
        let mut replacement = bytes.as_slice().to_vec();
        let at = replacement
            .windows(16)
            .position(|chunk| chunk == b"aaaaaaaaaaaaaaaa")
            .expect("embedded field name");
        assert!(at < bytes.len() - crate::open::INITIAL_READ_SIZE);
        replacement[at] = b'b';
        let replacement = ByteBuffer::from(replacement);
        let reads = Arc::new(AtomicUsize::default());
        let open = |bytes: ByteBuffer| {
            open_cached(
                &session,
                Some("wide.vortex"),
                Arc::new(CountingReadAt {
                    bytes,
                    reads: Arc::clone(&reads),
                }),
                None,
                &|opts| opts,
            )
        };
        let cold = open(bytes.clone()).await?;
        assert_eq!(reads.swap(0, Ordering::SeqCst), 2);
        let warm = open(bytes.clone()).await?;
        assert_eq!(reads.swap(0, Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(
            cold.footer().segment_map(),
            warm.footer().segment_map()
        ));
        let rewritten = open(replacement).await?;
        assert_eq!(reads.swap(0, Ordering::SeqCst), 1);
        assert!(
            rewritten
                .dtype()
                .as_struct_fields()
                .find(format!("b{}", &name[1..]))
                .is_some()
        );
        let restored = open(bytes).await?;
        assert_eq!(reads.load(Ordering::SeqCst), 1);
        assert!(Arc::ptr_eq(
            restored.footer().segment_map(),
            cold.footer().segment_map()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn external_dtype_does_not_populate_shared_footer() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);
        let values = buffer![1u32].into_array();
        let dtype = values.dtype().clone();
        let mut output = ByteBufferMut::empty();
        session
            .write_options()
            .exclude_dtype()
            .write(&mut output, values.to_array_stream())
            .await?;
        let source: Arc<dyn VortexReadAt> = Arc::new(ByteBuffer::from(output));
        let version = FileVersion::new("v1");
        let key = FileCacheKey::new("schema");
        let file = open_cached_with_version(
            &session,
            Arc::clone(&source),
            None,
            None,
            Some((&key, &version)),
            &|opts| opts.with_dtype(dtype.clone()),
        )
        .await?;
        assert_eq!(file.dtype(), &dtype);
        let result = open_cached_with_version(
            &session,
            source,
            None,
            None,
            Some((&key, &version)),
            &|opts| opts,
        )
        .await;
        assert!(
            result
                .err()
                .is_some_and(|e| e.to_string().contains("doesn't embed a DType"))
        );
        Ok(())
    }

    #[derive(Clone)]
    struct UriReadAt {
        bytes: ByteBuffer,
        uri: Arc<str>,
    }

    impl VortexReadAt for UriReadAt {
        fn concurrency(&self) -> usize {
            1
        }

        fn uri(&self) -> Option<&Arc<str>> {
            Some(&self.uri)
        }

        fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
            Box::pin(async { vortex_bail!("range-only source has no length lookup") })
        }

        fn read_at(
            &self,
            offset: u64,
            length: usize,
            alignment: Alignment,
        ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
            self.bytes.read_at(offset, length, alignment)
        }
    }

    struct UnkeyedFileSystem {
        bytes: ByteBuffer,
        expose_uri: bool,
    }

    impl fmt::Debug for UnkeyedFileSystem {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("UnkeyedFileSystem").finish()
        }
    }

    #[async_trait]
    impl FileSystem for UnkeyedFileSystem {
        fn list(&self, _prefix: &str) -> stream::BoxStream<'_, VortexResult<FileListing>> {
            stream::empty().boxed()
        }

        async fn head(&self, path: &str) -> VortexResult<Option<FileListing>> {
            if path == "catalog.vortex" {
                return Ok(Some(FileListing {
                    path: path.to_owned(),
                    size: None,
                    version: None,
                }));
            }
            if path == "anonymous.vortex" {
                return Ok(Some(FileListing {
                    path: path.to_owned(),
                    size: Some(1),
                    version: None,
                }));
            }
            Ok((path == "shared.vortex").then_some(FileListing {
                path: path.to_string(),
                size: Some(self.bytes.len() as u64),
                version: Some(FileVersion::new("shared-version")),
            }))
        }

        async fn open_read(&self, path: &str) -> VortexResult<Arc<dyn VortexReadAt>> {
            let source: Arc<dyn VortexReadAt> = if self.expose_uri {
                Arc::new(UriReadAt {
                    bytes: self.bytes.clone(),
                    uri: Arc::from(path),
                })
            } else {
                Arc::new(self.bytes.clone())
            };
            Ok(source)
        }

        async fn open_listing(&self, file: &FileListing) -> VortexResult<Arc<dyn VortexReadAt>> {
            self.open_read(&file.path).await
        }

        async fn delete(&self, _path: &str) -> VortexResult<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn distinct_version_keys_share_tables_after_reading_matching_bytes() -> VortexResult<()> {
        let (session, bytes) = cached_file_fixture().await?;
        let first_key = FileCacheKey::new("store-a:file");
        let second_key = FileCacheKey::new("store-b:file");
        let version = FileVersion::new("v1");
        let open = |key| {
            open_cached_with_version(
                &session,
                Arc::new(bytes.clone()),
                Some(bytes.len() as u64),
                None,
                Some((key, &version)),
                &|options| options,
            )
        };
        let first = open(&first_key).await?;
        let second = open(&second_key).await?;
        assert!(Arc::ptr_eq(
            first.footer().segment_map(),
            second.footer().segment_map()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn equivalent_filesystems_share_the_segment_table() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);
        let mut output = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut output, buffer![1u32].into_array().to_array_stream())
            .await?;
        let bytes = ByteBuffer::from(output);
        let filesystem = || -> FileSystemRef {
            Arc::new(UnkeyedFileSystem {
                bytes: bytes.clone(),
                expose_uri: false,
            })
        };
        let first = filesystem();
        let second = filesystem();
        let listing = first.head("shared.vortex").await?.expect("listed file");
        let options = |options: VortexOpenOptions| options;
        let a = open_listed_file(first.as_ref(), &listing, &session, &options).await?;
        let b = open_listed_file(second.as_ref(), &listing, &session, &options).await?;
        assert!(Arc::ptr_eq(
            a.footer().segment_map(),
            b.footer().segment_map()
        ));
        Ok(())
    }

    #[tokio::test]
    async fn test_versioned_open_without_cache_key_never_uses_relative_uri() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);

        let mut out_a = ByteBufferMut::empty();
        session
            .write_options()
            .with_metadata_segment("k", ByteBuffer::copy_from(b"bucket-a"))
            .write(&mut out_a, buffer![1u32].into_array().to_array_stream())
            .await?;
        let mut out_b = ByteBufferMut::empty();
        session
            .write_options()
            .with_metadata_segment("k", ByteBuffer::copy_from(b"bucket-b"))
            .write(&mut out_b, buffer![2u32].into_array().to_array_stream())
            .await?;
        let size = out_a.len() as u64;
        assert_eq!(size, out_b.len() as u64);

        let fs_a: FileSystemRef = Arc::new(UnkeyedFileSystem {
            bytes: ByteBuffer::from(out_a),
            expose_uri: true,
        });
        let fs_b: FileSystemRef = Arc::new(UnkeyedFileSystem {
            bytes: ByteBuffer::from(out_b),
            expose_uri: true,
        });
        let listing = FileListing {
            path: "shared.vortex".to_string(),
            size: Some(size),
            version: Some(FileVersion::new("shared-version")),
        };
        let include = |options: VortexOpenOptions| options.include_metadata();

        let file_a = open_listed_file(fs_a.as_ref(), &listing, &session, &include).await?;
        let file_b = open_listed_file(fs_b.as_ref(), &listing, &session, &include).await?;

        assert_eq!(
            file_a.metadata_segment("k").map(ByteBuffer::as_slice),
            Some(b"bucket-a".as_slice())
        );
        assert_eq!(
            file_b.metadata_segment("k").map(ByteBuffer::as_slice),
            Some(b"bucket-b".as_slice())
        );
        Ok(())
    }

    #[tokio::test]
    async fn test_unversioned_open_without_uri_uses_listing_path() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);

        let mut output = ByteBufferMut::empty();
        session
            .write_options()
            .write(&mut output, buffer![1u32].into_array().to_array_stream())
            .await?;
        let actual_size = output.len() as u64;
        let fs: FileSystemRef = Arc::new(UnkeyedFileSystem {
            bytes: ByteBuffer::from(output),
            expose_uri: false,
        });
        let listing = FileListing {
            path: "anonymous.vortex".to_string(),
            // This listing predates a different-size replacement at the same path.
            size: Some(1),
            version: None,
        };

        let file = open_listed_file(fs.as_ref(), &listing, &session, &|options| options).await?;
        assert_eq!(file.row_count(), 1);
        let source = MultiFileDataSource::new(session)
            .with_glob("anonymous.vortex", Some(fs))
            .build()
            .await?;
        assert_eq!(source.byte_size(), Precision::exact(actual_size));
        Ok(())
    }

    #[tokio::test]
    async fn range_only_source_accepts_catalog_size_or_footer() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);
        let mut output = ByteBufferMut::empty();
        let summary = session
            .write_options()
            .write(&mut output, buffer![1u32].into_array().to_array_stream())
            .await?;
        let len = output.len() as u64;
        let footer = summary.footer().clone();
        let fs: FileSystemRef = Arc::new(UnkeyedFileSystem {
            bytes: output.into(),
            expose_uri: true,
        });
        let source = MultiFileDataSource::new(session.clone())
            .with_glob("catalog.vortex", Some(Arc::clone(&fs)))
            .with_open_options(move |opts| opts.with_file_size(len))
            .build()
            .await?;
        assert_eq!(source.byte_size(), Precision::exact(len));
        let source = MultiFileDataSource::new(session)
            .with_glob("catalog.vortex", Some(fs))
            .with_open_options(move |opts| opts.with_footer(footer.clone()))
            .build()
            .await?;
        assert_eq!(source.byte_size(), Precision::Absent);
        assert_eq!(source.row_count(), Precision::exact(1u64));
        Ok(())
    }

    struct TwoFileSystem {
        a: ByteBuffer,
        b: ByteBuffer,
    }

    impl fmt::Debug for TwoFileSystem {
        fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
            f.debug_struct("TwoFileSystem").finish()
        }
    }

    #[async_trait]
    impl FileSystem for TwoFileSystem {
        fn list(&self, _prefix: &str) -> stream::BoxStream<'_, VortexResult<FileListing>> {
            stream::empty().boxed()
        }

        async fn head(&self, path: &str) -> VortexResult<Option<FileListing>> {
            let size = match path {
                "a.vortex" => self.a.len(),
                "b.vortex" => self.b.len(),
                _ => return Ok(None),
            };
            Ok(Some(FileListing {
                path: path.to_string(),
                size: Some(size as u64),
                version: Some(FileVersion::new(format!("{path}-v1"))),
            }))
        }

        async fn open_read(&self, path: &str) -> VortexResult<Arc<dyn VortexReadAt>> {
            let bytes = match path {
                "b.vortex" => self.b.clone(),
                _ => self.a.clone(),
            };
            Ok(Arc::new(bytes))
        }

        async fn open_listing(&self, file: &FileListing) -> VortexResult<Arc<dyn VortexReadAt>> {
            self.open_read(&file.path).await
        }

        fn cache_key(&self, file: &FileListing) -> Option<FileCacheKey> {
            Some(FileCacheKey::new(format!("two-file:{}", file.path)))
        }

        async fn delete(&self, _path: &str) -> VortexResult<()> {
            Ok(())
        }
    }

    // Distinct files carry distinct metadata; opening both through the multi-file
    // cache must not let one file's metadata leak into another (URI isolation).
    #[tokio::test]
    async fn test_multi_file_metadata_isolated_per_uri() -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);

        let mut out_a = ByteBufferMut::empty();
        session
            .write_options()
            .with_metadata_segment("k", ByteBuffer::copy_from(b"file-a"))
            .write(&mut out_a, buffer![1u32].into_array().to_array_stream())
            .await?;
        let mut out_b = ByteBufferMut::empty();
        session
            .write_options()
            .with_metadata_segment("k", ByteBuffer::copy_from(b"file-b"))
            .write(&mut out_b, buffer![2u32].into_array().to_array_stream())
            .await?;

        let fs: FileSystemRef = Arc::new(TwoFileSystem {
            a: ByteBuffer::from(out_a),
            b: ByteBuffer::from(out_b),
        });
        let include = |options: VortexOpenOptions| options.include_metadata();

        let a_listing = FileListing {
            path: "a.vortex".to_string(),
            size: None,
            version: Some(FileVersion::new("a.vortex-v1")),
        };
        let b_listing = FileListing {
            path: "b.vortex".to_string(),
            size: None,
            version: Some(FileVersion::new("b.vortex-v1")),
        };
        let fa = open_listed_file(fs.as_ref(), &a_listing, &session, &include).await?;
        let fb = open_listed_file(fs.as_ref(), &b_listing, &session, &include).await?;

        assert_eq!(
            fa.metadata_segment("k").map(ByteBuffer::as_slice),
            Some(b"file-a".as_slice())
        );
        assert_eq!(
            fb.metadata_segment("k").map(ByteBuffer::as_slice),
            Some(b"file-b".as_slice())
        );
        Ok(())
    }

    #[rstest]
    #[case::within_bounds(2..3, 1)]
    #[case::past_end(2..5, 1)]
    #[case::entirely_past_end(7..9, 0)]
    #[tokio::test]
    async fn multi_layout_row_range_clamps_to_file_bounds(
        #[case] row_range: Range<u64>,
        #[case] expected_rows: u64,
        #[values(false, true)] empty_projection: bool,
    ) -> VortexResult<()> {
        let session = VortexSession::empty()
            .with::<LayoutSession>()
            .with::<RuntimeSession>()
            .with::<MultiFileSession>();
        crate::register_default_encodings(&session);
        crate::enable_all_registered_array_encodings(&session);

        let mut bytes = ByteBufferMut::empty();
        session
            .write_options()
            .write(
                &mut bytes,
                buffer![7u32, 8, 9].into_array().to_array_stream(),
            )
            .await?;
        let file = session
            .open_options()
            .open(Arc::new(ByteBuffer::from(bytes)))
            .await?;

        let source =
            MultiLayoutDataSource::new_with_first(file.layout_reader()?, vec![], vec![], &session);
        let mut request = ScanRequest {
            row_range: Some(row_range),
            ..Default::default()
        };
        if empty_projection {
            request.projection = pack(
                std::iter::empty::<(&str, Expression)>(),
                Nullability::NonNullable,
            );
        }

        let scan = source.scan(request).await?;
        let mut partitions = scan.partitions().try_collect::<Vec<_>>().await?;
        assert_eq!(partitions.len(), 1);
        let partition = partitions.pop().expect("one partition");
        assert_eq!(partition.row_count(), Precision::exact(expected_rows));

        let actual_rows = partition
            .execute()?
            .try_fold(
                0u64,
                |sum, chunk| async move { Ok(sum + chunk.len() as u64) },
            )
            .await?;
        assert_eq!(actual_rows, expected_rows);
        Ok(())
    }
}
