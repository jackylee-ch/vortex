// SPDX-License-Identifier: Apache-2.0
// SPDX-FileCopyrightText: Copyright the Vortex contributors

use std::io;
use std::sync::Arc;
use std::sync::OnceLock;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use futures::FutureExt;
use futures::SinkExt;
use futures::StreamExt;
use futures::channel::mpsc;
use futures::future::BoxFuture;
use futures::stream;
use object_store::GetOptions;
use object_store::GetRange;
use object_store::GetResult;
use object_store::GetResultPayload;
use object_store::ObjectMeta;
use object_store::ObjectStore;
use object_store::path::Path as ObjectPath;
use vortex_array::buffer::BufferHandle;
use vortex_array::memory::BufferAllocatorRef;
use vortex_buffer::Alignment;
use vortex_error::VortexResult;
use vortex_error::vortex_ensure;
use vortex_error::vortex_ensure_eq;

use crate::CoalesceConfig;
use crate::ReadAtRequest;
use crate::ReadAtStream;
use crate::VortexReadAt;
use crate::filesystem::FileListing;
use crate::runtime::Handle;
#[cfg(not(target_arch = "wasm32"))]
use crate::std_file::read_exact_at;

/// Default number of concurrent requests to allow.
pub const DEFAULT_CONCURRENCY: usize = 192;

/// An object store backed I/O source.
pub struct ObjectStoreReadAt {
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    uri: Arc<str>,
    handle: Handle,
    allocator: BufferAllocatorRef,
    concurrency: usize,
    coalesce_config: Option<CoalesceConfig>,
    revision: Arc<ReadRevision>,
}

enum ReadRevision {
    Version(PinnedVersion),
    Observed(ObservedObject),
}

#[derive(Default)]
struct ObservedObject {
    size: OnceLock<u64>,
    // A first response with any validator establishes one immutable snapshot. At most one
    // subsequent response can strengthen it, by supplying both identifiers together.
    first: OnceLock<(Option<String>, Option<String>)>,
    both: OnceLock<(String, String)>,
}

impl From<ObjectMeta> for ObservedObject {
    fn from(meta: ObjectMeta) -> Self {
        let version = meta.version.filter(|id| id != "null");
        let first = if meta.e_tag.is_some() || version.is_some() {
            OnceLock::from((meta.e_tag, version))
        } else {
            OnceLock::new()
        };
        Self {
            size: OnceLock::from(meta.size),
            first,
            both: OnceLock::new(),
        }
    }
}

impl ObservedObject {
    fn observe_validators(&self, tag: Option<&String>, version: Option<&String>) -> bool {
        if let Some((known_tag, known_version)) = self.both.get() {
            return tag == Some(known_tag) && version == Some(known_version);
        }
        if tag.is_none() && version.is_none() {
            return self.first.get().is_none();
        }
        let (first_tag, first_version) =
            self.first.get_or_init(|| (tag.cloned(), version.cloned()));
        if first_tag.as_ref() == tag && first_version.as_ref() == version {
            return true;
        }
        let (Some(tag), Some(version)) = (tag, version) else {
            return false;
        };
        if first_tag.as_ref().is_some_and(|known| known != tag)
            || first_version.as_ref().is_some_and(|known| known != version)
        {
            return false;
        }
        let (known_tag, known_version) = self.both.get_or_init(|| (tag.clone(), version.clone()));
        tag == known_tag && version == known_version
    }
}

fn observe_object(state: &ObservedObject, meta: &ObjectMeta) -> VortexResult<()> {
    let version = meta.version.as_ref().filter(|id| id.as_str() != "null");
    vortex_ensure!(
        *state.size.get_or_init(|| meta.size) == meta.size
            && state.observe_validators(meta.e_tag.as_ref(), version),
        "Object {} changed while reading",
        meta.location
    );
    Ok(())
}

struct PinnedVersion {
    id: String,
    size: Option<u64>,
    historical: AtomicBool,
}

impl PinnedVersion {
    fn new(id: &str, size: Option<u64>) -> Self {
        Self {
            id: id.to_owned(),
            size,
            historical: AtomicBool::new(false),
        }
    }
}

impl ReadRevision {
    fn version(&self) -> Option<&PinnedVersion> {
        match self {
            Self::Version(version) => Some(version),
            Self::Observed(_) => None,
        }
    }
}

impl ObjectStoreReadAt {
    /// Create a new object store source.
    pub fn new(store: Arc<dyn ObjectStore>, path: ObjectPath, handle: Handle) -> Self {
        Self::new_with_allocator(
            store,
            path,
            handle,
            BufferAllocatorRef::statically_allocated(),
        )
    }

    /// Create a new object store source with a custom writable buffer allocator.
    /// Size and range reads on this handle check the length and any previously observed validators.
    pub fn new_with_allocator(
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        handle: Handle,
        allocator: BufferAllocatorRef,
    ) -> Self {
        Self::with_revision(
            store,
            path,
            handle,
            allocator,
            ReadRevision::Observed(ObservedObject::default()),
        )
    }

    fn with_revision(
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        handle: Handle,
        allocator: BufferAllocatorRef,
        revision: ReadRevision,
    ) -> Self {
        let uri = Arc::from(path.to_string());
        Self {
            store,
            path,
            uri,
            handle,
            allocator,
            concurrency: DEFAULT_CONCURRENCY,
            coalesce_config: Some(CoalesceConfig::object_storage()),
            revision: Arc::new(revision),
        }
    }

    pub(super) fn from_listing(
        store: Arc<dyn ObjectStore>,
        path: ObjectPath,
        handle: Handle,
        listing: &FileListing,
        current: Option<ObjectMeta>,
    ) -> Self {
        let revision = match &listing.version {
            Some(version) => {
                ReadRevision::Version(PinnedVersion::new(version.as_str(), listing.size))
            }
            None => ReadRevision::Observed(current.map(ObservedObject::from).unwrap_or_default()),
        };
        Self::with_revision(
            store,
            path,
            handle,
            BufferAllocatorRef::statically_allocated(),
            revision,
        )
    }

    /// Set the concurrency for this source.
    pub fn with_concurrency(mut self, concurrency: usize) -> Self {
        self.concurrency = concurrency;
        self
    }

    /// Set the coalesce config for this source.
    pub fn with_coalesce_config(mut self, config: CoalesceConfig) -> Self {
        self.coalesce_config = Some(config);
        self
    }
}

async fn get_listed_version<Fut: Future<Output = object_store::Result<GetResult>> + Send>(
    get: impl Fn(GetOptions) -> Fut,
    options: GetOptions,
    version: Option<&PinnedVersion>,
) -> VortexResult<GetResult> {
    let Some(version) = version else {
        return Ok(get(options).await?);
    };
    let read_historical = || {
        let mut options = options.clone();
        options.version = Some(version.id.clone());
        let result = get(options);
        async move {
            let response = result.await?;
            vortex_ensure!(
                response.meta.version.as_deref() == Some(version.id.as_str()),
                "Object store did not return the requested version of {}",
                response.meta.location
            );
            Ok(response)
        }
    };
    // S3 grants current and versioned GETs separately. Once a range needs a historical
    // GET, use it first for this reader. Only the response version establishes identity.
    let historical_error = if version.historical.load(Ordering::Relaxed) {
        match read_historical().await {
            Ok(response) => return Ok(response),
            Err(error) => Some(error),
        }
    } else {
        None
    };
    if let Ok(current) = get(options.clone()).await
        && current.meta.version.as_deref() == Some(version.id.as_str())
    {
        if historical_error.is_some() {
            version.historical.store(false, Ordering::Relaxed);
        }
        return Ok(current);
    }
    if let Some(error) = historical_error {
        return Err(error);
    }
    let response = read_historical().await?;
    version.historical.store(true, Ordering::Relaxed);
    Ok(response)
}

async fn read_object_store_range(
    store: Arc<dyn ObjectStore>,
    path: ObjectPath,
    io_handle: Handle,
    allocator: BufferAllocatorRef,
    revision: Arc<ReadRevision>,
    request: ReadAtRequest,
) -> VortexResult<BufferHandle> {
    let ReadAtRequest {
        offset,
        length,
        alignment,
    } = request;
    let range = offset..(offset + length as u64);
    let mut buffer = allocator.with_capacity_aligned::<u8>(length, alignment);
    // SAFETY: each return path checks that every byte was initialized.
    unsafe { buffer.set_len(length) };

    let response = get_listed_version(
        |options| store.get_opts(&path, options),
        GetOptions {
            range: Some(GetRange::Bounded(range.clone())),
            ..Default::default()
        },
        revision.version(),
    )
    .await?;

    if let ReadRevision::Observed(state) = revision.as_ref() {
        // An absolute range can still return the old footer from inside a growing object.
        observe_object(state, &response.meta)?;
        vortex_ensure!(
            response.range == range,
            "Object {path} returned range {:?}, expected {range:?}",
            response.range
        );
    }

    let buffer = match response.payload {
        #[cfg(not(target_arch = "wasm32"))]
        GetResultPayload::File(file, _) => io_handle
            .spawn_blocking(move || {
                read_exact_at(&file, buffer.as_mut_slice(), range.start)?;
                Ok::<_, io::Error>(buffer)
            })
            .await
            .map_err(io::Error::other)?,
        #[cfg(target_arch = "wasm32")]
        GetResultPayload::File(..) => {
            unreachable!("File payload not supported on wasm32")
        }
        GetResultPayload::Stream(mut byte_stream) => {
            let mut written = 0usize;
            while let Some(bytes) = byte_stream.next().await {
                let bytes = bytes?;
                let end = written + bytes.len();
                vortex_ensure!(
                    end <= length,
                    "Object store stream returned too many bytes: {} > expected {} (range: {:?})",
                    end,
                    length,
                    range
                );
                buffer.as_mut_slice()[written..end].copy_from_slice(&bytes);
                written = end;
            }

            vortex_ensure_eq!(
                written,
                length,
                "Object store stream returned too few bytes (range: {:?})",
                range
            );

            buffer
        }
    };

    Ok(BufferHandle::new_host(buffer.freeze()))
}

impl VortexReadAt for ObjectStoreReadAt {
    fn uri(&self) -> Option<&Arc<str>> {
        Some(&self.uri)
    }

    fn coalesce_config(&self) -> Option<CoalesceConfig> {
        self.coalesce_config
    }

    fn concurrency(&self) -> usize {
        self.concurrency
    }

    fn size(&self) -> BoxFuture<'static, VortexResult<u64>> {
        let known_size = match self.revision.as_ref() {
            ReadRevision::Observed(state) => state.size.get().copied(),
            ReadRevision::Version(pin) => pin.size,
        };
        if let Some(size) = known_size {
            return async move { Ok(size) }.boxed();
        }
        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let revision = Arc::clone(&self.revision);
        async move {
            let result = get_listed_version(
                |options| store.get_opts(&path, options),
                GetOptions {
                    head: true,
                    ..Default::default()
                },
                revision.version(),
            )
            .await?;
            if let ReadRevision::Observed(state) = revision.as_ref() {
                observe_object(state, &result.meta)?;
            }
            Ok(result.meta.size)
        }
        .boxed()
    }

    fn read_at(
        &self,
        offset: u64,
        length: usize,
        alignment: Alignment,
    ) -> BoxFuture<'static, VortexResult<BufferHandle>> {
        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let handle = self.handle.clone();
        let allocator = self.allocator.clone();
        let revision = Arc::clone(&self.revision);
        let io_handle = handle.clone();
        handle
            .spawn_io(read_object_store_range(
                store,
                path,
                io_handle,
                allocator,
                revision,
                ReadAtRequest::new(offset, length, alignment),
            ))
            .boxed()
    }

    fn read_ranges(&self, requests: Arc<[ReadAtRequest]>) -> ReadAtStream {
        if requests.is_empty() {
            return stream::empty().boxed();
        }

        let store = Arc::clone(&self.store);
        let path = self.path.clone();
        let handle = self.handle.clone();
        let allocator = self.allocator.clone();
        let revision = Arc::clone(&self.revision);
        let concurrency = self.concurrency.max(1);
        let (mut send, recv) = mpsc::channel(concurrency);
        let io_handle = handle.clone();

        // A single runtime task drives all GETs, avoiding one spawn per range. Do not use
        // ObjectStore::get_ranges here: it returns one Vec after every range completes, whereas
        // VortexReadAt::read_ranges must expose each result as soon as it is ready.
        let task = handle.spawn_io(async move {
            let reads = requests.iter().copied().map(|request| {
                let store = Arc::clone(&store);
                let path = path.clone();
                let io_handle = io_handle.clone();
                let allocator = allocator.clone();
                let revision = Arc::clone(&revision);
                async move {
                    let result = read_object_store_range(
                        store, path, io_handle, allocator, revision, request,
                    )
                    .await;
                    (request, result)
                }
            });

            let mut reads = stream::iter(reads).buffer_unordered(concurrency);
            while let Some(result) = reads.next().await {
                if send.send(result).await.is_err() {
                    break;
                }
            }
        });

        async_stream::stream! {
            let mut recv = recv;
            while let Some(result) = recv.next().await {
                yield result;
            }
            task.await;
        }
        .boxed()
    }
}

#[cfg(test)]
mod tests {

    use std::sync::Barrier;
    use std::sync::atomic::AtomicUsize;
    use std::sync::atomic::Ordering;

    use object_store::ObjectStoreExt;
    use object_store::PutPayload;
    use object_store::memory::InMemory;

    use super::*;
    use crate::runtime::AbortHandle;
    use crate::runtime::AbortHandleRef;
    use crate::runtime::Executor;

    const TEST_DATA: &[u8] = b"object store test data";

    #[tokio::test]
    async fn concurrent_ranges_observe_complete_validator_snapshots() -> VortexResult<()> {
        let store = InMemory::new();
        let path = ObjectPath::from("file");
        store.put(&path, PutPayload::from_static(TEST_DATA)).await?;
        let head = ObjectMeta {
            e_tag: None,
            version: None,
            ..store.head(&path).await?
        };
        let responses =
            [(Some("A"), None), (None, Some("V")), (Some("A"), Some("V"))].map(|(tag, version)| {
                ObjectMeta {
                    e_tag: tag.map(str::to_owned),
                    version: version.map(str::to_owned),
                    ..head.clone()
                }
            });
        let state = ObservedObject::from(head);
        let start = Barrier::new(3);
        let observe = |meta| {
            start.wait();
            observe_object(&state, meta).is_ok()
        };
        let [tag_only, version_only, both] = std::thread::scope(|scope| {
            responses
                .each_ref()
                .map(|meta| scope.spawn(move || observe(meta)))
                .map(|worker| worker.join().expect("range observation"))
        });
        assert!(both);
        assert!(!(tag_only && version_only));
        assert!(observe_object(&state, &responses[0]).is_err());
        assert!(observe_object(&state, &responses[1]).is_err());
        observe_object(&state, &responses[2])
    }

    #[tokio::test]
    async fn concurrent_ranges_cannot_establish_conflicting_tags() -> VortexResult<()> {
        let store = InMemory::new();
        let path = ObjectPath::from("file");
        store.put(&path, PutPayload::from_static(TEST_DATA)).await?;
        let mut head = store.head(&path).await?;
        head.e_tag = None;
        head.version = None;
        let revision = ObservedObject::default();
        observe_object(&revision, &head)?;
        let responses = ["a", "b"].map(|tag| ObjectMeta {
            e_tag: Some(tag.to_owned()),
            ..head.clone()
        });
        let barrier = Barrier::new(2);
        let observe = |meta: &ObjectMeta| {
            barrier.wait();
            observe_object(&revision, meta).is_ok()
        };
        let accepted = std::thread::scope(|scope| {
            responses
                .each_ref()
                .map(|meta| scope.spawn(move || observe(meta)))
                .map(|worker| worker.join().expect("range observation"))
        });
        assert_ne!(accepted[0], accepted[1]);
        let winner = usize::from(accepted[1]);
        let mut rejected = responses[1 - winner].clone();
        rejected.version = Some("unrelated".to_owned());
        assert!(observe_object(&revision, &rejected).is_err());
        observe_object(&revision, &responses[winner])
    }

    #[rstest::rstest]
    #[case::etag(true)]
    #[case::version(false)]
    #[tokio::test]
    async fn later_ranges_must_match_first_available_validator(
        #[case] etag: bool,
    ) -> VortexResult<()> {
        let store = InMemory::new();
        let path = ObjectPath::from("file");
        store.put(&path, PutPayload::from_static(TEST_DATA)).await?;
        let mut meta = store.head(&path).await?;
        meta.e_tag = None;
        meta.version = Some("null".to_owned());
        let revision = Default::default();
        observe_object(&revision, &meta)?;
        let mut first = meta.clone();
        let mut changed = meta.clone();
        if etag {
            first.e_tag = Some("first".to_owned());
            changed.e_tag = Some("second".to_owned());
        } else {
            first.version = Some("first".to_owned());
            changed.version = Some("second".to_owned());
        }
        observe_object(&revision, &first)?;
        assert!(observe_object(&revision, &changed).is_err());
        assert!(observe_object(&revision, &meta).is_err());
        observe_object(&revision, &first)
    }

    #[tokio::test]
    async fn range_requires_previously_observed_etag() -> VortexResult<()> {
        let store = InMemory::new();
        let path = ObjectPath::from("file");
        store.put(&path, PutPayload::from_static(TEST_DATA)).await?;
        let mut meta = store.head(&path).await?;
        let revision = ObservedObject::default();
        assert!(meta.e_tag.is_some());
        observe_object(&revision, &meta)?;
        observe_object(&revision, &meta)?;
        meta.e_tag = None;
        assert!(observe_object(&revision, &meta).is_err());
        Ok(())
    }

    #[rstest::rstest]
    #[case(false, Some("v1"), None, None)]
    #[case(false, Some("v2"), None, Some("historical read denied"))]
    #[case(false, Some("v2"), Some("v1"), None)]
    #[case(false, None, Some("v1"), None)]
    #[case(
        false,
        Some("v2"),
        Some("v2"),
        Some("did not return the requested version")
    )]
    #[case(true, Some("v1"), None, None)]
    #[case(true, Some("v2"), None, Some("historical read denied"))]
    #[tokio::test]
    async fn reads_only_the_listed_version(
        #[case] previously_historical: bool,
        #[case] current_version: Option<&str>,
        #[case] historical_version: Option<&str>,
        #[case] expected_error: Option<&str>,
    ) -> VortexResult<()> {
        let store = InMemory::new();
        let path = ObjectPath::from("versions");
        store.put(&path, PutPayload::from_static(b"oldnew")).await?;
        let store = &store;
        let path = &path;
        let current_requests = &AtomicUsize::new(0);
        let versioned_requests = &AtomicUsize::new(0);
        let read = |mut options: GetOptions| async move {
            let version = if let Some(version) = options.version.take() {
                versioned_requests.fetch_add(1, Ordering::Relaxed);
                assert_eq!(version, "v1");
                historical_version.ok_or_else(|| object_store::Error::PermissionDenied {
                    path: path.to_string(),
                    source: "historical read denied".into(),
                })?
            } else {
                current_requests.fetch_add(1, Ordering::Relaxed);
                current_version.ok_or_else(|| object_store::Error::NotFound {
                    path: path.to_string(),
                    source: "current object was removed".into(),
                })?
            };
            options.range = Some(GetRange::Bounded(if version == "v1" { 0..3 } else { 3..6 }));
            let mut result = store.get_opts(path, options).await?;
            result.meta.version = Some(version.to_owned());
            Ok(result)
        };
        let pin = PinnedVersion::new("v1", None);
        pin.historical
            .store(previously_historical, Ordering::Relaxed);
        let result = get_listed_version(read, GetOptions::default(), Some(&pin)).await;
        match expected_error {
            Some(message) => assert!(
                result
                    .expect_err("read must fail")
                    .to_string()
                    .contains(message)
            ),
            None => {
                assert_eq!(result?.bytes().await?.as_ref(), b"old");
                let again = get_listed_version(read, GetOptions::default(), Some(&pin)).await?;
                assert_eq!(again.bytes().await?.as_ref(), b"old");
                assert_eq!(
                    current_requests.load(Ordering::Relaxed),
                    if current_version == Some("v1") { 2 } else { 1 }
                );
                let expected_versioned = if current_version == Some("v1") {
                    usize::from(previously_historical)
                } else {
                    2
                };
                assert_eq!(
                    versioned_requests.load(Ordering::Relaxed),
                    expected_versioned
                );
            }
        }
        Ok(())
    }

    #[derive(Default)]
    struct CountingExecutor {
        spawn_count: AtomicUsize,
        spawn_io_count: AtomicUsize,
    }

    impl Executor for CountingExecutor {
        fn spawn(&self, fut: BoxFuture<'static, ()>) -> AbortHandleRef {
            self.spawn_count.fetch_add(1, Ordering::SeqCst);
            TokioAbortHandle::new_handle(tokio::spawn(fut).abort_handle())
        }

        fn spawn_io(&self, fut: BoxFuture<'static, ()>) -> AbortHandleRef {
            self.spawn_io_count.fetch_add(1, Ordering::SeqCst);
            TokioAbortHandle::new_handle(tokio::spawn(fut).abort_handle())
        }

        fn spawn_cpu(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
            TokioAbortHandle::new_handle(tokio::spawn(async move { task() }).abort_handle())
        }

        fn spawn_blocking_io(&self, task: Box<dyn FnOnce() + Send + 'static>) -> AbortHandleRef {
            TokioAbortHandle::new_handle(tokio::task::spawn_blocking(task).abort_handle())
        }
    }

    struct TokioAbortHandle(tokio::task::AbortHandle);

    impl TokioAbortHandle {
        fn new_handle(handle: tokio::task::AbortHandle) -> AbortHandleRef {
            Box::new(Self(handle))
        }
    }

    impl AbortHandle for TokioAbortHandle {
        fn abort(self: Box<Self>) {
            self.0.abort();
        }
    }

    #[tokio::test]
    async fn read_at_uses_spawn_io() -> anyhow::Result<()> {
        let executor = Arc::new(CountingExecutor::default());
        let runtime = Arc::clone(&executor) as Arc<dyn Executor>;
        let handle = Handle::new(Arc::downgrade(&runtime));

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = ObjectPath::from("test.bin");
        store.put(&path, PutPayload::from_static(TEST_DATA)).await?;

        let reader = ObjectStoreReadAt::new(store, path, handle);
        let buffer = reader.read_at(7, 5, Alignment::new(1)).await?;

        assert_eq!(buffer.to_host().await.as_slice(), b"store");
        assert_eq!(executor.spawn_io_count.load(Ordering::SeqCst), 1);
        assert_eq!(executor.spawn_count.load(Ordering::SeqCst), 0);

        Ok(())
    }

    #[tokio::test]
    async fn read_ranges_uses_one_io_task() -> anyhow::Result<()> {
        let executor = Arc::new(CountingExecutor::default());
        let runtime = Arc::clone(&executor) as Arc<dyn Executor>;
        let handle = Handle::new(Arc::downgrade(&runtime));

        let store = Arc::new(InMemory::new()) as Arc<dyn ObjectStore>;
        let path = ObjectPath::from("test.bin");
        store.put(&path, PutPayload::from_static(TEST_DATA)).await?;

        let reader = ObjectStoreReadAt::new(store, path, handle);
        let requests: Arc<[ReadAtRequest]> = Arc::from([
            ReadAtRequest::new(0, 6, Alignment::new(1)),
            ReadAtRequest::new(7, 5, Alignment::new(1)),
            ReadAtRequest::new(18, 4, Alignment::new(1)),
        ]);
        let results = reader.read_ranges(requests).collect::<Vec<_>>().await;

        assert_eq!(results.len(), 3);
        let mut ranges = Vec::new();
        for (request, result) in results {
            ranges.push((request.offset, request.length));
            let buffer = result?;
            let offset = usize::try_from(request.offset)?;
            assert_eq!(buffer.len(), request.length);
            assert_eq!(
                buffer.to_host().await.as_slice(),
                &TEST_DATA[offset..offset + request.length]
            );
        }
        ranges.sort_unstable();
        assert_eq!(ranges, [(0, 6), (7, 5), (18, 4)]);
        assert_eq!(executor.spawn_io_count.load(Ordering::SeqCst), 1);
        assert_eq!(executor.spawn_count.load(Ordering::SeqCst), 0);

        Ok(())
    }
}
