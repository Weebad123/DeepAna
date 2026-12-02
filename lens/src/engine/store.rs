//! [`VanishedFileIsAnError`]: the local file system, except that asking
//! for the metadata of a `.parquet` file that is not there is an error.
//!
//! The catalog registers each table over an explicit list of files (see
//! `catalog`). DataFusion looks a single-file path up with a `head`
//! request, and when the file is not found it lists the path as a directory
//! instead, which finds nothing. So a file PRISM's compactor deleted after
//! the table was registered would silently drop out of every query until
//! the next refresh, even though its rows are still there, in the merged
//! file that replaced it. With this store the query fails instead, with a
//! [`VanishedFile`] at the root of the error, and
//! [`QueryEngine::execute`](super::QueryEngine::execute) refreshes the
//! catalog and runs it again.
//!
//! Every other request, and a `head` of anything that is not a `.parquet`
//! file, goes to [`LocalFileSystem`] unchanged. (Ranged reads go through
//! `get_opts` too, by the trait's default `get_ranges`, which coalesces
//! them.)

use std::fmt;

use async_trait::async_trait;
use datafusion::object_store::local::LocalFileSystem;
use datafusion::object_store::path::Path;
use datafusion::object_store::{
    CopyOptions, GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, RenameOptions, Result,
};
use futures_util::stream::BoxStream;

use crate::catalog::PARQUET_FILE_EXTENSION;

/// Name reported in [`datafusion::object_store::Error::Generic`].
const STORE_NAME: &str = "LocalFileSystem";

/// A `.parquet` file a query was planned over is no longer on disk.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VanishedFile {
    /// The object store path of the file.
    pub path: String,
}

impl fmt::Display for VanishedFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "data file {} vanished after the table was registered", self.path)
    }
}

impl std::error::Error for VanishedFile {}

/// See the [module docs](self).
#[derive(Debug, Default)]
pub struct VanishedFileIsAnError {
    inner: LocalFileSystem,
}

impl VanishedFileIsAnError {
    pub fn new() -> Self {
        Self::default()
    }
}

impl fmt::Display for VanishedFileIsAnError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "VanishedFileIsAnError({})", self.inner)
    }
}

#[async_trait]
impl ObjectStore for VanishedFileIsAnError {
    async fn put_opts(&self, location: &Path, payload: PutPayload, opts: PutOptions) -> Result<PutResult> {
        self.inner.put_opts(location, payload, opts).await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.inner.put_multipart_opts(location, opts).await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        let head = options.head;
        match self.inner.get_opts(location, options).await {
            Err(datafusion::object_store::Error::NotFound { .. })
                if head && location.as_ref().ends_with(PARQUET_FILE_EXTENSION) =>
            {
                Err(datafusion::object_store::Error::Generic {
                    store: STORE_NAME,
                    source: Box::new(VanishedFile { path: location.to_string() }),
                })
            }
            other => other,
        }
    }

    fn delete_stream(&self, locations: BoxStream<'static, Result<Path>>) -> BoxStream<'static, Result<Path>> {
        self.inner.delete_stream(locations)
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list(prefix)
    }

    fn list_with_offset(&self, prefix: Option<&Path>, offset: &Path) -> BoxStream<'static, Result<ObjectMeta>> {
        self.inner.list_with_offset(prefix, offset)
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        self.inner.list_with_delimiter(prefix).await
    }

    async fn copy_opts(&self, from: &Path, to: &Path, options: CopyOptions) -> Result<()> {
        self.inner.copy_opts(from, to, options).await
    }

    async fn rename_opts(&self, from: &Path, to: &Path, options: RenameOptions) -> Result<()> {
        self.inner.rename_opts(from, to, options).await
    }
}

/// Whether `err`, or any error in its source chain, says a data file a
/// query was planned over is gone: a [`VanishedFile`] (gone before it was
/// opened), or a not-found from the object store or the OS (gone between
/// listing and reading).
pub fn is_vanished_file(err: &(dyn std::error::Error + 'static)) -> bool {
    let mut current = Some(err);
    while let Some(e) = current {
        if e.is::<VanishedFile>() {
            return true;
        }
        if let Some(datafusion::object_store::Error::NotFound { .. }) = e.downcast_ref() {
            return true;
        }
        if e.downcast_ref::<std::io::Error>().is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) {
            return true;
        }
        current = e.source();
    }
    false
}
