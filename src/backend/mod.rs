pub mod cache_scope;
pub mod content_type;
pub mod extended_list;
pub mod metadata;
pub mod s3;

use crate::{
    budget::{Block, Budget, Reservation},
    error::{Error, Result},
};
use aws_sdk_s3::{primitives::ByteStream, types::CompletedPart};
use extended_list::ListPage;
use s3::ObjectHead;
use std::{collections::HashMap, sync::Mutex};

/// Filesystem intent, independent of the selected S3 LIST protocol.
#[derive(Clone, Copy, Debug)]
pub enum ListReason {
    LookupParentPreload,
    ImplicitDirectoryProbe,
    FlatSubtree,
    DelimiterPage,
    AmbiguousPrefixProbe,
    DirectoryEmpty,
    Rename,
    Other,
}

/// Bounded delivery owned by one admitted range producer.
pub struct RangeSink {
    sender: tokio::sync::mpsc::Sender<(u64, Block)>,
    owner: Mutex<Reservation>,
    diagnostics: crate::metrics::Diagnostics,
}

impl RangeSink {
    pub fn new(sender: tokio::sync::mpsc::Sender<(u64, Block)>, owner: Reservation) -> Self {
        Self {
            sender,
            owner: Mutex::new(owner),
            diagnostics: crate::metrics::Diagnostics::default(),
        }
    }

    pub fn with_diagnostics(mut self, diagnostics: crate::metrics::Diagnostics) -> Self {
        self.diagnostics = diagnostics;
        self
    }

    fn check(&self, length: usize) -> Result<()> {
        let owner = self.owner.lock().unwrap();
        if length > owner.size() {
            return Err(Error::Budget {
                requested: length,
                limit: owner.size(),
            });
        }
        Ok(())
    }

    pub async fn send(&self, offset: u64, block: Block) -> Result<()> {
        // Transfer already-admitted bytes to this complete physical backing.
        // The producer retains only unfilled admission; views share the backing.
        let owner = {
            let mut remaining = self.owner.lock().unwrap();
            let length = block.as_slice().len();
            if length > remaining.size() {
                return Err(Error::Budget {
                    requested: length,
                    limit: remaining.size(),
                });
            }
            remaining.split(length)
        };
        crate::metrics::observe(&self.diagnostics, crate::metrics::Stage::Delivery, async {
            self.sender
                .send((offset, block.with_owner(owner)))
                .await
                .map_err(|_| Error::Cancelled)
        })
        .await
    }
}

/// The storage boundary is shared by the real SDK backend and small deterministic
/// in-memory stores. Filesystem state, generation barriers and overlays are never mocked.
#[async_trait::async_trait]
pub trait Store: Send + Sync + 'static {
    /// Persistent caching is opt-in at the backend boundary. Fake and opaque
    /// stores keep their existing behavior without claiming a shared identity.
    fn persistent_cache_scope(&self) -> Result<cache_scope::CacheScope> {
        Ok(cache_scope::CacheScope::Bypass(
            cache_scope::CacheBypass::UnsupportedBackend,
        ))
    }
    /// Share the real backend's observations with its owning filesystem.
    fn diagnostics(&self) -> Option<crate::metrics::Diagnostics> {
        None
    }
    async fn patch(
        &self,
        _key: &str,
        _offset: u64,
        _body: Block,
        _etag: &str,
        _append_part_size: Option<u64>,
    ) -> Result<s3::PatchResult> {
        Err(crate::error::Error::Unsupported(
            "PATCH backend operation".into(),
        ))
    }
    async fn head(&self, key: &str) -> Result<ObjectHead>;
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
        head: &ObjectHead,
        budget: &Budget,
    ) -> Result<Block>;
    async fn read_range_chunks(
        &self,
        key: &str,
        offset: u64,
        length: usize,
        head: &ObjectHead,
        budget: &Budget,
        output: &RangeSink,
    ) -> Result<()> {
        output.check(length.min(head.size.saturating_sub(offset) as usize))?;
        let block = self.read_range(key, offset, length, head, budget).await?;
        output.send(offset, block).await
    }
    async fn put(
        &self,
        key: &str,
        body: ByteStream,
        metadata: HashMap<String, String>,
    ) -> Result<String>;
    async fn begin_upload(
        &self,
        key: &str,
        metadata: HashMap<String, String>,
        size: u64,
    ) -> Result<String>;
    async fn replace_metadata(
        &self,
        key: &str,
        etag: &str,
        metadata: HashMap<String, String>,
    ) -> Result<ObjectHead>;
    async fn upload_part(
        &self,
        key: &str,
        upload: &str,
        part: i32,
        body: ByteStream,
    ) -> Result<CompletedPart>;
    async fn copy_part(
        &self,
        destination: &str,
        upload: &str,
        part: i32,
        source: &str,
        range: std::ops::RangeInclusive<u64>,
        etag: &str,
    ) -> Result<CompletedPart>;
    async fn complete_upload(
        &self,
        key: &str,
        upload: &str,
        parts: Vec<CompletedPart>,
    ) -> Result<String>;
    async fn abort_upload(&self, key: &str, upload: &str) -> Result<()>;
    async fn copy(&self, source: &str, destination: &str, etag: &str) -> Result<String>;
    async fn delete(&self, key: &str) -> Result<()>;
    /// Delete only the observed backing. Never emulate this with HEAD + DELETE.
    async fn delete_if_match(&self, _key: &str, _etag: &str) -> Result<()> {
        Err(Error::Unsupported("conditional DELETE".into()))
    }
    async fn list(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
    ) -> Result<ListPage>;

    /// Skip already consumed names when the protocol supports an exclusive key.
    /// Callers still filter the bound: adapters without this optimization may
    /// return earlier entries, and continuation tokens remain protocol-owned.
    async fn list_after(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
        _after: Option<&str>,
    ) -> Result<ListPage> {
        self.list(prefix, delimiter, token).await
    }

    /// Intent is diagnostic only. Stores without transport observations keep
    /// their ordinary page/cursor behavior.
    async fn list_page(
        &self,
        _reason: ListReason,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
        after: Option<&str>,
    ) -> Result<ListPage> {
        self.list_after(prefix, delimiter, token, after).await
    }
}

#[async_trait::async_trait]
impl Store for s3::S3 {
    fn persistent_cache_scope(&self) -> Result<cache_scope::CacheScope> {
        self.persistent_cache_scope()
    }
    fn diagnostics(&self) -> Option<crate::metrics::Diagnostics> {
        Some(self.diagnostics.clone())
    }
    async fn patch(
        &self,
        key: &str,
        offset: u64,
        body: Block,
        etag: &str,
        append_part_size: Option<u64>,
    ) -> Result<s3::PatchResult> {
        self.patch(key, offset, body, etag, append_part_size).await
    }
    async fn head(&self, key: &str) -> Result<ObjectHead> {
        self.head(key).await
    }
    async fn read_range(
        &self,
        key: &str,
        offset: u64,
        length: usize,
        head: &ObjectHead,
        budget: &Budget,
    ) -> Result<Block> {
        self.read_range(key, offset, length, head, budget).await
    }
    async fn read_range_chunks(
        &self,
        key: &str,
        offset: u64,
        length: usize,
        head: &ObjectHead,
        budget: &Budget,
        output: &RangeSink,
    ) -> Result<()> {
        self.read_range_chunks(key, offset, length, head, budget, output)
            .await
    }
    async fn put(
        &self,
        key: &str,
        body: ByteStream,
        metadata: HashMap<String, String>,
    ) -> Result<String> {
        self.put(key, body, metadata).await
    }
    async fn begin_upload(
        &self,
        key: &str,
        metadata: HashMap<String, String>,
        size: u64,
    ) -> Result<String> {
        self.begin_upload(key, metadata, size).await
    }
    async fn replace_metadata(
        &self,
        key: &str,
        etag: &str,
        metadata: HashMap<String, String>,
    ) -> Result<ObjectHead> {
        self.replace_metadata(key, etag, metadata).await
    }
    async fn upload_part(
        &self,
        key: &str,
        upload: &str,
        part: i32,
        body: ByteStream,
    ) -> Result<CompletedPart> {
        self.upload_part(key, upload, part, body).await
    }
    async fn copy_part(
        &self,
        destination: &str,
        upload: &str,
        part: i32,
        source: &str,
        range: std::ops::RangeInclusive<u64>,
        etag: &str,
    ) -> Result<CompletedPart> {
        self.copy_part(destination, upload, part, source, range, etag)
            .await
    }
    async fn complete_upload(
        &self,
        key: &str,
        upload: &str,
        parts: Vec<CompletedPart>,
    ) -> Result<String> {
        self.complete_upload(key, upload, parts).await
    }
    async fn abort_upload(&self, key: &str, upload: &str) -> Result<()> {
        self.abort_upload(key, upload).await
    }
    async fn copy(&self, source: &str, destination: &str, etag: &str) -> Result<String> {
        self.copy(source, destination, etag).await
    }
    async fn delete(&self, key: &str) -> Result<()> {
        self.delete(key).await
    }
    async fn delete_if_match(&self, key: &str, etag: &str) -> Result<()> {
        self.delete_object(key, Some(etag)).await
    }
    async fn list(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
    ) -> Result<ListPage> {
        self.list(prefix, delimiter, token).await
    }
    async fn list_after(
        &self,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
        after: Option<&str>,
    ) -> Result<ListPage> {
        self.list_after(prefix, delimiter, token, after).await
    }
    async fn list_page(
        &self,
        reason: ListReason,
        prefix: &str,
        delimiter: Option<&str>,
        token: Option<&str>,
        after: Option<&str>,
    ) -> Result<ListPage> {
        self.list_page(reason, prefix, delimiter, token, after)
            .await
    }
}
pub mod auth;
mod observations;
mod options;
mod signature;
mod transport;
