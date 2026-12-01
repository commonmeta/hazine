//! The lake's bucket: uploads, for files too big for DuckDB (a BLOB holds at
//! most 4 GB), multipart and streamed; copies from a public bucket, streamed
//! the same way; and removing a version's files. With the credentials
//! `hazine setup` wrote.

use std::io::Read;
use std::path::Path;

use futures_util::TryStreamExt;
use object_store::aws::{AmazonS3, AmazonS3Builder};
use object_store::path::Path as Key;
use object_store::{ClientOptions, ObjectStore, ObjectStoreExt, WriteMultipart};

use crate::Error;
use crate::setup::render;

/// Bytes per uploaded part: S3 allows 10,000 parts, so up to ~640 GB.
const PART_SIZE: usize = 64 * 1024 * 1024;

/// Parts uploading at once.
const CONCURRENCY: usize = 4;

/// Files copying at once, in [`Bucket::copy_from`]: one file's download is
/// slower than the link, so several go at the same time. (Each buffers up
/// to [`CONCURRENCY`] parts.)
const COPY_FILES: usize = 8;

/// One object for [`Bucket::copy_from`] to copy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FileCopy {
    /// The key in the source bucket.
    pub from: String,
    /// The key in the lake's bucket.
    pub to: String,
    /// Its size, as the source lists it.
    pub size: u64,
}

/// The lake's bucket.
pub(crate) struct Bucket {
    store: AmazonS3,
    name: String,
    runtime: tokio::runtime::Handle,
}

/// How long one read of a response may wait for data, in place of
/// object_store's 30 seconds for a whole request: a copy reads a file only
/// as fast as its parts upload, and a large one takes minutes. (A cut-off
/// read resumes where it stopped, but only for three minutes from the
/// request's start, after which the copy fails.)
const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(300);

/// The HTTP settings for both buckets: no limit on a whole request, a
/// limit on each read.
fn client_options() -> ClientOptions {
    ClientOptions::new()
        .with_timeout_disabled()
        .with_read_timeout(READ_TIMEOUT)
}

fn s3_error(error: impl std::fmt::Display) -> Error {
    Error::Import(format!("object storage: {error}"))
}

impl Bucket {
    /// The bucket of `HAZINE_DATA_PATH`, with the env file's S3 settings;
    /// `use_ssl` as in `init.sql`. Must run inside a Tokio runtime (in
    /// `spawn_blocking` is fine).
    pub(crate) fn from_env(
        env: impl Fn(&str) -> Option<String>,
        use_ssl: bool,
    ) -> Result<Self, Error> {
        let get = |name: &'static str| {
            env(name).ok_or_else(|| Error::InvalidSetting {
                name: "hazine.env",
                reason: format!("has no {name}; rerun hazine setup"),
            })
        };
        let data_path = render::data_path(&get("HAZINE_DATA_PATH")?)?;
        let name = render::scope(&data_path)["s3://".len()..].to_string();
        let endpoint = get("HAZINE_S3_ENDPOINT")?;
        let vhost = get("HAZINE_S3_URL_STYLE")? != render::UrlStyle::Path.as_str();
        crate::tls::init();
        let mut builder = AmazonS3Builder::new()
            .with_bucket_name(&name)
            .with_region(get("HAZINE_S3_REGION")?)
            .with_access_key_id(get("HAZINE_S3_KEY_ID")?)
            .with_secret_access_key(get("HAZINE_S3_SECRET")?)
            .with_virtual_hosted_style_request(vhost)
            .with_client_options(client_options());
        if endpoint != render::AWS {
            let scheme = if use_ssl { "https" } else { "http" };
            // A virtual-hosted endpoint names the bucket already.
            let host = if vhost {
                format!("{name}.{endpoint}")
            } else {
                endpoint
            };
            builder = builder
                .with_allow_http(!use_ssl)
                .with_endpoint(format!("{scheme}://{host}"));
        }
        Ok(Bucket {
            store: builder.build().map_err(s3_error)?,
            name,
            runtime: tokio::runtime::Handle::try_current().map_err(s3_error)?,
        })
    }

    /// A public bucket, read without credentials (OpenAlex's: `openalex`, in
    /// `us-east-1`). Must run inside a Tokio runtime, like
    /// [`Bucket::from_env`].
    pub(crate) fn public(name: &str, region: &str) -> Result<Self, Error> {
        crate::tls::init();
        let store = AmazonS3Builder::new()
            .with_bucket_name(name)
            .with_region(region)
            .with_skip_signature(true)
            .with_client_options(client_options())
            .build()
            .map_err(s3_error)?;
        Ok(Bucket {
            store,
            name: name.to_string(),
            runtime: tokio::runtime::Handle::try_current().map_err(s3_error)?,
        })
    }

    /// A bucket on an S3-compatible service with path-style requests, such as
    /// Cloudflare R2 (`endpoint` e.g.
    /// `https://<account>.eu.r2.cloudflarestorage.com`, region `auto`). Must
    /// run inside a Tokio runtime, like [`Bucket::from_env`].
    pub(crate) fn with_keys(
        endpoint: &str,
        name: &str,
        key_id: &str,
        secret: &str,
    ) -> Result<Self, Error> {
        crate::tls::init();
        let store = AmazonS3Builder::new()
            .with_bucket_name(name)
            .with_region("auto")
            .with_endpoint(endpoint.trim_end_matches('/'))
            .with_access_key_id(key_id)
            .with_secret_access_key(secret)
            .with_virtual_hosted_style_request(false)
            .with_client_options(client_options())
            .build()
            .map_err(s3_error)?;
        Ok(Bucket {
            store,
            name: name.to_string(),
            runtime: tokio::runtime::Handle::try_current().map_err(s3_error)?,
        })
    }

    /// Write `bytes` to `key` in one request, with its Content-Type and
    /// Cache-Control.
    pub(crate) fn put_bytes(
        &self,
        key: &str,
        bytes: Vec<u8>,
        content_type: &str,
        cache_control: &str,
    ) -> Result<(), Error> {
        use object_store::{Attribute, Attributes, PutOptions};
        let mut attributes = Attributes::new();
        attributes.insert(Attribute::ContentType, content_type.to_string().into());
        attributes.insert(Attribute::CacheControl, cache_control.to_string().into());
        let options = PutOptions {
            attributes,
            ..Default::default()
        };
        self.runtime.block_on(async {
            self.store
                .put_opts(&Key::from(key), bytes.into(), options)
                .await
                .map_err(s3_error)
                .map(drop)
        })
    }

    /// The object at `key`; none if there is none.
    pub(crate) fn get_bytes(&self, key: &str) -> Result<Option<Vec<u8>>, Error> {
        self.runtime.block_on(async {
            match self.store.get(&Key::from(key)).await {
                Ok(result) => Ok(Some(result.bytes().await.map_err(s3_error)?.to_vec())),
                Err(object_store::Error::NotFound { .. }) => Ok(None),
                Err(e) => Err(s3_error(e)),
            }
        })
    }

    /// The objects under `prefix`, by key, with their sizes.
    pub(crate) fn list(&self, prefix: &str) -> Result<Vec<(String, u64)>, Error> {
        self.runtime.block_on(async {
            let mut objects: Vec<(String, u64)> = self
                .store
                .list(Some(&Key::from(prefix)))
                .map_ok(|meta| (meta.location.to_string(), meta.size))
                .try_collect()
                .await
                .map_err(s3_error)?;
            objects.sort();
            Ok(objects)
        })
    }

    /// `s3://bucket/key`.
    pub(crate) fn url(&self, key: &str) -> String {
        format!("s3://{}/{key}", self.name)
    }

    /// The size of the object at `key`; none if there is none.
    pub(crate) fn size(&self, key: &str) -> Result<Option<u64>, Error> {
        match self.runtime.block_on(self.store.head(&Key::from(key))) {
            Ok(meta) => Ok(Some(meta.size)),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(s3_error(error)),
        }
    }

    /// The size of the object at `key`, and the day (days since 1970-01-01,
    /// UTC) it was last written; none if there is none.
    pub(crate) fn stat(&self, key: &str) -> Result<Option<(u64, i64)>, Error> {
        match self.runtime.block_on(self.store.head(&Key::from(key))) {
            Ok(meta) => Ok(Some((
                meta.size,
                meta.last_modified.timestamp().div_euclid(86_400),
            ))),
            Err(object_store::Error::NotFound { .. }) => Ok(None),
            Err(error) => Err(s3_error(error)),
        }
    }

    /// Copy the object at `from` to `to`, in the bucket (the server copies
    /// it; up to 5 GB).
    pub(crate) fn copy(&self, from: &str, to: &str) -> Result<(), Error> {
        self.runtime
            .block_on(self.store.copy(&Key::from(from), &Key::from(to)))
            .map_err(s3_error)
    }

    /// Delete every object under `prefix` (a "directory", e.g.
    /// `sources/pubmed/2026_11_29`); returns how many and their bytes.
    pub(crate) fn delete_prefix(&self, prefix: &str) -> Result<(usize, u64), Error> {
        let prefix = prefix.trim_end_matches('/');
        if prefix.split('/').count() < 3 {
            // Never a whole source, or the bucket.
            return Err(s3_error(format!(
                "refusing to delete everything under {prefix:?}"
            )));
        }
        self.runtime.block_on(async {
            let objects: Vec<_> = self
                .store
                .list(Some(&Key::from(prefix)))
                .try_collect()
                .await
                .map_err(s3_error)?;
            let mut bytes = 0;
            for object in &objects {
                self.store
                    .delete(&object.location)
                    .await
                    .map_err(s3_error)?;
                bytes += object.size;
            }
            Ok((objects.len(), bytes))
        })
    }

    /// Copy `files` from `source` into this bucket unchanged, several at a
    /// time, each streamed through in parts. A file already here with its
    /// size is skipped, so an interrupted copy resumes. `done` is called
    /// after each file, with whether it was copied (or skipped) and its
    /// size. Returns the bytes copied. The first failure stops the copy; a
    /// failed file leaves no object behind.
    pub(crate) fn copy_from(
        &self,
        source: &Bucket,
        files: &[FileCopy],
        mut done: impl FnMut(&FileCopy, bool),
    ) -> Result<u64, Error> {
        use futures_util::StreamExt;
        self.runtime.block_on(async {
            let mut copies = futures_util::stream::iter(files)
                .map(|file| async move {
                    let stored = match self.store.head(&Key::from(file.to.as_str())).await {
                        Ok(meta) => Some(meta.size),
                        Err(object_store::Error::NotFound { .. }) => None,
                        Err(error) => return Err(s3_error(error)),
                    };
                    if stored == Some(file.size) {
                        return Ok((file, false));
                    }
                    let size = self.copy_one(source, file).await?;
                    if size != file.size {
                        return Err(s3_error(format!(
                            "{} has {size} bytes, {} lists {}",
                            source.url(&file.from),
                            source.name,
                            file.size
                        )));
                    }
                    Ok((file, true))
                })
                .buffer_unordered(COPY_FILES);
            let mut bytes = 0;
            while let Some(result) = copies.next().await {
                let (file, copied) = result?;
                if copied {
                    bytes += file.size;
                }
                done(file, copied);
            }
            Ok(bytes)
        })
    }

    /// Stream one object from `source` into this bucket; returns its size.
    async fn copy_one(&self, source: &Bucket, file: &FileCopy) -> Result<u64, Error> {
        let upload = self
            .store
            .put_multipart(&Key::from(file.to.as_str()))
            .await
            .map_err(s3_error)?;
        let mut writer = WriteMultipart::new_with_chunk_size(upload, PART_SIZE);
        let result: Result<u64, Error> = async {
            let mut stream = source
                .store
                .get(&Key::from(file.from.as_str()))
                .await
                .map_err(s3_error)?
                .into_stream();
            let mut total = 0u64;
            while let Some(bytes) = stream.try_next().await.map_err(s3_error)? {
                writer
                    .wait_for_capacity(CONCURRENCY)
                    .await
                    .map_err(s3_error)?;
                total += bytes.len() as u64;
                writer.put(bytes);
            }
            Ok(total)
        }
        .await;
        match result {
            Ok(total) => {
                writer.finish().await.map_err(s3_error)?;
                Ok(total)
            }
            Err(error) => {
                // As in upload: the first error is the one that matters.
                let _ = writer.abort().await;
                Err(error)
            }
        }
    }

    /// Upload the file at `path` to `key` unchanged, in parts; returns its
    /// size. A failed upload is aborted, leaving no object behind.
    pub(crate) fn upload(&self, path: &Path, key: &str) -> Result<u64, Error> {
        let mut file = std::fs::File::open(path)?;
        self.runtime.block_on(async {
            let upload = self
                .store
                .put_multipart(&Key::from(key))
                .await
                .map_err(s3_error)?;
            let mut writer = WriteMultipart::new_with_chunk_size(upload, PART_SIZE);
            let mut buffer = vec![0; 8 * 1024 * 1024];
            let mut total = 0u64;
            let result: Result<(), Error> = async {
                loop {
                    let read = file.read(&mut buffer)?;
                    if read == 0 {
                        return Ok(());
                    }
                    writer
                        .wait_for_capacity(CONCURRENCY)
                        .await
                        .map_err(s3_error)?;
                    writer.write(&buffer[..read]);
                    total += read as u64;
                }
            }
            .await;
            match result {
                Ok(()) => {
                    writer.finish().await.map_err(s3_error)?;
                    Ok(total)
                }
                Err(error) => {
                    // The error that matters is the first; an abort that
                    // fails too leaves the uploaded parts in the bucket.
                    let _ = writer.abort().await;
                    Err(error)
                }
            }
        })
    }
}
