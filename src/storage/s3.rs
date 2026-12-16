use core::time::Duration;
use std::sync::Arc;
use std::time::SystemTime;

use actix_web::web::Bytes;
use clap::Parser;
use compact_str::CompactString;
use futures::stream::StreamExt;
use futures::stream::TryStream;
use futures::stream::TryStreamExt;
use object_store::aws::AmazonS3Builder;
use object_store::buffered::BufWriter;
use object_store::path::Path;
use object_store::ClientOptions;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use tokio::io::AsyncWriteExt;
use tracing::error;
use tracing::info;

use super::ReadStream;

#[derive(Clone, Debug, Parser)]
pub struct Config {
	#[clap(env = "S3_HOST", long)]
	host: Option<String>,
	#[clap(env = "S3_ACCESS_KEY", long)]
	access_key: CompactString,
	#[clap(env = "S3_SECRET_KEY", long)]
	secret_key: String,
	#[clap(env = "S3_REGION", long, default_value = "us-east-1")]
	region: CompactString,
	#[clap(env = "S3_BUCKET", long)]
	bucket: CompactString
}

fn path(object: &str) -> Result<Path, object_store::path::Error> {
	Path::parse(object.split('/').filter(|segment| !segment.is_empty()).collect::<Vec<_>>().join("/"))
}

fn endpoint_url(host: &str) -> String {
	let host = host.trim_end_matches('/');
	match host.contains("://") {
		true => host.to_owned(),
		false => format!("https://{host}")
	}
}

impl Config {
	pub fn repository(&self) -> Repository {
		let mut builder = AmazonS3Builder::new()
			.with_client_options(ClientOptions::new().with_timeout_disabled().with_read_timeout(Duration::from_secs(60)))
			.with_access_key_id(self.access_key.as_str())
			.with_secret_access_key(self.secret_key.as_str())
			.with_region(self.region.as_str())
			.with_bucket_name(self.bucket.as_str());
		if let Some(host) = &self.host {
			let endpoint = endpoint_url(host);
			builder = builder.with_allow_http(endpoint.starts_with("http://")).with_endpoint(endpoint);
		}
		Repository { inner: Arc::new(builder.build().unwrap()) }
	}
}

#[derive(Clone)]
pub struct Repository {
	inner: Arc<dyn ObjectStore>
}

impl Repository {
	pub async fn read(&self, object: &str, invalidation: Duration) -> Result<ReadStream, super::Error> {
		let object = self.inner.get(&path(object)?).await?;
		let age = SystemTime::now().duration_since(object.meta.last_modified.into()).unwrap_or_default();
		if (age > invalidation) {
			return Err(super::Error::ObjectTooOld(age.into()));
		}

		let length = object.meta.size;
		Ok(ReadStream::new(length, Box::pin(object.into_stream().map_err(std::io::Error::other))))
	}

	pub async fn write<S, E>(&self, object: &str, mut reader: S) -> Result<(), super::Error>
	where
		S: TryStream<Ok = Bytes, Error = E> + Unpin,
		super::Error: From<E>
	{
		let mut writer = BufWriter::new(self.inner.clone(), path(object)?);
		let result: Result<(), super::Error> = async {
			while let Some(chunk) = reader.try_next().await? {
				writer.put(chunk).await?;
			}
			Ok(())
		}
		.await;

		if let Err(e) = result {
			if let Err(error) = writer.abort().await {
				error!(%error, "Failed to abort upload");
			}
			return Err(e);
		}

		Ok(writer.shutdown().await?)
	}

	pub async fn delete(&self, object: &str) -> Result<(), super::Error> {
		Ok(self.inner.delete(&path(object)?).await?)
	}

	pub async fn delete_old_objects(&self, older_than: SystemTime, prefix: &str) -> Result<usize, super::Error> {
		let mut count = 0;
		let prefix = path(prefix)?;
		let mut stream = self.inner.list(Some(&prefix));
		while let Some(object) = stream.next().await {
			let object = object?;
			if (SystemTime::from(object.last_modified) < older_than) {
				match self.inner.delete(&object.location).await {
					Ok(_) => info!(object = %object.location, "Aged out"),
					Err(error) => {
						error!(object = %object.location, %error, "Error deleting object");
						continue;
					}
				};
				count += 1;
			}
		}
		Ok(count)
	}
}

#[cfg(test)]
mod tests {
	use futures::stream;
	use object_store::memory::InMemory;

	use super::*;

	const HOUR: Duration = Duration::from_secs(3600);

	fn repository() -> Repository {
		Repository { inner: Arc::new(InMemory::new()) }
	}

	async fn contents(repo: &Repository, object: &str) -> Vec<u8> {
		repo.read(object, HOUR).await.unwrap().into_inner().try_collect::<Vec<_>>().await.unwrap().concat()
	}

	#[actix_web::test]
	async fn writes_and_reads_objects() {
		let repo = repository();
		let chunks = stream::iter([Ok::<_, std::io::Error>(Bytes::from("hello ")), Ok(Bytes::new()), Ok(Bytes::from("world"))]);

		repo.write("blobs/sha256/ab/cd", chunks).await.unwrap();

		assert_eq!(contents(&repo, "blobs/sha256/ab/cd").await, b"hello world");
	}

	#[actix_web::test]
	async fn stores_nothing_when_the_source_fails() {
		let repo = repository();
		let chunks = stream::iter([Ok(Bytes::from("partial")), Err(std::io::Error::other("upstream went away"))]);

		assert!(repo.write("blobs/sha256/ab/cd", chunks).await.is_err());

		assert!(repo.read("blobs/sha256/ab/cd", HOUR).await.is_err());
	}

	#[actix_web::test]
	async fn ages_out_only_the_given_prefix() {
		let repo = repository();
		for object in ["manifests/docker.io/a/latest", "manifests/docker.io-mirror/a/latest"] {
			repo.write(object, stream::iter([Ok::<_, std::io::Error>(Bytes::from("x"))])).await.unwrap();
		}

		let count = repo.delete_old_objects(SystemTime::now() + HOUR, "manifests/docker.io").await.unwrap();

		assert_eq!(count, 1);
		assert_eq!(contents(&repo, "manifests/docker.io-mirror/a/latest").await, b"x");
	}

	#[actix_web::test]
	async fn ignores_empty_segments() {
		let repo = repository();

		repo.write("manifests//a/latest", stream::iter([Ok::<_, std::io::Error>(Bytes::from("x"))])).await.unwrap();

		assert_eq!(contents(&repo, "manifests/a/latest").await, b"x");
	}

	#[actix_web::test]
	async fn rejects_parent_segments() {
		assert!(repository().delete("manifests/../secret").await.is_err());
	}

	#[test]
	fn defaults_the_endpoint_to_https() {
		assert_eq!(endpoint_url("s3.example.com:7480"), "https://s3.example.com:7480");
		assert_eq!(endpoint_url("http://s3.example.com/"), "http://s3.example.com");
	}
}
