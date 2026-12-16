use core::sync::atomic::AtomicU64;
use core::sync::atomic::Ordering;
use core::time::Duration;
use std::path::Path;
use std::time::SystemTime;

use actix_web::web::Bytes;
use async_stream::try_stream;
use async_walkdir::WalkDir;
use camino::Utf8Component;
use camino::Utf8Path;
use camino::Utf8PathBuf;
use clap::Parser;
use futures::stream::StreamExt;
use futures::stream::TryStream;
use futures::stream::TryStreamExt;
use tokio::fs::create_dir_all;
use tokio::fs::remove_file;
use tokio::fs::rename;
use tokio::fs::symlink_metadata;
use tokio::fs::File;
use tokio::fs::OpenOptions;
use tokio::io::AsyncBufReadExt;
use tokio::io::AsyncWriteExt;
use tokio::io::BufReader;
use tokio::io::BufWriter;
use tracing::error;
use tracing::info;

use super::ReadStream;

#[derive(Clone, Debug, Parser)]
pub struct Config {
	#[clap(env = "FILESYSTEM_ROOT", long)]
	root: Utf8PathBuf
}

impl Config {
	pub fn repository(&self) -> Repository {
		Repository { root: self.root.clone() }
	}
}

#[derive(Debug, Clone)]
pub struct Repository {
	root: Utf8PathBuf
}

impl Repository {
	fn full_path(&self, path: &Utf8Path) -> Utf8PathBuf {
		let path = path.components().filter(|c| matches!(c, Utf8Component::Normal(_))).collect::<Utf8PathBuf>();
		self.root.join(path)
	}

	pub async fn read(&self, object: &Utf8Path, invalidation: Duration) -> Result<ReadStream, super::Error> {
		let path = self.full_path(object);
		let (age, length) = {
			let metadata = symlink_metadata(&path).await?;
			(SystemTime::now().duration_since(metadata.modified()?).unwrap_or_default(), metadata.len())
		};
		if (age > invalidation) {
			return Err(super::Error::ObjectTooOld(age.into()));
		}
		let mut file = BufReader::with_capacity(16384, File::open(path).await?);
		Ok(ReadStream::new(
			length,
			Box::pin(try_stream! {
				loop {
					let buf = file.fill_buf().await?;
					if(buf.is_empty()) {
						break;
					}
					let len = buf.len();
					yield Bytes::copy_from_slice(buf);
					file.consume(len);
				}
			})
		))
	}

	pub async fn write<S, E>(&self, object: &Utf8Path, reader: S) -> Result<(), super::Error>
	where
		S: TryStream<Ok = Bytes, Error = E> + Unpin,
		E: std::error::Error + From<std::io::Error> + Send + Sync + 'static,
		super::Error: From<E>
	{
		async fn _write<S, E>(path: &Utf8Path, mut reader: S) -> Result<(), super::Error>
		where
			S: TryStream<Ok = Bytes, Error = E> + Unpin,
			E: std::error::Error + From<std::io::Error> + Send + Sync + 'static,
			super::Error: From<E>
		{
			let file = OpenOptions::default().create_new(true).write(true).open(path).await?;
			let mut file = BufWriter::with_capacity(16384, file);
			while let Some(buf) = reader.try_next().await? {
				file.write_all(buf.as_ref()).await?;
			}
			Ok(file.flush().await?)
		}

		static SEQUENCE: AtomicU64 = AtomicU64::new(0);

		let path = self.full_path(object);
		if let Some(parent) = path.parent() {
			create_dir_all(parent).await?;
		}
		let partial = Utf8PathBuf::from(format!("{path}~{}-{}", std::process::id(), SEQUENCE.fetch_add(1, Ordering::Relaxed)));

		let result = match _write(&partial, reader).await {
			Ok(()) => rename(&partial, &path).await.map_err(Into::into),
			Err(e) => Err(e)
		};
		if (result.is_err()) {
			if let Err(error) = remove_file(&partial).await {
				error!(path = %partial, %error, "Error deleting partial object");
			}
		}
		result
	}

	pub async fn delete(&self, object: &Path) -> Result<(), std::io::Error> {
		let object = Utf8Path::from_path(object).ok_or(std::io::ErrorKind::InvalidInput)?;
		remove_file(self.full_path(object)).await
	}

	pub async fn delete_old_files(&self, older_than: SystemTime, prefix: &Utf8Path) -> Result<usize, super::Error> {
		let mut count = 0;
		let root = self.root.join(prefix);
		let mut entries = WalkDir::new(root);
		let mut first_iteration = true;
		while let Some(entry) = entries.next().await {
			let entry = match entry {
				Ok(v) => v,
				// If we get a NotFound error on the first iteration, it only means that we haven't cached anything under this prefix yet
				Err(e) if e.io().is_some_and(|io| io.kind() == std::io::ErrorKind::NotFound) && first_iteration => continue,
				Err(error) => {
					error!(path = %prefix, %error, "Error walking directory");
					continue;
				}
			};
			first_iteration = false;
			let path = entry.path();
			let metadata = match entry.metadata().await {
				Ok(v) => v,
				Err(error) => {
					error!(path = %path.display(), %error, "Error reading metadata");
					continue;
				}
			};
			if (!metadata.is_file()) {
				continue;
			}
			let modified = match metadata.modified() {
				Ok(v) => v,
				Err(error) => {
					error!(path = %path.display(), %error, "Error reading mtime");
					continue;
				}
			};
			if (modified < older_than) {
				match remove_file(&path).await {
					Ok(_) => info!(path = %path.display(), "Aged out"),
					Err(error) => {
						error!(path = %path.display(), %error, "Error deleting object");
						continue;
					}
				}
				count += 1;
			}
		}
		Ok(count)
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	fn scratch(name: &str) -> (Utf8PathBuf, Repository) {
		let base = Utf8PathBuf::try_from(std::env::temp_dir()).unwrap().join(format!("oci-registry-test-{}-{name}", std::process::id()));
		std::fs::create_dir_all(base.join("root/manifests")).unwrap();
		let repo = Repository { root: base.join("root") };
		(base, repo)
	}

	#[actix_web::test]
	async fn failed_write_keeps_the_previous_object() {
		let (base, repo) = scratch("failed-write");
		std::fs::write(base.join("root/manifests/latest"), "previous").unwrap();
		let chunks = futures::stream::iter([Ok(Bytes::from("partial")), Err(std::io::Error::other("upstream went away"))]);

		assert!(repo.write("manifests/latest".into(), chunks).await.is_err());

		assert_eq!(std::fs::read_to_string(base.join("root/manifests/latest")).unwrap(), "previous");
		assert_eq!(std::fs::read_dir(base.join("root/manifests")).unwrap().count(), 1);
		std::fs::remove_dir_all(base).unwrap();
	}

	#[actix_web::test]
	async fn empty_chunk_does_not_hide_a_later_error() {
		let (base, repo) = scratch("empty-chunk");
		let chunks = futures::stream::iter([Ok(Bytes::new()), Err(std::io::Error::other("digest mismatch"))]);

		assert!(repo.write("manifests/latest".into(), chunks).await.is_err());

		assert!(!base.join("root/manifests/latest").exists());
		std::fs::remove_dir_all(base).unwrap();
	}

	#[actix_web::test]
	async fn delete_is_relative_to_root() {
		let (base, repo) = scratch("relative");
		std::fs::write(base.join("root/manifests/latest"), "cached").unwrap();

		repo.delete("manifests/latest".as_ref()).await.unwrap();

		assert!(!base.join("root/manifests/latest").exists());
		std::fs::remove_dir_all(base).unwrap();
	}

	#[actix_web::test]
	async fn delete_cannot_leave_root() {
		let (base, repo) = scratch("escape");
		std::fs::write(base.join("canary"), "canary").unwrap();

		let result = repo.delete("manifests/../../canary".as_ref()).await;

		assert!(result.is_err());
		assert!(base.join("canary").exists());
		std::fs::remove_dir_all(base).unwrap();
	}
}
