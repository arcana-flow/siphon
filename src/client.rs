//! Synchronous application operations for embedding Siphon in Rust.

use std::path::Path;

use crate::app::{AppServices, download_foreground, refresh_foreground};
use crate::domain::{
    CookieSource, Creator, CreatorId, DownloadPreset, FollowedCreator, PresetName, PresetSummary,
    Timestamp, Upload, UploadId,
};
use crate::download::DownloadOutput;
use crate::download::{
    DownloadExecutionOptions, DownloadExecutionReport, DownloadPlanInput, DownloadStreamMode,
    YtDlpDownloader,
};
use crate::error::{AppError, StorageError};
use crate::platform::bilibili::BilibiliRefreshSource;
use crate::refresh::{RefreshCookiePolicy, RefreshSummary, follow_creator};
use crate::storage::{RemovePresetOutcome, SqliteStorage, Storage};

/// Synchronous creator, upload, refresh, preset, and download operations.
///
/// Open the same database as the CLI to share data and operation reservations.
/// The caller owns scheduling and task lifecycle.
pub struct Siphon {
    storage: SqliteStorage,
    refresh_source: BilibiliRefreshSource,
    downloader: YtDlpDownloader,
}

impl Siphon {
    /// Opens or initializes the SQLite database at the supplied path.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, StorageError> {
        Ok(Self {
            storage: SqliteStorage::open(path)?,
            refresh_source: BilibiliRefreshSource::new(),
            downloader: YtDlpDownloader::new(),
        })
    }

    /// Follows the Bilibili creator at the given URL.
    pub fn follow_creator(&self, url: &str) -> Result<FollowedCreator, AppError> {
        follow_creator(&self.storage, &self.refresh_source, url, Timestamp::now())
    }

    /// Lists actively followed creators.
    pub fn list_followed_creators(&self) -> Result<Vec<FollowedCreator>, StorageError> {
        self.storage.list_followed_creators()
    }

    /// Unfollows a creator and retains their discovered uploads.
    pub fn unfollow_creator(&self, id: CreatorId) -> Result<Creator, StorageError> {
        self.storage.unfollow_creator(id)
    }

    /// Refreshes one creator, or all followed creators when `creator_id` is absent.
    ///
    /// Individual creator failures are included in the returned summary.
    pub fn refresh(
        &self,
        creator_id: Option<CreatorId>,
        cookies: RefreshCookiePolicy,
    ) -> Result<RefreshSummary, AppError> {
        refresh_foreground(
            &AppServices {
                storage: &self.storage,
                refresh_source: &self.refresh_source,
                downloader: &self.downloader,
            },
            creator_id,
            cookies,
        )
    }

    /// Reads the saved default refresh cookie source.
    pub fn default_refresh_cookies(&self) -> Result<Option<CookieSource>, StorageError> {
        self.storage.get_default_refresh_cookies()
    }

    /// Saves the default refresh cookie source, or clears it when absent.
    pub fn set_default_refresh_cookies(
        &self,
        source: Option<&CookieSource>,
    ) -> Result<(), StorageError> {
        self.storage.set_default_refresh_cookies(source)
    }

    /// Lists pending uploads.
    pub fn list_pending_uploads(&self) -> Result<Vec<Upload>, StorageError> {
        self.storage.list_pending_uploads()
    }

    /// Marks a pending upload as ignored.
    pub fn ignore_upload(&self, id: UploadId) -> Result<Upload, StorageError> {
        self.storage.mark_upload_ignored(id)
    }

    /// Return an ignored upload to pending.
    pub fn unignore_upload(&self, id: UploadId) -> Result<Upload, StorageError> {
        self.storage.unignore_upload(id)
    }
    /// Downloads a URL or tracked upload with silent output.
    pub fn download(&self, plan: DownloadPlanInput) -> Result<DownloadExecutionReport, AppError> {
        self.download_with_output(plan, DownloadOutput::default())
    }

    /// Downloads a URL or tracked upload, streaming output to the supplied writers.
    /// A writer error is reported after recording any confirmed upload download.
    pub fn download_with_output(
        &self,
        plan: DownloadPlanInput,
        output: DownloadOutput<'_>,
    ) -> Result<DownloadExecutionReport, AppError> {
        download_foreground(&self.storage, plan, |request, tracking| {
            self.downloader.run(
                request,
                DownloadExecutionOptions {
                    stream_mode: DownloadStreamMode::CaptureSilent,
                    refuse_media_to_stdout: false,
                },
                tracking,
                &mut |_| {},
                Some(output),
            )
        })
    }

    /// Saves a named custom download preset.
    pub fn add_preset(
        &self,
        name: PresetName,
        args: Vec<String>,
    ) -> Result<DownloadPreset, StorageError> {
        self.storage.add_preset(name, args)
    }

    /// Lists download presets and identifies the default.
    pub fn list_presets(&self) -> Result<Vec<PresetSummary>, StorageError> {
        self.storage.list_presets()
    }

    /// Removes a custom preset and resets the default if it was selected.
    pub fn remove_preset(&self, name: &PresetName) -> Result<RemovePresetOutcome, StorageError> {
        self.storage.remove_preset(name)
    }

    /// Selects the default download preset.
    pub fn set_default_preset(&self, name: &PresetName) -> Result<DownloadPreset, StorageError> {
        self.storage.set_default_preset(name)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{self, Write};
    use std::process::Command;

    use super::*;
    use crate::domain::{DiscoveredUpload, Platform, UploadStatus};
    use crate::download::{DownloadTargetInput, PresetSelection};
    use crate::error::DownloadError;
    use crate::storage::{CommitRefreshRequest, FollowCreatorRequest};

    #[test]
    fn output_failure_still_records_confirmed_upload_download() {
        struct ClosedWriter;

        impl Write for ClosedWriter {
            fn write(&mut self, _: &[u8]) -> io::Result<usize> {
                Err(io::Error::new(io::ErrorKind::BrokenPipe, "closed output"))
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let stub = dir
            .path()
            .join(format!("yt-dlp{}", std::env::consts::EXE_SUFFIX));
        let fixture = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/yt_dlp_stub.rs");
        let rustc = std::env::var_os("RUSTC").unwrap_or_else(|| "rustc".into());
        assert!(
            Command::new(rustc)
                .arg("--edition=2024")
                .arg(fixture)
                .arg("-o")
                .arg(&stub)
                .status()
                .unwrap()
                .success()
        );

        let mut siphon = Siphon::open(dir.path().join("test.db")).unwrap();
        siphon.downloader = YtDlpDownloader::with_binary(stub).with_working_dir(dir.path());
        let followed_at = Timestamp::from_unix_seconds(100);
        let published_at = Timestamp::from_unix_seconds(200);
        let followed = siphon
            .storage
            .follow_creator(FollowCreatorRequest {
                platform: Platform::Bilibili,
                platform_creator_id: "123".into(),
                display_name: "Test creator".into(),
                followed_at,
            })
            .unwrap();
        siphon
            .storage
            .commit_refresh(CommitRefreshRequest {
                creator_id: followed.creator.id,
                expected_follow_id: followed.follow.id,
                expected_follow_time: followed_at,
                expected_checkpoint: followed_at,
                new_checkpoint: published_at,
                discovered_uploads: vec![DiscoveredUpload {
                    platform: Platform::Bilibili,
                    platform_upload_id: "BV1output".into(),
                    url: "https://www.bilibili.com/video/BV1output".into(),
                    title: "Test upload".into(),
                    published_at,
                }],
            })
            .unwrap();

        let id = siphon.list_pending_uploads().unwrap()[0].id;
        let plan = DownloadPlanInput {
            target: DownloadTargetInput::Upload(id),
            preset: PresetSelection::None,
            cookies: None,
            extra_args: vec![],
        };
        assert!(matches!(
            siphon.download_with_output(plan.clone(), DownloadOutput {
                stdout: Some(&mut ClosedWriter),
                stderr: None,
            }),
            Err(AppError::Download(DownloadError::Io(message))) if message.contains("closed output")
        ));
        assert_eq!(
            siphon.storage.get_upload(id).unwrap().status,
            UploadStatus::Downloaded
        );
        assert!(matches!(
            siphon.download(plan),
            Err(AppError::Storage(StorageError::UploadNotPending { upload_id, .. })) if upload_id == id
        ));
    }
}
