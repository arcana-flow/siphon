//! Media download integration contract, preset resolution, `yt-dlp` execution, and artifact rules.

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::ffi::{OsStr, OsString};
use std::fs::{self, OpenOptions};
use std::io::{self, ErrorKind, Read, Write};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::mpsc;
use std::thread;

use crate::background::{ProcessTrackerConfig, TrackedCommandSpec, spawn_tracked_command};
use crate::domain::{CookieSource, PresetName, Upload, UploadId, UploadStatus};
use crate::error::{AppError, DownloadError, StorageError};
use crate::jobs::{DownloadProgress, DownloadStage};
use crate::storage::Storage;

/// Default executable name used to invoke `yt-dlp`.
pub const DEFAULT_YT_DLP_BINARY: &str = "yt-dlp";

static NEXT_MANIFEST_SEQ: AtomicU64 = AtomicU64::new(1);

/// Known `yt-dlp` output/path type prefixes used in `-P TYPE:PATH` and `-o TYPE:TEMPLATE`.
const YT_DLP_PATH_TYPES: &[&str] = &[
    "home",
    "temp",
    "default",
    "chapter",
    "subtitle",
    "thumbnail",
    "description",
    "infojson",
    "pl_thumbnail",
    "pl_description",
    "pl_infojson",
    "pl_video",
    "link",
];

const MEDIA_EXTENSIONS: &[&str] = &[
    "mp4", "mkv", "webm", "flv", "mov", "avi", "wmv", "m4v", "ts", "mts", "m2ts", "3gp", "ogv",
    "mpg", "mpeg", "vob", "mp3", "m4a", "aac", "opus", "ogg", "oga", "flac", "wav", "wma", "alac",
    "aiff", "mka", "weba",
];

const SUBTITLE_EXTENSIONS: &[&str] = &[
    "srt", "vtt", "ass", "ssa", "lrc", "ttml", "srv1", "srv2", "srv3", "json3", "sub", "idx",
    "smi", "dfxp",
];

const IGNORED_EXTENSIONS: &[&str] = &[
    "part",
    "ytdl",
    "tmp",
    "temp",
    "frag",
    "aria2",
    "db",
    "db-wal",
    "db-shm",
    "sqlite",
    "sqlite3",
    "txt",
    "description",
    "xml",
    "jpg",
    "jpeg",
    "png",
    "webp",
    "gif",
    "conf",
    "cfg",
    "log",
];

/// Resolved target for a `yt-dlp` invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadTarget {
    /// Direct URL invocation (`siphon download <URL>`); never updates upload status.
    DirectUrl {
        /// User-supplied media or playlist URL.
        url: String,
    },
    /// Tracked upload invocation (`siphon download --upload <ID>`).
    TrackedUpload {
        /// Tracked upload record to download and potentially mark as `downloaded`.
        upload: Upload,
    },
}

impl DownloadTarget {
    /// Returns the URL passed to `yt-dlp`.
    #[must_use]
    pub fn url(&self) -> &str {
        match self {
            Self::DirectUrl { url } => url,
            Self::TrackedUpload { upload } => &upload.url,
        }
    }

    /// Returns `true` when this download is tied to a tracked upload.
    #[must_use]
    pub const fn is_tracked_upload(&self) -> bool {
        matches!(self, Self::TrackedUpload { .. })
    }
}

/// User target input prior to resolving tracked upload records from storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DownloadTargetInput {
    /// Direct URL supplied on the CLI.
    Url(String),
    /// Local upload ID supplied via `--upload <ID>`.
    Upload(UploadId),
    /// Explicit replacement of a downloaded upload.
    Redownload(UploadId),
}

/// How preset arguments are chosen for a `siphon download` invocation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PresetSelection {
    /// Use the active default preset stored in `download_preferences`.
    Default,
    /// Use the explicitly requested named preset (`--preset <NAME>`).
    Named(PresetName),
    /// Omit all preset arguments (`--no-preset`).
    None,
}

/// Unresolved download invocation produced by the CLI before touching storage.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadPlanInput {
    /// Direct URL or `--upload <ID>`.
    pub target: DownloadTargetInput,
    /// Preset selection mode.
    pub preset: PresetSelection,
    /// Cookie source explicitly supplied on this download invocation (never inherited from refresh).
    pub cookies: Option<CookieSource>,
    /// One-off `yt-dlp` arguments passed after `--` in exact supplied order.
    pub extra_args: Vec<String>,
}

/// Fully resolved request passed to a [`Downloader`] implementation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadRequest {
    /// Target URL or tracked upload.
    pub target: DownloadTarget,
    /// Resolved preset name, or `None` when `--no-preset` was specified.
    pub preset_name: Option<PresetName>,
    /// Ordered arguments from the selected preset.
    pub preset_args: Vec<String>,
    /// One-off arguments from after `--` in the exact order supplied.
    pub extra_args: Vec<String>,
    /// Explicit per-invocation cookie source, if supplied.
    pub cookies: Option<CookieSource>,
}

mod replacement;
pub use replacement::Replacement;
impl DownloadRequest {
    /// Returns `[preset_args..., extra_args...]` in the exact forwarding order required by README.
    #[must_use]
    pub fn forward_args(&self) -> Vec<String> {
        let mut args = Vec::with_capacity(self.preset_args.len() + self.extra_args.len());
        args.extend(self.preset_args.iter().cloned());
        args.extend(self.extra_args.iter().cloned());
        args
    }

    /// Assembles the full `yt-dlp` argument vector for this request.
    ///
    /// Order:
    /// 1. Preset arguments (omitted if `--no-preset`).
    /// 2. One-off extra arguments from after `--` in exact order.
    /// 3. Explicit cookie flags (`--cookies` or `--cookies-from-browser`), if any.
    /// 4. `--ignore-config` and `--no-playlist` when downloading `--upload <ID>`, keeping it
    ///    scoped to that single upload without reading external config files.
    /// 5. `"--"` followed by the target URL.
    #[must_use]
    pub fn build_yt_dlp_args(&self) -> Vec<String> {
        let mut args = self.forward_args();
        if let Some(cookies) = &self.cookies {
            match cookies {
                CookieSource::File(path) => {
                    args.push("--cookies".to_owned());
                    args.push(path.to_string_lossy().into_owned());
                }
                CookieSource::BrowserProfile(spec) => {
                    args.push("--cookies-from-browser".to_owned());
                    args.push(spec.clone());
                }
            }
        }
        if self.target.is_tracked_upload() {
            // Ensure `--upload <ID>` remains single-upload even if presets or ambient configs
            // specify playlists or external targets.
            args.push("--ignore-config".to_owned());
            args.push("--no-playlist".to_owned());
        }
        args.push("--".to_owned());
        args.push(self.target.url().to_owned());
        args
    }

    /// Validates that a tracked upload request cannot expand or displace its single target.
    pub fn validate(&self) -> Result<(), DownloadError> {
        ensure_no_nul("target URL", self.target.url())?;
        if self.target.url().trim().is_empty() {
            return Err(DownloadError::InvalidArguments {
                reason: "target URL cannot be empty".to_owned(),
            });
        }
        for arg in &self.preset_args {
            ensure_no_nul("preset argument", arg)?;
        }
        for arg in &self.extra_args {
            ensure_no_nul("extra argument", arg)?;
        }
        if self.target.is_tracked_upload() {
            validate_single_target_slice(&self.preset_args, "preset")?;
            validate_single_target_slice(&self.extra_args, "command-line")?;
        }
        Ok(())
    }
}

/// Outcome returned by a [`Downloader`] after running `yt-dlp` and checking artifacts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadOutcome {
    /// Whether `yt-dlp` exited successfully.
    pub succeeded: bool,
    /// Confirmed output artifact paths saved on disk (media or subtitles).
    ///
    /// Simulations (`--simulate`) or runs with no confirmed saved file leave this empty.
    pub confirmed_artifacts: Vec<PathBuf>,
}

impl DownloadOutcome {
    /// Returns `true` only when `yt-dlp` succeeded and at least one output artifact was confirmed.
    #[must_use]
    pub fn should_mark_downloaded(&self) -> bool {
        self.succeeded && !self.confirmed_artifacts.is_empty()
    }
}

/// Controls how a [`Downloader`] routes child `yt-dlp` standard I/O streams.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DownloadStreamMode {
    /// Ordinary CLI mode: `yt-dlp` stdout passes through to Siphon stdout and stderr passes through to Siphon stderr.
    #[default]
    Passthrough,
    /// Reserve Siphon stdout (e.g. `--json` mode): `yt-dlp` stdout is routed to Siphon stderr.
    RedirectStdoutToStderr,
    /// Background/silent mode: suppress forwarding `yt-dlp` stdout/stderr while still capturing attribution and error details.
    CaptureSilent,
}

/// Execution and stream-routing options for a [`Downloader`] invocation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct DownloadExecutionOptions {
    /// How child process standard I/O streams are handled.
    pub stream_mode: DownloadStreamMode,
    /// When `true`, reject effective `yt-dlp` options that stream media to stdout (`-o -`).
    pub refuse_media_to_stdout: bool,
}

impl DownloadExecutionOptions {
    /// Ordinary interactive/CLI passthrough mode.
    #[must_use]
    pub const fn passthrough() -> Self {
        Self {
            stream_mode: DownloadStreamMode::Passthrough,
            refuse_media_to_stdout: false,
        }
    }

    /// `--json` CLI mode: reserves stdout, redirects text `yt-dlp` output to stderr, and refuses media-to-stdout.
    #[must_use]
    pub const fn json_mode() -> Self {
        Self {
            stream_mode: DownloadStreamMode::RedirectStdoutToStderr,
            refuse_media_to_stdout: true,
        }
    }

    /// Background job capture mode: suppresses process stdio forwarding while capturing attribution and error output.
    #[must_use]
    pub const fn background_capture() -> Self {
        Self {
            stream_mode: DownloadStreamMode::CaptureSilent,
            refuse_media_to_stdout: true,
        }
    }
}

/// Downloader backend contract (invokes `yt-dlp` and verifies output artifacts in v1).
pub trait Downloader: Send + Sync {
    /// Executes the download described by `request` and reports confirmed output artifacts.
    fn download(&self, request: &DownloadRequest) -> Result<DownloadOutcome, DownloadError>;

    /// Executes the download using the requested [`DownloadExecutionOptions`].
    ///
    /// Default implementation performs preflight validation and delegates to [`Downloader::download`]
    /// so existing test/stub implementors continue to work unchanged.
    fn download_with_options(
        &self,
        request: &DownloadRequest,
        options: DownloadExecutionOptions,
    ) -> Result<DownloadOutcome, DownloadError> {
        request.validate()?;
        if options.refuse_media_to_stdout {
            let working_dir = env::current_dir().map_err(|err| {
                DownloadError::Io(format!("failed to determine working dir: {err}"))
            })?;
            ensure_no_media_to_stdout(request, &working_dir)?;
        }
        self.download(request)
    }

    /// Executes the download with explicit [`DownloadExecutionOptions`] while emitting structured
    /// [`DownloadProgress`] updates.
    fn download_with_progress(
        &self,
        request: &DownloadRequest,
        options: DownloadExecutionOptions,
        on_progress: &mut dyn FnMut(DownloadProgress),
    ) -> Result<DownloadOutcome, DownloadError> {
        let _ = on_progress;
        self.download_with_options(request, options)
    }

    /// Executes the download with optional OS child-process tracking for reservation/job
    /// reconciliation when the parent Siphon process dies abruptly.
    fn download_with_tracking(
        &self,
        request: &DownloadRequest,
        options: DownloadExecutionOptions,
        tracking: Option<&ProcessTrackerConfig>,
        on_progress: &mut dyn FnMut(DownloadProgress),
    ) -> Result<DownloadOutcome, DownloadError> {
        let _ = tracking;
        self.download_with_progress(request, options, on_progress)
    }
}

/// Placeholder [`Downloader`] implementation used until the `yt-dlp` backend is wired.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnimplementedDownloader;

impl Downloader for UnimplementedDownloader {
    fn download(&self, _request: &DownloadRequest) -> Result<DownloadOutcome, DownloadError> {
        Err(DownloadError::NotImplemented)
    }
}

/// Production [`Downloader`] implementation that invokes `yt-dlp` as a child process.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct YtDlpDownloader {
    binary: OsString,
    working_dir: Option<PathBuf>,
}

impl Default for YtDlpDownloader {
    fn default() -> Self {
        Self::new()
    }
}

impl YtDlpDownloader {
    /// Creates a downloader invoking `yt-dlp` from `PATH` in the current working directory.
    #[must_use]
    pub fn new() -> Self {
        Self {
            binary: OsString::from(DEFAULT_YT_DLP_BINARY),
            working_dir: None,
        }
    }

    /// Creates a downloader invoking the specified `yt-dlp` executable path or command name.
    #[must_use]
    pub fn with_binary(binary: impl Into<OsString>) -> Self {
        Self {
            binary: binary.into(),
            working_dir: None,
        }
    }

    /// Sets the working directory used when spawning the child `yt-dlp` process.
    #[must_use]
    pub fn with_working_dir(mut self, dir: impl Into<PathBuf>) -> Self {
        self.working_dir = Some(dir.into());
        self
    }

    /// Returns the configured executable path or command name.
    #[must_use]
    pub fn binary(&self) -> &OsStr {
        &self.binary
    }

    /// Returns the configured working directory override, if any.
    #[must_use]
    pub fn working_dir(&self) -> Option<&Path> {
        self.working_dir.as_deref()
    }

    fn resolve_effective_working_dir(&self) -> Result<PathBuf, DownloadError> {
        match &self.working_dir {
            Some(dir) => Ok(dir.clone()),
            None => std::env::current_dir().map_err(|err| {
                DownloadError::Io(format!("failed to determine working dir: {err}"))
            }),
        }
    }

    fn prepare_cookie_args(
        &self,
        cookies: Option<&CookieSource>,
    ) -> Result<Vec<OsString>, DownloadError> {
        let Some(source) = cookies else {
            return Ok(Vec::new());
        };
        match source {
            CookieSource::File(path) => {
                if path.as_os_str().is_empty() {
                    return Err(DownloadError::CookieSourceInvalid {
                        cookie_source: source.describe(),
                        reason: "cookie file path cannot be empty".to_owned(),
                    });
                }
                if path.to_string_lossy().contains('\0') {
                    return Err(DownloadError::CookieSourceInvalid {
                        cookie_source: source.describe(),
                        reason: "cookie file path contains null byte".to_owned(),
                    });
                }

                // If `working_dir` is overridden and the caller passed a relative path resolved
                // against the parent process's cwd, absolutize it so the child finds the file.
                let resolved_for_check = if path.is_relative() {
                    if let Some(dir) = &self.working_dir {
                        let in_working_dir = dir.join(path);
                        if in_working_dir.exists() {
                            in_working_dir
                        } else {
                            std::env::current_dir()
                                .map(|cwd| cwd.join(path))
                                .unwrap_or_else(|_| path.clone())
                        }
                    } else {
                        path.clone()
                    }
                } else {
                    path.clone()
                };

                let meta = fs::metadata(&resolved_for_check).map_err(|err| {
                    DownloadError::CookieSourceInvalid {
                        cookie_source: source.describe(),
                        reason: err.to_string(),
                    }
                })?;
                if !meta.is_file() {
                    return Err(DownloadError::CookieSourceInvalid {
                        cookie_source: source.describe(),
                        reason: "cookie path is not a regular file".to_owned(),
                    });
                }
                fs::File::open(&resolved_for_check).map_err(|err| {
                    DownloadError::CookieSourceInvalid {
                        cookie_source: source.describe(),
                        reason: format!("cookie file is not readable: {err}"),
                    }
                })?;

                let passed_path = if self.working_dir.is_some() && path.is_relative() {
                    resolved_for_check
                } else {
                    path.clone()
                };
                Ok(vec![
                    OsString::from("--cookies"),
                    passed_path.into_os_string(),
                ])
            }
            CookieSource::BrowserProfile(spec) => {
                if spec.trim().is_empty() || spec.contains('\0') {
                    return Err(DownloadError::CookieSourceInvalid {
                        cookie_source: source.describe(),
                        reason: "browser profile selector is invalid".to_owned(),
                    });
                }
                Ok(vec![
                    OsString::from("--cookies-from-browser"),
                    OsString::from(spec),
                ])
            }
        }
    }

    fn build_child_argv(
        &self,
        request: &DownloadRequest,
        manifest_path: Option<&Path>,
        include_progress_template: bool,
    ) -> Result<Vec<OsString>, DownloadError> {
        request.validate()?;
        let cookie_args = self.prepare_cookie_args(request.cookies.as_ref())?;

        let mut argv = Vec::with_capacity(
            request.preset_args.len() + request.extra_args.len() + cookie_args.len() + 12,
        );
        if let Some(manifest) = manifest_path {
            let escaped_manifest = escape_yt_dlp_outtmpl_literal(manifest);
            argv.push(OsString::from("--print-to-file"));
            argv.push(OsString::from(
                "after_move:{\"kind\":\"media\",\"id\":%(id)j,\"path\":%(filepath)j}",
            ));
            argv.push(escaped_manifest.clone());

            argv.push(OsString::from("--print-to-file"));
            argv.push(OsString::from(
                "after_video:{\"kind\":\"subtitles\",\"id\":%(id)j,\"subtitles\":%(requested_subtitles.:.filepath)j}",
            ));
            argv.push(escaped_manifest);
        }
        if include_progress_template {
            argv.push(OsString::from("--progress-template"));
            argv.push(OsString::from(SIPHON_PROGRESS_TEMPLATE));
        }

        for arg in &request.preset_args {
            argv.push(OsString::from(arg));
        }
        for arg in &request.extra_args {
            argv.push(OsString::from(arg));
        }
        argv.extend(cookie_args);
        if request.target.is_tracked_upload() {
            argv.push(OsString::from("--ignore-config"));
            argv.push(OsString::from("--no-playlist"));
        }
        argv.push(OsString::from("--"));
        argv.push(OsString::from(request.target.url()));
        Ok(argv)
    }
}

const SIPHON_PROGRESS_PREFIX: &str = "__SIPHON_PROGRESS__:";
const SIPHON_PROGRESS_TEMPLATE: &str = "download:__SIPHON_PROGRESS__:{\"status\":%(progress.status)j,\"downloaded_bytes\":%(progress.downloaded_bytes)j,\"total_bytes\":%(progress.total_bytes)j}";

impl Downloader for YtDlpDownloader {
    fn download(&self, request: &DownloadRequest) -> Result<DownloadOutcome, DownloadError> {
        self.download_with_options(request, DownloadExecutionOptions::passthrough())
    }

    fn download_with_options(
        &self,
        request: &DownloadRequest,
        options: DownloadExecutionOptions,
    ) -> Result<DownloadOutcome, DownloadError> {
        self.download_with_progress(request, options, &mut |_| {})
    }

    fn download_with_progress(
        &self,
        request: &DownloadRequest,
        options: DownloadExecutionOptions,
        on_progress: &mut dyn FnMut(DownloadProgress),
    ) -> Result<DownloadOutcome, DownloadError> {
        self.download_with_tracking(request, options, None, on_progress)
    }

    fn download_with_tracking(
        &self,
        request: &DownloadRequest,
        options: DownloadExecutionOptions,
        tracking: Option<&ProcessTrackerConfig>,
        on_progress: &mut dyn FnMut(DownloadProgress),
    ) -> Result<DownloadOutcome, DownloadError> {
        self.run(request, options, tracking, on_progress, None)
            .map(|(outcome, _)| outcome)
    }
}

impl YtDlpDownloader {
    pub(crate) fn run(
        &self,
        request: &DownloadRequest,
        options: DownloadExecutionOptions,
        tracking: Option<&ProcessTrackerConfig>,
        on_progress: &mut dyn FnMut(DownloadProgress),
        output: Option<DownloadOutput<'_>>,
    ) -> Result<(DownloadOutcome, io::Result<()>), DownloadError> {
        request.validate()?;
        let effective_working_dir = self.resolve_effective_working_dir()?;
        if options.refuse_media_to_stdout {
            ensure_no_media_to_stdout(request, &effective_working_dir)?;
        }
        let mut staged_request = request.clone();
        let replacement = Replacement::prepare(&mut staged_request, &effective_working_dir)?;
        let request = &staged_request;
        let forwarded = request.forward_args();
        let mode = InvocationMode::from_args(&forwarded);
        let attach_manifest = !has_info_only_exit_flag(&forwarded);
        let emit_progress =
            output.is_none() && matches!(options.stream_mode, DownloadStreamMode::CaptureSilent);
        let include_progress_template =
            emit_progress && attach_manifest && !has_user_progress_override(&forwarded);

        let manifest_guard = if attach_manifest {
            Some(TempManifestFile::create()?)
        } else {
            None
        };

        let argv = self.build_child_argv(
            request,
            manifest_guard.as_ref().map(TempManifestFile::path),
            include_progress_template,
        )?;

        if emit_progress {
            on_progress(DownloadProgress {
                stage: DownloadStage::Resolving,
                downloaded_bytes: None,
                total_bytes: None,
            });
        }

        let embedded = output.is_some();
        if !embedded {
            let _ = io::stdout().flush();
            let _ = io::stderr().flush();
        }
        let DownloadOutput { stdout, stderr } = output.unwrap_or_default();

        // Pass each argument directly without invoking a shell.
        let (inherit_stdin, pipe_stdout, create_no_window) = match options.stream_mode {
            DownloadStreamMode::Passthrough => (true, request.target.is_tracked_upload(), false),
            DownloadStreamMode::RedirectStdoutToStderr => (true, true, false),
            DownloadStreamMode::CaptureSilent => (false, true, true),
        };
        let spec = TrackedCommandSpec {
            binary: self.binary.as_os_str(),
            args: &argv,
            working_dir: self.working_dir.as_deref(),
            inherit_stdin,
            pipe_stdout,
            create_no_window,
        };

        let stdout_target = match options.stream_mode {
            DownloadStreamMode::Passthrough => StdoutForwardTarget::Stdout,
            DownloadStreamMode::RedirectStdoutToStderr => StdoutForwardTarget::Stderr,
            DownloadStreamMode::CaptureSilent => StdoutForwardTarget::None,
        };
        let forward_stderr = !matches!(options.stream_mode, DownloadStreamMode::CaptureSilent);

        let (mut child, child_guard) = spawn_tracked_command(&spec, tracking).map_err(|err| {
            if is_binary_unavailable_error(&err) {
                DownloadError::DownloaderUnavailable {
                    binary: self.binary.to_string_lossy().into_owned(),
                    reason: err.to_string(),
                }
            } else {
                DownloadError::Io(format!("failed to execute downloader process: {err}"))
            }
        })?;

        let child_stdout = child.take_stdout();
        let child_stderr = child.take_stderr();
        let mut tracker = DownloadProgressTracker::new(DownloadStage::Resolving);

        let (
            status,
            stdout_attribution_paths,
            stdout_fallback_err,
            stderr_captured,
            stdout_error,
            stderr_error,
        ) = thread::scope(|scope| {
            let (line_tx, line_rx) = if emit_progress {
                let (tx, rx) = mpsc::channel::<String>();
                (Some(tx), Some(rx))
            } else {
                (None, None)
            };

            let stdout_tx = line_tx.clone();
            let stdout_handle = child_stdout.map(|reader| {
                scope.spawn(move || {
                    stream_stdout_with_attribution(reader, stdout_target, stdout_tx, stdout)
                })
            });
            let stderr_tx = line_tx;
            let stderr_handle = child_stderr.map(|reader| {
                scope.spawn(move || {
                    stream_and_capture_stderr(reader, forward_stderr, stderr_tx, stderr)
                })
            });

            if let Some(rx) = line_rx {
                while let Ok(line) = rx.recv() {
                    if let Some(next) = tracker.observe_line(&line) {
                        on_progress(next);
                    }
                }
            }

            let status_res = child.wait();
            let (attr_paths, last_stdout_err, stdout_error) = match stdout_handle {
                Some(handle) => handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
                None => (Vec::new(), String::new(), Ok(())),
            };
            let (captured_stderr, stderr_error) = match stderr_handle {
                Some(handle) => handle
                    .join()
                    .unwrap_or_else(|panic| std::panic::resume_unwind(panic)),
                None => (String::new(), Ok(())),
            };
            (
                status_res,
                attr_paths,
                last_stdout_err,
                captured_stderr,
                stdout_error,
                stderr_error,
            )
        });

        drop(child_guard);

        let status = status.map_err(|err| {
            DownloadError::Io(format!("failed to wait for downloader process: {err}"))
        })?;

        if !status.success() {
            let detail = if stderr_captured.trim().is_empty() {
                stdout_fallback_err.trim().to_owned()
            } else {
                stderr_captured.trim().to_owned()
            };
            return Err(DownloadError::ProcessFailed {
                exit_code: status.code(),
                stderr: detail,
            });
        }

        let output_result = stdout_error.and(stderr_error);

        if emit_progress {
            on_progress(DownloadProgress {
                stage: DownloadStage::Verifying,
                downloaded_bytes: tracker.current.downloaded_bytes,
                total_bytes: tracker.current.total_bytes,
            });
        }

        if !mode.expects_artifacts() {
            return Ok((
                DownloadOutcome {
                    succeeded: true,
                    confirmed_artifacts: Vec::new(),
                },
                output_result,
            ));
        }

        let manifest_contents = match &manifest_guard {
            Some(guard) => fs::read_to_string(guard.path()).map_err(|err| {
                DownloadError::Io(format!(
                    "failed to read downloader artifact manifest '{}': {err}",
                    guard.path().display()
                ))
            })?,
            None => String::new(),
        };

        let path_hints = OutputPathHints::from_args(&forwarded, &effective_working_dir);
        let confirmed_artifacts = confirm_reported_artifacts(
            &request.target,
            mode,
            &path_hints,
            &effective_working_dir,
            &manifest_contents,
            &stdout_attribution_paths,
        );

        let confirmed_artifacts = match replacement {
            Some(stage) => stage
                .publish(confirmed_artifacts)
                .map_err(|e| DownloadError::Io(e.to_string()))?,
            None => confirmed_artifacts,
        };
        Ok((
            DownloadOutcome {
                succeeded: true,
                confirmed_artifacts,
            },
            output_result,
        ))
    }
}

/// Complete report returned by [`execute_download`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DownloadExecutionReport {
    /// Resolved request sent to the downloader.
    pub request: DownloadRequest,
    /// Downloader outcome and confirmed artifact paths.
    pub outcome: DownloadOutcome,
    /// Whether a tracked upload was transitioned to `downloaded`.
    pub marked_downloaded: bool,
}

/// Resolves preset/target inputs, executes the download, and updates tracked upload status.
///
/// Direct URL downloads never modify upload status even when the URL matches a tracked upload.
/// Tracked upload downloads update status only when `yt-dlp` succeeds and at least one output
/// artifact is confirmed.
pub fn execute_download(
    storage: &dyn Storage,
    downloader: &dyn Downloader,
    input: DownloadPlanInput,
) -> Result<DownloadExecutionReport, AppError> {
    execute_download_with_options(
        storage,
        downloader,
        input,
        DownloadExecutionOptions::passthrough(),
    )
}

/// Resolves preset and target inputs into a concrete [`DownloadRequest`] using current storage.
pub fn resolve_download_request(
    storage: &dyn Storage,
    input: DownloadPlanInput,
) -> Result<DownloadRequest, AppError> {
    let target = match input.target {
        DownloadTargetInput::Url(url) => DownloadTarget::DirectUrl { url },
        DownloadTargetInput::Upload(upload_id) | DownloadTargetInput::Redownload(upload_id) => {
            let upload = storage.get_upload(upload_id)?;
            let redownload = matches!(input.target, DownloadTargetInput::Redownload(_));
            if redownload && upload.status != UploadStatus::Downloaded {
                return Err(DownloadError::InvalidArguments {
                    reason: format!("Upload {upload_id} has not been downloaded yet"),
                }
                .into());
            }
            if !redownload && upload.status == UploadStatus::Downloaded {
                return Err(StorageError::UploadNotPending {
                    upload_id,
                    status: upload.status,
                }
                .into());
            }
            DownloadTarget::TrackedUpload { upload }
        }
    };

    let (preset_name, preset_args) = match input.preset {
        PresetSelection::None => (None, Vec::new()),
        PresetSelection::Named(name) => {
            let preset = storage.get_preset(&name)?;
            (Some(preset.name), preset.args)
        }
        PresetSelection::Default => {
            let preset = storage.get_default_preset()?;
            (Some(preset.name), preset.args)
        }
    };

    Ok(DownloadRequest {
        target,
        preset_name,
        preset_args,
        extra_args: input.extra_args,
        cookies: input.cookies,
    })
}

/// Resolves preset/target inputs, executes the download with explicit stream options, and updates
/// tracked upload status.
pub fn execute_download_with_options(
    storage: &dyn Storage,
    downloader: &dyn Downloader,
    input: DownloadPlanInput,
    options: DownloadExecutionOptions,
) -> Result<DownloadExecutionReport, AppError> {
    let request = resolve_download_request(storage, input)?;
    execute_resolved_download_with_options(storage, downloader, request, options)
}

/// Executes an already-resolved [`DownloadRequest`] with explicit stream options and updates
/// tracked upload status when artifacts are confirmed.
pub fn execute_resolved_download_with_options(
    storage: &dyn Storage,
    downloader: &dyn Downloader,
    request: DownloadRequest,
    options: DownloadExecutionOptions,
) -> Result<DownloadExecutionReport, AppError> {
    execute_resolved_download_with_tracking(storage, downloader, request, options, None)
}

/// Executes an already-resolved [`DownloadRequest`] with explicit stream options and optional
/// child-process tracking for reservation reconciliation, updating tracked upload status when
/// artifacts are confirmed.
pub fn execute_resolved_download_with_tracking(
    storage: &dyn Storage,
    downloader: &dyn Downloader,
    request: DownloadRequest,
    options: DownloadExecutionOptions,
    tracking: Option<&ProcessTrackerConfig>,
) -> Result<DownloadExecutionReport, AppError> {
    let outcome = downloader.download_with_tracking(&request, options, tracking, &mut |_| {})?;
    complete_download(storage, request, outcome)
}

pub(crate) fn complete_download(
    storage: &dyn Storage,
    request: DownloadRequest,
    outcome: DownloadOutcome,
) -> Result<DownloadExecutionReport, AppError> {
    let marked_downloaded = match &request.target {
        DownloadTarget::TrackedUpload { upload } if outcome.should_mark_downloaded() => {
            storage.mark_upload_downloaded(upload.id)?;
            true
        }
        _ => false,
    };

    Ok(DownloadExecutionReport {
        request,
        outcome,
        marked_downloaded,
    })
}

struct TempManifestFile {
    path: PathBuf,
}

impl TempManifestFile {
    fn create() -> Result<Self, DownloadError> {
        let dir = std::env::temp_dir();
        for _ in 0..32 {
            let seq = NEXT_MANIFEST_SEQ.fetch_add(1, Ordering::Relaxed);
            let candidate = dir.join(format!("siphon-yt-dlp-{}-{seq}.jsonl", std::process::id()));
            match OpenOptions::new()
                .create_new(true)
                .write(true)
                .open(&candidate)
            {
                Ok(_) => return Ok(Self { path: candidate }),
                Err(err) if err.kind() == ErrorKind::AlreadyExists => continue,
                Err(err) => {
                    return Err(DownloadError::Io(format!(
                        "failed to create downloader manifest file '{}': {err}",
                        candidate.display()
                    )));
                }
            }
        }
        Err(DownloadError::Io(
            "failed to allocate unique downloader manifest file".to_owned(),
        ))
    }

    fn path(&self) -> &Path {
        &self.path
    }
}

impl Drop for TempManifestFile {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

fn escape_yt_dlp_outtmpl_literal(path: &Path) -> OsString {
    match path.to_str() {
        Some(utf8) => OsString::from(utf8.replace('%', "%%")),
        None => path.as_os_str().to_os_string(),
    }
}

fn ensure_no_nul(label: &str, value: &str) -> Result<(), DownloadError> {
    if value.contains('\0') {
        return Err(DownloadError::InvalidArguments {
            reason: format!("{label} cannot contain null bytes"),
        });
    }
    Ok(())
}

fn is_binary_unavailable_error(err: &std::io::Error) -> bool {
    matches!(
        err.kind(),
        ErrorKind::NotFound
            | ErrorKind::PermissionDenied
            | ErrorKind::InvalidInput
            | ErrorKind::NotADirectory
    )
}

fn validate_single_target_slice(args: &[String], source: &str) -> Result<(), DownloadError> {
    let mut expect_values = 0usize;
    let mut active_flag = String::new();

    for arg in args {
        if expect_values > 0 {
            expect_values -= 1;
            continue;
        }

        if arg == "--" {
            return Err(DownloadError::InvalidArguments {
                reason: format!(
                    "{source} arguments cannot include '--' when downloading a tracked upload"
                ),
            });
        }

        if arg == "-" || !arg.starts_with('-') {
            return Err(DownloadError::InvalidArguments {
                reason: format!(
                    "{source} positional argument '{arg}' is not allowed when downloading a tracked upload"
                ),
            });
        }

        if let Some(rest) = arg.strip_prefix("--") {
            let (flag_name, has_eq) = match rest.split_once('=') {
                Some((name, _)) => (name, true),
                None => (rest, false),
            };
            let full_flag = format!("--{flag_name}");
            let Some(arity) = allowed_long_option_arity(flag_name) else {
                return Err(DownloadError::InvalidArguments {
                    reason: format!(
                        "{source} option '{full_flag}' is not permitted when downloading a tracked upload"
                    ),
                });
            };
            if has_eq && arity != 1 {
                return Err(DownloadError::InvalidArguments {
                    reason: format!(
                        "{source} option '{full_flag}' does not accept '=' inline syntax"
                    ),
                });
            }
            if !has_eq && arity > 0 {
                expect_values = arity;
                active_flag = full_flag;
            }
            continue;
        }

        // Short option (possibly bundled, e.g. `-qf best` or `-fbest`).
        let shorts = &arg[1..];
        for (idx, ch) in shorts.char_indices() {
            let Some(arity) = allowed_short_option_arity(ch) else {
                return Err(DownloadError::InvalidArguments {
                    reason: format!(
                        "{source} short option '-{ch}' is not permitted when downloading a tracked upload"
                    ),
                });
            };
            if arity > 0 {
                let has_inline_value = idx + ch.len_utf8() < shorts.len();
                if !has_inline_value {
                    expect_values = arity;
                    active_flag = format!("-{ch}");
                }
                break;
            }
        }
    }

    if expect_values > 0 {
        return Err(DownloadError::InvalidArguments {
            reason: format!(
                "{source} option '{active_flag}' is missing its argument value when downloading a tracked upload"
            ),
        });
    }

    Ok(())
}

/// Strict allowlist of safe canonical `yt-dlp` short options for `--upload <ID>`.
///
/// Explicitly rejects `-a` (`--batch-file`) and any unknown short option letters.
fn allowed_short_option_arity(ch: char) -> Option<usize> {
    match ch {
        'h' | 'U' | 'i' | 'q' | 'v' | 's' | 'j' | 'J' | 'g' | 'e' | 'F' | 'x' | 'k' | 'w' | 'c'
        | '4' | '6' | 'K' | 'X' => Some(0),
        'f' | 'I' | 'N' | 'o' | 'O' | 'p' | 'P' | 'r' | 'R' | 'S' | 't' | 'u' | '2' => Some(1),
        _ => None,
    }
}

/// Strict allowlist of canonical `yt-dlp` long options for `--upload <ID>`.
///
/// Excludes `--alias`, `--batch-file`, `--config-locations`, `--config-location`,
/// `--load-info-json`, all `optparse` prefix abbreviations, and all unknown options.
fn allowed_long_option_arity(flag_name: &str) -> Option<usize> {
    match flag_name {
        "help"
        | "version"
        | "update"
        | "no-update"
        | "ignore-errors"
        | "no-ignore-errors"
        | "abort-on-error"
        | "no-abort-on-error"
        | "dump-user-agent"
        | "list-extractors"
        | "extractor-descriptions"
        | "ignore-config"
        | "no-config"
        | "flat-playlist"
        | "no-flat-playlist"
        | "live-from-start"
        | "no-live-from-start"
        | "mark-watched"
        | "no-mark-watched"
        | "no-colors"
        | "quiet"
        | "no-quiet"
        | "no-warnings"
        | "simulate"
        | "no-simulate"
        | "ignore-no-formats-error"
        | "no-ignore-no-formats-error"
        | "skip-download"
        | "no-download"
        | "no-skip-download"
        | "dump-json"
        | "dump-single-json"
        | "force-write-archive"
        | "newline"
        | "no-progress"
        | "progress"
        | "console-title"
        | "verbose"
        | "dump-pages"
        | "write-pages"
        | "print-traffic"
        | "call-home"
        | "no-call-home"
        | "get-url"
        | "get-title"
        | "get-id"
        | "get-thumbnail"
        | "get-description"
        | "get-duration"
        | "get-filename"
        | "get-format"
        | "list-formats"
        | "list-subs"
        | "list-thumbnails"
        | "force-ipv4"
        | "force-ipv6"
        | "geo-bypass"
        | "no-geo-bypass"
        | "no-check-certificates"
        | "no-check-certificate"
        | "prefer-insecure"
        | "legacy-server-connect"
        | "bidi-workaround"
        | "yes-playlist"
        | "no-playlist"
        | "no-match-filters"
        | "no-break-match-filters"
        | "no-download-archive"
        | "include-ads"
        | "no-include-ads"
        | "break-on-existing"
        | "no-break-on-existing"
        | "break-on-reject"
        | "no-break-on-reject"
        | "break-per-input"
        | "no-break-per-input"
        | "lazy-playlist"
        | "no-lazy-playlist"
        | "playlist-random"
        | "playlist-reverse"
        | "no-playlist-reverse"
        | "skip-unavailable-fragments"
        | "abort-on-unavailable-fragments"
        | "no-abort-on-unavailable-fragments"
        | "keep-fragments"
        | "no-keep-fragments"
        | "no-resize-buffer"
        | "hls-use-mpegts"
        | "no-hls-use-mpegts"
        | "hls-prefer-native"
        | "hls-prefer-ffmpeg"
        | "restrict-filenames"
        | "no-restrict-filenames"
        | "windows-filenames"
        | "no-windows-filenames"
        | "no-overwrites"
        | "force-overwrites"
        | "no-force-overwrites"
        | "continue"
        | "no-continue"
        | "part"
        | "no-part"
        | "mtime"
        | "no-mtime"
        | "write-description"
        | "no-write-description"
        | "write-info-json"
        | "no-write-info-json"
        | "write-playlist-metafiles"
        | "no-write-playlist-metafiles"
        | "clean-info-json"
        | "no-clean-info-json"
        | "write-comments"
        | "no-write-comments"
        | "no-cookies"
        | "no-cookies-from-browser"
        | "no-cache-dir"
        | "rm-cache-dir"
        | "write-thumbnail"
        | "no-write-thumbnail"
        | "write-all-thumbnails"
        | "write-link"
        | "write-url-shortcut"
        | "write-webloc-shortcut"
        | "write-desktop-link"
        | "xattr-set-filesize"
        | "format-sort-force"
        | "no-format-sort-force"
        | "video-multistreams"
        | "no-video-multistreams"
        | "audio-multistreams"
        | "no-audio-multistreams"
        | "all-formats"
        | "no-all-formats"
        | "prefer-free-formats"
        | "no-prefer-free-formats"
        | "check-formats"
        | "check-all-formats"
        | "no-check-formats"
        | "allow-unplayable-formats"
        | "no-allow-unplayable-formats"
        | "write-subs"
        | "no-write-subs"
        | "write-sub"
        | "no-write-sub"
        | "write-auto-subs"
        | "no-write-auto-subs"
        | "write-auto-sub"
        | "no-write-auto-sub"
        | "all-subs"
        | "netrc"
        | "no-netrc"
        | "ap-list-mso"
        | "extract-audio"
        | "keep-video"
        | "no-keep-video"
        | "post-overwrites"
        | "no-post-overwrites"
        | "embed-subs"
        | "no-embed-subs"
        | "embed-thumbnail"
        | "no-embed-thumbnail"
        | "embed-metadata"
        | "no-embed-metadata"
        | "add-metadata"
        | "embed-chapters"
        | "no-embed-chapters"
        | "embed-info-json"
        | "no-embed-info-json"
        | "xattrs"
        | "no-exec"
        | "split-chapters"
        | "no-split-chapters"
        | "no-remove-chapters"
        | "force-keyframes-at-cuts"
        | "no-force-keyframes-at-cuts"
        | "no-sponsorblock"
        | "chapters-from-comments"
        | "no-chapters-from-comments" => Some(0),
        "update-to"
        | "use-extractors"
        | "plugin-dirs"
        | "js-runtimes"
        | "remote-components"
        | "wait-for-video"
        | "color"
        | "compat-options"
        | "preset-alias"
        | "print"
        | "progress-template"
        | "progress-delta"
        | "encoding"
        | "proxy"
        | "socket-timeout"
        | "source-address"
        | "impersonate"
        | "geo-verification-proxy"
        | "xff"
        | "user-agent"
        | "referer"
        | "add-headers"
        | "add-header"
        | "sleep-requests"
        | "sleep-interval"
        | "max-sleep-interval"
        | "sleep-subtitles"
        | "extractor-args"
        | "playlist-items"
        | "playlist-start"
        | "playlist-end"
        | "min-filesize"
        | "max-filesize"
        | "date"
        | "datebefore"
        | "dateafter"
        | "match-filters"
        | "match-filter"
        | "break-match-filters"
        | "age-limit"
        | "download-archive"
        | "max-downloads"
        | "skip-playlist-after-errors"
        | "match-title"
        | "reject-title"
        | "min-views"
        | "max-views"
        | "concurrent-fragments"
        | "limit-rate"
        | "throttled-rate"
        | "retries"
        | "file-access-retries"
        | "fragment-retries"
        | "extractor-retries"
        | "retry-sleep"
        | "buffer-size"
        | "http-chunk-size"
        | "external-downloader"
        | "downloader"
        | "external-downloader-args"
        | "downloader-args"
        | "download-sections"
        | "paths"
        | "output"
        | "output-na-placeholder"
        | "trim-filenames"
        | "cookies"
        | "cookies-from-browser"
        | "cache-dir"
        | "format"
        | "format-sort"
        | "merge-output-format"
        | "sub-format"
        | "sub-langs"
        | "sub-lang"
        | "username"
        | "password"
        | "twofactor"
        | "netrc-location"
        | "netrc-cmd"
        | "video-password"
        | "ap-mso"
        | "ap-username"
        | "ap-password"
        | "client-certificate"
        | "client-certificate-key"
        | "client-certificate-password"
        | "audio-format"
        | "audio-quality"
        | "remux-video"
        | "recode-video"
        | "postprocessor-args"
        | "ppa"
        | "concat-playlist"
        | "fixup"
        | "ffmpeg-location"
        | "exec"
        | "convert-subs"
        | "convert-subtitles"
        | "convert-thumbnails"
        | "remove-chapters"
        | "use-postprocessor"
        | "sponsorblock-mark"
        | "sponsorblock-remove"
        | "sponsorblock-chapter-title"
        | "sponsorblock-api" => Some(1),
        "print-to-file" | "parse-metadata" => Some(2),
        "replace-in-metadata" => Some(3),
        _ => None,
    }
}

fn known_arity_for_passthrough_scan(flag_name: &str) -> usize {
    match flag_name {
        "batch-file" | "config-locations" | "config-location" | "load-info-json" => 1,
        "alias" => 2,
        other => allowed_long_option_arity(other).unwrap_or(0),
    }
}

fn has_info_only_exit_flag(args: &[String]) -> bool {
    for arg in args {
        if arg == "--" {
            break;
        }
        if matches!(
            arg.as_str(),
            "--help"
                | "--version"
                | "--dump-user-agent"
                | "--list-extractors"
                | "--extractor-descriptions"
                | "-h"
        ) {
            return true;
        }
        if !arg.starts_with("--") && arg.starts_with('-') && arg != "-" && arg[1..].contains('h') {
            return true;
        }
    }
    false
}

fn has_user_progress_override(args: &[String]) -> bool {
    let mut expect_values = 0usize;
    for arg in args {
        if expect_values > 0 {
            expect_values -= 1;
            continue;
        }
        if arg == "--" {
            break;
        }
        if !arg.starts_with('-') || arg == "-" {
            continue;
        }
        if let Some(rest) = arg.strip_prefix("--") {
            let (raw_name, inline) = match rest.split_once('=') {
                Some((n, _)) => (n, true),
                None => (rest, false),
            };
            if matches!(raw_name, "quiet" | "no-progress" | "progress-template") {
                return true;
            }
            if !inline {
                expect_values = known_arity_for_passthrough_scan(raw_name);
            }
            continue;
        }

        let shorts = &arg[1..];
        for (idx, ch) in shorts.char_indices() {
            if ch == 'q' {
                return true;
            }
            if allowed_short_option_arity(ch) == Some(1) || ch == 'a' {
                let has_inline = idx + ch.len_utf8() < shorts.len();
                if !has_inline {
                    expect_values = 1;
                }
                break;
            }
        }
    }
    false
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum StdoutForwardTarget {
    Stdout,
    Stderr,
    None,
}

fn stream_stdout_with_attribution<R: Read>(
    mut reader: R,
    forward_target: StdoutForwardTarget,
    line_tx: Option<mpsc::Sender<String>>,
    mut output: Option<&mut (dyn Write + Send)>,
) -> (Vec<PathBuf>, String, io::Result<()>) {
    let mut write_result = Ok(());
    const MAX_ATTR_PATHS: usize = 1024;
    const MAX_LINE_BYTES: usize = 8192;

    let mut paths = Vec::new();
    let mut last_non_empty = String::new();
    let mut pending_line = Vec::new();
    let mut buf = [0u8; 4096];

    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let chunk = &buf[..n];
                forward_chunk(&mut output, &mut write_result, chunk);
                match forward_target {
                    StdoutForwardTarget::Stdout => {
                        let mut stdout = io::stdout().lock();
                        let _ = stdout.write_all(chunk);
                        let _ = stdout.flush();
                    }
                    StdoutForwardTarget::Stderr => {
                        let mut stderr = io::stderr().lock();
                        let _ = stderr.write_all(chunk);
                        let _ = stderr.flush();
                    }
                    StdoutForwardTarget::None => {}
                }

                for &byte in chunk {
                    if byte == b'\n' || byte == b'\r' {
                        process_streamed_stdout_line(
                            &mut pending_line,
                            &mut paths,
                            &mut last_non_empty,
                            MAX_ATTR_PATHS,
                            line_tx.as_ref(),
                        );
                    } else if pending_line.len() < MAX_LINE_BYTES {
                        pending_line.push(byte);
                    }
                }
            }
            Err(_) => break,
        }
    }
    if !pending_line.is_empty() {
        process_streamed_stdout_line(
            &mut pending_line,
            &mut paths,
            &mut last_non_empty,
            MAX_ATTR_PATHS,
            line_tx.as_ref(),
        );
    }
    (paths, last_non_empty, finish_output(output, write_result))
}

fn process_streamed_stdout_line(
    pending_line: &mut Vec<u8>,
    paths: &mut Vec<PathBuf>,
    last_non_empty: &mut String,
    max_attr_paths: usize,
    line_tx: Option<&mpsc::Sender<String>>,
) {
    if pending_line.is_empty() {
        return;
    }
    let text = String::from_utf8_lossy(pending_line);
    let trimmed = text.trim();
    if !trimmed.is_empty() {
        *last_non_empty = trimmed.to_owned();
        if let Some(tx) = line_tx {
            let _ = tx.send(trimmed.to_owned());
        }
        if paths.len() < max_attr_paths
            && let Some(path) = parse_stdout_artifact_line(trimmed)
        {
            paths.push(path);
        }
    }
    pending_line.clear();
}

fn stream_and_capture_stderr<R: Read>(
    mut reader: R,
    forward_to_stderr: bool,
    line_tx: Option<mpsc::Sender<String>>,
    mut output: Option<&mut (dyn Write + Send)>,
) -> (String, io::Result<()>) {
    let mut write_result = Ok(());
    const MAX_CAPTURE_BYTES: usize = 64 * 1024;
    const MAX_LINE_BYTES: usize = 8192;
    let mut captured = Vec::new();
    let mut pending_line = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match reader.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                let chunk = &buf[..n];
                forward_chunk(&mut output, &mut write_result, chunk);
                if forward_to_stderr {
                    let mut stderr = io::stderr().lock();
                    let _ = stderr.write_all(chunk);
                    let _ = stderr.flush();
                }
                if captured.len() < MAX_CAPTURE_BYTES {
                    let remaining = MAX_CAPTURE_BYTES - captured.len();
                    captured.extend_from_slice(&chunk[..chunk.len().min(remaining)]);
                }
                if let Some(tx) = line_tx.as_ref() {
                    for &byte in chunk {
                        if byte == b'\n' || byte == b'\r' {
                            if !pending_line.is_empty() {
                                let line = String::from_utf8_lossy(&pending_line).trim().to_owned();
                                if !line.is_empty() {
                                    let _ = tx.send(line);
                                }
                                pending_line.clear();
                            }
                        } else if pending_line.len() < MAX_LINE_BYTES {
                            pending_line.push(byte);
                        }
                    }
                }
            }
            Err(_) => break,
        }
    }
    if let Some(tx) = line_tx.as_ref()
        && !pending_line.is_empty()
    {
        let line = String::from_utf8_lossy(&pending_line).trim().to_owned();
        if !line.is_empty() {
            let _ = tx.send(line);
        }
    }
    (
        String::from_utf8_lossy(&captured).into_owned(),
        finish_output(output, write_result),
    )
}

struct DownloadProgressTracker {
    current: DownloadProgress,
}

impl DownloadProgressTracker {
    fn new(initial_stage: DownloadStage) -> Self {
        Self {
            current: DownloadProgress {
                stage: initial_stage,
                downloaded_bytes: None,
                total_bytes: None,
            },
        }
    }

    fn observe_line(&mut self, raw_line: &str) -> Option<DownloadProgress> {
        let next = parse_download_progress_line(raw_line, &self.current)?;
        if next == self.current {
            return None;
        }
        self.current = next.clone();
        Some(next)
    }
}

fn parse_download_progress_line(
    raw_line: &str,
    current: &DownloadProgress,
) -> Option<DownloadProgress> {
    let line = raw_line.trim();
    if line.is_empty() {
        return None;
    }

    if let Some(payload) = line.strip_prefix(SIPHON_PROGRESS_PREFIX) {
        let val: serde_json::Value = serde_json::from_str(payload.trim()).ok()?;
        let obj = val.as_object()?;
        let downloaded_bytes = obj
            .get("downloaded_bytes")
            .and_then(serde_json::Value::as_u64);
        let total_bytes = obj
            .get("total_bytes")
            .and_then(serde_json::Value::as_u64)
            .filter(|&bytes| bytes > 0);
        return Some(DownloadProgress {
            stage: DownloadStage::Downloading,
            downloaded_bytes,
            total_bytes,
        });
    }

    if is_post_processing_line(line) {
        return Some(DownloadProgress {
            stage: DownloadStage::PostProcessing,
            downloaded_bytes: current.downloaded_bytes,
            total_bytes: current.total_bytes,
        });
    }

    if let Some(rest) = line.strip_prefix("[download]") {
        let trimmed = rest.trim();
        if let Some((downloaded_bytes, total_bytes)) = parse_standard_download_progress(trimmed) {
            return Some(DownloadProgress {
                stage: DownloadStage::Downloading,
                downloaded_bytes,
                total_bytes,
            });
        }
        if trimmed.starts_with("Destination:")
            || trimmed.starts_with("Downloading ")
            || trimmed.ends_with(" has already been downloaded")
        {
            return Some(DownloadProgress {
                stage: DownloadStage::Downloading,
                downloaded_bytes: current.downloaded_bytes,
                total_bytes: current.total_bytes,
            });
        }
        return None;
    }

    if current.stage == DownloadStage::Preparing
        && (line.starts_with("[info] ")
            || line.starts_with("[BiliBili] ")
            || line.starts_with("[bilibili] ")
            || line.starts_with("[youtube] ")
            || line.starts_with("[generic] "))
    {
        return Some(DownloadProgress {
            stage: DownloadStage::Resolving,
            downloaded_bytes: None,
            total_bytes: None,
        });
    }

    None
}

fn is_post_processing_line(line: &str) -> bool {
    const PREFIXES: &[&str] = &[
        "[Merger]",
        "[ExtractAudio]",
        "[VideoRemuxer]",
        "[VideoConvertor]",
        "[EmbedSubtitle]",
        "[EmbedThumbnail]",
        "[MoveFiles]",
        "[Metadata]",
        "[SplitChapters]",
        "[ModifyChapters]",
        "[SponsorBlock]",
        "[Fixup",
    ];
    PREFIXES.iter().any(|prefix| line.starts_with(prefix))
}

fn parse_standard_download_progress(body: &str) -> Option<(Option<u64>, Option<u64>)> {
    if let Some((pct_part, after_pct)) = body.split_once('%') {
        let pct: f64 = pct_part.trim().parse().ok()?;
        if !(0.0..=100.0).contains(&pct) {
            return None;
        }
        let after_of = after_pct.trim().strip_prefix("of")?.trim();
        if after_of.starts_with('~')
            || after_of.starts_with("Unknown")
            || after_of.starts_with("N/A")
        {
            return Some((None, None));
        }
        let size_token = after_of.split_whitespace().next()?;
        let total = parse_byte_size(size_token)?;
        let downloaded = if pct >= 100.0 {
            total
        } else {
            ((pct / 100.0) * (total as f64))
                .round()
                .clamp(0.0, total as f64) as u64
        };
        return Some((Some(downloaded), Some(total)));
    }

    // Format without percentage: e.g. `512B / 1024B` or `5.00MiB at 2.00MiB/s`
    if let Some((left, right)) = body.split_once('/') {
        let dl = parse_byte_size(left.split_whitespace().next()?)?;
        let right_trim = right.trim();
        let total = if right_trim.starts_with('~') || right_trim.starts_with("Unknown") {
            None
        } else {
            right_trim
                .split_whitespace()
                .next()
                .and_then(parse_byte_size)
        };
        return Some((Some(dl), total));
    }

    if let Some((left, _)) = body.split_once(" at ") {
        let dl = parse_byte_size(left.trim())?;
        return Some((Some(dl), None));
    }

    None
}

fn parse_byte_size(token: &str) -> Option<u64> {
    let trimmed = token.trim();
    if trimmed.is_empty() || trimmed.starts_with('~') {
        return None;
    }
    let suffixes: &[(&str, f64)] = &[
        ("TiB", 1024.0 * 1024.0 * 1024.0 * 1024.0),
        ("GiB", 1024.0 * 1024.0 * 1024.0),
        ("MiB", 1024.0 * 1024.0),
        ("KiB", 1024.0),
        ("TB", 1000.0 * 1000.0 * 1000.0 * 1000.0),
        ("GB", 1000.0 * 1000.0 * 1000.0),
        ("MB", 1000.0 * 1000.0),
        ("KB", 1000.0),
        ("kB", 1000.0),
        ("bytes", 1.0),
        ("B", 1.0),
    ];
    for &(suffix, mult) in suffixes {
        if let Some(num_str) = trimmed.strip_suffix(suffix) {
            let value: f64 = num_str.trim().parse().ok()?;
            if !value.is_finite() || value < 0.0 {
                return None;
            }
            return Some((value * mult).round() as u64);
        }
    }
    None
}

/// Rejects invocations whose effective `yt-dlp` output templates would stream media to stdout
/// (`-o -`), evaluating active presets, extra arguments, aliases, and `yt-dlp` configuration files.
///
/// ## Bounded semantics
///
/// - Tracks each media output template type independently (`default`/untyped, `pl_video`, and
///   `chapter`) so non-default templates (for example `-o chapter:chapter.mp4`) cannot mask an
///   active `-o -` on another media template.
/// - Evaluates `preset_args` and `extra_args` (up to `--`), `--alias` expansions (bounded to 64
///   expansions), `--ignore-config`/`--no-config`, `--no-config-locations`, `--config-locations` /
///   `--config-location` (and unambiguous `--config*` prefixes, bounded to depth 8 with canonical
///   cycle detection), `-P`/`--paths` home directory `yt-dlp.conf`, and standard `yt-dlp`
///   System/User/Home configuration locations.
/// - Rejects explicit stdin configuration (`--config-locations -`) in reserved-output mode because
///   stdin options cannot be inspected statically before spawning `yt-dlp`.
/// - Does not execute external `yt-dlp` plugins, expand dynamic shell/environment syntax, or
///   resolve arbitrary `optparse` abbreviations beyond the recognized configuration and output
///   options.
pub fn ensure_no_media_to_stdout(
    request: &DownloadRequest,
    working_dir: &Path,
) -> Result<(), DownloadError> {
    ensure_no_media_to_stdout_with_env(request, working_dir, &|key| env::var_os(key))
}

fn ensure_no_media_to_stdout_with_env(
    request: &DownloadRequest,
    working_dir: &Path,
    get_env: &dyn Fn(&str) -> Option<OsString>,
) -> Result<(), DownloadError> {
    let mut state = EffectiveOutputScan::default();
    let preset_label = request
        .preset_name
        .as_ref()
        .map_or_else(|| "preset".to_owned(), |name| format!("preset '{name}'"));

    if request.target.is_tracked_upload() {
        state.scan_tokens(&request.preset_args, &preset_label, false);
        state.scan_tokens(&request.extra_args, "command-line arguments", false);
    } else {
        // First inspect CLI/preset args for `--ignore-config`, `--no-config`, `--paths`,
        // `--alias`, `--no-config-locations`, and `--config-locations` / `--config-location`.
        let mut discovery = EffectiveOutputScan::default();
        discovery.scan_tokens(&request.preset_args, &preset_label, true);
        discovery.scan_tokens(&request.extra_args, "command-line arguments", true);

        let home_config_dir = discovery
            .home_dir_override
            .as_deref()
            .map(|p| {
                if p.is_relative() {
                    working_dir.join(p)
                } else {
                    p.to_path_buf()
                }
            })
            .unwrap_or_else(|| working_dir.to_path_buf());

        let mut visited = BTreeSet::new();
        if !discovery.ignore_config {
            // Upstream yt-dlp checks Home -> User -> System to stop early on `--ignore-config`,
            // then applies surviving configs lowest-to-highest (System -> User -> Home).
            let mut active_defaults = Vec::new();
            for conf_path in default_yt_dlp_config_candidates_high_to_low(&home_config_dir, get_env)
            {
                if !conf_path.is_file() {
                    continue;
                }
                let has_ignore = file_contains_ignore_config(&conf_path);
                active_defaults.push(conf_path);
                if has_ignore {
                    break;
                }
            }
            for conf_path in active_defaults.into_iter().rev() {
                load_config_file_recursive(&conf_path, working_dir, &mut visited, &mut state, 0)?;
            }
        }
        for explicit_conf in discovery.config_locations {
            if explicit_conf == Path::new("-") {
                return Err(stdin_config_disallowed_error());
            }
            let resolved = resolve_config_location_path(&explicit_conf, working_dir);
            load_config_file_recursive(&resolved, working_dir, &mut visited, &mut state, 0)?;
        }

        state.scan_tokens(&request.preset_args, &preset_label, false);
        state.scan_tokens(&request.extra_args, "command-line arguments", false);
    }

    for (template, source_detail) in state.media_output_templates.into_values() {
        if is_stdout_output_template(&template) {
            return Err(DownloadError::MediaToStdoutDisallowed { source_detail });
        }
    }
    Ok(())
}

#[derive(Default)]
struct EffectiveOutputScan {
    aliases: BTreeMap<String, Vec<String>>,
    ignore_config: bool,
    config_locations: Vec<PathBuf>,
    home_dir_override: Option<PathBuf>,
    media_output_templates: BTreeMap<String, (String, String)>,
}

impl EffectiveOutputScan {
    fn scan_tokens(&mut self, tokens: &[String], source_label: &str, discovery_only: bool) {
        const MAX_ALIAS_EXPANSIONS: usize = 64;
        let mut queue: Vec<String> = tokens.to_vec();
        let mut i = 0usize;
        let mut expansions = 0usize;
        let initial_config_len = self.config_locations.len();

        while i < queue.len() {
            let arg = queue[i].clone();
            if arg == "--" {
                break;
            }
            if !arg.starts_with('-') || arg == "-" {
                i += 1;
                continue;
            }
            if let Some(expansion) = self.aliases.get(&arg).cloned()
                && expansions < MAX_ALIAS_EXPANSIONS
            {
                expansions += 1;
                queue.splice(i..=i, expansion);
                continue;
            }

            if let Some(rest) = arg.strip_prefix("--") {
                let (raw_name, inline_val) = match rest.split_once('=') {
                    Some((name, val)) => (name, Some(val.to_owned())),
                    None => (rest, None),
                };
                let canonical = resolve_passthrough_long_flag(raw_name);
                match canonical {
                    "ignore-config" | "no-config" => {
                        self.ignore_config = true;
                    }
                    "no-config-locations" => {
                        self.config_locations.truncate(initial_config_len);
                    }
                    "config-locations" => {
                        let val = inline_val
                            .as_deref()
                            .map(str::to_owned)
                            .or_else(|| queue.get(i + 1).cloned());
                        if let Some(path) = val {
                            self.config_locations.push(PathBuf::from(path));
                        }
                    }
                    "paths" => {
                        let val = inline_val
                            .as_deref()
                            .map(str::to_owned)
                            .or_else(|| queue.get(i + 1).cloned());
                        if let Some(raw_path) = val {
                            self.record_home_path(&raw_path);
                        }
                    }
                    "alias" => {
                        if let (Some(flag), Some(body)) = (queue.get(i + 1), queue.get(i + 2)) {
                            self.aliases
                                .insert(flag.clone(), tokenize_config_line(body));
                        }
                    }
                    "output" if !discovery_only => {
                        let val = inline_val
                            .as_deref()
                            .map(str::to_owned)
                            .or_else(|| queue.get(i + 1).cloned());
                        if let Some(template) = val {
                            self.record_output_template(template, source_label);
                        }
                    }
                    _ => {}
                }
                if inline_val.is_none() {
                    i += 1 + known_arity_for_passthrough_scan(canonical);
                } else {
                    i += 1;
                }
                continue;
            }

            let shorts = &arg[1..];
            let mut extra_consumed = 0usize;
            for (idx, ch) in shorts.char_indices() {
                if ch == 'o' || ch == 'P' {
                    let inline = &shorts[idx + ch.len_utf8()..];
                    let val = if inline.is_empty() {
                        extra_consumed = 1;
                        queue.get(i + 1).cloned()
                    } else {
                        Some(inline.to_owned())
                    };
                    if let Some(val) = val {
                        if ch == 'o' {
                            if !discovery_only {
                                self.record_output_template(val, source_label);
                            }
                        } else {
                            self.record_home_path(&val);
                        }
                    }
                    break;
                }
                if allowed_short_option_arity(ch) == Some(1) || ch == 'a' {
                    let has_inline = idx + ch.len_utf8() < shorts.len();
                    if !has_inline {
                        extra_consumed = 1;
                    }
                    break;
                }
            }
            i += 1 + extra_consumed;
        }
    }

    fn record_home_path(&mut self, raw: &str) {
        let (kind, rest) = split_yt_dlp_type_prefix(raw.trim());
        if (kind.is_none() || kind.as_deref() == Some("home")) && !rest.is_empty() {
            self.home_dir_override = Some(PathBuf::from(rest));
        }
    }

    fn record_output_template(&mut self, template: String, source_label: &str) {
        let (kind, _) = split_yt_dlp_type_prefix(template.trim());
        let key = match kind.as_deref() {
            None | Some("default") => "default",
            Some("pl_video") => "pl_video",
            Some("chapter") => "chapter",
            Some(_) => return,
        };
        self.media_output_templates
            .insert(key.to_owned(), (template, source_label.to_owned()));
    }
}

fn resolve_passthrough_long_flag(raw_name: &str) -> &str {
    match raw_name {
        "ignore-config" | "no-config" | "no-config-locations" | "alias" | "output" | "paths" => {
            raw_name
        }
        "config-locations" | "config-location" | "config" => "config-locations",
        other if "config-locations".starts_with(other) && other.len() >= "config".len() => {
            "config-locations"
        }
        other if "ignore-config".starts_with(other) && other.len() >= "ignore-con".len() => {
            "ignore-config"
        }
        other if "no-config-locations".starts_with(other) && other.len() >= "no-config-".len() => {
            "no-config-locations"
        }
        other => other,
    }
}

fn is_stdout_output_template(raw: &str) -> bool {
    let trimmed = raw.trim();
    if trimmed == "-" {
        return true;
    }
    let (kind, rest) = split_yt_dlp_type_prefix(trimmed);
    matches!(kind.as_deref(), Some("default" | "pl_video" | "chapter")) && rest.trim() == "-"
}

fn default_yt_dlp_config_candidates_high_to_low(
    home_config_dir: &Path,
    get_env: &dyn Fn(&str) -> Option<OsString>,
) -> Vec<PathBuf> {
    let mut paths = vec![home_config_dir.join("yt-dlp.conf")];
    let non_empty_path = |key: &str| get_env(key).filter(|v| !v.is_empty()).map(PathBuf::from);

    #[cfg(windows)]
    {
        if let Some(home) = non_empty_path("USERPROFILE").or_else(|| non_empty_path("HOME")) {
            paths.push(home.join(".yt-dlp").join("config.txt"));
            paths.push(home.join(".yt-dlp").join("config"));
            paths.push(home.join("yt-dlp.conf.txt"));
            paths.push(home.join("yt-dlp.conf"));
        }
        if let Some(appdata) = non_empty_path("APPDATA") {
            paths.push(appdata.join("yt-dlp").join("config.txt"));
            paths.push(appdata.join("yt-dlp").join("config"));
            paths.push(appdata.join("yt-dlp.conf"));
        }
    }

    #[cfg(not(windows))]
    {
        let home = non_empty_path("HOME");
        if let Some(home) = &home {
            paths.push(home.join(".yt-dlp").join("config.txt"));
            paths.push(home.join(".yt-dlp").join("config"));
            paths.push(home.join("yt-dlp.conf.txt"));
            paths.push(home.join("yt-dlp.conf"));
        }
        if let Some(xdg) =
            non_empty_path("XDG_CONFIG_HOME").or_else(|| home.as_ref().map(|h| h.join(".config")))
        {
            paths.push(xdg.join("yt-dlp").join("config.txt"));
            paths.push(xdg.join("yt-dlp").join("config"));
            paths.push(xdg.join("yt-dlp.conf"));
        }
        paths.push(PathBuf::from("/etc/yt-dlp/config.txt"));
        paths.push(PathBuf::from("/etc/yt-dlp/config"));
        paths.push(PathBuf::from("/etc/yt-dlp.conf"));
    }

    paths
}

fn file_contains_ignore_config(path: &Path) -> bool {
    let Ok(contents) = fs::read_to_string(path) else {
        return false;
    };
    let mut tokens = Vec::new();
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        tokens.extend(tokenize_config_line(trimmed));
    }
    let mut scan = EffectiveOutputScan::default();
    scan.scan_tokens(&tokens, "config", true);
    scan.ignore_config
}

fn resolve_config_location_path(raw: &Path, working_dir: &Path) -> PathBuf {
    let resolved = if raw.is_relative() {
        working_dir.join(raw)
    } else {
        raw.to_path_buf()
    };
    if resolved.is_dir() {
        let primary = resolved.join("yt-dlp.conf");
        if primary.is_file() {
            return primary;
        }
        let alt = resolved.join("yt-dlp.conf.txt");
        if alt.is_file() {
            return alt;
        }
    }
    resolved
}

fn stdin_config_disallowed_error() -> DownloadError {
    DownloadError::InvalidArguments {
        reason: "reading yt-dlp configuration from stdin ('--config-locations -') is not allowed when --json or --background is enabled because output targets cannot be verified".to_owned(),
    }
}

fn load_config_file_recursive(
    path: &Path,
    working_dir: &Path,
    visited: &mut BTreeSet<PathBuf>,
    state: &mut EffectiveOutputScan,
    depth: usize,
) -> Result<(), DownloadError> {
    const MAX_CONFIG_DEPTH: usize = 8;
    if depth >= MAX_CONFIG_DEPTH || !path.is_file() {
        return Ok(());
    }
    let key = fs::canonicalize(path).unwrap_or_else(|_| path.to_path_buf());
    if !visited.insert(key) {
        return Ok(());
    }
    let Ok(contents) = fs::read_to_string(path) else {
        return Ok(());
    };
    let mut tokens = Vec::new();
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            continue;
        }
        tokens.extend(tokenize_config_line(trimmed));
    }

    let prev_len = state.config_locations.len();
    let label = format!("yt-dlp config '{}'", path.display());
    state.scan_tokens(&tokens, &label, false);
    let newly_added: Vec<PathBuf> = state.config_locations[prev_len..].to_vec();
    for nested in newly_added {
        if nested == Path::new("-") {
            return Err(stdin_config_disallowed_error());
        }
        let resolved = resolve_config_location_path(&nested, working_dir);
        load_config_file_recursive(&resolved, working_dir, visited, state, depth + 1)?;
    }
    Ok(())
}

fn tokenize_config_line(line: &str) -> Vec<String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut quote: Option<char> = None;
    let mut chars = line.chars().peekable();

    while let Some(ch) = chars.next() {
        match quote {
            Some(q) => {
                if ch == q {
                    quote = None;
                } else if ch == '\\' && q == '"' {
                    if let Some(&next) = chars.peek()
                        && (next == '"' || next == '\\')
                    {
                        current.push(chars.next().unwrap());
                    } else {
                        current.push(ch);
                    }
                } else {
                    current.push(ch);
                }
                in_token = true;
            }
            None => {
                if ch == '#' && !in_token {
                    break;
                }
                if ch.is_whitespace() {
                    if in_token {
                        tokens.push(std::mem::take(&mut current));
                        in_token = false;
                    }
                } else if ch == '\'' || ch == '"' {
                    quote = Some(ch);
                    in_token = true;
                } else if ch == '\\' {
                    if let Some(next) = chars.next() {
                        current.push(next);
                        in_token = true;
                    }
                } else {
                    current.push(ch);
                    in_token = true;
                }
            }
        }
    }

    if in_token {
        tokens.push(current);
    }
    tokens
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InvocationMode {
    DownloadMediaOrSubs,
    SubtitleOnly,
    SimulatedOrNoDownload,
}

impl InvocationMode {
    fn expects_artifacts(self) -> bool {
        !matches!(self, Self::SimulatedOrNoDownload)
    }

    fn from_args(args: &[String]) -> Self {
        let mut explicit_simulate: Option<bool> = None;
        let mut implicit_simulate = false;
        let mut hard_no_download = false;
        let mut skip_download = false;
        let mut writes_subs = false;

        let mut i = 0usize;
        while i < args.len() {
            let arg = &args[i];
            if arg == "--" {
                break;
            }
            if !arg.starts_with('-') || arg == "-" {
                i += 1;
                continue;
            }

            if let Some(rest) = arg.strip_prefix("--") {
                let (flag_name, inline_value) = match rest.split_once('=') {
                    Some((name, val)) => (name, Some(val)),
                    None => (rest, None),
                };
                match flag_name {
                    "simulate" => explicit_simulate = Some(true),
                    "no-simulate" => explicit_simulate = Some(false),
                    "dump-json" | "dump-single-json" | "get-url" | "get-title" | "get-id"
                    | "get-thumbnail" | "get-description" | "get-duration" | "get-filename"
                    | "get-format" => implicit_simulate = true,
                    "list-formats" | "list-subs" | "list-thumbnails" | "help" | "version" => {
                        hard_no_download = true;
                    }
                    "skip-download" | "no-download" => skip_download = true,
                    "no-skip-download" => skip_download = false,
                    "write-subs" | "write-sub" | "write-auto-subs" | "write-auto-sub"
                    | "all-subs" => {
                        writes_subs = true;
                    }
                    "no-write-subs" | "no-write-sub" | "no-write-auto-subs"
                    | "no-write-auto-sub" => {
                        writes_subs = false;
                    }
                    "print" => {
                        let value = inline_value.or_else(|| args.get(i + 1).map(String::as_str));
                        if value.is_none_or(print_template_implies_simulate) {
                            implicit_simulate = true;
                        }
                    }
                    _ => {}
                }
                if inline_value.is_none() {
                    i += 1 + known_arity_for_passthrough_scan(flag_name);
                } else {
                    i += 1;
                }
                continue;
            }

            // Short flags
            let shorts = &arg[1..];
            let mut extra_consumed = 0usize;
            for (idx, ch) in shorts.char_indices() {
                match ch {
                    's' => explicit_simulate = Some(true),
                    'j' | 'J' | 'g' | 'e' => implicit_simulate = true,
                    'F' | 'h' => hard_no_download = true,
                    'O' => {
                        let inline = &shorts[idx + ch.len_utf8()..];
                        let val = if inline.is_empty() {
                            extra_consumed = 1;
                            args.get(i + 1).map(String::as_str)
                        } else {
                            Some(inline)
                        };
                        if val.is_none_or(print_template_implies_simulate) {
                            implicit_simulate = true;
                        }
                        break;
                    }
                    ch if allowed_short_option_arity(ch) == Some(1) || ch == 'a' => {
                        let has_inline = idx + ch.len_utf8() < shorts.len();
                        if !has_inline {
                            extra_consumed = 1;
                        }
                        break;
                    }
                    _ => {}
                }
            }
            i += 1 + extra_consumed;
        }

        let simulated = hard_no_download
            || explicit_simulate == Some(true)
            || (implicit_simulate && explicit_simulate != Some(false));

        if simulated || (skip_download && !writes_subs) {
            Self::SimulatedOrNoDownload
        } else if skip_download && writes_subs {
            Self::SubtitleOnly
        } else {
            Self::DownloadMediaOrSubs
        }
    }
}

fn print_template_implies_simulate(template: &str) -> bool {
    let Some((when, _)) = template.split_once(':') else {
        return true;
    };
    !matches!(
        when,
        "post_process" | "after_move" | "after_video" | "post_dl"
    )
}

#[derive(Debug, Clone)]
struct OutputPathHints {
    home: Option<PathBuf>,
    escapes_stage: bool,
    explicit_dirs: Vec<PathBuf>,
    output_templates: Vec<OutputTemplateSpec>,
}

#[derive(Debug, Clone)]
struct OutputTemplateSpec {
    uses_id: bool,
    uses_title: bool,
    literal_prefix: Option<String>,
}

impl OutputPathHints {
    fn from_args(args: &[String], working_dir: &Path) -> Self {
        let mut path_entries: Vec<(Option<String>, PathBuf)> = Vec::new();
        let mut raw_outputs: Vec<String> = Vec::new();

        let mut i = 0usize;
        while i < args.len() {
            let arg = &args[i];
            if arg == "--" {
                break;
            }
            if !arg.starts_with('-') || arg == "-" {
                i += 1;
                continue;
            }

            if let Some(rest) = arg.strip_prefix("--") {
                let (flag_name, inline_value) = match rest.split_once('=') {
                    Some((name, val)) => (name, Some(val)),
                    None => (rest, None),
                };
                match flag_name {
                    "paths" => {
                        let val = inline_value
                            .map(str::to_owned)
                            .or_else(|| args.get(i + 1).cloned());
                        if let Some(raw) = val {
                            path_entries.push(parse_typed_path_entry(&raw, working_dir));
                        }
                    }
                    "output" => {
                        let val = inline_value
                            .map(str::to_owned)
                            .or_else(|| args.get(i + 1).cloned());
                        if let Some(raw) = val {
                            raw_outputs.push(raw);
                        }
                    }
                    _ => {}
                }
                if inline_value.is_none() {
                    i += 1 + known_arity_for_passthrough_scan(flag_name);
                } else {
                    i += 1;
                }
                continue;
            }

            let shorts = &arg[1..];
            let mut extra_consumed = 0usize;
            for (idx, ch) in shorts.char_indices() {
                if ch == 'P' || ch == 'o' {
                    let inline = &shorts[idx + ch.len_utf8()..];
                    let val = if inline.is_empty() {
                        extra_consumed = 1;
                        args.get(i + 1).cloned()
                    } else {
                        Some(inline.to_owned())
                    };
                    if let Some(raw) = val {
                        if ch == 'P' {
                            path_entries.push(parse_typed_path_entry(&raw, working_dir));
                        } else {
                            raw_outputs.push(raw);
                        }
                    }
                    break;
                }
                if allowed_short_option_arity(ch) == Some(1) || ch == 'a' {
                    let has_inline = idx + ch.len_utf8() < shorts.len();
                    if !has_inline {
                        extra_consumed = 1;
                    }
                    break;
                }
            }
            i += 1 + extra_consumed;
        }

        let mut home_dir: Option<PathBuf> = None;
        let mut explicit_dirs = Vec::new();
        for (kind, path) in &path_entries {
            if kind.as_deref() == Some("temp") {
                continue;
            }
            if kind.is_none() || kind.as_deref() == Some("home") {
                home_dir = Some(path.clone());
            }
            if !explicit_dirs.contains(path) {
                explicit_dirs.push(path.clone());
            }
        }

        let mut escapes_stage = path_entries
            .iter()
            .any(|(kind, _)| !matches!(kind.as_deref(), None | Some("home")));
        let mut output_templates = Vec::new();
        for raw in raw_outputs {
            if raw == "-" || raw.trim().is_empty() {
                continue;
            }
            let (kind, template) = split_yt_dlp_type_prefix(&raw);
            escapes_stage |= template.starts_with(['~', '$'])
                || Path::new(template).components().any(|c| {
                    !matches!(
                        c,
                        std::path::Component::Normal(_) | std::path::Component::CurDir
                    )
                });
            if matches!(
                kind.as_deref(),
                Some("thumbnail" | "description" | "infojson")
            ) {
                continue;
            }
            if let Some(dir) =
                extract_static_template_dir(template, home_dir.as_deref(), working_dir)
                && !explicit_dirs.contains(&dir)
            {
                explicit_dirs.push(dir);
            }
            if let Some(spec) = OutputTemplateSpec::parse(template) {
                output_templates.push(spec);
            }
        }

        Self {
            home: home_dir,
            escapes_stage,
            explicit_dirs,
            output_templates,
        }
    }
}

impl OutputTemplateSpec {
    fn parse(template: &str) -> Option<Self> {
        let normalized = template.replace('\\', "/");
        let file_pattern = normalized
            .rsplit('/')
            .next()
            .unwrap_or(&normalized)
            .trim()
            .to_owned();
        if file_pattern.is_empty() {
            return None;
        }

        let uses_id = file_pattern.contains("%(id)");
        let uses_title = file_pattern.contains("%(title)");
        let before_placeholder = file_pattern
            .split("%(")
            .next()
            .unwrap_or("")
            .trim_end_matches('.');
        let literal_prefix = if before_placeholder.is_empty() {
            None
        } else {
            Some(before_placeholder.to_owned())
        };

        Some(Self {
            uses_id,
            uses_title,
            literal_prefix,
        })
    }
}

fn split_yt_dlp_type_prefix(raw: &str) -> (Option<String>, &str) {
    if let Some((prefix, rest)) = raw.split_once(':')
        && YT_DLP_PATH_TYPES.contains(&prefix)
    {
        return (Some(prefix.to_owned()), rest);
    }
    (None, raw)
}

fn parse_typed_path_entry(raw: &str, working_dir: &Path) -> (Option<String>, PathBuf) {
    let (kind, raw_path) = split_yt_dlp_type_prefix(raw);
    let path = PathBuf::from(raw_path);
    let resolved = if path.is_relative() {
        working_dir.join(path)
    } else {
        path
    };
    (kind, resolved)
}

fn extract_static_template_dir(
    template: &str,
    home_dir: Option<&Path>,
    working_dir: &Path,
) -> Option<PathBuf> {
    let prefix = template.split("%(").next().unwrap_or(template);
    let parent = if prefix.ends_with('/') || prefix.ends_with('\\') {
        Path::new(prefix)
    } else {
        Path::new(prefix).parent()?
    };
    if parent.as_os_str().is_empty() {
        return None;
    }
    let resolved = if parent.is_relative() {
        home_dir.unwrap_or(working_dir).join(parent)
    } else {
        parent.to_path_buf()
    };
    Some(resolved)
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ReportedCandidate {
    path: PathBuf,
    reported_id: Option<String>,
}

fn confirm_reported_artifacts(
    target: &DownloadTarget,
    mode: InvocationMode,
    path_hints: &OutputPathHints,
    working_dir: &Path,
    manifest_contents: &str,
    stdout_paths: &[PathBuf],
) -> Vec<PathBuf> {
    let mut candidates: Vec<ReportedCandidate> = Vec::new();

    for record in parse_manifest_records(manifest_contents) {
        if let Some(resolved) =
            resolve_reported_path(&record.path, working_dir, &path_hints.explicit_dirs)
        {
            merge_candidate(
                &mut candidates,
                ReportedCandidate {
                    path: resolved,
                    reported_id: record.id,
                },
            );
        }
    }

    for reported in stdout_paths {
        if let Some(resolved) =
            resolve_reported_path(reported, working_dir, &path_hints.explicit_dirs)
        {
            merge_candidate(
                &mut candidates,
                ReportedCandidate {
                    path: resolved,
                    reported_id: None,
                },
            );
        }
    }

    let mut confirmed: Vec<PathBuf> = Vec::new();
    for candidate in candidates {
        if !is_valid_artifact_file(&candidate.path, mode) {
            continue;
        }
        if let DownloadTarget::TrackedUpload { upload } = target
            && !candidate_matches_upload(&candidate, upload, &path_hints.output_templates)
        {
            continue;
        }
        if !confirmed
            .iter()
            .any(|seen| paths_equivalent(seen.as_path(), &candidate.path))
        {
            confirmed.push(candidate.path);
        }
    }
    confirmed.sort();
    confirmed
}

fn merge_candidate(candidates: &mut Vec<ReportedCandidate>, incoming: ReportedCandidate) {
    if let Some(existing) = candidates
        .iter_mut()
        .find(|item| paths_equivalent(&item.path, &incoming.path))
    {
        if existing.reported_id.is_none() {
            existing.reported_id = incoming.reported_id;
        }
    } else {
        candidates.push(incoming);
    }
}

fn resolve_reported_path(
    raw: &Path,
    working_dir: &Path,
    explicit_dirs: &[PathBuf],
) -> Option<PathBuf> {
    if raw.as_os_str().is_empty() || raw == Path::new("-") {
        return None;
    }
    if raw.is_absolute() {
        return raw.is_file().then(|| raw.to_path_buf());
    }
    let from_working = working_dir.join(raw);
    if from_working.is_file() {
        return Some(from_working);
    }
    for dir in explicit_dirs {
        let candidate = dir.join(raw);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn paths_equivalent(a: &Path, b: &Path) -> bool {
    if a == b {
        return true;
    }
    match (fs::canonicalize(a), fs::canonicalize(b)) {
        (Ok(ca), Ok(cb)) => ca == cb,
        _ => false,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct ManifestRecord {
    id: Option<String>,
    path: PathBuf,
}

fn parse_manifest_records(contents: &str) -> Vec<ManifestRecord> {
    let mut records = Vec::new();
    for line in contents.lines() {
        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }
        let Ok(JsonValue::Object(obj)) = parse_json(trimmed) else {
            continue;
        };
        let id = match obj.get("id") {
            Some(JsonValue::String(s)) if !s.is_empty() && s != "NA" => Some(s.clone()),
            _ => None,
        };
        match obj.get("kind") {
            Some(JsonValue::String(kind)) if kind == "media" => {
                if let Some(JsonValue::String(path)) = obj.get("path")
                    && !path.is_empty()
                    && path != "NA"
                    && path != "-"
                {
                    records.push(ManifestRecord {
                        id,
                        path: PathBuf::from(path),
                    });
                }
            }
            Some(JsonValue::String(kind)) if kind == "subtitles" => {
                if let Some(JsonValue::Object(subs)) = obj.get("subtitles") {
                    for val in subs.values() {
                        if let JsonValue::String(path) = val
                            && !path.is_empty()
                            && path != "NA"
                            && path != "-"
                        {
                            records.push(ManifestRecord {
                                id: id.clone(),
                                path: PathBuf::from(path),
                            });
                        }
                    }
                }
            }
            _ => {}
        }
    }
    records
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum JsonValue {
    Null,
    Bool(bool),
    Number,
    String(String),
    Array(Vec<JsonValue>),
    Object(BTreeMap<String, JsonValue>),
}

fn parse_json(input: &str) -> Result<JsonValue, ()> {
    let mut parser = JsonParser {
        bytes: input.as_bytes(),
        pos: 0,
    };
    let val = parser.parse_value()?;
    parser.skip_ws();
    if parser.pos == parser.bytes.len() {
        Ok(val)
    } else {
        Err(())
    }
}

struct JsonParser<'a> {
    bytes: &'a [u8],
    pos: usize,
}

impl<'a> JsonParser<'a> {
    fn skip_ws(&mut self) {
        while self.pos < self.bytes.len() && self.bytes[self.pos].is_ascii_whitespace() {
            self.pos += 1;
        }
    }

    fn peek(&self) -> Option<u8> {
        self.bytes.get(self.pos).copied()
    }

    fn parse_value(&mut self) -> Result<JsonValue, ()> {
        self.skip_ws();
        match self.peek().ok_or(())? {
            b'{' => self.parse_object(),
            b'[' => self.parse_array(),
            b'"' => self.parse_string().map(JsonValue::String),
            b'n' => {
                self.expect_literal(b"null")?;
                Ok(JsonValue::Null)
            }
            b't' => {
                self.expect_literal(b"true")?;
                Ok(JsonValue::Bool(true))
            }
            b'f' => {
                self.expect_literal(b"false")?;
                Ok(JsonValue::Bool(false))
            }
            b'-' | b'0'..=b'9' => {
                self.consume_number();
                Ok(JsonValue::Number)
            }
            _ => Err(()),
        }
    }

    fn expect_literal(&mut self, lit: &[u8]) -> Result<(), ()> {
        if self.bytes[self.pos..].starts_with(lit) {
            self.pos += lit.len();
            Ok(())
        } else {
            Err(())
        }
    }

    fn consume_number(&mut self) {
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if matches!(b, b'-' | b'+' | b'.' | b'e' | b'E' | b'0'..=b'9') {
                self.pos += 1;
            } else {
                break;
            }
        }
    }

    fn parse_array(&mut self) -> Result<JsonValue, ()> {
        self.pos += 1; // '['
        let mut items = Vec::new();
        self.skip_ws();
        if self.peek() == Some(b']') {
            self.pos += 1;
            return Ok(JsonValue::Array(items));
        }
        loop {
            items.push(self.parse_value()?);
            self.skip_ws();
            match self.peek().ok_or(())? {
                b',' => self.pos += 1,
                b']' => {
                    self.pos += 1;
                    return Ok(JsonValue::Array(items));
                }
                _ => return Err(()),
            }
        }
    }

    fn parse_object(&mut self) -> Result<JsonValue, ()> {
        self.pos += 1; // '{'
        let mut map = BTreeMap::new();
        self.skip_ws();
        if self.peek() == Some(b'}') {
            self.pos += 1;
            return Ok(JsonValue::Object(map));
        }
        loop {
            self.skip_ws();
            let key = self.parse_string()?;
            self.skip_ws();
            if self.peek() != Some(b':') {
                return Err(());
            }
            self.pos += 1;
            let value = self.parse_value()?;
            map.insert(key, value);
            self.skip_ws();
            match self.peek().ok_or(())? {
                b',' => self.pos += 1,
                b'}' => {
                    self.pos += 1;
                    return Ok(JsonValue::Object(map));
                }
                _ => return Err(()),
            }
        }
    }

    fn parse_string(&mut self) -> Result<String, ()> {
        if self.peek() != Some(b'"') {
            return Err(());
        }
        self.pos += 1;
        let mut out = String::new();
        while self.pos < self.bytes.len() {
            let b = self.bytes[self.pos];
            if b == b'"' {
                self.pos += 1;
                return Ok(out);
            }
            if b == b'\\' {
                self.pos += 1;
                let esc = *self.bytes.get(self.pos).ok_or(())?;
                self.pos += 1;
                match esc {
                    b'"' => out.push('"'),
                    b'\\' => out.push('\\'),
                    b'/' => out.push('/'),
                    b'b' => out.push('\u{0008}'),
                    b'f' => out.push('\u{000c}'),
                    b'n' => out.push('\n'),
                    b'r' => out.push('\r'),
                    b't' => out.push('\t'),
                    b'u' => {
                        let code = self.parse_hex4()?;
                        if (0xD800..=0xDBFF).contains(&code) {
                            // UTF-16 surrogate pair
                            if self.bytes[self.pos..].starts_with(b"\\u") {
                                self.pos += 2;
                                let low = self.parse_hex4()?;
                                if (0xDC00..=0xDFFF).contains(&low) {
                                    let combined = 0x10000
                                        + (((code as u32 - 0xD800) << 10) | (low as u32 - 0xDC00));
                                    let ch = char::from_u32(combined).ok_or(())?;
                                    out.push(ch);
                                } else {
                                    return Err(());
                                }
                            } else {
                                return Err(());
                            }
                        } else {
                            let ch = char::from_u32(code as u32).ok_or(())?;
                            out.push(ch);
                        }
                    }
                    _ => return Err(()),
                }
                continue;
            }
            let s = std::str::from_utf8(&self.bytes[self.pos..]).map_err(|_| ())?;
            let ch = s.chars().next().ok_or(())?;
            out.push(ch);
            self.pos += ch.len_utf8();
        }
        Err(())
    }

    fn parse_hex4(&mut self) -> Result<u16, ()> {
        if self.pos + 4 > self.bytes.len() {
            return Err(());
        }
        let hex = std::str::from_utf8(&self.bytes[self.pos..self.pos + 4]).map_err(|_| ())?;
        self.pos += 4;
        u16::from_str_radix(hex, 16).map_err(|_| ())
    }
}

fn parse_stdout_artifact_line(raw_line: &str) -> Option<PathBuf> {
    let line = raw_line.trim();
    if line.is_empty() {
        return None;
    }

    if let Some(rest) = line.strip_prefix("[download] Destination: ") {
        return non_empty_path(rest);
    }
    if let Some(rest) = line.strip_prefix("[download] ")
        && let Some(path_str) = rest.strip_suffix(" has already been downloaded")
    {
        return non_empty_path(path_str);
    }
    if let Some(rest) = line.strip_prefix("[Merger] Merging formats into ") {
        return non_empty_path(unquote_yt_dlp_path(rest));
    }
    if let Some(rest) = line.strip_prefix("[ExtractAudio] Destination: ") {
        return non_empty_path(rest);
    }
    if let Some(rest) = line.strip_prefix("[info] Writing video subtitles to: ") {
        return non_empty_path(rest);
    }
    if let Some(rest) = line.strip_prefix("[info] Writing subtitles to: ") {
        return non_empty_path(rest);
    }
    if let Some(rest) = line.strip_prefix("[MoveFiles] Moving file ")
        && let Some((_, dest)) = rest.split_once(" to ")
    {
        return non_empty_path(unquote_yt_dlp_path(dest));
    }
    if let Some(rest) = line
        .strip_prefix("[VideoRemuxer] ")
        .or_else(|| line.strip_prefix("[VideoConvertor] "))
    {
        if let Some(inner) = rest.strip_prefix("Not converting video file ") {
            return non_empty_path(unquote_yt_dlp_path(inner));
        } else if let Some((_, dest)) = rest.split_once(" to ") {
            return non_empty_path(unquote_yt_dlp_path(dest));
        }
        return None;
    }
    if let Some(rest) = line.strip_prefix("[EmbedSubtitle] Embedding subtitles in ") {
        return non_empty_path(unquote_yt_dlp_path(rest));
    }
    None
}

/// Destinations for yt-dlp output. Absent destinations discard the corresponding stream.
#[derive(Default)]
pub struct DownloadOutput<'a> {
    /// Writer for child stdout, including media when requested through yt-dlp arguments.
    pub stdout: Option<&'a mut (dyn Write + Send)>,
    /// Writer for child stderr.
    pub stderr: Option<&'a mut (dyn Write + Send)>,
}

fn forward_chunk(
    output: &mut Option<&mut (dyn Write + Send)>,
    result: &mut io::Result<()>,
    chunk: &[u8],
) {
    if result.is_ok()
        && let Some(writer) = output
    {
        *result = writer.write_all(chunk);
    }
}

fn finish_output(
    output: Option<&mut (dyn Write + Send)>,
    result: io::Result<()>,
) -> io::Result<()> {
    result?;
    if let Some(writer) = output {
        writer.flush()?;
    }
    Ok(())
}

#[cfg(test)]
fn parse_stdout_artifact_paths(stdout: &str) -> Vec<PathBuf> {
    stdout
        .lines()
        .filter_map(parse_stdout_artifact_line)
        .collect()
}

fn non_empty_path(raw: &str) -> Option<PathBuf> {
    let trimmed = raw.trim();
    if !trimmed.is_empty() && trimmed != "-" {
        Some(PathBuf::from(trimmed))
    } else {
        None
    }
}

fn unquote_yt_dlp_path(raw: &str) -> &str {
    let trimmed = raw.trim();
    if trimmed.len() >= 2
        && ((trimmed.starts_with('"') && trimmed.ends_with('"'))
            || (trimmed.starts_with('\'') && trimmed.ends_with('\'')))
    {
        &trimmed[1..trimmed.len() - 1]
    } else {
        trimmed
    }
}

fn is_valid_artifact_file(path: &Path, mode: InvocationMode) -> bool {
    let Ok(meta) = fs::metadata(path) else {
        return false;
    };
    if !meta.is_file() {
        return false;
    }

    let Some(file_name) = path.file_name().and_then(OsStr::to_str) else {
        return false;
    };
    if file_name.contains(".part-Frag") || file_name.ends_with(".info.json") {
        return false;
    }
    if file_name.ends_with(".live_chat.json") || file_name.ends_with(".annotations.xml") {
        return false;
    }

    let ext = path
        .extension()
        .and_then(OsStr::to_str)
        .map(str::to_ascii_lowercase);
    let Some(ext) = ext else {
        return false;
    };

    if IGNORED_EXTENSIONS.contains(&ext.as_str()) {
        return false;
    }

    match mode {
        InvocationMode::SimulatedOrNoDownload => false,
        InvocationMode::SubtitleOnly => SUBTITLE_EXTENSIONS.contains(&ext.as_str()),
        InvocationMode::DownloadMediaOrSubs => {
            MEDIA_EXTENSIONS.contains(&ext.as_str()) || SUBTITLE_EXTENSIONS.contains(&ext.as_str())
        }
    }
}

fn candidate_matches_upload(
    candidate: &ReportedCandidate,
    upload: &Upload,
    output_templates: &[OutputTemplateSpec],
) -> bool {
    if let Some(reported_id) = &candidate.reported_id {
        return id_matches_upload(reported_id, &upload.platform_upload_id);
    }

    // Fallback for stdout-only reports when `--print-to-file` manifest records are absent.
    let Some(file_name) = candidate.path.file_name().and_then(OsStr::to_str) else {
        return false;
    };

    let sanitized_id = sanitize_yt_dlp_component(&upload.platform_upload_id);
    if file_name.contains(&upload.platform_upload_id)
        || (!sanitized_id.is_empty() && file_name.contains(&sanitized_id))
    {
        return true;
    }

    let custom_without_id = output_templates.iter().any(|tpl| !tpl.uses_id);
    if !custom_without_id {
        return false;
    }

    if contains_conflicting_bracket_id(file_name, &upload.platform_upload_id) {
        return false;
    }

    for tpl in output_templates {
        if tpl.uses_id {
            continue;
        }
        if let Some(prefix) = &tpl.literal_prefix
            && file_name.starts_with(prefix)
        {
            return true;
        }
        if tpl.uses_title && !upload.title.trim().is_empty() {
            let sanitized_title = sanitize_yt_dlp_component(&upload.title);
            if file_name.contains(&upload.title)
                || (!sanitized_title.is_empty() && file_name.contains(&sanitized_title))
            {
                return true;
            }
        }
        if tpl.literal_prefix.is_none() && !tpl.uses_title {
            return true;
        }
    }

    false
}

fn id_matches_upload(reported_id: &str, expected_id: &str) -> bool {
    if reported_id == expected_id {
        return true;
    }
    let sanitized = sanitize_yt_dlp_component(expected_id);
    if reported_id == sanitized {
        return true;
    }
    // Single-part Bilibili uploads may carry `_p1` suffix in yt-dlp metadata.
    if let Some(rest) = reported_id
        .strip_prefix(expected_id)
        .or_else(|| reported_id.strip_prefix(&sanitized))
    {
        return rest.starts_with("_p") && rest[2..].bytes().all(|b| b.is_ascii_digit());
    }
    false
}

fn contains_conflicting_bracket_id(file_name: &str, expected_id: &str) -> bool {
    let Some(start) = file_name.rfind('[') else {
        return false;
    };
    let Some(rel_end) = file_name[start + 1..].find(']') else {
        return false;
    };
    let inside = &file_name[start + 1..start + 1 + rel_end];
    !inside.is_empty() && inside != expected_id && !inside.contains(expected_id)
}

fn sanitize_yt_dlp_component(raw: &str) -> String {
    raw.chars()
        .map(|ch| match ch {
            '/' | '\\' | ':' | '*' | '?' | '"' | '<' | '>' | '|' => '_',
            _ => ch,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::domain::{CreatorId, Platform, Timestamp};

    fn sample_upload() -> Upload {
        Upload {
            id: UploadId::new(7).unwrap(),
            creator_id: CreatorId::new(1).unwrap(),
            platform: Platform::Bilibili,
            platform_upload_id: "BV1xx411c7mD".to_owned(),
            url: "https://www.bilibili.com/video/BV1xx411c7mD".to_owned(),
            title: "Sample Upload".to_owned(),
            published_at: Timestamp::from_unix_seconds(1_700_000_000),
            status: UploadStatus::Pending,
        }
    }

    #[test]
    fn redownload_stages_until_success() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("clip.mp4");
        fs::write(&file, b"original").unwrap();
        for success in [false, true] {
            let mut request = pending_request(vec![], vec![]);
            let DownloadTarget::TrackedUpload { upload } = &mut request.target else {
                unreachable!()
            };
            upload.status = UploadStatus::Downloaded;
            let stage = Replacement::prepare(&mut request, dir.path())
                .unwrap()
                .unwrap();
            let staged = stage.path().join("clip.mp4");
            fs::write(&staged, b"new").unwrap();
            assert_eq!(fs::read(&file).unwrap(), b"original");
            if success {
                assert_eq!(
                    stage.publish(vec![staged.canonicalize().unwrap()]).unwrap(),
                    vec![file.clone()]
                );
                assert_eq!(fs::read(&file).unwrap(), b"new");
            } else {
                drop(stage);
                assert_eq!(fs::read(&file).unwrap(), b"original");
                assert!(!staged.exists());
            }
        }
    }
    fn pending_request(preset_args: Vec<&str>, extra_args: Vec<&str>) -> DownloadRequest {
        DownloadRequest {
            target: DownloadTarget::TrackedUpload {
                upload: sample_upload(),
            },
            preset_name: None,
            preset_args: preset_args.into_iter().map(str::to_owned).collect(),
            extra_args: extra_args.into_iter().map(str::to_owned).collect(),
            cookies: None,
        }
    }

    #[test]
    fn build_yt_dlp_args_keeps_direct_vs_pending_order() {
        let direct = DownloadRequest {
            target: DownloadTarget::DirectUrl {
                url: "https://www.bilibili.com/video/BV1direct".to_owned(),
            },
            preset_name: Some(PresetName::builtin_video()),
            preset_args: vec!["-f".to_owned(), "bv*+ba/b".to_owned()],
            extra_args: vec!["--yes-playlist".to_owned()],
            cookies: Some(CookieSource::BrowserProfile("firefox".to_owned())),
        };
        assert_eq!(
            direct.build_yt_dlp_args(),
            vec![
                "-f",
                "bv*+ba/b",
                "--yes-playlist",
                "--cookies-from-browser",
                "firefox",
                "--",
                "https://www.bilibili.com/video/BV1direct",
            ]
        );

        let pending = pending_request(vec!["--yes-playlist"], vec!["--write-subs"]);
        assert_eq!(
            pending.build_yt_dlp_args(),
            vec![
                "--yes-playlist",
                "--write-subs",
                "--ignore-config",
                "--no-playlist",
                "--",
                "https://www.bilibili.com/video/BV1xx411c7mD",
            ]
        );
    }

    #[test]
    fn pending_upload_validation_rejects_aliases_abbreviations_unknowns_and_multi_target() {
        let cases = [
            pending_request(vec![], vec!["--", "https://other.example/video"]),
            pending_request(vec!["--"], vec![]),
            pending_request(vec![], vec!["https://other.example/video"]),
            pending_request(vec![], vec!["-f", "best", "https://other.example/video"]),
            pending_request(vec![], vec!["-a", "urls.txt"]),
            pending_request(vec![], vec!["-aurls.txt"]),
            pending_request(vec![], vec!["-qa", "urls.txt"]),
            pending_request(vec![], vec!["--batch-file", "urls.txt"]),
            pending_request(vec![], vec!["--batch-file=urls.txt"]),
            pending_request(vec![], vec!["--batch", "urls.txt"]),
            pending_request(vec![], vec!["--batch=urls.txt"]),
            pending_request(vec!["--config-locations", "custom.conf"], vec![]),
            pending_request(vec![], vec!["--config-location=custom.conf"]),
            pending_request(vec![], vec!["--config=custom.conf"]),
            pending_request(vec![], vec!["--config-loc", "custom.conf"]),
            pending_request(vec![], vec!["--load-info-json", "other.info.json"]),
            pending_request(vec![], vec!["--load-info=other.info.json"]),
            pending_request(vec![], vec!["--alias", "--x", "--batch-file urls.txt"]),
            pending_request(vec![], vec!["--ali", "--x", "https://other.example"]),
            pending_request(vec![], vec!["--unknown-flag"]),
            pending_request(vec![], vec!["--unknown-flag=value"]),
            pending_request(vec![], vec!["--simulate=yes"]),
            pending_request(vec![], vec!["-z"]),
            pending_request(vec!["-f"], vec!["best"]),
            pending_request(vec![], vec!["--output"]),
        ];

        for req in cases {
            assert!(
                matches!(req.validate(), Err(DownloadError::InvalidArguments { .. })),
                "expected InvalidArguments for {req:?}"
            );
        }
    }

    #[test]
    fn pending_upload_validation_allows_legitimate_yt_dlp_option_values() {
        let valid = pending_request(
            vec!["-f", "bv*+ba/b", "--yes-playlist"],
            vec![
                "--referer",
                "https://www.bilibili.com/",
                "--proxy",
                "http://127.0.0.1:7890",
                "--print-to-file",
                "after_move:filepath",
                "out.txt",
                "--replace-in-metadata",
                "title",
                "foo",
                "bar",
                "-o",
                "%(title)s [%(id)s].%(ext)s",
            ],
        );
        assert!(valid.validate().is_ok());
    }

    #[test]
    fn invocation_mode_detects_simulation_and_subtitle_only() {
        let to_vec = |slice: &[&str]| slice.iter().map(|s| (*s).to_owned()).collect::<Vec<_>>();

        assert_eq!(
            InvocationMode::from_args(&to_vec(&["-f", "bv*+ba/b"])),
            InvocationMode::DownloadMediaOrSubs
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--simulate"])),
            InvocationMode::SimulatedOrNoDownload
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["-qs"])),
            InvocationMode::SimulatedOrNoDownload
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--simulate", "--no-simulate"])),
            InvocationMode::DownloadMediaOrSubs
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--dump-json"])),
            InvocationMode::SimulatedOrNoDownload
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--print", "title"])),
            InvocationMode::SimulatedOrNoDownload
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--print", "after_move:filepath"])),
            InvocationMode::DownloadMediaOrSubs
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--skip-download"])),
            InvocationMode::SimulatedOrNoDownload
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--skip-download", "--write-subs"])),
            InvocationMode::SubtitleOnly
        );
        assert_eq!(
            InvocationMode::from_args(&to_vec(&["--skip-download", "--write-subs", "--simulate"])),
            InvocationMode::SimulatedOrNoDownload
        );
    }

    #[test]
    fn parses_manifest_records_with_escaped_json_and_subtitles() {
        let manifest = r#"
{"kind":"media","id":"BV1xx411c7mD","path":"/tmp/My \"Video\" [BV1xx411c7mD].mp4"}
{"kind":"subtitles","id":"BV1xx411c7mD","subtitles":{"en":"/tmp/sub.en.vtt","zh-Hans":"/tmp/sub.zh.srt"}}
{"kind":"media","id":"BV1xx411c7mD","path":null}
{"kind":"subtitles","id":"BV1xx411c7mD","subtitles":null}
"#;
        let records = parse_manifest_records(manifest);
        assert_eq!(
            records,
            vec![
                ManifestRecord {
                    id: Some("BV1xx411c7mD".to_owned()),
                    path: PathBuf::from(r#"/tmp/My "Video" [BV1xx411c7mD].mp4"#),
                },
                ManifestRecord {
                    id: Some("BV1xx411c7mD".to_owned()),
                    path: PathBuf::from("/tmp/sub.en.vtt"),
                },
                ManifestRecord {
                    id: Some("BV1xx411c7mD".to_owned()),
                    path: PathBuf::from("/tmp/sub.zh.srt"),
                },
            ]
        );
    }

    #[test]
    fn parses_yt_dlp_stdout_artifact_lines() {
        let stdout = "\
[download] Destination: Video [BV1xx].f137.mp4
[Merger] Merging formats into \"Video [BV1xx].mp4\"
[ExtractAudio] Destination: Audio [BV1xx].mp3
[info] Writing video subtitles to: Video [BV1xx].en.vtt
[download] Existing [BV1xx].mp4 has already been downloaded
[MoveFiles] Moving file \"tmp.srt\" to \"Final [BV1xx].srt\"
";
        let paths = parse_stdout_artifact_paths(stdout);
        assert_eq!(
            paths,
            vec![
                PathBuf::from("Video [BV1xx].f137.mp4"),
                PathBuf::from("Video [BV1xx].mp4"),
                PathBuf::from("Audio [BV1xx].mp3"),
                PathBuf::from("Video [BV1xx].en.vtt"),
                PathBuf::from("Existing [BV1xx].mp4"),
                PathBuf::from("Final [BV1xx].srt"),
            ]
        );
    }

    #[test]
    fn candidate_matching_checks_manifest_id_and_stdout_fallback() {
        let upload = sample_upload();

        assert!(candidate_matches_upload(
            &ReportedCandidate {
                path: PathBuf::from("arbitrary_custom_name.mp4"),
                reported_id: Some("BV1xx411c7mD".to_owned()),
            },
            &upload,
            &[],
        ));
        assert!(candidate_matches_upload(
            &ReportedCandidate {
                path: PathBuf::from("arbitrary_custom_name.mp4"),
                reported_id: Some("BV1xx411c7mD_p1".to_owned()),
            },
            &upload,
            &[],
        ));
        assert!(!candidate_matches_upload(
            &ReportedCandidate {
                path: PathBuf::from("Sample Upload [BV1xx411c7mD].mp4"),
                reported_id: Some("BV999other".to_owned()),
            },
            &upload,
            &[],
        ));
        assert!(candidate_matches_upload(
            &ReportedCandidate {
                path: PathBuf::from("Sample Upload [BV1xx411c7mD].en.srt"),
                reported_id: None,
            },
            &upload,
            &[],
        ));
        assert!(!candidate_matches_upload(
            &ReportedCandidate {
                path: PathBuf::from("unrelated.mp4"),
                reported_id: None,
            },
            &upload,
            &[],
        ));
    }

    fn direct_request(preset_args: Vec<&str>, extra_args: Vec<&str>) -> DownloadRequest {
        DownloadRequest {
            target: DownloadTarget::DirectUrl {
                url: "https://www.bilibili.com/video/BV1stdout".to_owned(),
            },
            preset_name: (!preset_args.is_empty()).then(|| PresetName::new("custom").unwrap()),
            preset_args: preset_args.into_iter().map(str::to_owned).collect(),
            extra_args: extra_args.into_iter().map(str::to_owned).collect(),
            cookies: None,
        }
    }

    #[test]
    fn media_to_stdout_check_respects_cli_presets_overrides_and_configs() {
        let temp = tempfile::TempDir::new().unwrap();
        let work_dir = temp.path().join("work");
        let home_dir = temp.path().join("home");
        let appdata_dir = temp.path().join("appdata");
        fs::create_dir_all(&work_dir).unwrap();
        fs::create_dir_all(&home_dir).unwrap();
        fs::create_dir_all(&appdata_dir).unwrap();
        let env_lookup = |key: &str| -> Option<OsString> {
            match key {
                "HOME" | "USERPROFILE" => Some(home_dir.as_os_str().to_os_string()),
                "APPDATA" => Some(appdata_dir.as_os_str().to_os_string()),
                _ => None,
            }
        };

        // Direct CLI/preset variants that stream media to stdout are rejected.
        for extra in [
            vec!["-o", "-"],
            vec!["-o-"],
            vec!["--output", "-"],
            vec!["--output=-"],
            vec!["-qo", "-"],
            vec!["-qo-"],
            vec!["-o", "default:-"],
            vec!["--output=pl_video:-"],
            vec!["-o", "chapter:-"],
            vec!["-o", "-", "-o", "thumbnail:thumb.jpg"],
        ] {
            let req = direct_request(vec![], extra.clone());
            assert!(
                matches!(
                    ensure_no_media_to_stdout_with_env(&req, &work_dir, &env_lookup),
                    Err(DownloadError::MediaToStdoutDisallowed { .. })
                ),
                "expected refusal for {extra:?}"
            );
        }

        // Preset `-o -` is refused, unless overridden on CLI or bypassed (`preset_args` empty).
        let preset_stdout = direct_request(vec!["-o", "-"], vec![]);
        assert!(matches!(
            ensure_no_media_to_stdout_with_env(&preset_stdout, &work_dir, &env_lookup),
            Err(DownloadError::MediaToStdoutDisallowed { .. })
        ));
        let preset_overridden = direct_request(vec!["-o", "-"], vec!["-o", "out.mp4"]);
        assert!(
            ensure_no_media_to_stdout_with_env(&preset_overridden, &work_dir, &env_lookup).is_ok()
        );
        let no_preset = direct_request(vec![], vec!["-J"]);
        assert!(ensure_no_media_to_stdout_with_env(&no_preset, &work_dir, &env_lookup).is_ok());

        // `--` separator treats `-o -` as positional, and text stdout (`-J`, `--print`) is allowed.
        let after_sep = direct_request(vec![], vec!["--", "-o", "-"]);
        assert!(ensure_no_media_to_stdout_with_env(&after_sep, &work_dir, &env_lookup).is_ok());
        let print_only = direct_request(vec![], vec!["--print", "title"]);
        assert!(ensure_no_media_to_stdout_with_env(&print_only, &work_dir, &env_lookup).is_ok());

        // Ambient `yt-dlp.conf` with `-o -` is detected and refused unless ignored or overridden.
        fs::write(work_dir.join("yt-dlp.conf"), "# comment\n-o \"-\"\n").unwrap();
        let ambient = direct_request(vec![], vec![]);
        assert!(matches!(
            ensure_no_media_to_stdout_with_env(&ambient, &work_dir, &env_lookup),
            Err(DownloadError::MediaToStdoutDisallowed { .. })
        ));
        let ignored = direct_request(vec![], vec!["--ignore-config"]);
        assert!(ensure_no_media_to_stdout_with_env(&ignored, &work_dir, &env_lookup).is_ok());
        let no_conf = direct_request(vec![], vec!["--no-config"]);
        assert!(ensure_no_media_to_stdout_with_env(&no_conf, &work_dir, &env_lookup).is_ok());
        let overridden = direct_request(vec![], vec!["-o", "safe.mp4"]);
        assert!(ensure_no_media_to_stdout_with_env(&overridden, &work_dir, &env_lookup).is_ok());
        // Tracked uploads always pass `--ignore-config`, so ambient `yt-dlp.conf` does not apply.
        let pending = pending_request(vec![], vec![]);
        assert!(ensure_no_media_to_stdout_with_env(&pending, &work_dir, &env_lookup).is_ok());
        fs::remove_file(work_dir.join("yt-dlp.conf")).unwrap();

        // Independent per-type media output templates: non-default types cannot mask an active `-o -`.
        for masked in [
            vec!["-o", "-", "-o", "chapter:chapter.mp4"],
            vec!["-o", "chapter:-", "-o", "out.mp4"],
            vec!["-o", "pl_video:-", "-o", "out.mp4"],
        ] {
            let req = direct_request(vec![], masked.clone());
            assert!(
                matches!(
                    ensure_no_media_to_stdout_with_env(&req, &work_dir, &env_lookup),
                    Err(DownloadError::MediaToStdoutDisallowed { .. })
                ),
                "expected refusal for {masked:?}"
            );
        }
        let chapter_overridden =
            direct_request(vec![], vec!["-o", "chapter:-", "-o", "chapter:ok.mp4"]);
        assert!(
            ensure_no_media_to_stdout_with_env(&chapter_overridden, &work_dir, &env_lookup).is_ok()
        );

        // Explicit `--config-location` (singular), `--config-locations`, `--no-config-locations`,
        // `--paths` home config, and Home `--ignore-config` blocking User config.
        let custom_conf = temp.path().join("pipe.conf");
        fs::write(&custom_conf, "--alias --pipe \"-o -\"\n--pipe\n").unwrap();
        for flag in ["--config-locations", "--config-location"] {
            let explicit_conf = direct_request(
                vec![],
                vec!["--ignore-config", flag, custom_conf.to_str().unwrap()],
            );
            assert!(
                matches!(
                    ensure_no_media_to_stdout_with_env(&explicit_conf, &work_dir, &env_lookup),
                    Err(DownloadError::MediaToStdoutDisallowed { .. })
                ),
                "expected refusal for {flag}"
            );
        }
        let cleared_conf = direct_request(
            vec![],
            vec![
                "--ignore-config",
                "--config-location",
                custom_conf.to_str().unwrap(),
                "--no-config-locations",
            ],
        );
        assert!(ensure_no_media_to_stdout_with_env(&cleared_conf, &work_dir, &env_lookup).is_ok());

        // Explicit stdin config (`--config-locations -`) is rejected in reserved-output mode.
        for stdin_flag in ["--config-locations", "--config-location", "--config"] {
            let stdin_conf = direct_request(vec![], vec![stdin_flag, "-"]);
            assert!(
                matches!(
                    ensure_no_media_to_stdout_with_env(&stdin_conf, &work_dir, &env_lookup),
                    Err(DownloadError::InvalidArguments { .. })
                ),
                "expected stdin config rejection for {stdin_flag} -"
            );
        }
        let stdin_cleared = direct_request(
            vec![],
            vec!["--config-locations", "-", "--no-config-locations"],
        );
        assert!(ensure_no_media_to_stdout_with_env(&stdin_cleared, &work_dir, &env_lookup).is_ok());

        // User config `-o -` is shadowed by Home (`-P home:...`) `yt-dlp.conf` overriding or ignoring it.
        let user_conf_dir = if cfg!(windows) {
            appdata_dir.join("yt-dlp")
        } else {
            home_dir.join(".config").join("yt-dlp")
        };
        fs::create_dir_all(&user_conf_dir).unwrap();
        fs::write(user_conf_dir.join("config"), "-o -\n").unwrap();
        let user_only = direct_request(vec![], vec![]);
        assert!(matches!(
            ensure_no_media_to_stdout_with_env(&user_only, &work_dir, &env_lookup),
            Err(DownloadError::MediaToStdoutDisallowed { .. })
        ));
        let paths_home = temp.path().join("paths-home");
        fs::create_dir_all(&paths_home).unwrap();
        fs::write(paths_home.join("yt-dlp.conf"), "--ignore-config\n").unwrap();
        let home_ignores_user = direct_request(vec![], vec!["-P", paths_home.to_str().unwrap()]);
        assert!(
            ensure_no_media_to_stdout_with_env(&home_ignores_user, &work_dir, &env_lookup).is_ok()
        );
    }

    #[test]
    fn parses_download_stages_and_reliable_transfer_totals() {
        let mut tracker = DownloadProgressTracker::new(DownloadStage::Resolving);

        // Structured --progress-template with exact bytes.
        let p1 = tracker
            .observe_line(
                r#"__SIPHON_PROGRESS__:{"status":"downloading","downloaded_bytes":512,"total_bytes":1024}"#,
            )
            .unwrap();
        assert_eq!(p1.stage, DownloadStage::Downloading);
        assert_eq!(p1.downloaded_bytes, Some(512));
        assert_eq!(p1.total_bytes, Some(1024));

        // Structured --progress-template where total_bytes is null (only estimate/unknown).
        let p2 = tracker
            .observe_line(
                r#"__SIPHON_PROGRESS__:{"status":"downloading","downloaded_bytes":768,"total_bytes":null}"#,
            )
            .unwrap();
        assert_eq!(p2.stage, DownloadStage::Downloading);
        assert_eq!(p2.downloaded_bytes, Some(768));
        assert_eq!(p2.total_bytes, None);

        // Standard yt-dlp text progress with exact size vs approximate `~` size.
        let p3 = tracker
            .observe_line("[download]  50.0% of 1000B at 500B/s ETA 00:01")
            .unwrap();
        assert_eq!(p3.stage, DownloadStage::Downloading);
        assert_eq!(p3.downloaded_bytes, Some(500));
        assert_eq!(p3.total_bytes, Some(1000));

        let p4 = tracker
            .observe_line("[download]  75.0% of ~ 10.00MiB at 1.00MiB/s ETA 00:02")
            .unwrap();
        assert_eq!(p4.stage, DownloadStage::Downloading);
        assert_eq!(p4.downloaded_bytes, None);
        assert_eq!(p4.total_bytes, None);

        // Post-processing marker transitions stage.
        let p5 = tracker
            .observe_line("[Merger] Merging formats into \"video.mp4\"")
            .unwrap();
        assert_eq!(p5.stage, DownloadStage::PostProcessing);
    }
}
