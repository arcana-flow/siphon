//! Command-line argument definitions (`clap`) matching the Siphon CLI specification.

use std::ffi::OsStr;
use std::path::PathBuf;

use clap::{Args, CommandFactory, Parser, Subcommand};

use crate::domain::{CookieSource, CreatorId, NonEmptyString, PresetName, UploadId};
use crate::download::{DownloadPlanInput, DownloadTargetInput, PresetSelection};
use crate::error::ValidationError;
use crate::jobs::JobId;
use crate::refresh::RefreshCookiePolicy;

/// Top-level CLI parser for `siphon`.
#[derive(Debug, Clone, Parser, PartialEq, Eq)]
#[command(
    name = "siphon",
    version,
    about = "Follow Bilibili creators, track new uploads, and download media via yt-dlp",
    long_about = "Siphon tracks followed Bilibili creators, records newly discovered uploads in a local SQLite database, and downloads media or tracked uploads using yt-dlp and reusable presets.",
    arg_required_else_help = true,
    propagate_version = true
)]
pub struct Cli {
    /// Path to the local SQLite database file.
    #[arg(
        long,
        global = true,
        env = "SIPHON_DB",
        value_name = "PATH",
        value_parser = parse_non_empty_path
    )]
    pub db: Option<PathBuf>,

    /// Emit a single structured JSON response on stdout and redirect downloader text output to stderr.
    #[arg(long, global = true)]
    pub json: bool,

    /// Primary Siphon subcommand.
    #[command(subcommand)]
    pub command: Command,
}

/// Returns `true` if `--json` was supplied before the first `--` separator.
#[must_use]
pub fn has_json_flag<I, T>(args: I) -> bool
where
    I: IntoIterator<Item = T>,
    T: AsRef<OsStr>,
{
    for arg in args.into_iter().skip(1) {
        let Some(text) = arg.as_ref().to_str() else {
            continue;
        };
        if text == "--" {
            break;
        }
        if text == "--json" {
            return true;
        }
    }
    false
}

/// Resolves the command path and [`clap::Command`] matching a rendered `clap` `Usage:` line.
#[must_use]
pub fn resolve_command_from_usage(usage_line: &str) -> (Vec<String>, clap::Command) {
    let mut current = Cli::command();
    current.build();
    let mut path = vec![current.get_name().to_owned()];

    for token in usage_line.split_whitespace().skip(1) {
        if token.starts_with('[') || token.starts_with('<') || token.starts_with('-') {
            break;
        }
        if let Some(sub) = current.find_subcommand(token).cloned() {
            path.push(sub.get_name().to_owned());
            current = sub;
        } else {
            break;
        }
    }

    (path, current)
}

/// Top-level Siphon subcommands.
#[derive(Debug, Clone, Subcommand, PartialEq, Eq)]
pub enum Command {
    /// Follow, list, and unfollow Bilibili creators.
    Creator(CreatorCommandArgs),

    /// Refresh one creator or all followed creators for new uploads.
    Refresh(RefreshArgs),

    /// Inspect or ignore tracked creator uploads.
    Upload(UploadCommandArgs),

    /// Download media from a URL or a tracked upload via yt-dlp.
    Download(DownloadArgs),

    /// Manage reusable yt-dlp download presets and the active default preset.
    Preset(PresetCommandArgs),

    /// Inspect background job status, progress, and outcomes.
    Job(JobCommandArgs),

    /// Internal detached worker entrypoint (hidden from CLI help).
    #[command(name = "__worker", hide = true)]
    InternalWorker,
}

/// Container for `siphon creator` subcommands.
#[derive(Debug, Clone, Args, PartialEq, Eq)]
#[command(subcommand_required = true, arg_required_else_help = true)]
pub struct CreatorCommandArgs {
    /// Creator management action.
    #[command(subcommand)]
    pub command: CreatorCommand,
}

/// Subcommands under `siphon creator`.
#[derive(Debug, Clone, Subcommand, PartialEq, Eq)]
pub enum CreatorCommand {
    /// Follow a Bilibili creator starting from the current time.
    Add {
        /// Creator profile URL.
        #[arg(
            value_name = "URL",
            value_parser = parse_non_empty_url,
            help = "Creator profile URL (for example, https://space.bilibili.com/<uid>)"
        )]
        url: String,
    },

    /// List currently followed creators and their refresh checkpoints.
    List,

    /// Unfollow a creator while preserving previously discovered uploads.
    Remove {
        /// Local creator ID to unfollow.
        #[arg(value_name = "ID")]
        id: CreatorId,
    },
}

/// Arguments for `siphon refresh [CREATOR_ID]`.
#[derive(Debug, Clone, Args, PartialEq, Eq)]
#[command(
    long_about = "Refresh one followed creator or all followed creators independently.\n\nEach creator fetches pages back to its previous refresh checkpoint and commits discovered uploads plus the advanced checkpoint in one transaction. A failure on one creator leaves its checkpoint unchanged and allows remaining creators to finish."
)]
pub struct RefreshArgs {
    /// Optional local creator ID to refresh; refreshes all followed creators when omitted.
    #[arg(value_name = "CREATOR_ID")]
    pub creator_id: Option<CreatorId>,

    /// Cookie source override for this refresh.
    #[command(flatten)]
    pub cookies: CookieArgs,

    /// Save the supplied cookie source as the default for future refreshes.
    #[arg(
        long,
        requires = "cookie_source",
        conflicts_with_all = ["clear_cookies", "no_cookies"]
    )]
    pub save_cookies: bool,

    /// Clear any remembered default cookie source before refreshing.
    #[arg(
        long,
        conflicts_with_all = ["cookie_source", "save_cookies", "no_cookies"]
    )]
    pub clear_cookies: bool,

    /// Ignore any remembered default cookie source for this invocation only.
    #[arg(
        long,
        conflicts_with_all = ["cookie_source", "save_cookies", "clear_cookies"]
    )]
    pub no_cookies: bool,

    /// Run the refresh in a detached background process and return the job ID immediately.
    #[arg(long)]
    pub background: bool,
}

impl RefreshArgs {
    /// Converts parsed CLI cookie flags into a [`RefreshCookiePolicy`].
    pub fn cookie_policy(&self) -> Result<RefreshCookiePolicy, ValidationError> {
        if self.clear_cookies {
            return Ok(RefreshCookiePolicy::ClearSavedDefault);
        }
        if self.no_cookies {
            return Ok(RefreshCookiePolicy::IgnoreSavedDefault);
        }
        match self.cookies.to_cookie_source()? {
            Some(source) => Ok(RefreshCookiePolicy::Explicit {
                source,
                save_as_default: self.save_cookies,
            }),
            None => Ok(RefreshCookiePolicy::UseSavedDefault),
        }
    }
}

/// Container for `siphon upload` subcommands.
#[derive(Debug, Clone, Args, PartialEq, Eq)]
#[command(subcommand_required = true, arg_required_else_help = true)]
pub struct UploadCommandArgs {
    /// Upload management action.
    #[command(subcommand)]
    pub command: UploadCommand,
}

/// Subcommands under `siphon upload`.
#[derive(Debug, Clone, Subcommand, PartialEq, Eq)]
pub enum UploadCommand {
    /// List pending uploads awaiting download or ignore.
    List,

    /// Restore an ignored upload to pending.
    Unignore {
        /// Local upload ID to restore.
        id: UploadId,
    },
    /// Mark a pending upload as ignored.
    Ignore {
        /// Local upload ID to ignore.
        #[arg(value_name = "ID")]
        id: UploadId,
    },
}

/// Arguments for `siphon download <URL>` / `siphon download --upload <ID>`.
#[derive(Debug, Clone, Args, PartialEq, Eq)]
#[command(
    long_about = "Download media directly from a URL or from a tracked upload via yt-dlp.\n\nPreset arguments are passed to yt-dlp first, followed by any one-off arguments supplied after `--` in exact order. Use `--no-preset` before `--` to omit preset arguments.\n\nDirect URL downloads follow yt-dlp playlist behavior and leave tracked upload statuses unchanged. `--upload <ID>` restricts the download to that single upload and marks it as downloaded only if yt-dlp succeeds and an output artifact is confirmed."
)]
pub struct DownloadArgs {
    /// Fetch a downloaded upload again, replacing files only after success.
    #[arg(long, requires = "upload")]
    pub redownload: bool,
    /// Target URL or tracked upload ID (mutually exclusive, one required).
    #[command(flatten)]
    pub target: DownloadTargetArgs,

    /// Select a named download preset for this invocation instead of the default preset.
    #[arg(long, value_name = "NAME", conflicts_with = "no_preset")]
    pub preset: Option<PresetName>,

    /// Omit all preset arguments for this invocation.
    #[arg(long, conflicts_with = "preset")]
    pub no_preset: bool,

    /// Cookie source passed to yt-dlp for this download invocation only.
    #[command(flatten)]
    pub cookies: CookieArgs,

    /// Run the download in a detached background process and return the job ID immediately.
    #[arg(long)]
    pub background: bool,

    /// One-off arguments passed to yt-dlp after `--` (appended after preset arguments).
    #[arg(last = true, allow_hyphen_values = true, value_name = "YT_DLP_ARGS")]
    pub extra_args: Vec<String>,
}

impl DownloadArgs {
    /// Converts parsed CLI arguments into an unresolved [`DownloadPlanInput`].
    ///
    /// # Errors
    ///
    /// Returns [`ValidationError`] if cookie flags contain invalid values.
    pub fn to_plan_input(&self) -> Result<DownloadPlanInput, ValidationError> {
        let target = match (&self.target.url, self.target.upload) {
            (Some(url), None) => DownloadTargetInput::Url(url.clone()),
            (None, Some(id)) if self.redownload => DownloadTargetInput::Redownload(id),
            (None, Some(upload_id)) => DownloadTargetInput::Upload(upload_id),
            // Enforced by `DownloadTargetArgs`'s required mutually-exclusive group.
            _ => {
                return Err(ValidationError::EmptyValue {
                    field: "download target",
                });
            }
        };

        let preset = if self.no_preset {
            PresetSelection::None
        } else if let Some(name) = &self.preset {
            PresetSelection::Named(name.clone())
        } else {
            PresetSelection::Default
        };

        Ok(DownloadPlanInput {
            target,
            preset,
            cookies: self.cookies.to_cookie_source()?,
            extra_args: self.extra_args.clone(),
        })
    }
}

/// Mutually exclusive target selection for `siphon download`.
#[derive(Debug, Clone, Args, PartialEq, Eq)]
#[group(id = "download_target", required = true, multiple = false)]
pub struct DownloadTargetArgs {
    /// Direct media URL to download without following its creator.
    #[arg(value_name = "URL", value_parser = parse_non_empty_url)]
    pub url: Option<String>,

    /// Local ID of a tracked upload to download and mark as downloaded on success.
    #[arg(long, value_name = "ID")]
    pub upload: Option<UploadId>,
}

/// Mutually exclusive cookie selection options shared by `refresh` and `download`.
#[derive(Debug, Clone, Args, PartialEq, Eq, Default)]
#[group(id = "cookie_source", multiple = false)]
pub struct CookieArgs {
    /// Path to a Netscape-format cookie file.
    #[arg(long, value_name = "FILE", value_parser = parse_non_empty_path)]
    pub cookies: Option<PathBuf>,

    /// Browser profile selector compatible with `yt-dlp --cookies-from-browser`.
    #[arg(long, value_name = "BROWSER", value_parser = parse_non_empty_browser)]
    pub cookies_from_browser: Option<String>,
}

impl CookieArgs {
    /// Converts the parsed cookie flags into an optional validated [`CookieSource`].
    pub fn to_cookie_source(&self) -> Result<Option<CookieSource>, ValidationError> {
        match (&self.cookies, &self.cookies_from_browser) {
            (Some(path), None) => Ok(Some(CookieSource::from_file(path.clone())?)),
            (None, Some(spec)) => Ok(Some(CookieSource::from_browser_profile(spec)?)),
            (None, None) => Ok(None),
            (Some(_), Some(_)) => Err(ValidationError::InvalidCookiePath {
                reason: "--cookies and --cookies-from-browser cannot be used together",
            }),
        }
    }
}

/// Container for `siphon preset` subcommands.
#[derive(Debug, Clone, Args, PartialEq, Eq)]
#[command(subcommand_required = true, arg_required_else_help = true)]
pub struct PresetCommandArgs {
    /// Preset management action.
    #[command(subcommand)]
    pub command: PresetCommand,
}

/// Subcommands under `siphon preset`.
#[derive(Debug, Clone, Subcommand, PartialEq, Eq)]
pub enum PresetCommand {
    /// Save a named download preset (`video` is reserved for the built-in preset).
    Add {
        /// Unique preset name.
        #[arg(value_name = "NAME")]
        name: PresetName,

        /// Ordered yt-dlp arguments saved in this preset (supply after `--`).
        #[arg(
            last = true,
            required = true,
            num_args = 1..,
            allow_hyphen_values = true,
            value_name = "ARGS"
        )]
        args: Vec<String>,
    },

    /// List available download presets and indicate the active default.
    List,

    /// Remove a custom download preset.
    Remove {
        /// Preset name to remove.
        #[arg(value_name = "NAME")]
        name: PresetName,
    },

    /// Set the default download preset used when `--preset` and `--no-preset` are omitted.
    SetDefault {
        /// Preset name to select as the default (may be `video`).
        #[arg(value_name = "NAME")]
        name: PresetName,
    },
}

/// Container for `siphon job` subcommands.
#[derive(Debug, Clone, Args, PartialEq, Eq)]
#[command(subcommand_required = true, arg_required_else_help = true)]
pub struct JobCommandArgs {
    /// Background job query action.
    #[command(subcommand)]
    pub command: JobCommand,
}

/// Subcommands under `siphon job`.
#[derive(Debug, Clone, Subcommand, PartialEq, Eq)]
pub enum JobCommand {
    /// Inspect the current state, timing, progress, and outcome of a background job.
    Status {
        /// Local background job ID to inspect.
        #[arg(value_name = "ID")]
        id: JobId,
    },
}

fn parse_non_empty_url(raw: &str) -> Result<String, ValidationError> {
    NonEmptyString::new("URL", raw).map(NonEmptyString::into_string)
}

fn parse_non_empty_browser(raw: &str) -> Result<String, ValidationError> {
    NonEmptyString::new("browser profile", raw).map(NonEmptyString::into_string)
}

fn parse_non_empty_path(raw: &str) -> Result<PathBuf, ValidationError> {
    if raw.trim().is_empty() {
        return Err(ValidationError::EmptyValue { field: "path" });
    }
    Ok(PathBuf::from(raw))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_json_flag_only_when_supplied_as_siphon_option() {
        assert!(has_json_flag(["siphon", "--json"]));
        assert!(has_json_flag(["siphon", "--json", "--help"]));
        assert!(has_json_flag(["siphon", "--help", "--json"]));
        assert!(has_json_flag(["siphon", "creator", "list", "--json"]));
        assert!(has_json_flag([
            "siphon",
            "--db",
            "/tmp/siphon.db",
            "--json",
            "download",
            "https://example.com",
            "--",
            "-J",
        ]));
        assert!(has_json_flag([
            "siphon",
            "download",
            "https://example.com",
            "--json",
            "--",
            "-o",
            "-",
        ]));

        // `--json` after `--` belongs to yt-dlp / preset args, not Siphon.
        assert!(!has_json_flag([
            "siphon",
            "download",
            "https://example.com",
            "--",
            "--json",
        ]));
        assert!(!has_json_flag([
            "siphon", "preset", "add", "custom", "--", "--json",
        ]));
        // Explicit `--json` alongside a missing option value still triggers JSON error output.
        assert!(has_json_flag([
            "siphon", "--db", "--json", "creator", "list"
        ]));
        assert!(has_json_flag([
            "siphon",
            "download",
            "https://example.com",
            "--cookies",
            "--json",
        ]));
    }

    #[test]
    fn resolves_command_paths_from_clap_usage_lines() {
        let (root_path, root_cmd) = resolve_command_from_usage("siphon [OPTIONS] <COMMAND>");
        assert_eq!(root_path, vec!["siphon"]);
        assert_eq!(root_cmd.get_name(), "siphon");

        let (creator_path, creator_cmd) =
            resolve_command_from_usage("siphon creator [OPTIONS] <COMMAND>");
        assert_eq!(creator_path, vec!["siphon", "creator"]);
        assert_eq!(creator_cmd.get_name(), "creator");

        let (add_path, add_cmd) = resolve_command_from_usage("siphon creator add [OPTIONS] <URL>");
        assert_eq!(add_path, vec!["siphon", "creator", "add"]);
        assert_eq!(add_cmd.get_name(), "add");

        let (preset_add_path, preset_add_cmd) =
            resolve_command_from_usage("siphon preset add [OPTIONS] <NAME> -- <ARGS>...");
        assert_eq!(preset_add_path, vec!["siphon", "preset", "add"]);
        assert_eq!(preset_add_cmd.get_name(), "add");
    }
}
