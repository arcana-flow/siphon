use super::{DownloadError, DownloadRequest, DownloadTarget, OutputPathHints, UploadStatus};
use std::{
    fs, io,
    path::{Path, PathBuf},
};

/// Lives with the child process. Dropping an unfinished replacement discards only new files.
pub struct Replacement {
    stage: tempfile::TempDir,
    destination: PathBuf,
}

impl Replacement {
    /// Redirect a redownload to a fresh directory on the destination filesystem.
    pub fn prepare(
        request: &mut DownloadRequest,
        cwd: &Path,
    ) -> Result<Option<Self>, DownloadError> {
        if !matches!(&request.target, DownloadTarget::TrackedUpload {upload} if upload.status == UploadStatus::Downloaded)
        {
            return Ok(None);
        }
        let hints = OutputPathHints::from_args(&request.forward_args(), cwd);
        if hints.escapes_stage {
            return Err(DownloadError::InvalidArguments {
                reason: "Redownload requires relative output templates under one home folder"
                    .into(),
            });
        }
        let destination = hints.home.unwrap_or_else(|| cwd.to_owned());
        let stage = fs::create_dir_all(&destination)
            .and_then(|_| {
                tempfile::Builder::new()
                    .prefix(".siphon-")
                    .tempdir_in(&destination)
            })
            .map_err(|e| DownloadError::Io(e.to_string()))?;
        request.extra_args.extend([
            "--no-download-archive".into(),
            "--force-overwrites".into(),
            "--paths".into(),
            stage.path().to_string_lossy().into_owned(),
        ]);
        Ok(Some(Self { stage, destination }))
    }

    /// Directory containing the unpublished files.
    pub fn path(&self) -> &Path {
        self.stage.path()
    }

    /// Publish the complete set (including sidecars) only after at least one confirmed output.
    pub fn publish(self, artifacts: Vec<PathBuf>) -> io::Result<Vec<PathBuf>> {
        if artifacts.is_empty() {
            return Ok(artifacts);
        }
        let root = self.path().canonicalize()?;
        let output = artifacts
            .iter()
            .map(|p| {
                let canonical = p.canonicalize()?;
                let relative = canonical
                    .strip_prefix(&root)
                    .map_err(|_| io::Error::other("Output outside staging folder"))?;
                if !p.is_file()
                    || relative
                        .components()
                        .any(|c| !matches!(c, std::path::Component::Normal(_)))
                {
                    return Err(io::Error::other("Invalid staged file"));
                }
                Ok(self.destination.join(relative))
            })
            .collect::<io::Result<Vec<_>>>()?;
        let mut files = Vec::new();
        collect_files(&root, &self.destination, &mut files)?;
        let backup = tempfile::tempdir_in(&self.destination)?;
        let mut changes = Vec::new();
        for (index, (source, target)) in files.into_iter().enumerate() {
            let saved = backup.path().join(index.to_string());
            let result = (|| {
                let prior = if target.try_exists()? {
                    if !target.is_file() {
                        return Err(io::Error::other("Expected a file at download destination"));
                    }
                    fs::rename(&target, &saved)?;
                    Some(saved)
                } else {
                    None
                };
                changes.push((target.clone(), prior));
                fs::rename(source, target)
            })();
            if let Err(error) = result {
                let mut failed = false;
                for (target, prior) in changes.into_iter().rev() {
                    failed |= match prior {
                        Some(saved) => fs::rename(saved, target).is_err(),
                        None => target.exists() && fs::remove_file(target).is_err(),
                    };
                }
                if failed {
                    return Err(io::Error::other(format!(
                        "{error}. Recovery files: {}",
                        backup.keep().display()
                    )));
                }
                return Err(error);
            }
        }
        Ok(output)
    }
}

fn collect_files(dir: &Path, dest: &Path, files: &mut Vec<(PathBuf, PathBuf)>) -> io::Result<()> {
    for entry in fs::read_dir(dir)? {
        let entry = entry?;
        let target = dest.join(entry.file_name());
        let kind = entry.file_type()?;
        if kind.is_dir() && !target.is_symlink() {
            fs::create_dir_all(&target)?;
            collect_files(&entry.path(), &target, files)?;
        } else if kind.is_file() {
            files.push((entry.path(), target));
        } else {
            return Err(io::Error::other("Unexpected link in download path"));
        }
    }
    Ok(())
}
