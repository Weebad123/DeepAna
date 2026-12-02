//! `commons publish --out <DIR>`: export the approved artifacts, and an
//! index of them, for PRISM and ORACLE to load.
//!
//! # Design
//!
//! **Which statuses are published.** `verified` and `official`
//! ([`PUBLISHED_STATUSES`]): a maintainer's merge into one of those
//! directories is the approval. `experimental` is merged but not promoted,
//! so it is never published, and its files are not even read. Its paths
//! still take part in [`check_unique_paths`] over the whole tree, as in
//! `verify`.
//!
//! **What is checked first.** The approved artifacts are discovered, loaded
//! and verified exactly as `commons verify artifacts/verified
//! artifacts/official` would ([`manifest::discover`], [`manifest::load`],
//! [`check_unique`], [`check_unique_paths`], [`FixtureSet::load`],
//! [`Pipeline::run`]). Publishing is all or nothing: if any approved
//! artifact does not pass, nothing is written ([`rejection`]). A release
//! that silently left out an official decoder would be worse than none.
//!
//! **The output directory.**
//!
//! ```text
//! <out>/
//!   index.json                               the index, below
//!   <kind>/<name>/<version>/manifest.json    the manifest, byte for byte
//!   <kind>/<name>/<version>/idl.json         a decoder's content, byte for byte
//!   <kind>/<name>/<version>/model.sql        a model's content, byte for byte
//! ```
//!
//! Status is in the index, not the path: (kind, name, version) is unique
//! across statuses, and promoting an artifact must not move its published
//! files. The content written is the bytes that were verified, not a second
//! read of the file. The manifest is read again and must parse to the
//! manifest that was verified, so a file changed during the run is a
//! [`CommonsError::PublishError`], never a silent mismatch.
//!
//! **What the index holds** ([`Index`]):
//!
//! ```json
//! {
//!   "artifacts": [
//!     {
//!       "artifact_id": "<hex>",         SHA-256 of the canonical manifest
//!       "content_file": "decoder/escrow/1.0.0/idl.json",
//!       "content_sha256": "<hex>",      SHA-256 of the content file
//!       "kind": "decoder",
//!       "manifest_file": "decoder/escrow/1.0.0/manifest.json",
//!       "name": "escrow",
//!       "program_id": "<base58>",       decoders; null for models
//!       "run_digest": "<hex>",          verify's digest of the artifact's outputs
//!       "status": "official",
//!       "version": "1.0.0"
//!     }
//!   ],
//!   "engine": "datafusion 55.2.0",
//!   "fixture_set_hash": "<hex>",        the fixtures it was verified against
//!   "index_version": 1,
//!   "verifier_version": "commons 0.1.0 verify v1"
//! }
//! ```
//!
//! Paths in it are relative to the output directory and always use `/`.
//!
//! **How the index is deterministic.** It holds no time, no absolute path,
//! no host detail and nothing about the order the filesystem lists
//! directories in. Entries are sorted by kind, then name, then version
//! (numerically, so `1.10.0` after `1.9.0`). Every object's keys are written
//! in sorted order, and the file is serde_json's pretty form with a final
//! newline. So the same repository bytes, published by the same build, give
//! the same `index.json` and the same files, byte for byte, wherever the
//! repository sits on disk.
//!
//! **Never half written.** Everything is written into a fresh hidden
//! sibling, `.<name>.publishing-<pid>-<n>`, each file synced, and only then
//! renamed to `<out>`. A crash leaves at most that sibling, which can be
//! deleted; it never leaves `<out>` partly written. A failure before the
//! rename removes the sibling. If `<out>` appeared while publishing, the
//! rename is not attempted and nothing is replaced.
//!
//! # Errors
//!
//! | Cause | Error | Exit |
//! |-------|-------|------|
//! | a bad manifest or path | [`CommonsError::ManifestError`] | 1 |
//! | the fixtures do not match `fixtures.lock` | [`CommonsError::FixtureError`] | 1 |
//! | an approved artifact failed verification, or changed on disk during the run | [`CommonsError::PublishError`] | 1 |
//! | `<out>` appeared while publishing | [`CommonsError::ConfigError`] (`--out`) | 2 |
//! | the verifier errored, or an I/O failure | [`CommonsError::Internal`], [`CommonsError::IoError`] | 3 |

pub mod index;

pub use index::*;

use std::fs::{self, File};
use std::io::{self, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::config::{CommonsConfig, CommonsError, echo};
use crate::fixtures::FixtureSet;
use crate::manifest::{
    self, Artifact, MANIFEST_FILE, MAX_MANIFEST_BYTES, Manifest, check_unique, check_unique_paths,
    content_file_name,
};
use crate::verify::{DecoderBackend, Pipeline, RunReport, Verdict};

/// How many temporary sibling names to try before giving up.
const MAX_TEMP_ATTEMPTS: u32 = 100;

/// Discover and load every approved artifact: everything under
/// `artifacts/verified` and `artifacts/official`, with the same rules as
/// `verify`. A missing status directory has no artifacts. The whole tree's
/// paths must be unique across statuses.
pub fn approved(config: &CommonsConfig) -> Result<Vec<Artifact>, CommonsError> {
    check_unique_paths(&config.artifacts_dir)?;
    let mut roots = Vec::new();
    for status in PUBLISHED_STATUSES {
        let dir = config.artifacts_dir.join(status.as_str());
        match fs::symlink_metadata(&dir) {
            Ok(_) => roots.push(dir),
            Err(e) if e.kind() == io::ErrorKind::NotFound => {}
            Err(e) => return Err(CommonsError::IoError { path: dir, source: e }),
        }
    }
    if roots.is_empty() {
        return Ok(Vec::new());
    }
    let dirs = manifest::discover(&roots, config)?;
    let artifacts = dirs
        .iter()
        .map(|d| manifest::load(d, config))
        .collect::<Result<Vec<_>, _>>()?;
    check_unique(&artifacts)?;
    Ok(artifacts)
}

/// Why `report` stops the publish, or `None` when every artifact passed.
/// The first check that did not pass decides: a failure is a
/// [`CommonsError::PublishError`] (exit 1), a verifier error stays a
/// [`CommonsError::Internal`] (exit 3).
pub fn rejection(report: &RunReport) -> Option<CommonsError> {
    if report.overall == Verdict::Pass {
        return None;
    }
    let failed = report.artifacts.iter().filter(|a| a.verdict != Verdict::Pass).count();
    let more = if failed > 1 {
        format!(" ({failed} approved artifacts did not pass; `commons verify` prints the full report)")
    } else {
        String::new()
    };
    let first = report.errors().into_iter().next();
    Some(match first {
        Some(CommonsError::VerifyError { artifact, stage, reason }) => CommonsError::PublishError {
            artifact,
            reason: format!("not published: verify stage {stage} failed: {reason}{more}"),
        },
        Some(CommonsError::Internal(msg)) => CommonsError::Internal(format!("not published: {msg}{more}")),
        Some(other) => other,
        None => CommonsError::Internal("verification did not pass but reported no failing check".into()),
    })
}

/// The whole publish: [`approved`], verify, [`rejection`], [`write`].
/// Returns the index that was written to `out`.
pub fn publish(
    config: &CommonsConfig,
    out: &Path,
    backend: Arc<dyn DecoderBackend>,
) -> Result<Index, CommonsError> {
    let artifacts = approved(config)?;
    let fixtures = Arc::new(FixtureSet::load(config)?);
    let report = Pipeline::new(config, fixtures, backend).run(artifacts.clone());
    if let Some(e) = rejection(&report) {
        return Err(e);
    }
    let index = Index::new(&artifacts, &report)?;
    write(out, &artifacts, &index)?;
    Ok(index)
}

/// Write `artifacts` and `index` to a new directory `out`, through a
/// temporary sibling renamed into place at the end. `out` must not exist.
pub fn write(out: &Path, artifacts: &[Artifact], index: &Index) -> Result<(), CommonsError> {
    let (parent, name) = split_out(out)?;
    let tmp = temp_sibling(&parent, &name)?;
    let written = fill(&tmp, artifacts, index).and_then(|()| {
        ensure_absent(out)?;
        fs::rename(&tmp, out).map_err(|e| io_err(out, e))
    });
    if let Err(e) = written {
        let _ = fs::remove_dir_all(&tmp);
        return Err(e);
    }
    // Make the rename itself durable. The output is complete either way.
    sync_dir(&parent)?;
    Ok(())
}

/// Everything that goes into the output, written into `tmp`.
fn fill(tmp: &Path, artifacts: &[Artifact], index: &Index) -> Result<(), CommonsError> {
    for entry in &index.entries {
        let artifact = artifacts
            .iter()
            .find(|a| a.label() == entry.label() && a.artifact_id == entry.artifact_id)
            .ok_or_else(|| CommonsError::Internal(format!("publish: no artifact for index entry {}", entry.label())))?;
        let manifest_bytes = reread_manifest(artifact)?;
        let dir = tmp.join(entry.kind.as_str()).join(&entry.name).join(entry.version.to_string());
        fs::create_dir_all(&dir).map_err(|e| io_err(&dir, e))?;
        write_file(&dir.join(MANIFEST_FILE), &manifest_bytes)?;
        write_file(&dir.join(content_file_name(entry.kind)), &artifact.content)?;
        sync_dir(&dir)?;
    }
    write_file(&tmp.join(INDEX_FILE), index.render()?.as_bytes())?;
    for entry in &index.entries {
        for dir in [tmp.join(entry.kind.as_str()).join(&entry.name), tmp.join(entry.kind.as_str())] {
            sync_dir(&dir)?;
        }
    }
    sync_dir(tmp)
}

/// The artifact's `manifest.json`, read again, if it still says exactly what
/// was verified.
fn reread_manifest(artifact: &Artifact) -> Result<Vec<u8>, CommonsError> {
    let path = artifact.dir.join(MANIFEST_FILE);
    let changed = |why: &str| CommonsError::PublishError {
        artifact: artifact.label(),
        reason: format!("{MANIFEST_FILE} {why} after it was verified; nothing was published"),
    };
    let meta = match fs::symlink_metadata(&path) {
        Ok(m) => m,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Err(changed("was removed")),
        Err(e) => return Err(io_err(&path, e)),
    };
    if !meta.file_type().is_file() {
        return Err(changed("is no longer a regular file"));
    }
    if meta.len() > MAX_MANIFEST_BYTES {
        return Err(changed("grew past the size limit"));
    }
    let bytes = fs::read(&path).map_err(|e| io_err(&path, e))?;
    if Manifest::parse(&bytes).as_ref() != Ok(&artifact.manifest) {
        return Err(changed("changed"));
    }
    Ok(bytes)
}

/// `out`'s parent and last component, as validated by the config.
fn split_out(out: &Path) -> Result<(PathBuf, std::ffi::OsString), CommonsError> {
    match (out.parent(), out.file_name()) {
        (Some(p), Some(n)) if !p.as_os_str().is_empty() => Ok((p.to_path_buf(), n.to_owned())),
        _ => Err(CommonsError::Internal(format!(
            "publish: output path '{}' has no parent directory",
            echo(&out.to_string_lossy())
        ))),
    }
}

/// A new, empty, hidden directory next to `<parent>/<name>`.
fn temp_sibling(parent: &Path, name: &std::ffi::OsStr) -> Result<PathBuf, CommonsError> {
    let pid = std::process::id();
    for n in 0..MAX_TEMP_ATTEMPTS {
        let mut tmp_name = std::ffi::OsString::from(".");
        tmp_name.push(name);
        tmp_name.push(format!(".publishing-{pid}-{n}"));
        let tmp = parent.join(tmp_name);
        match fs::create_dir(&tmp) {
            Ok(()) => return Ok(tmp),
            Err(e) if e.kind() == io::ErrorKind::AlreadyExists => continue,
            Err(e) => return Err(io_err(&tmp, e)),
        }
    }
    Err(CommonsError::Internal(format!(
        "publish: no free temporary directory name next to '{}' after {MAX_TEMP_ATTEMPTS} tries",
        echo(&parent.join(name).to_string_lossy())
    )))
}

/// `out` must still not exist: a rename onto an empty directory would
/// replace it.
fn ensure_absent(out: &Path) -> Result<(), CommonsError> {
    match fs::symlink_metadata(out) {
        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(io_err(out, e)),
        Ok(_) => Err(CommonsError::ConfigError {
            field: "--out".into(),
            reason: format!(
                "'{}' appeared while publishing; nothing was replaced",
                echo(&out.to_string_lossy())
            ),
        }),
    }
}

/// Create `path` (it must not exist) with `bytes`, and sync it.
fn write_file(path: &Path, bytes: &[u8]) -> Result<(), CommonsError> {
    let mut f = File::create_new(path).map_err(|e| io_err(path, e))?;
    f.write_all(bytes).map_err(|e| io_err(path, e))?;
    f.sync_all().map_err(|e| io_err(path, e))
}

/// Sync a directory's entries. Unix only: elsewhere a directory cannot be
/// opened for this, and the rename is what matters.
fn sync_dir(dir: &Path) -> Result<(), CommonsError> {
    #[cfg(unix)]
    {
        File::open(dir)
            .and_then(|d| d.sync_all())
            .map_err(|e| io_err(dir, e))?;
    }
    #[cfg(not(unix))]
    let _ = dir;
    Ok(())
}

fn io_err(path: &Path, source: io::Error) -> CommonsError {
    CommonsError::IoError {
        path: path.to_path_buf(),
        source,
    }
}
