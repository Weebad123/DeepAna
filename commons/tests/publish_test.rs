//! End-to-end tests for `commons publish`, over real directory trees.
//!
//! Every test copies `tests/data/verify/` (the same sample repository
//! `verify_test.rs` uses: one experimental decoder, one experimental model,
//! one verified model) to a scratch directory, changes what it needs, and
//! publishes into a directory that does not exist yet.
//!
//! The tests are in four groups, matching what `publish` must guarantee:
//!
//! 1. **The right artifacts**: exactly the `verified` and `official` ones,
//!    each with its status; never `experimental`; all or nothing when an
//!    approved artifact fails.
//! 2. **The right bytes**: every published file is the source file byte
//!    for byte; every hash, id and digest in the index is recomputed here
//!    from the files, independently of the code under test, and must match;
//!    the index is exactly the documented document.
//! 3. **Determinism**: the same repository bytes give the same output
//!    bytes, wherever the repository is and whatever order its files were
//!    created in.
//! 4. **Never half written, and the binary**: a failure at any point
//!    leaves neither `<out>` nor a temporary directory behind; nothing in
//!    the repository is written; `commons publish` exits 0, 1, 2 or 3
//!    exactly when it should.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use commons::config::{
    CommonsConfig, CommonsError, DEFAULT_MAX_ARTIFACT_BYTES, EXIT_ARTIFACT, EXIT_INTERNAL, EXIT_USAGE, LogLevel,
    OutputFormat,
};
use commons::fixtures::FixtureSet;
use commons::manifest::{self, Status, sha256, to_hex};
use commons::publish::{self, INDEX_FILE, INDEX_VERSION, Index, PUBLISHED_STATUSES};
use commons::verify::{BackendError, DecoderBackend, LoadedDecoder, Pipeline, PrismBackend, RunReport, Verdict};
use serde_json::{Value, json};
use tempfile::TempDir;

const DATA: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/data/verify");
const PROGRAM: &str = "CiUQWNDZ5Rhn2iULcgoHDagk2GFXrLwCDSknUMv5ioCv";
const DECODER: &str = "experimental/decoder/escrow/1.0.0";
const ACTIVITY: &str = "experimental/model/program-activity/1.0.0";
const FEES: &str = "verified/model/fee-by-status/1.0.0";
/// `fixtures.lock` of the sample, as `verify_test.rs` pins it.
const SAMPLE_SET_HASH: &str = "f2abda4562d3a53796bc2d43ba40f43924b69364a59e8ae0d46e59dffebbb168";

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

struct Repo {
    _tmp: TempDir,
    root: PathBuf,
    config: CommonsConfig,
}

fn copy_tree(from: &Path, to: &Path, reverse: bool) {
    let mut entries: Vec<_> = fs::read_dir(from).unwrap().map(|e| e.unwrap()).collect();
    entries.sort_by_key(|e| e.file_name());
    if reverse {
        entries.reverse();
    }
    for e in entries {
        let dest = to.join(e.file_name());
        if e.file_type().unwrap().is_dir() {
            fs::create_dir_all(&dest).unwrap();
            copy_tree(&e.path(), &dest, reverse);
        } else {
            fs::copy(e.path(), dest).unwrap();
        }
    }
}

fn config_for(root: &Path) -> CommonsConfig {
    CommonsConfig {
        repo_root: root.to_path_buf(),
        artifacts_dir: root.join("artifacts"),
        fixtures_dir: Some(root.join("fixtures")),
        format: OutputFormat::Text,
        log_level: LogLevel::Info,
        max_artifact_bytes: DEFAULT_MAX_ARTIFACT_BYTES,
        lens_url: None,
        verify_timeout: Duration::from_secs(120),
    }
}

fn repo_in_order(reverse: bool) -> Repo {
    let tmp = tempfile::tempdir().unwrap();
    let root = fs::canonicalize(tmp.path()).unwrap();
    copy_tree(Path::new(DATA), &root, reverse);
    let config = config_for(&root);
    Repo { _tmp: tmp, root, config }
}

fn repo() -> Repo {
    repo_in_order(false)
}

impl Repo {
    fn path(&self, rel: &str) -> PathBuf {
        self.root.join(rel)
    }

    fn read(&self, rel: &str) -> String {
        fs::read_to_string(self.path(rel)).unwrap()
    }

    fn write(&self, rel: &str, text: &str) {
        let p = self.path(rel);
        fs::create_dir_all(p.parent().unwrap()).unwrap();
        fs::write(p, text).unwrap();
    }

    /// Move an artifact to another status: what a reviewed promotion does.
    fn promote(&self, label: &str, to: Status) -> String {
        let (_, rest) = label.split_once('/').unwrap();
        let dest = format!("{to}/{rest}");
        fs::create_dir_all(self.path(&format!("artifacts/{dest}")).parent().unwrap()).unwrap();
        fs::rename(self.path(&format!("artifacts/{label}")), self.path(&format!("artifacts/{dest}"))).unwrap();
        dest
    }

    /// Replace an artifact's content file and its manifest hash.
    fn set_content(&self, label: &str, text: &str) {
        let file = if label.contains("/decoder/") { "idl.json" } else { "model.sql" };
        let dir = format!("artifacts/{label}");
        let old = to_hex(&sha256(self.read(&format!("{dir}/{file}")).as_bytes()));
        self.write(&format!("{dir}/{file}"), text);
        let m = self.read(&format!("{dir}/manifest.json"));
        assert!(m.contains(&old));
        self.write(&format!("{dir}/manifest.json"), &m.replacen(&old, &to_hex(&sha256(text.as_bytes())), 1));
    }

    /// A copy of `label` at another version: same content, same fixtures.
    fn add_version(&self, label: &str, version: &str) -> String {
        let (head, old) = label.rsplit_once('/').unwrap();
        let dest = format!("{head}/{version}");
        fs::create_dir_all(self.path(&format!("artifacts/{dest}"))).unwrap();
        copy_tree(&self.path(&format!("artifacts/{label}")), &self.path(&format!("artifacts/{dest}")), false);
        let m = self.read(&format!("artifacts/{dest}/manifest.json"));
        let needle = format!("\"version\": \"{old}\"");
        assert!(m.contains(&needle));
        self.write(&format!("artifacts/{dest}/manifest.json"), &m.replacen(&needle, &format!("\"version\": \"{version}\""), 1));
        dest
    }

    /// The approved artifacts, verified the way `verify` does it, by hand:
    /// discovered from the status directories, not through `publish`.
    fn verify_approved(&self) -> RunReport {
        let roots: Vec<PathBuf> = PUBLISHED_STATUSES
            .iter()
            .map(|s| self.config.artifacts_dir.join(s.as_str()))
            .filter(|p| p.exists())
            .collect();
        let dirs = if roots.is_empty() { Vec::new() } else { manifest::discover(&roots, &self.config).unwrap() };
        let artifacts: Vec<_> = dirs.iter().map(|d| manifest::load(d, &self.config).unwrap()).collect();
        let fixtures = Arc::new(FixtureSet::load(&self.config).unwrap());
        Pipeline::new(&self.config, fixtures, Arc::new(PrismBackend)).run(artifacts)
    }

    fn publish_with(&self, out: &Path, backend: Arc<dyn DecoderBackend>) -> Result<Index, CommonsError> {
        publish::publish(&self.config, out, backend)
    }

    fn publish(&self, out: &Path) -> Result<Index, CommonsError> {
        self.publish_with(out, Arc::new(PrismBackend))
    }
}

/// A fresh directory to publish into, and the path that does not exist yet.
fn destination() -> (TempDir, PathBuf) {
    let t = tempfile::tempdir().unwrap();
    let out = fs::canonicalize(t.path()).unwrap().join("site");
    (t, out)
}

/// Every file under `root`, by `/`-separated relative path.
fn snapshot(root: &Path) -> BTreeMap<String, Vec<u8>> {
    fn walk(dir: &Path, rel: &str, out: &mut BTreeMap<String, Vec<u8>>) {
        for e in fs::read_dir(dir).unwrap() {
            let e = e.unwrap();
            let name = e.file_name().into_string().unwrap();
            let r = if rel.is_empty() { name } else { format!("{rel}/{name}") };
            if e.file_type().unwrap().is_dir() {
                walk(&e.path(), &r, out);
            } else {
                out.insert(r, fs::read(e.path()).unwrap());
            }
        }
    }
    let mut out = BTreeMap::new();
    walk(root, "", &mut out);
    out
}

/// The names in `dir`, sorted. Shows a leftover temporary directory.
fn names(dir: &Path) -> Vec<String> {
    let mut v: Vec<String> = fs::read_dir(dir).unwrap().map(|e| e.unwrap().file_name().into_string().unwrap()).collect();
    v.sort();
    v
}

fn index_json(out: &Path) -> Value {
    serde_json::from_slice(&fs::read(out.join(INDEX_FILE)).unwrap()).unwrap()
}

fn labels(index: &Value) -> Vec<String> {
    index["artifacts"]
        .as_array()
        .unwrap()
        .iter()
        .map(|a| format!("{}/{}/{}/{}", a["status"].as_str().unwrap(), a["kind"].as_str().unwrap(), a["name"].as_str().unwrap(), a["version"].as_str().unwrap()))
        .collect()
}

/// Loads for the static stage, then refuses: the verifier's fault, not the
/// artifact's, so verification ends in an error (exit 3).
struct RefusesAfterFirstLoad(AtomicUsize);

impl DecoderBackend for RefusesAfterFirstLoad {
    fn load(&self, idl: &[u8], program_id: &[u8; 32]) -> Result<Box<dyn LoadedDecoder>, BackendError> {
        if self.0.fetch_add(1, Ordering::SeqCst) == 0 {
            PrismBackend.load(idl, program_id)
        } else {
            Err(BackendError("refused".into()))
        }
    }
}

/// Make `label`'s content fail the static stage.
fn break_model(r: &Repo, label: &str) {
    r.set_content(label, "SELECT *\nFROM solana.transactions AS t\nWHERE t.slot BETWEEN {{from_slot}} AND {{to_slot}}\n");
}

// ---------------------------------------------------------------------------
// 1. The right artifacts
// ---------------------------------------------------------------------------

#[test]
fn only_verified_and_official_artifacts_are_published() {
    let r = repo();
    let (_t, out) = destination();
    let index = r.publish(&out).unwrap();

    // The sample's only approved artifact is the verified model.
    assert_eq!(index.entries.len(), 1);
    assert_eq!(labels(&index_json(&out)), [FEES]);
    assert_eq!(
        snapshot(&out).into_keys().collect::<Vec<_>>(),
        ["index.json", "model/fee-by-status/1.0.0/manifest.json", "model/fee-by-status/1.0.0/model.sql"],
        "the experimental decoder and model are not published"
    );
    assert!(PUBLISHED_STATUSES.iter().all(|s| *s != Status::Experimental));
}

#[test]
fn promoted_artifacts_are_published_with_their_status_and_sorted() {
    let r = repo();
    let decoder = r.promote(DECODER, Status::Official);
    let activity = r.promote(ACTIVITY, Status::Verified);
    let (_t, out) = destination();
    r.publish(&out).unwrap();

    let index = index_json(&out);
    // Sorted by kind, name, version; not by status or by path.
    assert_eq!(labels(&index), [decoder.as_str(), FEES, activity.as_str()]);
    let a = &index["artifacts"];
    assert_eq!(a[0]["program_id"], PROGRAM);
    assert_eq!(a[1]["program_id"], Value::Null);
    assert_eq!(a[2]["program_id"], Value::Null);
    assert_eq!(
        snapshot(&out).into_keys().collect::<Vec<_>>(),
        [
            "decoder/escrow/1.0.0/idl.json",
            "decoder/escrow/1.0.0/manifest.json",
            "index.json",
            "model/fee-by-status/1.0.0/manifest.json",
            "model/fee-by-status/1.0.0/model.sql",
            "model/program-activity/1.0.0/manifest.json",
            "model/program-activity/1.0.0/model.sql",
        ],
        "status is in the index, not the path"
    );
}

#[test]
fn versions_are_sorted_numerically() {
    let r = repo();
    let v10 = r.add_version(FEES, "1.10.0");
    let v9 = r.add_version(FEES, "1.9.0");
    let (_t, out) = destination();
    r.publish(&out).unwrap();
    assert_eq!(labels(&index_json(&out)), [FEES, v9.as_str(), v10.as_str()], "1.9.0 before 1.10.0");
}

#[test]
fn a_failing_approved_artifact_publishes_nothing() {
    let r = repo();
    r.promote(DECODER, Status::Official);
    break_model(&r, FEES);
    let (t, out) = destination();
    let e = r.publish(&out).unwrap_err();

    assert!(matches!(&e, CommonsError::PublishError { artifact, .. } if artifact == FEES), "{e}");
    assert_eq!(e.exit_code(), EXIT_ARTIFACT);
    let text = e.to_string();
    assert!(text.contains("not published") && text.contains("static") && text.contains("static.sql_shape"), "{text}");
    assert!(!out.exists(), "the passing decoder is not published either");
    assert!(names(t.path()).is_empty(), "no temporary directory is left: {:?}", names(t.path()));
}

#[test]
fn every_failing_artifact_is_counted_in_the_error() {
    let r = repo();
    let activity = r.promote(ACTIVITY, Status::Verified);
    break_model(&r, FEES);
    break_model(&r, &activity);
    let (_t, out) = destination();
    let e = r.publish(&out).unwrap_err();
    assert!(e.to_string().contains("2 approved artifacts did not pass"), "{e}");
    assert!(!out.exists());
}

#[test]
fn a_failing_experimental_artifact_does_not_block_and_is_not_even_read() {
    let r = repo();
    // Not even valid JSON: publish never opens experimental files.
    r.write(&format!("artifacts/{DECODER}/manifest.json"), "not json");
    r.write(&format!("artifacts/{ACTIVITY}/model.sql"), "garbage");
    let (_t, out) = destination();
    let index = r.publish(&out).unwrap();
    assert_eq!(index.entries.iter().map(|e| e.label()).collect::<Vec<_>>(), [FEES]);
}

#[test]
fn the_same_artifact_under_two_statuses_is_rejected() {
    // A promotion done as a copy: rejected even though only one copy is
    // approved, as `verify` rejects it.
    let r = repo();
    let dup = "experimental/model/fee-by-status/1.0.0";
    fs::create_dir_all(r.path(&format!("artifacts/{dup}"))).unwrap();
    copy_tree(&r.path(&format!("artifacts/{FEES}")), &r.path(&format!("artifacts/{dup}")), false);
    let (t, out) = destination();
    let e = r.publish(&out).unwrap_err();
    assert!(matches!(e, CommonsError::ManifestError { .. }), "{e}");
    assert!(e.to_string().contains("promotion must move the directory"), "{e}");
    assert_eq!(e.exit_code(), EXIT_ARTIFACT);
    assert!(names(t.path()).is_empty());
}

#[test]
fn a_verifier_error_is_exit_3_and_publishes_nothing() {
    let r = repo();
    r.promote(DECODER, Status::Official);
    let (t, out) = destination();
    let e = r.publish_with(&out, Arc::new(RefusesAfterFirstLoad(AtomicUsize::new(0)))).unwrap_err();
    assert!(matches!(e, CommonsError::Internal(_)), "{e}");
    assert_eq!(e.exit_code(), EXIT_INTERNAL);
    assert!(e.to_string().contains("not published"), "{e}");
    assert!(names(t.path()).is_empty());
}

#[test]
fn no_approved_artifact_publishes_an_empty_index() {
    let r = repo();
    fs::remove_dir_all(r.path("artifacts/verified")).unwrap();
    let (_t, out) = destination();
    let index = r.publish(&out).unwrap();
    assert!(index.entries.is_empty());
    assert_eq!(snapshot(&out).into_keys().collect::<Vec<_>>(), ["index.json"]);
    assert_eq!(index_json(&out)["artifacts"], json!([]));
    assert_eq!(index_json(&out)["fixture_set_hash"], SAMPLE_SET_HASH);
}

// ---------------------------------------------------------------------------
// 2. The right bytes
// ---------------------------------------------------------------------------

#[test]
fn published_files_are_the_source_files_byte_for_byte() {
    let r = repo();
    r.promote(DECODER, Status::Official);
    let (_t, out) = destination();
    let index = r.publish(&out).unwrap();
    let published = snapshot(&out);
    assert_eq!(published.len(), 2 * index.entries.len() + 1);
    for e in &index.entries {
        let src = r.path(&format!("artifacts/{}", e.label()));
        for file in [e.manifest_file(), e.content_file()] {
            let name = file.rsplit('/').next().unwrap();
            assert_eq!(published[&file], fs::read(src.join(name)).unwrap(), "{file}");
        }
    }
}

#[test]
fn every_identity_in_the_index_is_recomputed_from_the_files() {
    let r = repo();
    r.promote(DECODER, Status::Official);
    r.promote(ACTIVITY, Status::Verified);
    let report = r.verify_approved();
    assert_eq!(report.overall, Verdict::Pass);
    let (_t, out) = destination();
    r.publish(&out).unwrap();
    let index = index_json(&out);

    for a in index["artifacts"].as_array().unwrap() {
        let label = format!("{}/{}/{}/{}", a["status"].as_str().unwrap(), a["kind"].as_str().unwrap(), a["name"].as_str().unwrap(), a["version"].as_str().unwrap());
        let content = fs::read(out.join(a["content_file"].as_str().unwrap())).unwrap();
        let manifest_text = fs::read(out.join(a["manifest_file"].as_str().unwrap())).unwrap();
        let manifest: Value = serde_json::from_slice(&manifest_text).unwrap();

        // The content hash, three ways: the published file, the manifest, the index.
        assert_eq!(a["content_sha256"], to_hex(&sha256(&content)), "{label}");
        assert_eq!(a["content_sha256"], manifest["content_sha256"], "{label}");

        // The manifest says what the index says.
        for key in ["kind", "name", "version"] {
            assert_eq!(a[key], manifest[key], "{label} {key}");
        }
        assert_eq!(a["program_id"], manifest.get("program_id").cloned().unwrap_or(Value::Null), "{label}");

        // The id is SHA-256 of the canonical manifest, as `verify` reports it.
        let loaded = manifest::load(&r.path(&format!("artifacts/{label}")), &r.config).unwrap();
        assert_eq!(a["artifact_id"], to_hex(&sha256(&loaded.manifest.canonical_bytes())), "{label}");
        let v = report.artifacts.iter().find(|x| x.label == label).unwrap();
        assert_eq!(a["artifact_id"], v.artifact_id.to_hex(), "{label}");

        // The run digest is the one `verify` computed for the same artifact.
        assert_eq!(a["run_digest"], to_hex(&v.run_digest.unwrap()), "{label}");
    }
    assert_eq!(index["fixture_set_hash"], to_hex(&report.fixture_set_hash));
    assert_eq!(index["fixture_set_hash"], SAMPLE_SET_HASH);
    assert_eq!(index["fixture_set_hash"], r.read("fixtures.lock").trim());
    assert_eq!(index["verifier_version"], report.verifier_version);
    assert_eq!(index["engine"], report.engine);
}

#[test]
fn the_index_is_exactly_the_documented_document() {
    let r = repo();
    r.promote(DECODER, Status::Official);
    let report = r.verify_approved();
    let (_t, out) = destination();
    r.publish(&out).unwrap();
    let text = fs::read_to_string(out.join(INDEX_FILE)).unwrap();

    let hash = |rel: &str| to_hex(&sha256(&fs::read(r.path(&format!("artifacts/{rel}"))).unwrap()));
    let digest = |label: &str| to_hex(&report.artifacts.iter().find(|a| a.label == label).unwrap().run_digest.unwrap());
    let id = |label: &str| report.artifacts.iter().find(|a| a.label == label).unwrap().artifact_id.to_hex();
    let decoder = "official/decoder/escrow/1.0.0";
    let expected = json!({
        "artifacts": [
            {
                "artifact_id": id(decoder),
                "content_file": "decoder/escrow/1.0.0/idl.json",
                "content_sha256": hash(&format!("{decoder}/idl.json")),
                "kind": "decoder",
                "manifest_file": "decoder/escrow/1.0.0/manifest.json",
                "name": "escrow",
                "program_id": PROGRAM,
                "run_digest": digest(decoder),
                "status": "official",
                "version": "1.0.0",
            },
            {
                "artifact_id": id(FEES),
                "content_file": "model/fee-by-status/1.0.0/model.sql",
                "content_sha256": hash(&format!("{FEES}/model.sql")),
                "kind": "model",
                "manifest_file": "model/fee-by-status/1.0.0/manifest.json",
                "name": "fee-by-status",
                "program_id": null,
                "run_digest": digest(FEES),
                "status": "verified",
                "version": "1.0.0",
            },
        ],
        "engine": report.engine,
        "fixture_set_hash": SAMPLE_SET_HASH,
        "index_version": INDEX_VERSION,
        "verifier_version": report.verifier_version,
    });
    assert_eq!(serde_json::from_str::<Value>(&text).unwrap(), expected);

    // The text: pretty, one final newline, keys in sorted order in every
    // object (checked on the text itself, not on a parsed map).
    assert!(text.ends_with("}\n") && !text.ends_with("\n\n"), "{text:?}");
    assert_eq!(text, serde_json::to_string_pretty(&expected).unwrap() + "\n");
    let keys_in_text_order: Vec<&str> = text
        .lines()
        .filter_map(|l| l.trim_start().strip_prefix('"').and_then(|l| l.split_once("\":")).map(|(k, _)| k))
        .collect();
    let top: Vec<&str> = keys_in_text_order.iter().copied().filter(|k| ["artifacts", "engine", "fixture_set_hash", "index_version", "verifier_version"].contains(k)).collect();
    assert_eq!(top, ["artifacts", "engine", "fixture_set_hash", "index_version", "verifier_version"]);
    let entry: Vec<&str> = keys_in_text_order[1..11].to_vec();
    let mut sorted = entry.clone();
    sorted.sort_unstable();
    assert_eq!(entry, sorted, "entry keys are sorted");

    // No absolute path and no time: nothing machine-specific.
    assert!(!text.contains(r.root.to_str().unwrap()));
    assert!(!text.contains(out.to_str().unwrap()));
    assert!(text.is_ascii());
}

#[test]
fn the_index_matches_the_library_rendering() {
    let r = repo();
    let (_t, out) = destination();
    let index = r.publish(&out).unwrap();
    assert_eq!(fs::read_to_string(out.join(INDEX_FILE)).unwrap(), index.render().unwrap());
    assert_eq!(index_json(&out), index.to_json());
}

// ---------------------------------------------------------------------------
// 3. Determinism
// ---------------------------------------------------------------------------

#[test]
fn the_same_repository_gives_the_same_bytes_anywhere_in_any_order() {
    let a = repo_in_order(false);
    let b = repo_in_order(true);
    for r in [&a, &b] {
        r.promote(DECODER, Status::Official);
        r.promote(ACTIVITY, Status::Verified);
        r.add_version(FEES, "2.0.0");
    }
    assert_ne!(a.root, b.root);
    let (_ta, out_a) = destination();
    let (_tb, out_b) = destination();
    let (_tc, out_c) = destination();
    a.publish(&out_a).unwrap();
    b.publish(&out_b).unwrap();
    a.publish(&out_c).unwrap();
    let first = snapshot(&out_a);
    assert_eq!(first.len(), 2 * 4 + 1);
    assert_eq!(snapshot(&out_b), first, "another location, files created in reverse order");
    assert_eq!(snapshot(&out_c), first, "the same repository, twice");
}

#[test]
fn promotion_changes_only_the_status_in_the_index() {
    let r = repo();
    let (_t1, before) = destination();
    r.publish(&before).unwrap();
    r.promote(FEES, Status::Official);
    let (_t2, after) = destination();
    r.publish(&after).unwrap();

    let (b, a) = (snapshot(&before), snapshot(&after));
    assert_eq!(b.keys().collect::<Vec<_>>(), a.keys().collect::<Vec<_>>(), "no published file moved");
    for k in b.keys().filter(|k| *k != INDEX_FILE) {
        assert_eq!(b[k], a[k], "{k}");
    }
    let (mut ib, ia) = (index_json(&before), index_json(&after));
    assert_eq!(ib["artifacts"][0]["status"], "verified");
    assert_eq!(ia["artifacts"][0]["status"], "official");
    ib["artifacts"][0]["status"] = json!("official");
    assert_eq!(ib, ia, "the artifact id does not depend on status");
}

// ---------------------------------------------------------------------------
// 4. Never half written, and the binary
// ---------------------------------------------------------------------------

#[test]
fn publish_writes_nothing_in_the_repository() {
    let r = repo();
    r.promote(DECODER, Status::Official);
    let before = snapshot(&r.root);
    let (_t, out) = destination();
    r.publish(&out).unwrap();
    assert_eq!(snapshot(&r.root), before);
}

#[test]
fn an_output_directory_that_appears_while_publishing_is_never_replaced() {
    let r = repo();
    let artifacts = publish::approved(&r.config).unwrap();
    let report = r.verify_approved();
    let index = Index::new(&artifacts, &report).unwrap();

    // `<out>` appears between the config check and the rename, empty (a
    // rename onto an empty directory would silently replace it) or not.
    for prefill in [false, true] {
        let (t, out) = destination();
        fs::create_dir(&out).unwrap();
        if prefill {
            fs::write(out.join("keep.txt"), "mine").unwrap();
        }
        let e = publish::write(&out, &artifacts, &index).unwrap_err();
        assert!(matches!(&e, CommonsError::ConfigError { field, .. } if field == "--out"), "{e}");
        assert_eq!(e.exit_code(), EXIT_USAGE);
        assert_eq!(names(t.path()), ["site"], "only the directory that was already there");
        let left: Vec<String> = snapshot(&out).into_keys().collect();
        assert_eq!(left, if prefill { vec!["keep.txt".to_string()] } else { vec![] });
    }
}

#[test]
fn a_manifest_changed_after_verification_publishes_nothing() {
    let r = repo();
    let artifacts = publish::approved(&r.config).unwrap();
    let report = r.verify_approved();
    let index = Index::new(&artifacts, &report).unwrap();

    // Changed meaning: the description differs from what was verified.
    let path = format!("artifacts/{FEES}/manifest.json");
    let original = r.read(&path);
    r.write(&path, &original.replace("Transactions and fees by status.", "Something else."));
    let (t, out) = destination();
    let e = publish::write(&out, &artifacts, &index).unwrap_err();
    assert!(matches!(&e, CommonsError::PublishError { artifact, .. } if artifact == FEES), "{e}");
    assert!(e.to_string().contains("changed after it was verified"), "{e}");
    assert_eq!(e.exit_code(), EXIT_ARTIFACT);
    assert!(names(t.path()).is_empty(), "neither <out> nor a temporary directory: {:?}", names(t.path()));

    // Removed outright.
    fs::remove_file(r.path(&path)).unwrap();
    let (t, out) = destination();
    let e = publish::write(&out, &artifacts, &index).unwrap_err();
    assert!(e.to_string().contains("was removed"), "{e}");
    assert!(names(t.path()).is_empty());

    // Only reformatted: same manifest, so it publishes, with the new bytes.
    let reformatted = serde_json::to_string(&serde_json::from_str::<Value>(&original).unwrap()).unwrap();
    r.write(&path, &reformatted);
    let (_t, out) = destination();
    publish::write(&out, &artifacts, &index).unwrap();
    assert_eq!(fs::read_to_string(out.join("model/fee-by-status/1.0.0/manifest.json")).unwrap(), reformatted);
}

#[test]
fn a_taken_temporary_name_is_skipped_and_left_alone() {
    let r = repo();
    let (t, out) = destination();
    let taken = t.path().join(format!(".site.publishing-{}-0", std::process::id()));
    fs::create_dir(&taken).unwrap();
    fs::write(taken.join("other.txt"), "someone else's").unwrap();
    r.publish(&out).unwrap();
    assert!(out.join(INDEX_FILE).is_file());
    assert_eq!(fs::read_to_string(taken.join("other.txt")).unwrap(), "someone else's");
    let mut expected = vec![taken.file_name().unwrap().to_str().unwrap().to_string(), "site".to_string()];
    expected.sort();
    assert_eq!(names(t.path()), expected, "no other leftover");
}

#[test]
fn the_binary_publishes_and_exits_with_the_right_code() {
    let bin = env!("CARGO_BIN_EXE_commons");
    let r = repo();
    r.promote(DECODER, Status::Official);
    let before = snapshot(&r.root);
    let run = |args: &[&str]| std::process::Command::new(bin).args(args).output().unwrap();
    let root = r.root.to_str().unwrap();

    // JSON: stdout is the index file, exactly.
    let (_t, out) = destination();
    let o = run(&["publish", "--out", out.to_str().unwrap(), "--repo-root", root, "--format", "json"]);
    assert_eq!(o.status.code(), Some(0), "{}", String::from_utf8_lossy(&o.stderr));
    assert_eq!(o.stdout, fs::read(out.join(INDEX_FILE)).unwrap());
    assert_eq!(labels(&index_json(&out)), ["official/decoder/escrow/1.0.0", FEES]);
    assert_eq!(snapshot(&r.root), before, "the repository is not written");

    // Text: a summary line per artifact.
    let (_t2, out2) = destination();
    let o = run(&["publish", "--out", out2.to_str().unwrap(), "--repo-root", root]);
    assert_eq!(o.status.code(), Some(0));
    let text = String::from_utf8(o.stdout).unwrap();
    assert!(text.starts_with("commons publish: published 2 artifact(s) to "), "{text}");
    assert!(text.contains("  official/decoder/escrow/1.0.0 ") && text.contains(&format!("  {FEES} ")), "{text}");
    assert_eq!(snapshot(&out2), snapshot(&out), "the same bytes as the JSON run");

    // The same --out again: a usage error, and the first output is untouched.
    let first = snapshot(&out);
    let o = run(&["publish", "--out", out.to_str().unwrap(), "--repo-root", root]);
    assert_eq!(o.status.code(), Some(2));
    assert!(String::from_utf8_lossy(&o.stderr).contains("already exists"));
    assert_eq!(snapshot(&out), first);

    // A failing approved artifact: exit 1, nothing written.
    break_model(&r, FEES);
    let (t3, out3) = destination();
    let o = run(&["publish", "--out", out3.to_str().unwrap(), "--repo-root", root]);
    assert_eq!(o.status.code(), Some(1));
    assert!(String::from_utf8_lossy(&o.stderr).contains("not published"));
    assert!(names(t3.path()).is_empty());

    // No fixtures directory: a usage error before anything runs.
    fs::remove_dir_all(r.path("fixtures")).unwrap();
    let (t4, out4) = destination();
    let o = run(&["publish", "--out", out4.to_str().unwrap(), "--repo-root", root]);
    assert_eq!(o.status.code(), Some(2));
    assert!(names(t4.path()).is_empty());
}
