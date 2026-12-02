//! `index.json`: what a publish directory holds, for PRISM and ORACLE to
//! load. See the [module docs](super) for the layout and the rules.

use serde_json::{Map, Value};

use crate::config::CommonsError;
use crate::manifest::{
    Artifact, ArtifactId, Kind, MANIFEST_FILE, Status, Version, content_file_name, content_sha256,
    to_hex,
};
use crate::verify::{RunReport, Verdict};

/// The index file, at the top of the output directory.
pub const INDEX_FILE: &str = "index.json";
/// Version of the index format. A change to what the index holds or how it
/// is written is a new version.
pub const INDEX_VERSION: u32 = 1;
/// The statuses that are published: the ones a maintainer approved.
/// `experimental` is merged but not promoted, so it is never published.
pub const PUBLISHED_STATUSES: [Status; 2] = [Status::Verified, Status::Official];

/// One published artifact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IndexEntry {
    pub kind: Kind,
    pub name: String,
    pub version: Version,
    pub status: Status,
    pub artifact_id: ArtifactId,
    pub content_sha256: [u8; 32],
    /// Decoders only.
    pub program_id: Option<[u8; 32]>,
    /// The run digest `verify` computed over the fixtures: what the artifact
    /// outputs, so a loader can tell which outputs it was approved for.
    pub run_digest: [u8; 32],
}

impl IndexEntry {
    /// `<kind>/<name>/<version>`, relative to the output directory, `/`
    /// separated on every platform.
    pub fn dir(&self) -> String {
        format!("{}/{}/{}", self.kind, self.name, self.version)
    }

    /// The copied `manifest.json`, relative to the output directory.
    pub fn manifest_file(&self) -> String {
        format!("{}/{MANIFEST_FILE}", self.dir())
    }

    /// The copied content file, relative to the output directory.
    pub fn content_file(&self) -> String {
        format!("{}/{}", self.dir(), content_file_name(self.kind))
    }

    /// `<status>/<kind>/<name>/<version>`, as `verify` labels it.
    pub fn label(&self) -> String {
        format!("{}/{}", self.status, self.dir())
    }
}

/// The whole index.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Index {
    /// Sorted by kind, then name, then version (numerically).
    pub entries: Vec<IndexEntry>,
    pub fixture_set_hash: [u8; 32],
    pub verifier_version: String,
    pub engine: String,
}

impl Index {
    /// The index of `artifacts`, which `report` verified in the same order
    /// and passed. Any mismatch between the two is a bug in the caller.
    pub fn new(artifacts: &[Artifact], report: &RunReport) -> Result<Index, CommonsError> {
        let bug = |why: String| CommonsError::Internal(format!("publish index: {why}"));
        if artifacts.len() != report.artifacts.len() {
            return Err(bug(format!(
                "{} artifacts but {} reports",
                artifacts.len(),
                report.artifacts.len()
            )));
        }
        let mut entries = Vec::with_capacity(artifacts.len());
        for (a, r) in artifacts.iter().zip(&report.artifacts) {
            let label = a.label();
            if r.label != label || r.artifact_id != a.artifact_id {
                return Err(bug(format!("report {} does not belong to artifact {label}", r.label)));
            }
            if !PUBLISHED_STATUSES.contains(&a.status) {
                return Err(bug(format!("{label} is not an approved status")));
            }
            if r.verdict != Verdict::Pass {
                return Err(bug(format!("{label} did not pass verification")));
            }
            if content_sha256(&a.content) != a.manifest.content_sha256 || r.content_sha256 != a.manifest.content_sha256 {
                return Err(bug(format!("{label}: content does not match its hash")));
            }
            let run_digest = r
                .run_digest
                .ok_or_else(|| bug(format!("{label} passed without a run digest")))?;
            entries.push(IndexEntry {
                kind: a.manifest.kind,
                name: a.manifest.name.clone(),
                version: a.manifest.version,
                status: a.status,
                artifact_id: a.artifact_id,
                content_sha256: a.manifest.content_sha256,
                program_id: a.manifest.program_id,
                run_digest,
            });
        }
        entries.sort_by(|x, y| (x.kind, &x.name, x.version).cmp(&(y.kind, &y.name, y.version)));
        if let Some(pair) = entries
            .windows(2)
            .find(|p| (p[0].kind, &p[0].name, p[0].version) == (p[1].kind, &p[1].name, p[1].version))
        {
            return Err(bug(format!("{} is listed twice", pair[1].dir())));
        }
        Ok(Index {
            entries,
            fixture_set_hash: report.fixture_set_hash,
            verifier_version: report.verifier_version.clone(),
            engine: report.engine.clone(),
        })
    }

    /// The index as JSON. Every object's keys are inserted in sorted order,
    /// so the text is the same whether serde_json keeps insertion order or
    /// sorts.
    pub fn to_json(&self) -> Value {
        let entries: Vec<Value> = self
            .entries
            .iter()
            .map(|e| {
                object([
                    ("artifact_id", Value::from(e.artifact_id.to_hex())),
                    ("content_file", Value::from(e.content_file())),
                    ("content_sha256", Value::from(to_hex(&e.content_sha256))),
                    ("kind", Value::from(e.kind.as_str())),
                    ("manifest_file", Value::from(e.manifest_file())),
                    ("name", Value::from(e.name.as_str())),
                    (
                        "program_id",
                        e.program_id.map_or(Value::Null, |p| Value::from(bs58::encode(p).into_string())),
                    ),
                    ("run_digest", Value::from(to_hex(&e.run_digest))),
                    ("status", Value::from(e.status.as_str())),
                    ("version", Value::from(e.version.to_string())),
                ])
            })
            .collect();
        object([
            ("artifacts", Value::Array(entries)),
            ("engine", Value::from(self.engine.as_str())),
            ("fixture_set_hash", Value::from(to_hex(&self.fixture_set_hash))),
            ("index_version", Value::from(INDEX_VERSION)),
            ("verifier_version", Value::from(self.verifier_version.as_str())),
        ])
    }

    /// The bytes of `index.json`: [`to_json`](Self::to_json), pretty
    /// printed, with a final newline.
    pub fn render(&self) -> Result<String, CommonsError> {
        serde_json::to_string_pretty(&self.to_json())
            .map(|s| s + "\n")
            .map_err(|e| CommonsError::Internal(format!("publish index: cannot serialize: {e}")))
    }
}

/// A JSON object from `pairs`, which must be in sorted key order.
fn object<const N: usize>(pairs: [(&str, Value); N]) -> Value {
    debug_assert!(pairs.windows(2).all(|p| p[0].0 < p[1].0), "keys out of order");
    let mut map = Map::new();
    for (k, v) in pairs {
        map.insert(k.to_string(), v);
    }
    Value::Object(map)
}
