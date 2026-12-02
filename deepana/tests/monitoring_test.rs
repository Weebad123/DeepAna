//! Monitoring: the combined `/metrics`, the Prometheus deploy files, the
//! docs, and how well the alert rules detect what they are for.
//!
//! # Fidelity of the combined endpoint (live)
//!
//! DeepAna runs for real on port 0, with PRISM in-process over a scripted
//! chain ([`lens::LensServiceConfig::with_prism_adapter`]; no Helius).
//! `GET /metrics` must be valid 0.0.4 text, be exactly the services'
//! renderings followed by DeepAna's own families, never declare a family
//! twice, and, on a healthy system, make no alert condition true.
//!
//! # Detection effectiveness (simulated)
//!
//! `deploy/prometheus/alerts.yml` is evaluated here, rule by rule, by
//! [`promql`]: a small evaluator of the PromQL subset the file is limited
//! to (anything else fails the test, so a rule cannot silently escape it).
//! Scenarios replay fifteen minutes of 5 s scrapes in a few milliseconds:
//! PRISM's part is rendered by the real [`render_prometheus`] from a real
//! [`Metrics`] on a simulated clock, driven the way the pipeline drives it;
//! the services' parts use the very names the live test proves they serve.
//!
//! Each fault scenario names the alert that must detect it and the latest
//! it may fire; it may also wake the alerts listed as its symptoms, and
//! nothing else. Healthy runs and near misses (a short RPC outage, a slow
//! catalog pass, one lost scrape, a finality dip) must fire nothing. The
//! test prints the detection matrix and asserts 100 % recall, zero false
//! positives, and that every rule in the file is the detector of at least
//! one scenario.

use std::cell::Cell;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::OsString;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use deepana::app;
use deepana::commons_panel::CommonsPanel;
use deepana::config::ServiceConfigs;
use deepana::layout::Layout;
use forge::metrics::{gauge, header, health_status, sample};
use prism::adapter::{AccountData, ChainAdapter, ChainBlock, ChainBlockData, ChainFamily, ChainTip, CommitmentLevel};
use prism::metrics::{Metrics, Sources, render_prometheus};
use prism::types::error::{PrismError, PrismResult};
use serde_json::json;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_util::sync::CancellationToken;

fn repo_root() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap().to_path_buf()
}

fn read(relative: &str) -> String {
    std::fs::read_to_string(repo_root().join(relative)).unwrap_or_else(|err| panic!("{relative}: {err}"))
}

// ===========================================================================
// The exposition format
// ===========================================================================

#[derive(Debug, Clone)]
struct Sample {
    name: String,
    labels: BTreeMap<String, String>,
    value: f64,
}

/// A strict 0.0.4 parse: `# HELP` then `# TYPE` once per family, families
/// contiguous, counters ending in `_total`, histograms in `_seconds`,
/// label values quoted, no series twice. Returns the families in order and
/// every sample.
fn parse_exposition(text: &str) -> (Vec<String>, Vec<Sample>) {
    assert!(text.ends_with('\n'), "exposition must end with a newline");
    let mut families: Vec<(String, String)> = Vec::new();
    let mut samples = Vec::new();
    let mut seen = BTreeSet::new();
    let mut lines = text.lines();
    while let Some(line) = lines.next() {
        assert!(!line.is_empty(), "empty line");
        if let Some(rest) = line.strip_prefix("# HELP ") {
            let (name, help) = rest.split_once(' ').expect("HELP text");
            assert!(!help.trim().is_empty(), "{name}: empty HELP");
            let ty = lines.next().expect("TYPE after HELP");
            let (ty_name, kind) = ty.strip_prefix("# TYPE ").expect("TYPE after HELP").split_once(' ').unwrap();
            assert_eq!(ty_name, name);
            assert!(matches!(kind, "counter" | "gauge" | "histogram"), "{name}: {kind}");
            assert_eq!(kind == "counter", name.ends_with("_total"), "{name}: counters and only counters end in _total");
            if kind == "histogram" {
                assert!(name.ends_with("_seconds"), "{name}");
            }
            assert!(!families.iter().any(|(n, _)| n == name), "family {name} declared twice");
            families.push((name.to_owned(), kind.to_owned()));
            continue;
        }
        assert!(!line.starts_with('#'), "stray comment {line:?}");
        let sample = parse_sample(line);
        let (family, kind) = families.last().unwrap_or_else(|| panic!("sample before TYPE: {line}"));
        let belongs = sample.name == *family
            || (kind == "histogram"
                && [format!("{family}_bucket"), format!("{family}_sum"), format!("{family}_count")].contains(&sample.name));
        assert!(belongs, "{} outside its family {family}", sample.name);
        assert!(seen.insert(format!("{}{:?}", sample.name, sample.labels)), "duplicate series {line}");
        samples.push(sample);
    }
    (families.into_iter().map(|(n, _)| n).collect(), samples)
}

fn parse_sample(line: &str) -> Sample {
    let (head, value) = line.rsplit_once(' ').unwrap_or_else(|| panic!("no value: {line}"));
    let value: f64 = value.parse().unwrap_or_else(|_| panic!("bad value: {line}"));
    assert!(value.is_finite() && value >= 0.0, "{line}");
    let (name, labels) = match head.split_once('{') {
        None => (head, BTreeMap::new()),
        Some((name, rest)) => {
            let body = rest.strip_suffix('}').unwrap_or_else(|| panic!("unclosed labels: {line}"));
            let mut labels = BTreeMap::new();
            let mut chars = body.chars().peekable();
            while chars.peek().is_some() {
                let key: String = chars.by_ref().take_while(|&c| c != '=').collect();
                assert_eq!(chars.next(), Some('"'), "{line}");
                let mut value = String::new();
                loop {
                    match chars.next().unwrap_or_else(|| panic!("unterminated label: {line}")) {
                        '\\' => value.push(match chars.next().unwrap() {
                            'n' => '\n',
                            c => c,
                        }),
                        '"' => break,
                        c => value.push(c),
                    }
                }
                assert!(labels.insert(key, value).is_none(), "{line}");
                if chars.peek() == Some(&',') {
                    chars.next();
                }
            }
            (name, labels)
        }
    };
    Sample { name: name.to_owned(), labels, value }
}

// ===========================================================================
// alerts.yml and the PromQL subset
// ===========================================================================

#[derive(Debug, Clone)]
struct Rule {
    alert: String,
    expr: promql::Expr,
    raw_expr: String,
    for_secs: u64,
    severity: String,
}

fn duration_secs(text: &str) -> u64 {
    let (n, unit) = text.split_at(text.len() - 1);
    let n: u64 = n.parse().unwrap_or_else(|_| panic!("bad duration {text}"));
    match unit {
        "s" => n,
        "m" => n * 60,
        "h" => n * 3_600,
        _ => panic!("bad duration {text}"),
    }
}

/// The rules of `alerts.yml`. A line-based reading of the one shape the
/// file uses (documented at its top): every rule has a one-line `expr`, a
/// `for` and a `severity`.
fn load_rules() -> Vec<Rule> {
    let text = read("deploy/prometheus/alerts.yml");
    let mut rules = Vec::new();
    let mut current: Option<(String, Option<String>, Option<u64>, Option<String>)> = None;
    let mut finish = |current: &mut Option<(String, Option<String>, Option<u64>, Option<String>)>| {
        if let Some((alert, expr, for_secs, severity)) = current.take() {
            let raw_expr = expr.unwrap_or_else(|| panic!("{alert}: no expr"));
            rules.push(Rule {
                expr: promql::parse(&raw_expr).unwrap_or_else(|err| panic!("{alert}: {err}: {raw_expr}")),
                raw_expr,
                for_secs: for_secs.unwrap_or_else(|| panic!("{alert}: no for")),
                severity: severity.unwrap_or_else(|| panic!("{alert}: no severity")),
                alert,
            });
        }
    };
    for line in text.lines() {
        let trimmed = line.trim();
        if let Some(name) = trimmed.strip_prefix("- alert: ") {
            finish(&mut current);
            current = Some((name.trim().to_owned(), None, None, None));
        } else if let Some(expr) = trimmed.strip_prefix("expr: ") {
            current.as_mut().expect("expr outside a rule").1 = Some(expr.trim().to_owned());
        } else if let Some(d) = trimmed.strip_prefix("for: ") {
            current.as_mut().expect("for outside a rule").2 = Some(duration_secs(d.trim()));
        } else if let Some(s) = trimmed.strip_prefix("severity: ") {
            current.as_mut().expect("severity outside a rule").3 = Some(s.trim().to_owned());
        }
    }
    finish(&mut current);
    assert!(!rules.is_empty());
    rules
}

/// The PromQL subset `alerts.yml` may use.
///
/// ```text
/// expr    := and ("or" and)*
/// and     := cmp ("and" cmp)*
/// cmp     := operand (== | != | > | < | >= | <=) operand
/// operand := number | number "*" selector | selector | "increase(" selector "[" duration "])"
/// selector:= name ("{" label "=" "\"value\"" ("," ...)* "}")?
/// ```
///
/// Semantics are Prometheus's on one target: a comparison against a number
/// filters, against a vector matches on labels (not the name); `and` keeps
/// the left samples whose labels the right has; `or` adds the right's that
/// the left lacks; `increase` is last minus first over the window, counter
/// resets included. Rules evaluate at every scrape, so the lookback is the
/// last scrape: a series missing from it is stale.
mod promql {
    use std::collections::BTreeMap;

    pub type Labels = BTreeMap<String, String>;

    #[derive(Debug, Clone, PartialEq)]
    pub struct Selector {
        pub name: String,
        pub matchers: Vec<(String, String)>,
    }

    #[derive(Debug, Clone, PartialEq)]
    pub enum Operand {
        Number(f64),
        Scaled(f64, Selector),
        Vector(Selector),
        Increase(Selector, u64),
    }

    #[derive(Debug, Clone, Copy, PartialEq)]
    pub enum Op {
        Eq,
        Ne,
        Gt,
        Lt,
        Ge,
        Le,
    }

    #[derive(Debug, Clone, PartialEq)]
    pub enum Expr {
        Cmp(Operand, Op, Operand),
        And(Box<Expr>, Box<Expr>),
        Or(Box<Expr>, Box<Expr>),
    }

    impl Expr {
        /// Every metric name the expression reads.
        pub fn names(&self, out: &mut Vec<String>) {
            match self {
                Self::Cmp(a, _, b) => {
                    for operand in [a, b] {
                        match operand {
                            Operand::Number(_) => {}
                            Operand::Scaled(_, s) | Operand::Vector(s) | Operand::Increase(s, _) => out.push(s.name.clone()),
                        }
                    }
                }
                Self::And(a, b) | Self::Or(a, b) => {
                    a.names(out);
                    b.names(out);
                }
            }
        }
    }

    // -- Parsing -----------------------------------------------------------

    #[derive(Debug, Clone, PartialEq)]
    enum Token {
        Ident(String),
        Number(f64),
        Str(String),
        Op(Op),
        Punct(char),
        Duration(u64),
    }

    fn lex(text: &str) -> Result<Vec<Token>, String> {
        let chars: Vec<char> = text.chars().collect();
        let mut tokens = Vec::new();
        let mut i = 0;
        while i < chars.len() {
            let c = chars[i];
            if c.is_whitespace() {
                i += 1;
            } else if c.is_ascii_alphabetic() || c == '_' {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_alphanumeric() || chars[i] == '_' || chars[i] == ':') {
                    i += 1;
                }
                tokens.push(Token::Ident(chars[start..i].iter().collect()));
            } else if c.is_ascii_digit() {
                let start = i;
                while i < chars.len() && (chars[i].is_ascii_digit() || chars[i] == '.') {
                    i += 1;
                }
                let n: String = chars[start..i].iter().collect();
                if i < chars.len() && matches!(chars[i], 's' | 'm' | 'h') {
                    let secs = super::duration_secs(&format!("{n}{}", chars[i]));
                    tokens.push(Token::Duration(secs));
                    i += 1;
                } else {
                    tokens.push(Token::Number(n.parse().map_err(|_| format!("bad number {n}"))?));
                }
            } else if c == '"' {
                let start = i + 1;
                i += 1;
                while i < chars.len() && chars[i] != '"' {
                    if chars[i] == '\\' {
                        return Err("escapes are outside the subset".into());
                    }
                    i += 1;
                }
                tokens.push(Token::Str(chars[start..i].iter().collect()));
                i += 1;
            } else {
                let two: String = chars[i..(i + 2).min(chars.len())].iter().collect();
                let op = match two.as_str() {
                    "==" => Some(Op::Eq),
                    "!=" => Some(Op::Ne),
                    ">=" => Some(Op::Ge),
                    "<=" => Some(Op::Le),
                    _ => None,
                };
                if let Some(op) = op {
                    tokens.push(Token::Op(op));
                    i += 2;
                } else if c == '>' {
                    tokens.push(Token::Op(Op::Gt));
                    i += 1;
                } else if c == '<' {
                    tokens.push(Token::Op(Op::Lt));
                    i += 1;
                } else if "{}()[]=,*".contains(c) {
                    tokens.push(Token::Punct(c));
                    i += 1;
                } else {
                    return Err(format!("character {c:?} is outside the subset"));
                }
            }
        }
        Ok(tokens)
    }

    struct Parser {
        tokens: Vec<Token>,
        at: usize,
    }

    impl Parser {
        fn peek(&self) -> Option<&Token> {
            self.tokens.get(self.at)
        }

        fn next(&mut self) -> Option<Token> {
            let t = self.tokens.get(self.at).cloned();
            self.at += 1;
            t
        }

        fn expect(&mut self, c: char) -> Result<(), String> {
            match self.next() {
                Some(Token::Punct(p)) if p == c => Ok(()),
                other => Err(format!("expected {c:?}, got {other:?}")),
            }
        }

        fn keyword(&mut self, word: &str) -> bool {
            if matches!(self.peek(), Some(Token::Ident(w)) if w == word) {
                self.at += 1;
                true
            } else {
                false
            }
        }

        fn or(&mut self) -> Result<Expr, String> {
            let mut left = self.and()?;
            while self.keyword("or") {
                left = Expr::Or(Box::new(left), Box::new(self.and()?));
            }
            Ok(left)
        }

        fn and(&mut self) -> Result<Expr, String> {
            let mut left = self.cmp()?;
            while self.keyword("and") {
                left = Expr::And(Box::new(left), Box::new(self.cmp()?));
            }
            Ok(left)
        }

        fn cmp(&mut self) -> Result<Expr, String> {
            let left = self.operand()?;
            let op = match self.next() {
                Some(Token::Op(op)) => op,
                other => return Err(format!("expected a comparison, got {other:?}")),
            };
            let right = self.operand()?;
            if matches!(left, Operand::Number(_)) {
                return Err("a comparison starts with a vector".into());
            }
            Ok(Expr::Cmp(left, op, right))
        }

        fn operand(&mut self) -> Result<Operand, String> {
            match self.next() {
                Some(Token::Number(n)) => {
                    if self.peek() == Some(&Token::Punct('*')) {
                        self.at += 1;
                        Ok(Operand::Scaled(n, self.selector()?))
                    } else {
                        Ok(Operand::Number(n))
                    }
                }
                Some(Token::Ident(name)) if name == "increase" => {
                    self.expect('(')?;
                    let selector = self.selector()?;
                    self.expect('[')?;
                    let Some(Token::Duration(secs)) = self.next() else { return Err("expected a range".into()) };
                    self.expect(']')?;
                    self.expect(')')?;
                    Ok(Operand::Increase(selector, secs))
                }
                Some(Token::Ident(name)) => {
                    self.at -= 1;
                    let _ = name;
                    Ok(Operand::Vector(self.selector()?))
                }
                other => Err(format!("unexpected {other:?}")),
            }
        }

        fn selector(&mut self) -> Result<Selector, String> {
            let Some(Token::Ident(name)) = self.next() else { return Err("expected a metric name".into()) };
            if ["and", "or", "unless", "by", "without", "on", "ignoring"].contains(&name.as_str()) {
                return Err(format!("{name} is outside the subset"));
            }
            if matches!(self.peek(), Some(Token::Punct('('))) {
                return Err(format!("function {name} is outside the subset"));
            }
            let mut matchers = Vec::new();
            if self.peek() == Some(&Token::Punct('{')) {
                self.at += 1;
                loop {
                    let Some(Token::Ident(label)) = self.next() else { return Err("expected a label".into()) };
                    self.expect('=')?;
                    let Some(Token::Str(value)) = self.next() else { return Err("expected a quoted value".into()) };
                    matchers.push((label, value));
                    match self.next() {
                        Some(Token::Punct(',')) => {}
                        Some(Token::Punct('}')) => break,
                        other => return Err(format!("expected , or }}, got {other:?}")),
                    }
                }
            }
            Ok(Selector { name, matchers })
        }
    }

    pub fn parse(text: &str) -> Result<Expr, String> {
        let mut parser = Parser { tokens: lex(text)?, at: 0 };
        let expr = parser.or()?;
        if parser.at != parser.tokens.len() {
            return Err(format!("trailing input at token {}", parser.at));
        }
        Ok(expr)
    }

    // -- Evaluation --------------------------------------------------------

    /// One scrape: `(name, labels) -> value`, at `t` seconds.
    pub struct Scrape {
        pub t: u64,
        pub series: BTreeMap<(String, Labels), f64>,
    }

    type Vector = Vec<(Labels, f64)>;

    fn select(s: &Selector, scrape: &Scrape) -> Vector {
        scrape
            .series
            .iter()
            .filter(|((name, labels), _)| {
                *name == s.name && s.matchers.iter().all(|(k, v)| labels.get(k) == Some(v))
            })
            .map(|((_, labels), v)| (labels.clone(), *v))
            .collect()
    }

    fn increase(s: &Selector, range: u64, history: &[Scrape]) -> Vector {
        let now = history.last().unwrap().t;
        let window: Vec<&Scrape> = history.iter().filter(|h| h.t + range > now).collect();
        let mut out = Vec::new();
        for (labels, _) in select(s, window.last().unwrap()) {
            let points: Vec<f64> = window
                .iter()
                .filter_map(|h| select(s, h).into_iter().find(|(l, _)| *l == labels).map(|(_, v)| v))
                .collect();
            if points.len() < 2 {
                continue;
            }
            let mut total = 0.0;
            for pair in points.windows(2) {
                // A drop is a counter reset: the new value is all increase.
                total += if pair[1] >= pair[0] { pair[1] - pair[0] } else { pair[1] };
            }
            out.push((labels, total));
        }
        out
    }

    fn holds(a: f64, op: Op, b: f64) -> bool {
        match op {
            Op::Eq => a == b,
            Op::Ne => a != b,
            Op::Gt => a > b,
            Op::Lt => a < b,
            Op::Ge => a >= b,
            Op::Le => a <= b,
        }
    }

    fn operand(o: &Operand, history: &[Scrape]) -> Result<Vector, f64> {
        let now = history.last().unwrap();
        match o {
            Operand::Number(n) => Err(*n),
            Operand::Vector(s) => Ok(select(s, now)),
            Operand::Scaled(k, s) => Ok(select(s, now).into_iter().map(|(l, v)| (l, k * v)).collect()),
            Operand::Increase(s, range) => Ok(increase(s, *range, history)),
        }
    }

    /// The samples `expr` returns at the last scrape of `history`.
    pub fn eval(expr: &Expr, history: &[Scrape]) -> Vector {
        match expr {
            Expr::Cmp(a, op, b) => {
                let left = operand(a, history).expect("the left side is a vector");
                match operand(b, history) {
                    Err(n) => left.into_iter().filter(|(_, v)| holds(*v, *op, n)).collect(),
                    Ok(right) => left
                        .into_iter()
                        .filter(|(l, v)| right.iter().any(|(r, w)| r == l && holds(*v, *op, *w)))
                        .collect(),
                }
            }
            Expr::And(a, b) => {
                let right = eval(b, history);
                eval(a, history).into_iter().filter(|(l, _)| right.iter().any(|(r, _)| r == l)).collect()
            }
            Expr::Or(a, b) => {
                let mut left = eval(a, history);
                for (l, v) in eval(b, history) {
                    if !left.iter().any(|(r, _)| *r == l) {
                        left.push((l, v));
                    }
                }
                left
            }
        }
    }
}

// ===========================================================================
// Deploy files and docs
// ===========================================================================

#[test]
fn every_rule_parses_in_the_subset_and_is_documented() {
    let rules = load_rules();
    let docs = read("docs/monitoring.md");
    let mut names = BTreeSet::new();
    for rule in &rules {
        assert!(names.insert(rule.alert.clone()), "alert {} twice", rule.alert);
        assert!(matches!(rule.severity.as_str(), "critical" | "warning"), "{}", rule.alert);
        assert!(docs.contains(&format!("`{}`", rule.alert)), "docs/monitoring.md does not describe {}", rule.alert);
    }
    for required in ["ScrapeTargetDown", "PipelineHalted", "DataStale", "IngestStalled", "FlushesFailing", "CatalogRefreshStale"] {
        assert!(names.contains(required), "alerts.yml lacks {required}");
    }
    // Outside the subset is refused, not misread.
    for bad in ["rate(x[5m]) > 0", "x > 1 unless y > 1", "sum by (job) (x) > 0", "x{a=~\"b\"} > 0", "1 > x"] {
        assert!(promql::parse(bad).is_err(), "{bad} should be outside the subset");
    }
}

#[test]
fn the_scrape_config_matches_the_services_addresses() {
    let config = read("deploy/prometheus/prometheus.yml");
    assert!(config.contains("scrape_interval: 5s"), "5 s scrapes");
    assert!(config.contains("evaluation_interval: 5s"));
    assert!(config.contains("- alerts.yml"), "the rules are loaded");
    assert_eq!(forge::metrics::HEALTH_REFRESH_INTERVAL, Duration::from_secs(5), "probes as fresh as scrapes");
    let deepana = format!("127.0.0.1:{}", deepana::config::DEFAULT_PORT);
    let forge = forge::config::DEFAULT_BIND_ADDRESS.to_owned();
    let lens = lens::config::DEFAULT_BIND_ADDRESS.to_owned();
    let oracle_main = read("oracle/src/main.rs");
    for (job, target) in [("deepana", deepana), ("lens", lens), ("forge", forge), ("oracle", "127.0.0.1:8082".to_owned())] {
        assert!(config.contains(&format!("job_name: {job}")), "{job}");
        assert!(config.contains(&format!("\"{target}\"")), "{job} at {target}");
        if job == "oracle" {
            assert!(oracle_main.contains(&target), "ORACLE's default is still {target}");
        }
    }
    assert_eq!(config.matches("metrics_path: /metrics").count(), 4);
}

// ===========================================================================
// Live: the combined endpoint
// ===========================================================================

/// A chain that moves one slot per tip read, every block one transaction.
struct MovingChain {
    tip: AtomicU64,
}

#[async_trait]
impl ChainAdapter for MovingChain {
    fn chain_family(&self) -> ChainFamily {
        ChainFamily::Solana
    }

    fn chain_id(&self) -> &str {
        "solana-moving"
    }

    async fn get_tip(&self, commitment: CommitmentLevel) -> PrismResult<ChainTip> {
        let slot = self.tip.fetch_add(1, Ordering::SeqCst) + 1;
        let slot = if commitment == CommitmentLevel::Finalized { slot - 32 } else { slot };
        Ok(ChainTip { slot_or_height: slot, block_id: format!("h{slot}"), commitment })
    }

    async fn get_block(&self, slot: u64) -> PrismResult<ChainBlock> {
        if slot % 7 == 0 {
            return Err(PrismError::slot_skipped(slot));
        }
        let raw = serde_json::from_value(json!({
            "previousBlockhash": format!("h{}", slot - 1), "blockhash": format!("h{slot}"),
            "parentSlot": slot - 1, "rewards": [], "blockTime": 1_793_102_400 + slot as i64, "blockHeight": slot,
            "transactions": [{
                "transaction": {
                    "signatures": [format!("sig-{slot}")],
                    "message": {
                        "header": {"numRequiredSignatures": 1, "numReadonlySignedAccounts": 0, "numReadonlyUnsignedAccounts": 1},
                        "accountKeys": ["11111111111111111111111111111112", "11111111111111111111111111111111"],
                        "recentBlockhash": "11111111111111111111111111111111",
                        "instructions": [{"programIdIndex": 1, "accounts": [0], "data": "", "stackHeight": null}],
                    }
                },
                "meta": {"err": null, "status": {"Ok": null}, "fee": 5000, "preBalances": [], "postBalances": [], "computeUnitsConsumed": 1},
            }],
        }))
        .unwrap();
        Ok(ChainBlock {
            slot_or_height: slot,
            block_id: format!("h{slot}"),
            parent_id: format!("h{}", slot - 1),
            timestamp: Some(1_793_102_400 + slot as i64),
            raw: ChainBlockData::Solana(Box::new(raw)),
        })
    }

    async fn get_accounts(&self, addresses: &[String]) -> PrismResult<Vec<Option<AccountData>>> {
        Ok(vec![None; addresses.len()])
    }

    async fn health_check(&self) -> PrismResult<()> {
        Ok(())
    }
}

async fn get_text(addr: SocketAddr, path: &str) -> (u16, String, String) {
    let mut stream = TcpStream::connect(addr).await.unwrap();
    let request = format!("GET {path} HTTP/1.1\r\nHost: {addr}\r\nConnection: close\r\n\r\n");
    stream.write_all(request.as_bytes()).await.unwrap();
    let mut raw = Vec::new();
    tokio::time::timeout(Duration::from_secs(30), stream.read_to_end(&mut raw)).await.unwrap().unwrap();
    let raw = String::from_utf8(raw).unwrap();
    let status = raw.split(' ').nth(1).and_then(|s| s.parse().ok()).unwrap_or(0);
    let (head, body) = raw.split_once("\r\n\r\n").unwrap();
    let content_type = head
        .lines()
        .find_map(|l| l.to_ascii_lowercase().strip_prefix("content-type: ").map(str::to_owned))
        .unwrap_or_default();
    let body = if head.to_ascii_lowercase().contains("transfer-encoding: chunked") {
        let mut out = String::new();
        let mut rest = body;
        while let Some((size, tail)) = rest.split_once("\r\n") {
            let size = usize::from_str_radix(size.trim(), 16).unwrap();
            if size == 0 {
                break;
            }
            out.push_str(&tail[..size]);
            rest = &tail[size + 2..];
        }
        out
    } else {
        body.to_owned()
    };
    (status, content_type, body)
}

async fn families_at(addr: SocketAddr, path: &str) -> Vec<String> {
    let (status, content_type, body) = get_text(addr, path).await;
    assert_eq!(status, 200, "{path}: {body}");
    assert_eq!(content_type, forge::metrics::CONTENT_TYPE, "{path}");
    parse_exposition(&body).0
}

fn no_env(_: &str) -> Option<OsString> {
    None
}

fn names_in(rules: &[Rule]) -> BTreeSet<String> {
    let mut names = Vec::new();
    for rule in rules {
        rule.expr.names(&mut names);
    }
    names.into_iter().collect()
}

/// Families a healthy system only shows under a condition the live run does
/// not create, each with the test that does create it.
const CONDITIONAL: [(&str, &str); 1] = [(
    "forge_outbox_oldest_pending_age_seconds",
    "only while a delivery is pending; see forge/tests/metrics_test.rs",
)];

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_combined_endpoint_is_every_service_in_order_and_a_healthy_system_alerts_nothing() {
    let dir = tempfile::tempdir().unwrap();
    let layout = Layout::create(dir.path()).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let mut configs = ServiceConfigs::build(&layout, addr, no_env).unwrap();
    assert!(configs.lens.run_prism);
    configs.lens = configs.lens.with_prism_adapter(Arc::new(MovingChain { tip: AtomicU64::new(1_000) }));
    let root = CancellationToken::new();
    let task = tokio::spawn(app::serve_on(
        listener,
        layout.clone(),
        configs,
        CommonsPanel::new(layout.commons_root()),
        false,
        root.clone(),
    ));

    // Settle: PRISM has flushed (10 s interval), both probe caches are
    // filled, LENS serves PRISM's data and ORACLE has seen it.
    let rules = load_rules();
    let wanted = names_in(&rules);
    let mut body = String::new();
    let settled = tokio::time::timeout(Duration::from_secs(60), async {
        loop {
            let (status, _, text) = get_text(addr, "/metrics").await;
            assert_eq!(status, 200);
            let (families, samples) = parse_exposition(&text);
            let value = |name: &str| samples.iter().find(|s| s.name == name).map(|s| s.value);
            let ready = value("prism_last_flush_age_seconds").is_some()
                && value("oracle_lens_max_slot").is_some()
                && families.iter().any(|f| f == "forge_health_status")
                && families.iter().any(|f| f == "lens_catalog_last_refresh_age_seconds");
            body = text;
            if ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await;
    assert!(settled.is_ok(), "the system did not settle within 60 s; last scrape:\n{body}");

    // -- In order: LENS (with PRISM), FORGE, ORACLE, then DeepAna. Family
    // sets only grow while the system runs, so the root's must sit between
    // the services' read just before and just after.
    let before: Vec<Vec<String>> = vec![
        families_at(addr, "/api/lens/metrics").await,
        families_at(addr, "/api/forge/metrics").await,
        families_at(addr, "/api/oracle/metrics").await,
    ];
    let (status, content_type, text) = get_text(addr, "/metrics").await;
    assert_eq!((status, content_type.as_str()), (200, forge::metrics::CONTENT_TYPE));
    let after: Vec<Vec<String>> = vec![
        families_at(addr, "/api/lens/metrics").await,
        families_at(addr, "/api/forge/metrics").await,
        families_at(addr, "/api/oracle/metrics").await,
    ];
    let (families, samples) = parse_exposition(&text);
    let own = ["deepana_build_info", "deepana_uptime_seconds", "deepana_metrics_source_up"];
    assert_eq!(&families[families.len() - 3..], own, "DeepAna's own families come last");
    let mut start = 0;
    for (i, prefixes) in [&["lens_", "prism_"][..], &["forge_"], &["oracle_"]].into_iter().enumerate() {
        let len = families[start..].iter().take_while(|f| prefixes.iter().any(|p| f.starts_with(p))).count();
        let part = &families[start..start + len];
        for f in &before[i] {
            assert!(part.contains(f), "{f} missing from the combined text");
        }
        for f in part {
            assert!(after[i].contains(f), "{f} is not from that service");
        }
        start += len;
    }
    assert_eq!(start, families.len() - 3, "nothing between or after the services but DeepAna's own");

    let value = |name: &str, labels: &[(&str, &str)]| {
        samples
            .iter()
            .find(|s| s.name == name && labels.iter().all(|(k, v)| s.labels.get(*k).map(String::as_str) == Some(*v)))
            .map(|s| s.value)
    };
    assert_eq!(value("deepana_build_info", &[("version", env!("CARGO_PKG_VERSION"))]), Some(1.0));
    for service in ["lens", "forge", "oracle"] {
        assert_eq!(value("deepana_metrics_source_up", &[("service", service)]), Some(1.0), "{service}");
    }
    assert_eq!(value("prism_state", &[("state", "running")]), Some(1.0));

    // -- Every series an alert reads exists for real (an alert on a name
    // nobody serves can never fire), and every family is documented.
    let docs = read("docs/monitoring.md");
    for name in &wanted {
        if name == "up" {
            continue; // Prometheus's own.
        }
        if let Some((_, why)) = CONDITIONAL.iter().find(|(n, _)| n == name) {
            assert!(docs.contains(name.as_str()), "{name} ({why}) is undocumented");
            continue;
        }
        assert!(families.contains(name), "alerts.yml reads {name}, which /metrics does not serve");
    }
    for family in &families {
        let documented = docs.contains(&format!("`{family}`"))
            || ["resolver", "reconcile", "metadata", "compaction"].iter().any(|source| {
                family.starts_with(&format!("prism_{source}_")) && docs.contains(&format!("`prism_{source}_<field>_total`"))
            });
        assert!(documented, "{family} is not in docs/monitoring.md");
    }

    // -- A healthy system makes no alert condition true. (`for` would only
    // delay a true one; a condition that holds now is a false positive.)
    let scrape = to_scrape(0, &samples, true);
    for rule in &rules {
        let firing = promql::eval(&rule.expr, std::slice::from_ref(&scrape));
        assert!(firing.is_empty(), "{} holds on a healthy system: {} -> {firing:?}\n{text}", rule.alert, rule.raw_expr);
    }

    root.cancel();
    task.await.unwrap().unwrap();
}

fn to_scrape(t: u64, samples: &[Sample], up: bool) -> promql::Scrape {
    let mut series = BTreeMap::new();
    let target = |mut labels: BTreeMap<String, String>| {
        labels.insert("job".into(), "deepana".into());
        labels
    };
    series.insert(("up".to_owned(), target(BTreeMap::new())), if up { 1.0 } else { 0.0 });
    if up {
        for s in samples {
            series.insert((s.name.clone(), target(s.labels.clone())), s.value);
        }
    }
    promql::Scrape { t, series }
}

// ===========================================================================
// Simulated: detection effectiveness
// ===========================================================================

thread_local! {
    /// The simulated wall clock PRISM's [`Metrics`] reads, Unix ms.
    static NOW_MS: Cell<u64> = const { Cell::new(0) };
}

fn sim_clock() -> u64 {
    NOW_MS.with(Cell::get)
}

/// Unix ms at simulated t = 0.
const EPOCH_MS: u64 = 1_793_102_400_000;
/// Scrape and evaluation interval, as in `prometheus.yml`.
const SCRAPE_SECS: u64 = 5;
/// Every scenario runs this long.
const RUN_SECS: u64 = 15 * 60;
/// When faults start.
const FAULT_AT: u64 = 120;

/// What can go wrong, from `FAULT_AT` (for `until` seconds when bounded).
#[derive(Debug, Clone, Copy, PartialEq)]
enum Fault {
    None,
    /// The ingestor returns an error: state halted, every gauge frozen.
    Halt,
    /// Fetching hangs: the tip moves, the processed edge does not.
    IngestHang,
    /// The writer hangs: slots are processed, the flush edge stays.
    FlushHang,
    /// Every flush fails; rows stay buffered.
    FlushFail,
    /// Tip reads fail (RPC down): the tip stays, ingestion catches up to it.
    RpcDown,
    /// The finality poller stops.
    FinalityStall,
    /// LENS's catalog refresh task stops.
    CatalogStall,
    /// The process is gone: scrapes fail.
    TargetDown,
    /// LENS's /health turns unhealthy.
    LensUnhealthy,
    /// FORGE's health refresher stops.
    ProbesStall,
    /// A webhook receiver is down: the oldest delivery stays pending.
    WebhookStuck,
    /// ORACLE's /metrics stops answering the combined scrape.
    OracleSourceDown,
}

struct Scenario {
    name: &'static str,
    fault: Fault,
    /// The fault ends after this long (a near miss).
    lasts: Option<u64>,
    /// The alert that must detect it, and the latest it may fire, in
    /// seconds after `FAULT_AT`.
    detector: Option<(&'static str, u64)>,
    /// Alerts the fault may also fire: symptoms of the same fault.
    symptoms: &'static [&'static str],
}

const SCENARIOS: &[Scenario] = &[
    Scenario { name: "healthy", fault: Fault::None, lasts: None, detector: None, symptoms: &[] },
    Scenario {
        name: "pipeline halted",
        fault: Fault::Halt,
        lasts: None,
        detector: Some(("PipelineHalted", 20)),
        symptoms: &["ChainTipStale", "IngestStalled", "DataStale"],
    },
    Scenario {
        name: "ingest stalled",
        fault: Fault::IngestHang,
        lasts: None,
        detector: Some(("IngestStalled", 100)),
        symptoms: &["DataStale"],
    },
    Scenario { name: "data stale", fault: Fault::FlushHang, lasts: None, detector: Some(("DataStale", 165)), symptoms: &[] },
    Scenario {
        name: "flushes failing",
        fault: Fault::FlushFail,
        lasts: None,
        detector: Some(("FlushesFailing", 15)),
        symptoms: &["DataStale"],
    },
    Scenario { name: "rpc down", fault: Fault::RpcDown, lasts: None, detector: Some(("ChainTipStale", 100)), symptoms: &[] },
    Scenario {
        name: "finality stalled",
        fault: Fault::FinalityStall,
        lasts: None,
        detector: Some(("FinalityLagging", 270)),
        symptoms: &[],
    },
    Scenario {
        name: "catalog refresh stale",
        fault: Fault::CatalogStall,
        lasts: None,
        detector: Some(("CatalogRefreshStale", 130)),
        symptoms: &[],
    },
    Scenario { name: "target down", fault: Fault::TargetDown, lasts: None, detector: Some(("ScrapeTargetDown", 40)), symptoms: &[] },
    Scenario {
        name: "service unhealthy",
        fault: Fault::LensUnhealthy,
        lasts: None,
        detector: Some(("ServiceUnhealthy", 70)),
        symptoms: &[],
    },
    Scenario {
        name: "health probes stale",
        fault: Fault::ProbesStall,
        lasts: None,
        detector: Some(("HealthProbesStale", 70)),
        symptoms: &[],
    },
    Scenario {
        name: "webhook deliveries stuck",
        fault: Fault::WebhookStuck,
        lasts: None,
        detector: Some(("WebhookDeliveriesStuck", 370)),
        symptoms: &[],
    },
    Scenario {
        name: "metrics source missing",
        fault: Fault::OracleSourceDown,
        lasts: None,
        detector: Some(("MetricsSourceMissing", 40)),
        symptoms: &[],
    },
    // Near misses: real but brief trouble that must not page anyone.
    Scenario { name: "40 s RPC blip", fault: Fault::RpcDown, lasts: Some(40), detector: None, symptoms: &[] },
    Scenario { name: "one slow catalog pass", fault: Fault::CatalogStall, lasts: Some(50), detector: None, symptoms: &[] },
    Scenario { name: "one lost scrape", fault: Fault::TargetDown, lasts: Some(5), detector: None, symptoms: &[] },
    Scenario { name: "60 s finality dip", fault: Fault::FinalityStall, lasts: Some(60), detector: None, symptoms: &[] },
    Scenario { name: "20 s writer pause", fault: Fault::FlushHang, lasts: Some(20), detector: None, symptoms: &[] },
    Scenario { name: "30 s fetch pause", fault: Fault::IngestHang, lasts: Some(30), detector: None, symptoms: &[] },
];

/// The system as the scenario drives it, one simulated second at a time.
struct World {
    metrics: Arc<Metrics>,
    tip: u64,
    processed: u64,
    flushed: u64,
    halted: bool,
    catalog_refreshed_at: u64,
    lens_status: &'static str,
    probed_at: u64,
    pending_since: Option<u64>,
}

const CATALOG_INTERVAL: u64 = 30;

impl World {
    fn new() -> Self {
        NOW_MS.with(|n| n.set(EPOCH_MS));
        let metrics = Metrics::with_clock(sim_clock);
        metrics.set_running();
        let world = Self {
            metrics,
            tip: 10_000,
            processed: 10_000,
            flushed: 10_000,
            halted: false,
            catalog_refreshed_at: 0,
            lens_status: "healthy",
            probed_at: 0,
            pending_since: None,
        };
        world.metrics.set_tip(world.tip);
        world.metrics.set_processed(world.processed);
        world.metrics.set_flushed(world.flushed);
        world.metrics.set_finalized(world.tip - 32);
        world.metrics.set_buffered(0);
        world
    }

    /// Second `t` of the run, with `fault` active or not.
    fn step(&mut self, t: u64, fault: Fault, active: bool) {
        NOW_MS.with(|n| n.set(EPOCH_MS + t * 1_000));
        let on = |f: Fault| active && fault == f;
        if on(Fault::Halt) && !self.halted {
            self.metrics.set_halted("flush failed 3 times in a row");
            self.halted = true;
        }
        if !self.halted {
            // ~2.5 slots a second, like a Solana cluster.
            if !on(Fault::RpcDown) {
                self.tip += if t % 2 == 0 { 2 } else { 3 };
                self.metrics.set_tip(self.tip);
            } else {
                self.metrics.set_last_error("tip unavailable; retrying");
            }
            if !on(Fault::IngestHang) && self.processed < self.tip {
                self.processed = self.tip.saturating_sub(1).max(self.processed);
                if on(Fault::RpcDown) {
                    self.processed = self.tip;
                }
                self.metrics.set_processed(self.processed);
                self.metrics.slot_processed();
                self.metrics.set_buffered(self.processed - self.flushed);
            }
            if t % 10 == 0 && !on(Fault::FlushHang) {
                if on(Fault::FlushFail) {
                    self.metrics.flush_done(false, Duration::from_millis(30));
                } else if self.flushed < self.processed {
                    self.metrics.flush_done(true, Duration::from_millis(30));
                    self.flushed = self.processed;
                    self.metrics.set_flushed(self.flushed);
                    self.metrics.set_buffered(0);
                }
            }
            if !on(Fault::FinalityStall) {
                self.metrics.set_finalized(self.tip - 32);
            }
        }
        if !on(Fault::CatalogStall) && t >= self.catalog_refreshed_at + CATALOG_INTERVAL {
            self.catalog_refreshed_at = t;
        }
        self.lens_status = if on(Fault::LensUnhealthy) { "unhealthy" } else { "healthy" };
        if !on(Fault::ProbesStall) && t % 5 == 0 {
            self.probed_at = t;
        }
        // Deliveries come and go within seconds; a dead receiver keeps one.
        self.pending_since = if on(Fault::WebhookStuck) { Some(self.pending_since.unwrap_or(t)) } else { None };
    }

    /// The combined `/metrics` text at second `t`.
    fn render(&self, t: u64, fault: Fault, active: bool) -> String {
        let mut o = render_prometheus(&self.metrics.snapshot(&Sources::default()));
        let out = &mut o;
        let secs = |s: u64| s;
        // LENS's catalog and health, named as lens::metrics renders them.
        health_status(out, "lens", self.lens_status);
        gauge(out, "lens_catalog_last_refresh_age_seconds", "Catalog age.", secs(t - self.catalog_refreshed_at));
        gauge(out, "lens_catalog_refresh_interval_seconds", "Catalog interval.", CATALOG_INTERVAL);
        // FORGE, named as forge::render_metrics renders it.
        health_status(out, "forge", "healthy");
        gauge(out, "forge_health_check_age_seconds", "Probe age.", t - self.probed_at);
        if let Some(since) = self.pending_since {
            gauge(out, "forge_outbox_oldest_pending_age_seconds", "Oldest pending.", t - since);
        }
        let oracle_up = !(active && fault == Fault::OracleSourceDown);
        if oracle_up {
            health_status(out, "oracle", "healthy");
            gauge(out, "oracle_health_check_age_seconds", "Probe age.", t - self.probed_at);
        }
        header(out, "deepana_metrics_source_up", "gauge", "Source answered.");
        for (service, up) in [("lens", true), ("forge", true), ("oracle", oracle_up)] {
            sample(out, "deepana_metrics_source_up", &[("service", service)], u64::from(up));
        }
        o
    }
}

/// Run `scenario`; the first second each alert fired, by alert.
fn run(scenario: &Scenario, rules: &[Rule]) -> BTreeMap<String, u64> {
    let mut world = World::new();
    let mut history: Vec<promql::Scrape> = Vec::new();
    let mut pending: BTreeMap<(String, promql::Labels), u64> = BTreeMap::new();
    let mut fired: BTreeMap<String, u64> = BTreeMap::new();
    for t in 1..=RUN_SECS {
        let active = t >= FAULT_AT && scenario.lasts.is_none_or(|lasts| t < FAULT_AT + lasts);
        world.step(t, scenario.fault, active);
        if t % SCRAPE_SECS != 0 {
            continue;
        }
        let up = !(active && scenario.fault == Fault::TargetDown);
        let text = world.render(t, scenario.fault, active);
        let (_, samples) = parse_exposition(&text);
        history.push(to_scrape(t, &samples, up));
        for rule in rules {
            let now: BTreeSet<promql::Labels> = promql::eval(&rule.expr, &history).into_iter().map(|(l, _)| l).collect();
            pending.retain(|(alert, labels), _| alert != &rule.alert || now.contains(labels));
            for labels in now {
                let since = *pending.entry((rule.alert.clone(), labels)).or_insert(t);
                if t - since >= rule.for_secs {
                    fired.entry(rule.alert.clone()).or_insert(t);
                }
            }
        }
    }
    fired
}

#[test]
fn every_fault_is_detected_in_time_and_nothing_else_fires() {
    let rules = load_rules();
    let mut failures = Vec::new();
    let mut detected = 0;
    let mut faults = 0;
    let mut false_positives = 0;
    println!("{:<28} {:<24} {:>10}  also fired", "scenario", "detector", "latency");
    for scenario in SCENARIOS {
        let fired = run(scenario, &rules);
        let latency = scenario.detector.and_then(|(alert, _)| fired.get(alert)).map(|t| t.saturating_sub(FAULT_AT));
        let others: Vec<&String> = fired
            .keys()
            .filter(|a| scenario.detector.is_none_or(|(d, _)| d != a.as_str()) && !scenario.symptoms.contains(&a.as_str()))
            .collect();
        println!(
            "{:<28} {:<24} {:>10}  {:?}",
            scenario.name,
            scenario.detector.map_or("(none)", |(d, _)| d),
            latency.map_or("-".to_owned(), |l| format!("{l} s")),
            fired.keys().collect::<Vec<_>>()
        );
        for (alert, t) in &fired {
            if *t < FAULT_AT {
                failures.push(format!("{}: {alert} fired at {t} s, before the fault", scenario.name));
            }
        }
        false_positives += others.len();
        if !others.is_empty() {
            failures.push(format!("{}: unexpected alerts {others:?}", scenario.name));
        }
        if let Some((alert, bound)) = scenario.detector {
            faults += 1;
            match latency {
                Some(l) if l <= bound => detected += 1,
                Some(l) => failures.push(format!("{}: {alert} took {l} s, bound {bound} s", scenario.name)),
                None => failures.push(format!("{}: {alert} never fired", scenario.name)),
            }
        }
    }
    println!("recall {detected}/{faults}, false positives {false_positives}");
    assert!(failures.is_empty(), "{failures:#?}");
    assert_eq!(detected, faults);

    // Every rule is the detector of some scenario: none is untested.
    let detectors: BTreeSet<&str> = SCENARIOS.iter().filter_map(|s| s.detector.map(|(d, _)| d)).collect();
    for rule in &rules {
        assert!(detectors.contains(rule.alert.as_str()), "{} has no scenario proving it fires", rule.alert);
    }
}

/// Each threshold is a strict `>`: a value sitting exactly on it is
/// healthy. Checked on single scrapes built with the real renderer.
#[test]
fn thresholds_are_strict_and_unknown_gauges_never_fire() {
    let rules = load_rules();
    let rule = |name: &str| rules.iter().find(|r| r.alert == name).unwrap();
    let eval = |rule: &Rule, text: &str| {
        let (_, samples) = parse_exposition(text);
        !promql::eval(&rule.expr, &[to_scrape(0, &samples, true)]).is_empty()
    };

    NOW_MS.with(|n| n.set(EPOCH_MS));
    let m = Metrics::with_clock(sim_clock);
    m.set_running();
    // Nothing known yet (a fresh start): no age, no lag, nothing can fire.
    let fresh = render_prometheus(&m.snapshot(&Sources::default()));
    for r in &rules {
        assert!(!eval(r, &fresh), "{} fires on unknown gauges", r.alert);
    }
    m.set_tip(500);
    m.set_processed(400);
    m.set_flushed(300);
    for (age, fires) in [(60_000, false), (60_001, true)] {
        let text = render_prometheus(&m.snapshot_at(&Sources::default(), EPOCH_MS + age));
        assert_eq!(eval(rule("IngestStalled"), &text), fires, "processed age {age} ms");
    }
    for (age, fires) in [(120_000, false), (120_001, true)] {
        let text = render_prometheus(&m.snapshot_at(&Sources::default(), EPOCH_MS + age));
        assert_eq!(eval(rule("DataStale"), &text), fires, "flush age {age} ms");
    }
    // Caught up (no lag): an old processed edge is not a stall.
    m.set_processed(500);
    m.set_flushed(500);
    let text = render_prometheus(&m.snapshot_at(&Sources::default(), EPOCH_MS + 3_600_000));
    assert!(!eval(rule("IngestStalled"), &text));
    assert!(!eval(rule("DataStale"), &text));
    assert!(eval(rule("ChainTipStale"), &text), "but a tip that has not moved for an hour is");

    let mut lens = String::new();
    gauge(&mut lens, "lens_catalog_last_refresh_age_seconds", "Age.", 90);
    gauge(&mut lens, "lens_catalog_refresh_interval_seconds", "Interval.", 30);
    assert!(!eval(rule("CatalogRefreshStale"), &lens), "exactly three intervals is not stale");
    let mut lens = String::new();
    gauge(&mut lens, "lens_catalog_last_refresh_age_seconds", "Age.", 91);
    gauge(&mut lens, "lens_catalog_refresh_interval_seconds", "Interval.", 30);
    assert!(eval(rule("CatalogRefreshStale"), &lens));
}
