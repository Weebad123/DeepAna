//! Plain questions, answered by the real LENS.
//!
//! Each question goes the whole way: `intent/` turns it into a spec, the
//! spec runner validates and compiles it, and LENS runs it with DataFusion
//! over the Parquet PRISM's own writer produced from the chain below. The
//! answer is then checked two ways:
//!
//! * **By hand.** The "top transactions" questions are compared row by row
//!   with answers worked out from the chain: the ranking, ties broken by
//!   signature, a transaction with no compute units sorting last, decimal
//!   sums ordered as numbers (`5000001 > 1000 > 900`, which text would not
//!   give), the wsol filter, `limit` and `has_more`. Every signature, with
//!   its row's slot, must open a transaction detail report for that very
//!   transaction, and drill back to its own rows: that is what a link in an
//!   answer does.
//! * **Independently.** Every template example (the questions ORACLE
//!   shows its users) and every hand-checked question is also evaluated by
//!   [`reference`], a plain-Rust reading of the spec over the same rows,
//!   built from the catalog's structural definitions with no SQL. LENS's
//!   answer must equal it, rows, order and `has_more`.

mod common;

use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use common::TempDir;
use forge::lens_client::{LensApi, LensClient};
use lens::{LensConfig, QueryEngine};
use oracle::catalog::{Catalog, DimExpr, EntityHint, MeasureKind, Pred, Table, ValueRule};
use oracle::intent::templates::TEMPLATES;
use oracle::intent::{Interpretation, Interpreter, RejectCode, TemplateId};
use oracle::profile::Profiler;
use oracle::profile::TransactionRequest;
use oracle::spec::compile::{Role, ValueType};
use oracle::spec::drill::DrillRequest;
use oracle::spec::guard::{OrderKey, SpecLimits, validate};
use oracle::spec::{Direction, QuerySpec, SpecAnswer, SpecError, SpecRunner, Window};
use prism::storage::{ParquetWriter, Storage};
use prism::types::udm::{DeepAnaInstruction, DeepAnaSlot, DeepAnaTokenTransfer, DeepAnaTransaction, TransactionStatus};
use serde_json::{Map, Value, json};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;

// ---------------------------------------------------------------------------
// The chain
// ---------------------------------------------------------------------------

const SLOT_MILLIS: u32 = 400;
const CAP: u32 = 1_000;
const SPAN: u64 = 216_000;

const VOTE: &str = "Vote111111111111111111111111111111111111111";
const SYSTEM: &str = "11111111111111111111111111111111";
const MEMO: &str = "MemoSq4gqABAXKb96qnH8TysNcWxMyWCqXgDLGmfcHr";
const SPL: &str = "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA";
const T22: &str = "TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb";
const WSOL: &str = "So11111111111111111111111111111111111111112";

/// Slots 1000..=2400 are written, and the last transaction is in 2400: `W`.
const FIRST_SLOT: u64 = 1_000;
const W: u64 = 2_400;

fn key(n: u8) -> String {
    bs58::encode([n; 32]).into_string()
}

/// A program and a mint ORACLE has no name for.
fn jup() -> String {
    key(77)
}
fn usdc() -> String {
    key(5)
}
fn owner(n: u8) -> String {
    key(30 + n)
}

/// A real 64-byte signature. For `1..50` their base58 texts have the same
/// length, and base58's alphabet is in ASCII order, so they sort by `n`:
/// a tie between transactions is broken by this number, ascending.
fn sig(n: u8) -> String {
    bs58::encode([n; 64]).into_string()
}

struct Ix {
    program: String,
    inner: bool,
    decoded: bool,
}

fn ix(program: &str, inner: bool, decoded: bool) -> Ix {
    Ix { program: program.to_owned(), inner, decoded }
}

struct Xf {
    mint: Option<String>,
    amount: u64,
    program: &'static str,
    source_owner: Option<String>,
    destination_owner: Option<String>,
}

fn xf(mint: Option<&str>, amount: u64, program: &'static str, src: Option<u8>, dst: Option<u8>) -> Xf {
    Xf {
        mint: mint.map(str::to_owned),
        amount,
        program,
        source_owner: src.map(owner),
        destination_owner: dst.map(owner),
    }
}

struct Tx {
    /// T1..T8, as the comments and expectations call them.
    name: &'static str,
    slot: u64,
    sig: u8,
    fee: u64,
    ok: bool,
    cu: Option<u64>,
    ixs: Vec<Ix>,
    xfers: Vec<Xf>,
}

/// Eight transactions. Their signature numbers are chosen against their
/// slots, so a tie broken by signature is visibly not broken by slot.
fn txs() -> Vec<Tx> {
    vec![
        Tx { name: "T1", slot: 1_100, sig: 40, fee: 5_000, ok: true, cu: Some(200_000), ixs: vec![ix(VOTE, false, true)], xfers: vec![] },
        Tx {
            name: "T2",
            slot: 1_100,
            sig: 20,
            fee: 12_000,
            ok: true,
            cu: Some(50_000),
            ixs: vec![ix(SPL, false, true), ix(SYSTEM, true, true)],
            xfers: vec![xf(Some(WSOL), 900, SPL, Some(1), Some(2))],
        },
        // Ties T2 on fee, with a smaller signature; failed, with no compute units reported.
        Tx { name: "T3", slot: 1_500, sig: 3, fee: 12_000, ok: false, cu: None, ixs: vec![ix(MEMO, false, false)], xfers: vec![] },
        Tx {
            name: "T4",
            slot: 1_800,
            sig: 33,
            fee: 7_000,
            ok: true,
            cu: Some(1_400_000),
            ixs: vec![ix(SPL, false, true), ix(SPL, true, true), ix(T22, true, true)],
            xfers: vec![
                xf(Some(WSOL), 1_000, SPL, Some(1), Some(3)),
                xf(Some(&usdc()), 500, SPL, Some(2), Some(3)),
                xf(None, 7, T22, Some(1), None),
            ],
        },
        Tx { name: "T5", slot: 2_000, sig: 10, fee: 5_000, ok: true, cu: Some(300_000), ixs: vec![ix(VOTE, false, true)], xfers: vec![] },
        Tx {
            name: "T6",
            slot: 2_000,
            sig: 25,
            fee: 25_000,
            ok: true,
            cu: Some(900_000),
            ixs: vec![ix(&jup(), false, false), ix(SPL, true, true)],
            xfers: vec![xf(Some(WSOL), 5_000_000, SPL, Some(3), Some(1)), xf(Some(WSOL), 1, SPL, Some(3), Some(1))],
        },
        Tx { name: "T7", slot: 2_300, sig: 5, fee: 5_000, ok: false, cu: Some(0), ixs: vec![ix(SYSTEM, false, true)], xfers: vec![] },
        Tx {
            name: "T8",
            slot: W,
            sig: 15,
            fee: 9_000,
            ok: true,
            cu: Some(1_000),
            ixs: vec![ix(SPL, false, true)],
            xfers: vec![xf(Some(&usdc()), u64::MAX, SPL, Some(2), Some(1))],
        },
    ]
}

fn leader_of(slot: u64) -> Option<String> {
    match slot % 3 {
        0 => Some(key(41)),
        1 => Some(key(42)),
        _ => (slot % 7 == 0).then(|| key(43)),
    }
}

/// What PRISM writes for the chain, one slot at a time.
struct Chain {
    slots: Vec<DeepAnaSlot>,
    txs: Vec<DeepAnaTransaction>,
    ixs: Vec<DeepAnaInstruction>,
    xfers: Vec<DeepAnaTokenTransfer>,
}

fn chain() -> Chain {
    let all = txs();
    let mut c = Chain { slots: vec![], txs: vec![], ixs: vec![], xfers: vec![] };
    for slot in FIRST_SLOT..=W {
        let here: Vec<&Tx> = all.iter().filter(|t| t.slot == slot).collect();
        for (index, t) in here.iter().enumerate() {
            c.txs.push(DeepAnaTransaction {
                slot,
                blockhash: format!("hash{slot}"),
                transaction_index: index as u32,
                tx_signature: sig(t.sig),
                fee: t.fee,
                status: if t.ok { TransactionStatus::Success } else { TransactionStatus::Failed },
                err: (!t.ok).then(|| "custom program error".to_owned()),
                accounts: vec![owner(1)],
                compute_units_consumed: t.cu,
                ..Default::default()
            });
            let mut inner = 0;
            for i in &t.ixs {
                c.ixs.push(DeepAnaInstruction {
                    slot,
                    tx_signature: sig(t.sig),
                    instruction_index: 0,
                    inner_instruction_index: i.inner.then(|| {
                        inner += 1;
                        inner - 1
                    }),
                    program_id: i.program.clone(),
                    instruction_type: i.decoded.then(|| "transfer".to_owned()),
                    ..Default::default()
                });
            }
            for (k, x) in t.xfers.iter().enumerate() {
                c.xfers.push(DeepAnaTokenTransfer {
                    slot,
                    tx_signature: sig(t.sig),
                    instruction_index: 0,
                    inner_instruction_index: Some(k as u32),
                    spl_token_program_id: x.program.to_owned(),
                    source_token_account: key(10),
                    destination_token_account: key(11),
                    source_owner: x.source_owner.clone(),
                    destination_owner: x.destination_owner.clone(),
                    mint_token_address: x.mint.clone(),
                    amount_raw: x.amount,
                    decimals: x.mint.as_ref().map(|_| 6),
                    block_time: Some(1_793_102_400 + slot as i64),
                    ..Default::default()
                });
            }
        }
        c.slots.push(DeepAnaSlot {
            slot,
            blockhash: format!("hash{slot}"),
            parent_slot: slot - 1,
            block_time: Some(1_793_102_400 + slot as i64),
            block_height: Some(slot),
            transaction_count: here.len() as u32,
            leader: leader_of(slot),
        });
    }
    c
}

fn write(dir: &Path, c: &Chain) {
    let mut writer = ParquetWriter::new(dir);
    for s in &c.slots {
        let txs: Vec<_> = c.txs.iter().filter(|t| t.slot == s.slot).cloned().collect();
        let ixs: Vec<_> = c.ixs.iter().filter(|t| t.slot == s.slot).cloned().collect();
        let xfers: Vec<_> = c.xfers.iter().filter(|t| t.slot == s.slot).cloned().collect();
        writer.append(s, &txs, &ixs, &xfers).unwrap();
    }
    writer.flush().unwrap();
}

// ---------------------------------------------------------------------------
// A real LENS
// ---------------------------------------------------------------------------

struct RealLens {
    url: String,
    engine: Arc<QueryEngine>,
    server: Option<JoinHandle<lens::LensResult<()>>>,
}

impl RealLens {
    async fn start(data_dir: &Path) -> Self {
        let data_dir = data_dir.to_str().unwrap().to_owned();
        let config = LensConfig::load_with(|name| (name == "LENS_DATA_DIR").then(|| data_dir.clone().into())).unwrap();
        let engine = Arc::new(QueryEngine::new(Arc::new(config)).unwrap());
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(lens::serve_on(listener, Arc::clone(&engine), std::future::pending()));
        Self { url, engine, server: Some(server) }
    }

    fn client(&self) -> Arc<dyn LensApi> {
        Arc::new(LensClient::from_parts(&self.url, Duration::from_secs(60)).unwrap())
    }
}

impl Drop for RealLens {
    fn drop(&mut self) {
        self.engine.shutdown();
        if let Some(server) = self.server.take() {
            server.abort();
        }
    }
}

struct Setup {
    _dir: TempDir,
    _lens: RealLens,
    chain: Chain,
    catalog: Arc<Catalog>,
    interpreter: Interpreter,
    runner: SpecRunner,
    profiler: Profiler,
}

fn limits() -> SpecLimits {
    SpecLimits { max_rows: CAP, max_slot_span: SPAN }
}

async fn setup() -> Setup {
    let dir = TempDir::new();
    let chain = chain();
    write(dir.path(), &chain);
    let lens = RealLens::start(dir.path()).await;
    let catalog = Arc::new(Catalog::new(vec![]).unwrap());
    let interpreter = Interpreter::with_limits(Arc::clone(&catalog), SLOT_MILLIS, limits()).unwrap();
    let runner = SpecRunner::with_limits(Arc::clone(&catalog), lens.client(), limits());
    let profiler = Profiler::new(lens.client()).with_catalog(Arc::clone(&catalog));
    Setup { _dir: dir, _lens: lens, chain, catalog, interpreter, runner, profiler }
}

impl Setup {
    /// The question's one reading, answered by LENS.
    async fn ask(&self, question: &str) -> (QuerySpec, SpecAnswer) {
        let spec = match self.interpreter.interpret(question) {
            Interpretation::Matched(m) => m.spec,
            other => panic!("{question:?}: expected one reading, got {other:?}"),
        };
        let answer = self
            .runner
            .run(&spec, &CancellationToken::new())
            .await
            .unwrap_or_else(|e| panic!("{question:?}: {e}\n{spec:#?}"));
        (spec, answer)
    }
}

// ---------------------------------------------------------------------------
// The reference: a spec read in plain Rust, without SQL
// ---------------------------------------------------------------------------

type Row = BTreeMap<&'static str, Value>;

fn opt<T: Into<Value>>(v: Option<T>) -> Value {
    v.map_or(Value::Null, Into::into)
}

/// The columns any measure or dimension reads, per table, from the chain.
fn rows_of(c: &Chain, table: Table) -> Vec<Row> {
    match table {
        Table::Slots => c
            .slots
            .iter()
            .map(|s| Row::from([("slot", json!(s.slot)), ("leader", opt(s.leader.clone()))]))
            .collect(),
        Table::Transactions => c
            .txs
            .iter()
            .map(|t| {
                Row::from([
                    ("slot", json!(t.slot)),
                    ("tx_signature", json!(t.tx_signature)),
                    ("fee", json!(t.fee)),
                    ("status", json!(if t.status == TransactionStatus::Success { "success" } else { "failed" })),
                    ("err", opt(t.err.clone())),
                    ("compute_units_consumed", opt(t.compute_units_consumed)),
                ])
            })
            .collect(),
        Table::Instructions => c
            .ixs
            .iter()
            .map(|i| {
                Row::from([
                    ("slot", json!(i.slot)),
                    ("tx_signature", json!(i.tx_signature)),
                    ("program_id", json!(i.program_id)),
                    ("inner_instruction_index", opt(i.inner_instruction_index)),
                    ("instruction_type", opt(i.instruction_type.clone())),
                ])
            })
            .collect(),
        Table::TokenTransfers => c
            .xfers
            .iter()
            .map(|x| {
                Row::from([
                    ("slot", json!(x.slot)),
                    ("tx_signature", json!(x.tx_signature)),
                    ("spl_token_program_id", json!(x.spl_token_program_id)),
                    ("source_owner", opt(x.source_owner.clone())),
                    ("destination_owner", opt(x.destination_owner.clone())),
                    ("mint_token_address", opt(x.mint_token_address.clone())),
                    ("amount_raw", json!(x.amount_raw)),
                ])
            })
            .collect(),
    }
}

fn get<'a>(row: &'a Row, column: &str) -> &'a Value {
    row.get(column).unwrap_or_else(|| panic!("the reference has no column {column}"))
}

fn holds(p: &Pred, row: &Row) -> bool {
    match *p {
        Pred::IsNull(c) => get(row, c).is_null(),
        Pred::IsNotNull(c) => !get(row, c).is_null(),
        Pred::EqStr(c, v) => get(row, c).as_str() == Some(v),
        Pred::EqBool(c, v) => get(row, c).as_bool() == Some(v),
    }
}

/// The spec's answer rows and `has_more`, at snapshot `w`.
fn reference(spec: &QuerySpec, c: &Catalog, chain: &Chain, w: u64) -> (Vec<Vec<Value>>, bool) {
    let valid = validate(spec, c, &limits()).unwrap();
    let measures: Vec<_> = valid.measures.iter().map(|id| c.measure(id).unwrap()).collect();
    let dims: Vec<_> = valid.group_by.iter().map(|g| (c.dimension(g.dimension).unwrap(), g.bucket_width)).collect();

    // The window, snapped inward to whole buckets.
    let (mut from, mut to) = match valid.window {
        Window::LastSlots(n) => (w.saturating_sub(n - 1), w),
        Window::Range { from_slot, to_slot } => (from_slot, to_slot),
    };
    if let Some(width) = valid.bucket_width() {
        from = from.div_ceil(width) * width;
        to = (to + 1) / width * width - 1;
    }

    // A measure's own conditions: its filter, and no null in a required dimension.
    let conds: Vec<Vec<Pred>> = measures
        .iter()
        .map(|m| {
            let mut v: Vec<Pred> = m.filter().copied().into_iter().collect();
            if let Some(d) = m.requires_dimension.map(|id| c.dimension(id).unwrap()) {
                let raw = d.raw_column();
                if valid.table.column(raw).unwrap().nullable && !v.contains(&Pred::IsNotNull(raw)) {
                    v.push(Pred::IsNotNull(raw));
                }
            }
            v
        })
        .collect();
    let shared = conds.windows(2).all(|p| p[0] == p[1]);

    let value_of = |d: &oracle::catalog::Dimension, width: Option<u64>, row: &Row| -> Value {
        match d.expr {
            DimExpr::Column(col) => get(row, col).clone(),
            DimExpr::Coalesce(col, lit) => match get(row, col) {
                Value::Null => json!(lit),
                v => v.clone(),
            },
            DimExpr::Case { when, then, otherwise } => json!(if holds(&when, row) { then } else { otherwise }),
            DimExpr::SlotBucket(col) => json!(get(row, col).as_u64().unwrap() / width.unwrap()),
        }
    };
    let passes_filters = |row: &Row| {
        valid.filters.iter().all(|f| {
            let d = c.dimension(f.dimension).unwrap();
            f.values.iter().any(|v| match (d.values, d.expr) {
                (ValueRule::SlotRange, _) => {
                    let (lo, hi) = v.split_once("..=").unwrap_or((v, v));
                    let s = get(row, d.raw_column()).as_u64().unwrap();
                    (lo.parse::<u64>().unwrap()..=hi.parse().unwrap()).contains(&s)
                }
                (_, DimExpr::Case { .. }) => value_of(d, None, row).as_str() == Some(v),
                _ => get(row, d.raw_column()).as_str() == Some(v),
            })
        })
    };

    let all = rows_of(chain, valid.table);
    let kept: Vec<&Row> = all
        .iter()
        .filter(|r| (from..=to).contains(&get(r, "slot").as_u64().unwrap()))
        .filter(|r| passes_filters(r))
        .filter(|r| !shared || conds[0].iter().all(|p| holds(p, r)))
        .collect();

    // Groups, in first-seen order; an ungrouped spec is one group, even empty.
    let mut groups: Vec<(Vec<Value>, Vec<&Row>)> = Vec::new();
    if dims.is_empty() {
        groups.push((vec![], kept.clone()));
    }
    for r in dims.is_empty().then(Vec::new).unwrap_or(kept) {
        let k: Vec<Value> = dims.iter().map(|(d, wd)| value_of(d, *wd, r)).collect();
        match groups.iter_mut().find(|(g, _)| *g == k) {
            Some((_, rows)) => rows.push(r),
            None => groups.push((k, vec![r])),
        }
    }

    let aggregate = |i: usize, rows: &[&Row]| -> Value {
        let rows: Vec<&Row> =
            rows.iter().copied().filter(|r| shared || conds[i].iter().all(|p| holds(p, r))).collect();
        let ints = |col: &str| rows.iter().filter_map(|r| get(r, col).as_u64()).collect::<Vec<u64>>();
        match measures[i].kind {
            MeasureKind::Count { .. } => json!(rows.len()),
            MeasureKind::CountDistinct { column } => {
                let mut v: Vec<String> = rows.iter().filter_map(|r| get(r, column).as_str().map(str::to_owned)).collect();
                v.sort();
                v.dedup();
                json!(v.len())
            }
            MeasureKind::SumDecimal { column, .. } => {
                let v = ints(column);
                if v.is_empty() { Value::Null } else { json!(v.iter().map(|&n| u128::from(n)).sum::<u128>().to_string()) }
            }
            MeasureKind::Avg { column } => {
                let v = ints(column);
                if v.is_empty() { Value::Null } else { json!(v.iter().map(|&n| n as f64).sum::<f64>() / v.len() as f64) }
            }
            MeasureKind::Ratio { numerator, denominator } => {
                let num = rows.iter().filter(|r| holds(&numerator, r)).count();
                let den = rows.iter().filter(|r| denominator.is_none_or(|d| holds(&d, r))).count();
                if den == 0 { Value::Null } else { json!(num as f64 / den as f64) }
            }
        }
    };
    let mut out: Vec<Vec<Value>> = groups
        .iter()
        .map(|(k, rows)| {
            let mut row = k.clone();
            row.extend((0..measures.len()).map(|i| aggregate(i, rows)));
            row
        })
        .collect();

    // Order: the requested keys, then every other group-by dimension ascending; nulls last.
    let mut keys: Vec<(usize, Direction, bool)> = valid
        .order_by
        .iter()
        .map(|o| match o.key {
            OrderKey::GroupBy(i) => (i, o.direction, false),
            OrderKey::Measure(i) => (dims.len() + i, o.direction, matches!(measures[i].kind, MeasureKind::SumDecimal { .. })),
        })
        .collect();
    for i in 0..dims.len() {
        if !keys.iter().any(|(k, ..)| *k == i) {
            keys.push((i, Direction::Asc, false));
        }
    }
    let cmp = |a: &Value, b: &Value, decimal: bool| -> Ordering {
        match (a, b) {
            (Value::String(x), Value::String(y)) if decimal => {
                x.parse::<u128>().unwrap().cmp(&y.parse::<u128>().unwrap())
            }
            (Value::String(x), Value::String(y)) => x.cmp(y),
            (Value::Number(x), Value::Number(y)) => x.as_f64().unwrap().partial_cmp(&y.as_f64().unwrap()).unwrap(),
            _ => panic!("cannot compare {a} and {b}"),
        }
    };
    out.sort_by(|a, b| {
        for &(k, dir, decimal) in &keys {
            let o = match (a[k].is_null(), b[k].is_null()) {
                (true, true) => Ordering::Equal,
                (true, false) => Ordering::Greater,
                (false, true) => Ordering::Less,
                (false, false) => match dir {
                    Direction::Asc => cmp(&a[k], &b[k], decimal),
                    Direction::Desc => cmp(&b[k], &a[k], decimal),
                },
            };
            if o != Ordering::Equal {
                return o;
            }
        }
        Ordering::Equal
    });
    let more = out.len() > valid.limit as usize;
    out.truncate(valid.limit as usize);
    (out, more)
}

/// Equal, with floats within a rounding error.
fn same(a: &[Vec<Value>], b: &[Vec<Value>]) -> bool {
    a.len() == b.len()
        && a.iter().zip(b).all(|(x, y)| {
            x.len() == y.len()
                && x.iter().zip(y).all(|(p, q)| match (p, q) {
                    (Value::Number(m), Value::Number(n)) if m.is_f64() || n.is_f64() => {
                        let (m, n) = (m.as_f64().unwrap(), n.as_f64().unwrap());
                        (m - n).abs() <= 1e-9 * m.abs().max(n.abs()).max(1.0)
                    }
                    _ => p == q,
                })
        })
}

// ---------------------------------------------------------------------------
// The top-transactions questions, by hand
// ---------------------------------------------------------------------------

/// `[signature, slot, …measures]` for transaction `name`.
fn tx_row(name: &str, measures: &[Value]) -> Vec<Value> {
    let t = txs().into_iter().find(|t| t.name == name).unwrap();
    let mut row = vec![json!(sig(t.sig)), json!(t.slot)];
    row.extend_from_slice(measures);
    row
}

fn rows(expected: &[(&str, &[Value])]) -> Vec<Vec<Value>> {
    expected.iter().map(|(name, ms)| tx_row(name, ms)).collect()
}

#[test]
fn signatures_sort_by_their_number() {
    for n in 1..49u8 {
        assert!(sig(n) < sig(n + 1), "{n}");
        assert_eq!(sig(n).len(), sig(1).len());
    }
}

#[tokio::test]
async fn top_transactions_questions_get_exactly_the_hand_worked_answers() {
    let s = setup().await;
    let d = |v: &str| json!(v);
    let n = |v: u64| json!(v);

    // Fees: T6 25000; T2 and T3 tie at 12000 and T3's signature (3) is
    // smaller than T2's (20), though T3 is the later slot; T8, T4; then
    // three at 5000: T7 (5), T5 (10), T1 (40).
    let by_fee = rows(&[
        ("T6", &[d("25000")]),
        ("T3", &[d("12000")]),
        ("T2", &[d("12000")]),
        ("T8", &[d("9000")]),
        ("T4", &[d("7000")]),
        ("T7", &[d("5000")]),
        ("T5", &[d("5000")]),
        ("T1", &[d("5000")]),
    ]);
    let cases: Vec<(&str, Vec<Vec<Value>>, bool)> = vec![
        ("top 10 transactions by fee", by_fee.clone(), false),
        ("top transactions by fee in the last hour", by_fee.clone(), false),
        ("top transactions", by_fee.clone(), false),
        ("top 3 txs by fee", by_fee[..3].to_vec(), true),
        ("top 8 transactions by fee", by_fee.clone(), false),
        ("top 7 signatures by fees", by_fee[..7].to_vec(), true),
        // Slots 1401..=2400. T3 has no compute units: null, and last.
        (
            "top 10 transactions by compute units in the last 1000 slots",
            rows(&[
                ("T4", &[d("1400000")]),
                ("T6", &[d("900000")]),
                ("T5", &[d("300000")]),
                ("T8", &[d("1000")]),
                ("T7", &[d("0")]),
                ("T3", &[Value::Null]),
            ]),
            false,
        ),
        // Instruction rows per transaction; the ties at 1 by signature.
        (
            "top 10 transactions by instructions in the last 5000 slots",
            rows(&[
                ("T4", &[n(3)]),
                ("T2", &[n(2)]),
                ("T6", &[n(2)]),
                ("T3", &[n(1)]),
                ("T7", &[n(1)]),
                ("T5", &[n(1)]),
                ("T8", &[n(1)]),
                ("T1", &[n(1)]),
            ]),
            false,
        ),
        // Wrapped SOL only: 5000000 + 1, then 1000, then 900. As text, 900 would come first.
        (
            "top 10 transactions by volume for wsol in the last hour",
            rows(&[("T6", &[d("5000001")]), ("T4", &[d("1000")]), ("T2", &[d("900")])]),
            false,
        ),
        (
            "top 10 transactions by transfers for wsol",
            rows(&[("T6", &[n(2)]), ("T2", &[n(1)]), ("T4", &[n(1)])]),
            false,
        ),
        (
            "top 10 transactions by instructions for the vote program",
            rows(&[("T5", &[n(1)]), ("T1", &[n(1)])]),
            false,
        ),
        (
            "instructions by transaction in the last 1000 slots",
            rows(&[
                ("T4", &[n(3)]),
                ("T6", &[n(2)]),
                ("T3", &[n(1)]),
                ("T7", &[n(1)]),
                ("T5", &[n(1)]),
                ("T8", &[n(1)]),
            ]),
            false,
        ),
        // Two measures, ranked by the first; T3's compute units null.
        (
            "top 10 transactions by fee and compute units in the last 1000 slots",
            rows(&[
                ("T6", &[d("25000"), d("900000")]),
                ("T3", &[d("12000"), Value::Null]),
                ("T8", &[d("9000"), d("1000")]),
                ("T4", &[d("7000"), d("1400000")]),
                ("T7", &[d("5000"), d("0")]),
                ("T5", &[d("5000"), d("300000")]),
            ]),
            false,
        ),
        // Distinct mints per transaction: T4 moves wsol, USDC and one unresolved (not counted).
        (
            "transactions by mints",
            rows(&[("T4", &[n(2)]), ("T8", &[n(1)]), ("T2", &[n(1)]), ("T6", &[n(1)])]),
            false,
        ),
    ];

    for (q, want, more) in cases {
        let (spec, answer) = s.ask(q).await;
        assert_eq!(answer.rows, want, "{q}");
        assert_eq!(answer.has_more, more, "{q}");
        assert_eq!(answer.as_of_slot, W, "{q}");
        assert!(!answer.truncated, "{q}");
        // The independent reading agrees.
        let (reference_rows, reference_more) = reference(&spec, &s.catalog, &s.chain, W);
        assert!(same(&answer.rows, &reference_rows), "{q}: LENS {:?}\nreference {reference_rows:?}", answer.rows);
        assert_eq!(answer.has_more, reference_more, "{q}");

        // The signature and its slot are linked, and nothing else is.
        let hints: Vec<(&str, Role, Option<EntityHint>)> =
            answer.columns.iter().map(|c| (c.name, c.role, c.entity)).collect();
        assert_eq!(hints[0], ("tx_signature", Role::Dimension, Some(EntityHint::TxSignature)), "{q}");
        assert_eq!(hints[1], ("slot", Role::Dimension, Some(EntityHint::Slot)), "{q}");
        assert!(hints[2..].iter().all(|(_, role, e)| *role == Role::Measure && e.is_none()), "{q}");
        assert_eq!((answer.columns[0].value_type, answer.columns[1].value_type), (ValueType::Text, ValueType::Integer));
        assert!(answer.warnings.iter().any(|w| w.contains("20000 slots")), "{q}: {:?}", answer.warnings);
    }
}

/// What a link in an answer does: the signature, with the row's slot, opens
/// that transaction's detail report, and drills back to its own rows.
#[tokio::test]
async fn every_signature_in_an_answer_opens_its_own_detail_report_and_drills_to_its_rows() {
    let s = setup().await;
    for q in [
        "top 10 transactions by fee",
        "top 10 transactions by instructions in the last 5000 slots",
        "top 10 transactions by volume for wsol in the last hour",
    ] {
        let (spec, answer) = s.ask(q).await;
        assert!(!answer.rows.is_empty(), "{q}");
        for row in &answer.rows {
            let signature = row[0].as_str().unwrap();
            let slot = row[1].as_u64().unwrap();
            let t = txs().into_iter().find(|t| sig(t.sig) == signature).unwrap_or_else(|| panic!("{q}: {signature}"));
            assert_eq!(bs58::decode(signature).into_vec().unwrap().len(), 64, "{q}");
            assert_eq!(slot, t.slot, "{q}: {}", t.name);

            // GET /profile/transaction/{signature}?slot={slot}
            let report = s.profiler.transaction(TransactionRequest::in_slot(signature, slot)).await.unwrap();
            assert!(report.found, "{q}: {}", t.name);
            let detail = report.transaction.unwrap();
            assert_eq!((detail.slot, detail.fee_lamports), (t.slot, t.fee), "{q}: {}", t.name);
            assert_eq!(detail.compute_units_consumed, t.cu, "{q}: {}", t.name);
            assert_eq!(detail.counts.instructions, t.ixs.len(), "{q}: {}", t.name);
            assert_eq!(detail.counts.token_transfers, t.xfers.len(), "{q}: {}", t.name);

            // POST /drill with the row's group-by values.
            let mut values = Map::new();
            values.insert("tx_signature".into(), row[0].clone());
            values.insert("slot".into(), row[1].clone());
            let req = DrillRequest {
                spec: QuerySpec { as_of_slot: Some(answer.as_of_slot), ..spec.clone() },
                row: values,
                limit: None,
            };
            let drill = s.runner.drill(&req, &CancellationToken::new()).await.unwrap();
            let at = |name: &str| drill.columns.iter().position(|c| c.name == name).unwrap();
            let (sig_at, slot_at) = (at("tx_signature"), at("slot"));
            assert!(!drill.rows.is_empty(), "{q}: {}", t.name);
            for r in &drill.rows {
                assert_eq!((r[sig_at].as_str(), r[slot_at].as_u64()), (Some(signature), Some(slot)), "{q}");
            }
            let expected_rows = match spec.measures[0].as_str() {
                "fee_total_lamports" => 1,
                "ix_count" => t.ixs.len(),
                _ => t.xfers.iter().filter(|x| x.mint.as_deref() == Some(WSOL)).count(),
            };
            assert_eq!(drill.rows.len(), expected_rows, "{q}: {}", t.name);
        }
    }
}

#[tokio::test]
async fn a_transaction_grouping_over_too_long_a_window_is_refused_before_lens() {
    let s = setup().await;
    for q in ["top 10 transactions by fee in the last 3 hours", "top transactions in the last day"] {
        match s.interpreter.interpret(q) {
            Interpretation::Rejected { code: RejectCode::Window, message } => {
                assert!(message.contains("at most 20000"), "{q}: {message}");
            }
            other => panic!("{q}: {other:?}"),
        }
    }
    // A client sending the spec directly is refused the same way.
    let (spec, _) = s.ask("top 10 transactions by fee").await;
    for window in [Window::LastSlots(20_001), Window::Range { from_slot: 0, to_slot: 20_000 }] {
        match s.runner.run(&QuerySpec { window, ..spec.clone() }, &CancellationToken::new()).await {
            Err(SpecError::Invalid { field, reason }) => {
                assert_eq!(field, "window");
                assert!(reason.contains("at most 20000"), "{reason}");
            }
            other => panic!("{window:?}: {other:?}"),
        }
    }
    // At the bound it runs.
    let answer = s.runner.run(&QuerySpec { window: Window::LastSlots(20_000), ..spec }, &CancellationToken::new()).await;
    assert_eq!(answer.unwrap().rows.len(), 8);
}

// ---------------------------------------------------------------------------
// Every template example, against the reference
// ---------------------------------------------------------------------------

/// The questions ORACLE shows users must give right answers, not only
/// valid specs: each is answered by LENS and must equal the reference.
#[tokio::test]
async fn every_template_example_gets_the_right_answer() {
    let s = setup().await;
    let mut checked = 0;
    let mut non_empty = 0;
    for t in TEMPLATES {
        for q in t.examples {
            let (spec, answer) = s.ask(q).await;
            let (want, more) = reference(&spec, &s.catalog, &s.chain, W);
            assert!(same(&answer.rows, &want), "{q}:\n  LENS      {:?}\n  reference {want:?}\n  {spec:?}", answer.rows);
            assert_eq!(answer.has_more, more, "{q}");
            if t.id != TemplateId::Total {
                assert!(answer.columns.iter().any(|c| c.role == Role::Dimension), "{q}");
            }
            checked += 1;
            // A Total over nothing is one row of zero or null; anything else must have found data.
            let found = answer.rows.iter().any(|r| r.iter().any(|v| !v.is_null() && *v != json!(0)));
            non_empty += usize::from(found);
        }
    }
    let all: usize = TEMPLATES.iter().map(|t| t.examples.len()).sum();
    assert_eq!(checked, all);
    // The chain is built so the examples have something to say.
    assert_eq!(non_empty, all, "every example finds data in the chain");
}

/// A spread of other plain questions, over every template, against the reference.
#[tokio::test]
async fn other_plain_questions_get_the_right_answer() {
    let s = setup().await;
    for q in [
        "how many transactions",
        "total compute units",
        "total compute units in the last 1000 slots",
        "compute units by status",
        "fee over time in the last 1000 slots",
        "failed transactions by status",
        "transfers by token programs",
        "volume by senders for wsol",
        "top 3 recipients by volume for wsol",
        "unattributed transfers",
        "decoded instructions by program",
        "top 5 programs by cpi instructions",
        "undecoded instructions by program",
        "busiest leaders in the last 500 slots",
        "average fee by status",
        "failure rate by status",
        "instructions per 200 slots",
        "transfers per 100 slots from slot 1000 to 2399",
        "top 10 transactions by average fee in the last 1000 slots",
        "top 2 txs by fee from slot 1000 to 1999",
        "transactions in slot 2000",
        "fees by transaction in slot 1100",
    ] {
        let (spec, answer) = s.ask(q).await;
        let (want, more) = reference(&spec, &s.catalog, &s.chain, W);
        assert!(same(&answer.rows, &want), "{q}:\n  LENS      {:?}\n  reference {want:?}\n  {spec:?}", answer.rows);
        assert_eq!(answer.has_more, more, "{q}");
    }
}
