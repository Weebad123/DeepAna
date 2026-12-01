//! `SystemDecoder` and `MemoDecoder` against the chain's own account of an
//! instruction: do the decoded values equal the on-chain values, and is
//! every decoded value well formed?
//!
//! "On-chain value" is established three ways, none of which shares code
//! with the decoders:
//!
//! * **The runtime's reading.** The System program deserializes its data
//!   with bincode into `solana_system_interface::instruction::SystemInstruction`.
//!   [`sdk_view`] does the same and lists what the runtime would see.
//! * **The node's reading.** `solana_transaction_status::parse_instruction::parse`
//!   is the function an RPC node runs to answer `"encoding": "jsonParsed"`.
//!   [`node_view`] calls it on the same bytes and accounts, so the test
//!   compares against exactly what a devnet node returns for the instruction.
//! * **The program's own log.** Memo v2 logs the memo it accepted
//!   (`Program log: Memo (len 5): "hello"`); the logs are in the fixture.
//!
//! The instructions come from two places:
//!
//! * `fixtures/devnet_system_memo.json`: every System and Memo instruction
//!   row of 49 consecutive Solana devnet slots (526475073 to 526475121),
//!   as PRISM ingested them and LENS serves them (`program_id`, `accounts`,
//!   `data_base58`: the chain's bytes, untouched by any decoder), with the
//!   log messages of the transactions that carry a memo.
//! * the SDK's own instruction builders, for the variants devnet traffic
//!   does not happen to contain, at the edges of every value's range.
//!
//! The `*_measured` tests print what they measured; see it with
//! `cargo test -p prism --test decoder_onchain_test -- --nocapture`.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs::{self, File};
use std::path::PathBuf;
use std::str::FromStr;

use arrow::array::{Array, StringArray};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use prism::decoder::memo::{MEMO_PROGRAM_ID, MEMO_V1_PROGRAM_ID};
use prism::decoder::system::SYSTEM_PROGRAM_ID;
use prism::decoder::{DecodeResult, Decoder, DecoderRegistry, MemoDecoder, SystemDecoder};
use prism::storage::{ParquetWriter, Storage};
use prism::types::udm::{DeepAnaInstruction, DeepAnaSlot};
use serde::Deserialize;
use serde_json::{Value, json};
use solana_sdk::message::AccountKeys;
use solana_sdk::message::compiled_instruction::CompiledInstruction;
use solana_sdk::pubkey::Pubkey;
use solana_system_interface::instruction::{self as system_instruction, SystemInstruction};
use solana_transaction_status::parse_instruction::parse;

// ---------------------------------------------------------------------------
// Fixture
// ---------------------------------------------------------------------------

const FIXTURE: &str = include_str!("fixtures/devnet_system_memo.json");

#[derive(Deserialize)]
struct Fixture {
    chain: String,
    first_slot: u64,
    last_slot: u64,
    instructions: Vec<DeepAnaInstruction>,
    /// The transactions that carry a memo instruction.
    transactions: Vec<FixtureTransaction>,
}

#[derive(Deserialize)]
struct FixtureTransaction {
    tx_signature: String,
    status: String,
    log_messages: Vec<String>,
}

fn fixture() -> Fixture {
    let fixture: Fixture = serde_json::from_str(FIXTURE).expect("the fixture parses");
    assert_eq!(fixture.chain, "solana-devnet");
    assert!(!fixture.instructions.is_empty());
    for ix in &fixture.instructions {
        assert!((fixture.first_slot..=fixture.last_slot).contains(&ix.slot));
        assert!(ix.instruction_type.is_none() && ix.decoded_data.is_none(), "fixture rows are raw");
    }
    fixture
}

fn is_memo(program_id: &str) -> bool {
    program_id == MEMO_PROGRAM_ID || program_id == MEMO_V1_PROGRAM_ID
}

/// An instruction row as the normalizer makes it.
fn row(program_id: &str, accounts: Vec<String>, data: &[u8]) -> DeepAnaInstruction {
    DeepAnaInstruction {
        slot: 526_475_073,
        tx_signature: "5VERv8NMvzbJMEkV8xnrLkEaWRtSz9CosKDYjCJjBRnbJLgp8uirBgmQpjKhoR4tjF3ZpRzrFmBV6UjKdiSZkQUW".into(),
        instruction_index: 0,
        inner_instruction_index: None,
        program_id: program_id.to_owned(),
        accounts,
        data_base58: bs58::encode(data).into_string(),
        instruction_type: None,
        decoded_data: None,
    }
}

/// The row of an instruction built by the SDK.
fn row_of(ix: &solana_sdk::instruction::Instruction) -> DeepAnaInstruction {
    row(
        &ix.program_id.to_string(),
        ix.accounts.iter().map(|meta| meta.pubkey.to_string()).collect(),
        &ix.data,
    )
}

fn key(n: u8) -> Pubkey {
    Pubkey::new_from_array([n; 32])
}

struct XorShift(u64);

impl XorShift {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
    fn bytes(&mut self, len: usize) -> Vec<u8> {
        (0..len).map(|_| self.next() as u8).collect()
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

// ---------------------------------------------------------------------------
// Reference 1: the runtime's reading (SDK enum, bincode)
// ---------------------------------------------------------------------------

/// What the System program reads from `data`: PRISM's `instruction_type`
/// and the instruction's fields under the SDK's field names. `None` when
/// the runtime would reject the data.
fn sdk_view(data: &[u8]) -> Option<(&'static str, Value)> {
    use SystemInstruction as S;
    let ix: SystemInstruction = bincode::deserialize(data).ok()?;
    Some(match ix {
        S::CreateAccount { lamports, space, owner } => {
            ("CreateAccount", json!({ "lamports": lamports, "space": space, "owner": owner.to_string() }))
        }
        S::Assign { owner } => ("Assign", json!({ "owner": owner.to_string() })),
        S::Transfer { lamports } => ("Transfer", json!({ "lamports": lamports })),
        S::CreateAccountWithSeed { base, seed, lamports, space, owner } => (
            "CreateAccountWithSeed",
            json!({ "base": base.to_string(), "seed": seed, "lamports": lamports, "space": space, "owner": owner.to_string() }),
        ),
        S::AdvanceNonceAccount => ("AdvanceNonceAccount", json!({})),
        S::WithdrawNonceAccount(lamports) => ("WithdrawNonceAccount", json!({ "lamports": lamports })),
        S::InitializeNonceAccount(authorized) => {
            ("InitializeNonceAccount", json!({ "authorized": authorized.to_string() }))
        }
        S::AuthorizeNonceAccount(authorized) => {
            ("AuthorizeNonceAccount", json!({ "authorized": authorized.to_string() }))
        }
        S::Allocate { space } => ("Allocate", json!({ "space": space })),
        S::AllocateWithSeed { base, seed, space, owner } => (
            "AllocateWithSeed",
            json!({ "base": base.to_string(), "seed": seed, "space": space, "owner": owner.to_string() }),
        ),
        S::AssignWithSeed { base, seed, owner } => (
            "AssignWithSeed",
            json!({ "base": base.to_string(), "seed": seed, "owner": owner.to_string() }),
        ),
        S::TransferWithSeed { lamports, from_seed, from_owner } => (
            "TransferWithSeed",
            json!({ "lamports": lamports, "from_seed": from_seed, "from_owner": from_owner.to_string() }),
        ),
        S::UpgradeNonceAccount => ("UpgradeNonceAccount", json!({})),
        S::CreateAccountAllowPrefund { lamports, space, owner } => (
            "CreateAccountAllowPrefund",
            json!({ "lamports": lamports, "space": space, "owner": owner.to_string() }),
        ),
    })
}

/// The `SystemInstruction` a decoded row describes, rebuilt from the JSON
/// alone. Encoding it must give back the instruction's bytes: nothing was
/// lost, rounded or misread on the way to JSON.
fn rebuild(instruction_type: &str, decoded: &Value) -> SystemInstruction {
    use SystemInstruction as S;
    let u = |field: &str| decoded[field].as_u64().unwrap_or_else(|| panic!("{field} is not a u64 in {decoded}"));
    let k = |field: &str| {
        let text = decoded[field].as_str().unwrap_or_else(|| panic!("{field} is not a string in {decoded}"));
        Pubkey::from_str(text).unwrap_or_else(|e| panic!("{field} is not a pubkey ({e}) in {decoded}"))
    };
    let s = |field: &str| decoded[field].as_str().unwrap_or_else(|| panic!("{field} is not a string")).to_owned();
    match instruction_type {
        "CreateAccount" => S::CreateAccount { lamports: u("lamports"), space: u("space"), owner: k("owner") },
        "Assign" => S::Assign { owner: k("owner") },
        "Transfer" => S::Transfer { lamports: u("lamports") },
        "CreateAccountWithSeed" => S::CreateAccountWithSeed {
            base: k("base"),
            seed: s("seed"),
            lamports: u("lamports"),
            space: u("space"),
            owner: k("owner"),
        },
        "AdvanceNonceAccount" => S::AdvanceNonceAccount,
        "WithdrawNonceAccount" => S::WithdrawNonceAccount(u("lamports")),
        "InitializeNonceAccount" => S::InitializeNonceAccount(k("authorized")),
        "AuthorizeNonceAccount" => S::AuthorizeNonceAccount(k("authorized")),
        "Allocate" => S::Allocate { space: u("space") },
        "AllocateWithSeed" => {
            S::AllocateWithSeed { base: k("base"), seed: s("seed"), space: u("space"), owner: k("owner") }
        }
        "AssignWithSeed" => S::AssignWithSeed { base: k("base"), seed: s("seed"), owner: k("owner") },
        "TransferWithSeed" => S::TransferWithSeed {
            lamports: u("lamports"),
            from_seed: s("from_seed"),
            from_owner: k("from_owner"),
        },
        "UpgradeNonceAccount" => S::UpgradeNonceAccount,
        "CreateAccountAllowPrefund" => {
            S::CreateAccountAllowPrefund { lamports: u("lamports"), space: u("space"), owner: k("owner") }
        }
        other => panic!("not a System instruction type: {other}"),
    }
}

// ---------------------------------------------------------------------------
// Reference 2: the node's reading (`jsonParsed`)
// ---------------------------------------------------------------------------

/// `parsed` of the instruction as an RPC node returns it under
/// `"encoding": "jsonParsed"`, or `None` when the node leaves the
/// instruction unparsed (it then returns the raw accounts and data).
fn node_view(ix: &DeepAnaInstruction) -> Option<Value> {
    let program_id = Pubkey::from_str(&ix.program_id).ok()?;
    let mut keys: Vec<Pubkey> = ix.accounts.iter().map(|a| Pubkey::from_str(a).expect("an account key")).collect();
    keys.push(program_id);
    let compiled = CompiledInstruction {
        program_id_index: (keys.len() - 1) as u8,
        accounts: (0..ix.accounts.len() as u8).collect(),
        data: ix.data_bytes().ok()?,
    };
    parse(&program_id, &compiled, &AccountKeys::new(&keys, None), None).ok().map(|parsed| parsed.parsed)
}

/// How one `jsonParsed` System instruction maps onto PRISM's row: the
/// node's `type`, PRISM's `instruction_type`, and each `info` key with the
/// key PRISM stores the same value under.
struct NodeMapping {
    node_type: &'static str,
    instruction_type: &'static str,
    keys: &'static [(&'static str, &'static str)],
}

const NODE_MAPPINGS: [NodeMapping; 14] = [
    NodeMapping {
        node_type: "createAccount",
        instruction_type: "CreateAccount",
        keys: &[("source", "source"), ("newAccount", "new_account"), ("lamports", "lamports"), ("space", "space"), ("owner", "owner")],
    },
    NodeMapping { node_type: "assign", instruction_type: "Assign", keys: &[("account", "account"), ("owner", "owner")] },
    NodeMapping {
        node_type: "transfer",
        instruction_type: "Transfer",
        keys: &[("source", "source"), ("destination", "destination"), ("lamports", "lamports")],
    },
    NodeMapping {
        node_type: "createAccountWithSeed",
        instruction_type: "CreateAccountWithSeed",
        keys: &[
            ("source", "source"),
            ("newAccount", "new_account"),
            ("base", "base"),
            ("seed", "seed"),
            ("lamports", "lamports"),
            ("space", "space"),
            ("owner", "owner"),
        ],
    },
    NodeMapping {
        node_type: "advanceNonce",
        instruction_type: "AdvanceNonceAccount",
        keys: &[
            ("nonceAccount", "nonce_account"),
            ("recentBlockhashesSysvar", "recent_blockhashes_sysvar"),
            ("nonceAuthority", "nonce_authority"),
        ],
    },
    NodeMapping {
        node_type: "withdrawFromNonce",
        instruction_type: "WithdrawNonceAccount",
        keys: &[
            ("nonceAccount", "nonce_account"),
            ("destination", "destination"),
            ("recentBlockhashesSysvar", "recent_blockhashes_sysvar"),
            ("rentSysvar", "rent_sysvar"),
            ("nonceAuthority", "nonce_authority"),
            ("lamports", "lamports"),
        ],
    },
    NodeMapping {
        node_type: "initializeNonce",
        instruction_type: "InitializeNonceAccount",
        // The node calls the authority in the data `nonceAuthority`; the
        // SDK field, and PRISM's, is `authorized`.
        keys: &[
            ("nonceAccount", "nonce_account"),
            ("recentBlockhashesSysvar", "recent_blockhashes_sysvar"),
            ("rentSysvar", "rent_sysvar"),
            ("nonceAuthority", "authorized"),
        ],
    },
    NodeMapping {
        node_type: "authorizeNonce",
        instruction_type: "AuthorizeNonceAccount",
        keys: &[("nonceAccount", "nonce_account"), ("nonceAuthority", "nonce_authority"), ("newAuthorized", "authorized")],
    },
    NodeMapping { node_type: "allocate", instruction_type: "Allocate", keys: &[("account", "account"), ("space", "space")] },
    NodeMapping {
        node_type: "allocateWithSeed",
        instruction_type: "AllocateWithSeed",
        keys: &[("account", "account"), ("base", "base"), ("seed", "seed"), ("space", "space"), ("owner", "owner")],
    },
    NodeMapping {
        node_type: "assignWithSeed",
        instruction_type: "AssignWithSeed",
        keys: &[("account", "account"), ("base", "base"), ("seed", "seed"), ("owner", "owner")],
    },
    NodeMapping {
        node_type: "transferWithSeed",
        instruction_type: "TransferWithSeed",
        keys: &[
            ("source", "source"),
            ("sourceBase", "source_base"),
            ("destination", "destination"),
            ("lamports", "lamports"),
            ("sourceSeed", "from_seed"),
            ("sourceOwner", "from_owner"),
        ],
    },
    NodeMapping { node_type: "upgradeNonce", instruction_type: "UpgradeNonceAccount", keys: &[("nonceAccount", "nonce_account")] },
    NodeMapping {
        node_type: "createAccountAllowPrefund",
        instruction_type: "CreateAccountAllowPrefund",
        keys: &[("newAccount", "new_account"), ("source", "source"), ("lamports", "lamports"), ("space", "space"), ("owner", "owner")],
    },
];

/// The mismatches between a decoded System row and the node's `parsed`
/// value for the same instruction. Empty when they agree.
///
/// Every key of the node's `info` must be in the row, under its mapped
/// name, with an equal value. The row may hold only two things the node
/// does not print: the account passed for a seed's base (`base_account`),
/// and the `source` / `lamports` of an unfunded `CreateAccountAllowPrefund`.
fn node_mismatches(ix: &DeepAnaInstruction, result: &DecodeResult, parsed: &Value) -> Vec<String> {
    let mut wrong = Vec::new();
    let node_type = parsed["type"].as_str().unwrap_or_default();
    let Some(mapping) = NODE_MAPPINGS.iter().find(|m| m.node_type == node_type) else {
        return vec![format!("the node parsed an unknown type {node_type:?}")];
    };
    if result.instruction_type != mapping.instruction_type {
        wrong.push(format!("type {} for the node's {node_type}", result.instruction_type));
    }
    let info = parsed["info"].as_object().cloned().unwrap_or_default();
    let decoded = result.decoded_data.as_object().cloned().unwrap_or_default();
    let mut explained: BTreeSet<&str> = BTreeSet::new();
    for (node_key, value) in &info {
        match mapping.keys.iter().find(|(from, _)| from == node_key) {
            None => wrong.push(format!("the node's {node_key} has no mapping")),
            Some((_, ours)) => {
                explained.insert(ours);
                if decoded.get(*ours) != Some(value) {
                    wrong.push(format!("{ours} = {:?}, the node's {node_key} = {value}", decoded.get(*ours)));
                }
            }
        }
    }
    for (name, value) in &decoded {
        if explained.contains(name.as_str()) {
            continue;
        }
        let expected = match (mapping.instruction_type, name.as_str()) {
            ("CreateAccountWithSeed", "base_account") => ix.accounts.get(2).map_or(Value::Null, |a| json!(a)),
            ("AllocateWithSeed" | "AssignWithSeed", "base_account") => ix.accounts.get(1).map_or(Value::Null, |a| json!(a)),
            ("CreateAccountAllowPrefund", "source") => ix.accounts.get(1).map_or(Value::Null, |a| json!(a)),
            ("CreateAccountAllowPrefund", "lamports") => json!(0),
            _ => {
                wrong.push(format!("{name} = {value} is not in the node's output"));
                continue;
            }
        };
        if *value != expected {
            wrong.push(format!("{name} = {value}, expected {expected}"));
        }
    }
    wrong
}

// ---------------------------------------------------------------------------
// Well-formedness
// ---------------------------------------------------------------------------

/// The account roles of each System instruction, by position, and how many
/// of them may be absent (`null`) from the end.
fn system_roles(instruction_type: &str, lamports: Option<u64>) -> (&'static [&'static str], usize) {
    match instruction_type {
        "CreateAccount" => (&["source", "new_account"], 0),
        "Assign" | "Allocate" => (&["account"], 0),
        "Transfer" => (&["source", "destination"], 0),
        "CreateAccountWithSeed" => (&["source", "new_account", "base_account"], 1),
        "AdvanceNonceAccount" => (&["nonce_account", "recent_blockhashes_sysvar", "nonce_authority"], 1),
        "WithdrawNonceAccount" => {
            (&["nonce_account", "destination", "recent_blockhashes_sysvar", "rent_sysvar", "nonce_authority"], 1)
        }
        "InitializeNonceAccount" => (&["nonce_account", "recent_blockhashes_sysvar", "rent_sysvar"], 0),
        "AuthorizeNonceAccount" => (&["nonce_account", "nonce_authority"], 1),
        "AllocateWithSeed" | "AssignWithSeed" => (&["account", "base_account"], 1),
        "TransferWithSeed" => (&["source", "source_base", "destination"], 0),
        "UpgradeNonceAccount" => (&["nonce_account"], 0),
        "CreateAccountAllowPrefund" => (&["new_account", "source"], usize::from(lamports == Some(0))),
        other => panic!("not a System instruction type: {other}"),
    }
}

/// Fields that hold a pubkey read from the data, and the integer fields.
const PUBKEY_FIELDS: [&str; 4] = ["owner", "base", "authorized", "from_owner"];
const INTEGER_FIELDS: [&str; 2] = ["lamports", "space"];
const STRING_FIELDS: [&str; 2] = ["seed", "from_seed"];

fn is_pubkey(value: &Value) -> bool {
    value.as_str().is_some_and(|text| {
        bs58::decode(text).into_vec().is_ok_and(|bytes| bytes.len() == 32)
            && Pubkey::from_str(text).is_ok_and(|key| key.to_string() == text)
    })
}

/// Everything malformed about a decoded row; empty when it is well formed.
///
/// A well-formed row has a known `instruction_type`; a flat JSON object with
/// snake_case keys; every integer a non-negative JSON integer (never a
/// string, never a float); every key a canonical base58 32-byte pubkey;
/// every role equal to the account at its position; `null` only for a role
/// that may be absent; no token transfer; and survives being written as the
/// JSON text Parquet stores, digit for digit.
fn malformations(ix: &DeepAnaInstruction, result: &DecodeResult) -> Vec<String> {
    let mut wrong = Vec::new();
    let Some(object) = result.decoded_data.as_object() else {
        return vec![format!("decoded_data is not an object: {}", result.decoded_data)];
    };
    for (name, value) in object {
        if name.is_empty() || !name.chars().all(|c| c.is_ascii_lowercase() || c == '_') {
            wrong.push(format!("key {name:?} is not snake_case"));
        }
        if value.is_object() || value.is_f64() || value.is_boolean() {
            wrong.push(format!("{name} = {value} is nested, a float or a boolean"));
        }
    }
    if result.token_transfer.is_some() {
        wrong.push("a native instruction produced a token transfer row".to_owned());
    }

    let mut expected_keys: BTreeSet<&str> = BTreeSet::new();
    if is_memo(&ix.program_id) {
        if result.instruction_type != "Memo" {
            wrong.push(format!("memo typed {}", result.instruction_type));
        }
        expected_keys.extend(["memo", "signers"]);
        let data = ix.data_bytes().unwrap_or_default();
        match object.get("memo").and_then(Value::as_str) {
            None => wrong.push("memo is not a string".to_owned()),
            Some(memo) if memo.as_bytes() != data => wrong.push(format!("memo {memo:?} is not the instruction's bytes")),
            Some(_) => {}
        }
        if object.get("signers") != Some(&json!(ix.accounts)) {
            wrong.push(format!("signers {:?} are not the instruction's accounts", object.get("signers")));
        }
    } else {
        let lamports = object.get("lamports").and_then(Value::as_u64);
        let (roles, optional) = system_roles(&result.instruction_type, lamports);
        for (at, role) in roles.iter().enumerate() {
            expected_keys.insert(role);
            let may_be_absent = at >= roles.len() - optional;
            match (object.get(*role), ix.accounts.get(at)) {
                (Some(Value::String(key)), Some(account)) if key == account => {
                    if !is_pubkey(&object[*role]) {
                        wrong.push(format!("{role} = {key} is not a pubkey"));
                    }
                }
                (Some(Value::Null), None) if may_be_absent => {}
                (value, account) => wrong.push(format!("{role} = {value:?}, account {at} is {account:?}")),
            }
        }
        match sdk_view(&ix.data_bytes().unwrap_or_default()) {
            None => wrong.push("decoded data the runtime rejects".to_owned()),
            Some((_, fields)) => expected_keys.extend(fields.as_object().unwrap().keys().map(|k| leak(k))),
        }
        for (name, value) in object {
            let name = name.as_str();
            if INTEGER_FIELDS.contains(&name) && !value.is_u64() {
                wrong.push(format!("{name} = {value} is not a JSON integer within u64"));
            }
            if PUBKEY_FIELDS.contains(&name) && !is_pubkey(value) {
                wrong.push(format!("{name} = {value} is not a pubkey"));
            }
            if STRING_FIELDS.contains(&name) && !value.is_string() {
                wrong.push(format!("{name} = {value} is not a string"));
            }
        }
    }
    let keys: BTreeSet<&str> = object.keys().map(String::as_str).collect();
    if keys != expected_keys {
        wrong.push(format!("keys {keys:?}, expected {expected_keys:?}"));
    }

    // As stored: the JSON text reads back to the same value, and a u64 is
    // written as bare digits (a quoted or exponent form would not be).
    let stored = result.decoded_data_json();
    if serde_json::from_str::<Value>(&stored).ok().as_ref() != Some(&result.decoded_data) {
        wrong.push(format!("stored text does not read back: {stored}"));
    }
    for field in INTEGER_FIELDS {
        if let Some(n) = object.get(field).and_then(Value::as_u64)
            && !stored.contains(&format!("\"{field}\":{n}"))
        {
            wrong.push(format!("{field} is not stored as the integer {n}: {stored}"));
        }
    }
    wrong
}

/// A `'static` copy of a key name, for the expected-key sets (test only).
fn leak(text: &str) -> &'static str {
    Box::leak(text.to_owned().into_boxed_str())
}

/// Decodes `ix` the way the pipeline does, through the default registry.
fn decode(registry: &DecoderRegistry, ix: &DeepAnaInstruction) -> Result<Option<DecodeResult>, String> {
    registry.decode(ix, &ix.accounts).map_err(|err| err.to_string())
}

/// Every way a decoded row disagrees with the chain: with the runtime's
/// reading, with the node's, with its own bytes, or by being malformed.
fn disagreements(ix: &DeepAnaInstruction, result: &DecodeResult) -> Vec<String> {
    let mut wrong = malformations(ix, result);
    let data = ix.data_bytes().expect("row data is base58");
    if is_memo(&ix.program_id) {
        // The node returns the memo as a bare string.
        match node_view(ix) {
            Some(Value::String(text)) if result.decoded_data["memo"] == text.as_str() => {}
            other => wrong.push(format!("memo {} but the node parsed {other:?}", result.decoded_data["memo"])),
        }
        return wrong;
    }

    // The runtime's reading: same type, same fields, same values.
    match sdk_view(&data) {
        None => wrong.push("the runtime rejects this data".to_owned()),
        Some((instruction_type, fields)) => {
            if result.instruction_type != instruction_type {
                wrong.push(format!("type {} but the runtime reads {instruction_type}", result.instruction_type));
            }
            for (name, value) in fields.as_object().unwrap() {
                if result.decoded_data.get(name) != Some(value) {
                    wrong.push(format!("{name} = {:?} but the runtime reads {value}", result.decoded_data.get(name)));
                }
            }
            // And back: the JSON alone re-encodes to the instruction's bytes.
            if wrong.is_empty() {
                let encoded = bincode::serialize(&rebuild(&result.instruction_type, &result.decoded_data)).unwrap();
                if !data.starts_with(&encoded) {
                    wrong.push(format!("re-encodes to {encoded:?}, the chain has {data:?}"));
                }
            }
        }
    }

    // The node's reading, when the node parses the instruction at all (it
    // wants every optional account present).
    if let Some(parsed) = node_view(ix) {
        wrong.extend(node_mismatches(ix, result, &parsed));
    }
    wrong
}

// ---------------------------------------------------------------------------
// Real devnet instructions
// ---------------------------------------------------------------------------

#[derive(Default)]
struct Measured {
    rows: usize,
    decoded: usize,
    errors: usize,
    unclaimed: usize,
    /// Rows whose decoded values differ from the chain's, with why.
    mismatched: Vec<String>,
    /// Rows the node itself parsed, so the comparison had a second witness.
    node_checked: usize,
}

fn print_measurements(title: &str, by_type: &BTreeMap<String, Measured>) {
    println!("\n{title}");
    println!("{:<34} {:>6} {:>8} {:>7} {:>10} {:>11} {:>12}", "instruction", "rows", "decoded", "errors", "unclaimed", "mismatched", "node-checked");
    for (name, m) in by_type {
        println!(
            "{name:<34} {:>6} {:>8} {:>7} {:>10} {:>11} {:>12}",
            m.rows,
            m.decoded,
            m.errors,
            m.unclaimed,
            m.mismatched.len(),
            m.node_checked
        );
    }
}

/// The measurement the feature stands on: every real System and Memo
/// instruction of the devnet capture decodes, and every decoded value is
/// the on-chain value.
#[test]
fn real_devnet_instructions_decode_to_their_on_chain_values_measured() {
    let fixture = fixture();
    let registry = DecoderRegistry::with_defaults();
    let mut by_type: BTreeMap<String, Measured> = BTreeMap::new();
    let mut lamports_moved: u128 = 0;

    for ix in &fixture.instructions {
        let program = if is_memo(&ix.program_id) { "memo" } else { "system" };
        match decode(&registry, ix) {
            Ok(Some(result)) => {
                let m = by_type.entry(format!("{program}/{}", result.instruction_type)).or_default();
                m.rows += 1;
                m.decoded += 1;
                m.node_checked += usize::from(node_view(ix).is_some());
                let wrong = disagreements(ix, &result);
                if !wrong.is_empty() {
                    m.mismatched.push(format!("{} #{}: {}", ix.tx_signature, ix.instruction_index, wrong.join("; ")));
                }
                if result.instruction_type == "Transfer" {
                    lamports_moved += u128::from(result.decoded_data["lamports"].as_u64().unwrap());
                }
            }
            Ok(None) => {
                let m = by_type.entry(format!("{program}/(unclaimed)")).or_default();
                m.rows += 1;
                m.unclaimed += 1;
            }
            Err(err) => {
                let m = by_type.entry(format!("{program}/(error)")).or_default();
                m.rows += 1;
                m.errors += 1;
                m.mismatched.push(format!("{} #{}: {err}", ix.tx_signature, ix.instruction_index));
            }
        }
    }

    print_measurements(
        &format!(
            "{}: {} System and Memo instructions of slots {}..={}",
            fixture.chain,
            fixture.instructions.len(),
            fixture.first_slot,
            fixture.last_slot
        ),
        &by_type,
    );
    let total = |f: fn(&Measured) -> usize| by_type.values().map(f).sum::<usize>();
    let (rows, decoded, errors, unclaimed) = (total(|m| m.rows), total(|m| m.decoded), total(|m| m.errors), total(|m| m.unclaimed));
    let mismatched: Vec<&String> = by_type.values().flat_map(|m| &m.mismatched).collect();
    let node_checked = total(|m| m.node_checked);
    println!(
        "decoded {decoded}/{rows} ({:.2}%), {errors} errors, {unclaimed} unclaimed, {} values differing from the chain, \
         {node_checked} cross-checked against the node's jsonParsed, {lamports_moved} lamports in plain transfers",
        100.0 * decoded as f64 / rows as f64,
        mismatched.len()
    );

    assert_eq!(rows, fixture.instructions.len());
    assert!(mismatched.is_empty(), "decoded values differ from the chain:\n{}", mismatched.iter().map(|s| s.as_str()).collect::<Vec<_>>().join("\n"));
    assert_eq!((decoded, errors, unclaimed), (rows, 0, 0), "every real instruction decodes");
    assert_eq!(node_checked, rows, "the node parses every one of these instructions too");

    // The capture exercises both decoders, and SOL transfers in particular.
    assert!(by_type.get("system/Transfer").is_some_and(|m| m.decoded > 0));
    assert!(by_type.keys().any(|k| k.starts_with("memo/")));
    assert!(lamports_moved > 0);

    // The registry's counters saw the same thing.
    let metrics = registry.metrics();
    let system = metrics.decoder("system").unwrap();
    let memo = metrics.decoder("memo").unwrap();
    let memo_v1 = metrics.decoder("memo_v1").unwrap();
    assert_eq!(system.decoded + memo.decoded + memo_v1.decoded, rows as u64);
    assert_eq!(system.errors + memo.errors + memo_v1.errors, 0);
    assert_eq!(metrics.snapshot().token_transfers_produced, 0, "SOL transfers are not token transfers");
}

/// Memo v2 logs the memo it accepted. For every memo instruction of a
/// transaction that succeeded, the decoded text is the text the program
/// logged on chain.
#[test]
fn real_devnet_memos_equal_what_the_memo_program_logged() {
    let fixture = fixture();
    let registry = DecoderRegistry::with_defaults();
    let transactions: HashMap<&str, &FixtureTransaction> =
        fixture.transactions.iter().map(|tx| (tx.tx_signature.as_str(), tx)).collect();
    let mut checked = 0;
    for ix in fixture.instructions.iter().filter(|ix| is_memo(&ix.program_id)) {
        let result = decode(&registry, ix).unwrap().expect("memo decodes");
        let memo = result.decoded_data["memo"].as_str().unwrap();
        let tx = transactions.get(ix.tx_signature.as_str()).unwrap_or_else(|| panic!("no transaction for {}", ix.tx_signature));
        if tx.status != "success" {
            continue;
        }
        // The program prints the memo with Rust's `{:?}`.
        let logged = format!("Program log: Memo (len {}): {memo:?}", memo.len());
        assert!(tx.log_messages.contains(&logged), "{logged} is not in the logs of {}: {:#?}", ix.tx_signature, tx.log_messages);
        for signer in result.decoded_data["signers"].as_array().unwrap() {
            let signed = format!("Program log: Signed by {}", signer.as_str().unwrap());
            assert!(tx.log_messages.contains(&signed), "{signed} is not in the logs of {}", ix.tx_signature);
        }
        checked += 1;
    }
    println!("{checked} memos equal the text the memo program logged");
    assert!(checked > 0, "the capture has successful memo transactions");
}

/// A row's identity: signature, instruction index, inner instruction index.
type RowKey = (String, u32, Option<u32>);
/// A row's `instruction_type` and `decoded_data` columns as stored.
type StoredDecoding = (Option<String>, Option<String>);

/// The decoded rows as the pipeline stores them: written by `ParquetWriter`,
/// read back from the file, and still the on-chain values.
///
/// Set `PRISM_DECODED_FIXTURE_DIR` to keep the files, e.g. to serve them
/// with LENS (`LENS_DATA_DIR`).
#[test]
fn real_devnet_rows_keep_their_values_through_parquet() {
    let fixture = fixture();
    let registry = DecoderRegistry::with_defaults();
    let mut rows = fixture.instructions;
    for ix in &mut rows {
        let result = decode(&registry, ix).unwrap().expect("decodes");
        ix.instruction_type = Some(result.instruction_type);
        ix.decoded_data = Some(result.decoded_data);
    }

    let keep = std::env::var_os("PRISM_DECODED_FIXTURE_DIR").map(PathBuf::from);
    let dir = keep.clone().unwrap_or_else(|| std::env::temp_dir().join(format!("prism-decoder-onchain-{}", std::process::id())));
    let _ = fs::remove_dir_all(dir.join("solana"));
    let mut writer = ParquetWriter::new(&dir);
    let mut by_slot: BTreeMap<u64, Vec<DeepAnaInstruction>> = BTreeMap::new();
    for ix in &rows {
        by_slot.entry(ix.slot).or_default().push(ix.clone());
    }
    for (slot, instructions) in &by_slot {
        let slot_row = DeepAnaSlot {
            slot: *slot,
            blockhash: "fixture".into(),
            parent_slot: slot - 1,
            // 2026-11-26, the day of the capture.
            block_time: Some(1_795_688_021),
            block_height: None,
            transaction_count: 0,
            leader: None,
        };
        writer.append(&slot_row, &[], instructions, &[]).unwrap();
    }
    let flushed = writer.flush().unwrap();
    assert_eq!(flushed.instructions_written, rows.len() as u64);

    // Read the instruction file back with the Parquet reader, not PRISM's.
    let mut stored: HashMap<RowKey, StoredDecoding> = HashMap::new();
    let mut files = Vec::new();
    let mut pending = vec![dir.join("solana").join("instructions")];
    while let Some(path) = pending.pop() {
        for entry in fs::read_dir(&path).unwrap() {
            let entry = entry.unwrap().path();
            if entry.is_dir() {
                pending.push(entry);
            } else if entry.extension().is_some_and(|e| e == "parquet") {
                files.push(entry);
            }
        }
    }
    assert!(!files.is_empty());
    for file in &files {
        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(file).unwrap()).unwrap().build().unwrap();
        for batch in reader {
            let batch = batch.unwrap();
            let text = |name: &str| batch.column_by_name(name).unwrap().as_any().downcast_ref::<StringArray>().unwrap().clone();
            let u32s = |name: &str| batch.column_by_name(name).unwrap().as_any().downcast_ref::<arrow::array::UInt32Array>().unwrap().clone();
            let (signature, index, inner) = (text("tx_signature"), u32s("instruction_index"), u32s("inner_instruction_index"));
            let (instruction_type, decoded) = (text("instruction_type"), text("decoded_data"));
            for i in 0..batch.num_rows() {
                let opt = |a: &StringArray| (!a.is_null(i)).then(|| a.value(i).to_owned());
                stored.insert(
                    (signature.value(i).to_owned(), index.value(i), (!inner.is_null(i)).then(|| inner.value(i))),
                    (opt(&instruction_type), opt(&decoded)),
                );
            }
        }
    }
    assert_eq!(stored.len(), rows.len());

    for ix in &rows {
        let (instruction_type, decoded_json) = &stored[&(ix.tx_signature.clone(), ix.instruction_index, ix.inner_instruction_index)];
        let result = DecodeResult {
            instruction_type: instruction_type.clone().expect("instruction_type is stored"),
            decoded_data: serde_json::from_str(decoded_json.as_deref().expect("decoded_data is stored")).unwrap(),
            token_transfer: None,
        };
        let wrong = disagreements(ix, &result);
        assert!(wrong.is_empty(), "{} #{} read back from Parquet: {wrong:?}", ix.tx_signature, ix.instruction_index);
    }
    assert!(!dir.join("solana").join("token_transfers").exists(), "no token transfer file for native instructions");
    if keep.is_none() {
        let _ = fs::remove_dir_all(&dir);
    }
}

// ---------------------------------------------------------------------------
// Every variant, built by the SDK
// ---------------------------------------------------------------------------

/// Amounts at the edges: zero, typical, just past what a double holds
/// exactly (2^53 + 1), and the largest `u64`.
const AMOUNTS: [u64; 6] = [0, 1, 5_000, 2_039_280, 9_007_199_254_740_993, u64::MAX];
/// Seeds: empty, ASCII, multi-byte UTF-8, and the 32-byte maximum.
const SEEDS: [&str; 4] = ["", "vault", "séed-☀", "0123456789abcdef0123456789abcdef"];

/// One of every System instruction the SDK can build, for one amount and
/// seed.
fn sdk_instructions(amount: u64, seed: &str) -> Vec<solana_sdk::instruction::Instruction> {
    let (from, to, base, owner, nonce, authority) = (key(1), key(2), key(3), key(9), key(5), key(6));
    let mut built = vec![
        system_instruction::create_account(&from, &to, amount, amount / 3, &owner),
        system_instruction::assign(&to, &owner),
        system_instruction::transfer(&from, &to, amount),
        system_instruction::create_account_with_seed(&from, &to, &base, seed, amount, amount / 7, &owner),
        // base == from: the base account is not passed a second time.
        system_instruction::create_account_with_seed(&from, &to, &from, seed, amount, 0, &owner),
        system_instruction::advance_nonce_account(&nonce, &authority),
        system_instruction::withdraw_nonce_account(&nonce, &authority, &to, amount),
        system_instruction::authorize_nonce_account(&nonce, &authority, &key(7)),
        system_instruction::allocate(&to, amount),
        system_instruction::allocate_with_seed(&to, &base, seed, amount, &owner),
        system_instruction::assign_with_seed(&to, &base, seed, &owner),
        system_instruction::transfer_with_seed(&from, &base, seed.to_owned(), &owner, &to, amount),
        system_instruction::upgrade_nonce_account(nonce),
        system_instruction::create_account_allow_prefund(&to, (amount > 0).then_some((&from, amount)), amount / 5, &owner),
    ];
    // CreateAccount + InitializeNonceAccount, plain and seeded.
    built.extend(system_instruction::create_nonce_account(&from, &nonce, &authority, amount));
    built.extend(system_instruction::create_nonce_account_with_seed(&from, &nonce, &base, seed, &authority, amount));
    built
}

#[test]
fn every_sdk_built_system_instruction_decodes_to_the_values_it_was_built_with_measured() {
    let registry = DecoderRegistry::with_defaults();
    let mut by_type: BTreeMap<String, Measured> = BTreeMap::new();
    for amount in AMOUNTS {
        for seed in SEEDS {
            for built in sdk_instructions(amount, seed) {
                let ix = row_of(&built);
                let result = decode(&registry, &ix)
                    .unwrap_or_else(|err| panic!("{built:?}: {err}"))
                    .unwrap_or_else(|| panic!("{built:?}: not claimed"));
                let m = by_type.entry(format!("system/{}", result.instruction_type)).or_default();
                m.rows += 1;
                m.decoded += 1;
                m.node_checked += usize::from(node_view(&ix).is_some());
                let wrong = disagreements(&ix, &result);
                if !wrong.is_empty() {
                    m.mismatched.push(format!("{built:?}: {}", wrong.join("; ")));
                }
            }
        }
    }
    print_measurements("SDK-built System instructions, at the edges of every value", &by_type);

    let names: Vec<&str> = by_type.keys().map(|k| k.trim_start_matches("system/")).collect();
    let mut expected: Vec<&str> = NODE_MAPPINGS.iter().map(|m| m.instruction_type).collect();
    expected.sort_unstable();
    assert_eq!(names, expected, "all 14 variants of the SDK's SystemInstruction were built and decoded");
    for (name, m) in &by_type {
        assert!(m.mismatched.is_empty(), "{name}:\n{}", m.mismatched.join("\n"));
        assert_eq!(m.node_checked, m.rows, "{name}: the node parses every SDK-built instruction");
    }
    assert_eq!(registry.metrics().decoder("system").unwrap().errors, 0);
}

/// The decoder's tag numbering is the SDK enum's: variant `n` of
/// `SystemInstruction` is tag `n` on the wire.
#[test]
fn tags_are_the_sdk_enum_discriminants() {
    use SystemInstruction as S;
    let k = key(9);
    let variants = [
        (S::CreateAccount { lamports: 1, space: 2, owner: k }, "CreateAccount"),
        (S::Assign { owner: k }, "Assign"),
        (S::Transfer { lamports: 1 }, "Transfer"),
        (S::CreateAccountWithSeed { base: k, seed: "s".into(), lamports: 1, space: 2, owner: k }, "CreateAccountWithSeed"),
        (S::AdvanceNonceAccount, "AdvanceNonceAccount"),
        (S::WithdrawNonceAccount(1), "WithdrawNonceAccount"),
        (S::InitializeNonceAccount(k), "InitializeNonceAccount"),
        (S::AuthorizeNonceAccount(k), "AuthorizeNonceAccount"),
        (S::Allocate { space: 2 }, "Allocate"),
        (S::AllocateWithSeed { base: k, seed: "s".into(), space: 2, owner: k }, "AllocateWithSeed"),
        (S::AssignWithSeed { base: k, seed: "s".into(), owner: k }, "AssignWithSeed"),
        (S::TransferWithSeed { lamports: 1, from_seed: "s".into(), from_owner: k }, "TransferWithSeed"),
        (S::UpgradeNonceAccount, "UpgradeNonceAccount"),
        (S::CreateAccountAllowPrefund { lamports: 1, space: 2, owner: k }, "CreateAccountAllowPrefund"),
    ];
    let accounts: Vec<String> = (1..=5).map(|n| key(n).to_string()).collect();
    for (tag, (variant, name)) in variants.iter().enumerate() {
        let data = bincode::serialize(variant).unwrap();
        assert_eq!(data[..4], (tag as u32).to_le_bytes(), "{name}");
        let ix = row(SYSTEM_PROGRAM_ID, accounts.clone(), &data);
        assert!(SystemDecoder::new().can_decode(SYSTEM_PROGRAM_ID, &data), "{name}");
        let result = SystemDecoder::new().decode(&ix, &ix.accounts).unwrap();
        assert_eq!(result.instruction_type, *name);
        assert_eq!(rebuild(&result.instruction_type, &result.decoded_data), *variant);
    }
    // One past the last variant: the SDK has no such instruction, the
    // decoder claims none.
    let data = (variants.len() as u32).to_le_bytes();
    assert!(bincode::deserialize::<SystemInstruction>(&data).is_err());
    assert!(!SystemDecoder::new().can_decode(SYSTEM_PROGRAM_ID, &data));
}

// ---------------------------------------------------------------------------
// Never a malformed value, never a panic
// ---------------------------------------------------------------------------

/// Decodes `ix` with the System decoder and holds it to the runtime: it
/// decodes exactly the data the runtime's deserializer accepts (given the
/// accounts the instruction needs), and what it decodes is the runtime's
/// reading, well formed. Returns whether it decoded.
fn assert_agrees_with_the_runtime(ix: &DeepAnaInstruction) -> bool {
    let data = ix.data_bytes().unwrap();
    let decoder = SystemDecoder::new();
    let runtime = sdk_view(&data);
    assert_eq!(decoder.can_decode(&ix.program_id, &data), data.len() >= 4 && u32::from_le_bytes(data[..4].try_into().unwrap()) <= 13);
    match (decoder.decode(ix, &ix.accounts), runtime) {
        (Ok(result), Some(_)) => {
            let wrong = disagreements(ix, &result);
            assert!(wrong.is_empty(), "{data:?} with {} accounts: {wrong:?}", ix.accounts.len());
            true
        }
        (Ok(result), None) => panic!("decoded {data:?}, which the runtime rejects, to {result:?}"),
        (Err(err), Some((instruction_type, fields))) => {
            // The only reason to refuse data the runtime can read: too few accounts.
            let lamports = fields.get("lamports").and_then(Value::as_u64);
            let (roles, optional) = system_roles(instruction_type, lamports);
            assert!(ix.accounts.len() < roles.len() - optional, "refused readable {instruction_type} {data:?}: {err}");
            false
        }
        (Err(_), None) => false,
    }
}

/// Real instructions, damaged: cut short at every length, bytes flipped,
/// accounts dropped. The decoder never panics and never returns a value the
/// runtime would not have read from the same bytes.
#[test]
fn damaged_real_instructions_never_decode_to_malformed_values_measured() {
    let fixture = fixture();
    let mut rng = XorShift(0x9E37_79B9_7F4A_7C15);
    let (mut tried, mut decoded) = (0u64, 0u64);
    let mut seen: BTreeSet<Vec<u8>> = BTreeSet::new();
    for real in fixture.instructions.iter().filter(|ix| ix.program_id == SYSTEM_PROGRAM_ID) {
        let data = real.data_bytes().unwrap();
        // The capture repeats the same few payload shapes; damage each once.
        if !seen.insert(data.clone()) || seen.len() > 400 {
            continue;
        }
        let mut variants: Vec<(Vec<u8>, usize)> = Vec::new();
        for len in 0..=data.len() {
            variants.push((data[..len].to_vec(), real.accounts.len()));
        }
        for at in 0..data.len() {
            let mut flipped = data.clone();
            flipped[at] ^= 1 << rng.below(8);
            variants.push((flipped, real.accounts.len()));
            let mut replaced = data.clone();
            replaced[at] = rng.next() as u8;
            variants.push((replaced, real.accounts.len()));
        }
        for n_accounts in 0..real.accounts.len() {
            variants.push((data.clone(), n_accounts));
        }
        let mut extended = data.clone();
        extended.extend(rng.bytes(40));
        variants.push((extended, real.accounts.len()));

        for (bytes, n_accounts) in variants {
            let ix = row(SYSTEM_PROGRAM_ID, real.accounts[..n_accounts].to_vec(), &bytes);
            tried += 1;
            decoded += u64::from(assert_agrees_with_the_runtime(&ix));
        }
    }
    println!("{tried} damaged System instructions: {decoded} still decodable and equal to the runtime's reading, {} refused, 0 malformed", tried - decoded);
    assert!(tried > 1_000 && decoded > 0 && decoded < tried);
}

/// Random data behind every tag: the decoder and the runtime's deserializer
/// accept the same inputs and read the same values from them.
#[test]
fn random_system_data_decodes_exactly_when_the_runtime_reads_it() {
    let mut rng = XorShift(0xD1B5_4A32_D192_ED03);
    let accounts: Vec<String> = (1..=6).map(|n| key(n).to_string()).collect();
    let (mut tried, mut decoded) = (0u64, 0u64);
    for round in 0..4_000 {
        let tag = (round % 16) as u32;
        let mut data = tag.to_le_bytes().to_vec();
        match rng.below(4) {
            // Raw noise.
            0 => {
                let len = rng.below(130);
                data.extend(rng.bytes(len));
            }
            // A plausible seeded body: key, short length, bytes, tail.
            1 => {
                data.extend(rng.bytes(32));
                let len = rng.below(40);
                data.extend((len as u64).to_le_bytes());
                data.extend(if rng.below(2) == 0 { vec![b'a'; len] } else { rng.bytes(len) });
                let tail = rng.below(60);
                data.extend(rng.bytes(tail));
            }
            // TransferWithSeed-shaped: amount, length, bytes, key.
            2 => {
                data.extend(rng.bytes(8));
                let len = rng.below(34);
                data.extend((len as u64).to_le_bytes());
                data.extend(if rng.below(2) == 0 { "é".repeat(len / 2).into_bytes() } else { rng.bytes(len) });
                let tail = rng.below(40);
                data.extend(rng.bytes(tail));
            }
            // A length that lies about the data.
            _ => {
                data.extend(rng.bytes(32));
                data.extend([u64::MAX, 1 << 40, 1 << 63, 33][rng.below(4)].to_le_bytes());
                let tail = rng.below(50);
                data.extend(rng.bytes(tail));
            }
        }
        let n_accounts = rng.below(accounts.len() + 1);
        let ix = row(SYSTEM_PROGRAM_ID, accounts[..n_accounts].to_vec(), &data);
        tried += 1;
        decoded += u64::from(assert_agrees_with_the_runtime(&ix));
    }
    assert!(decoded > 200 && decoded < tried, "{decoded} of {tried} decoded");
}

/// Memo data of every kind: valid text decodes to exactly its bytes, and
/// anything else is an error, in step with the node's parser.
#[test]
fn memo_data_decodes_exactly_when_it_is_utf8() {
    let fixture = fixture();
    let mut rng = XorShift(0x2545_F491_4F6C_DD1D);
    let mut samples: Vec<Vec<u8>> = vec![
        Vec::new(),
        b"gm".to_vec(),
        "gm ☀️ invoice #42 \"quoted\" \\ \n\t\u{0}".as_bytes().to_vec(),
        "\u{FFFD} replacement character sent on purpose".as_bytes().to_vec(),
        "𝔘𝔫𝔦𝔠𝔬𝔡𝔢 4-byte".as_bytes().to_vec(),
        vec![0xFF],
        vec![b'o', b'k', 0xC0],
        // A multi-byte character cut in half.
        "é".as_bytes()[..1].to_vec(),
        // An unpaired surrogate and an overlong encoding.
        vec![0xED, 0xA0, 0x80],
        vec![0xC0, 0xAF],
        vec![b'x'; 1_200],
    ];
    for real in fixture.instructions.iter().filter(|ix| is_memo(&ix.program_id)).take(50) {
        let data = real.data_bytes().unwrap();
        for len in 0..data.len() {
            samples.push(data[..len].to_vec());
        }
        let mut damaged = data.clone();
        if !damaged.is_empty() {
            let at = rng.below(damaged.len());
            damaged[at] = rng.next() as u8;
            samples.push(damaged);
        }
    }
    for len in 0..64 {
        samples.push(rng.bytes(len));
    }

    let (mut decoded, mut refused) = (0, 0);
    for data in &samples {
        for decoder in [MemoDecoder::v2(), MemoDecoder::v1()] {
            let ix = row(decoder.program_id(), vec![key(1).to_string()], data);
            assert!(decoder.can_decode(&ix.program_id, data));
            match (decoder.decode(&ix, &ix.accounts), std::str::from_utf8(data)) {
                (Ok(result), Ok(text)) => {
                    assert_eq!(result.decoded_data["memo"], text);
                    let wrong = disagreements(&ix, &result);
                    assert!(wrong.is_empty(), "{data:?}: {wrong:?}");
                    decoded += 1;
                }
                (Err(err), Err(_)) => {
                    assert!(err.to_string().contains("UTF-8"), "{err}");
                    assert_eq!(node_view(&ix), None, "the node does not parse it either");
                    refused += 1;
                }
                (ours, utf8) => panic!("{data:?}: decoder {ours:?}, UTF-8 {utf8:?}"),
            }
        }
    }
    assert!(decoded > 0 && refused > 0, "{decoded} decoded, {refused} refused");
}

/// Rows no block would hold: data that is not base58, a program id the
/// decoder was not built for, account lists of every length. Errors, never
/// panics.
#[test]
fn decoders_refuse_rows_that_are_not_theirs_without_panicking() {
    let registry = DecoderRegistry::with_defaults();
    let transfer = system_instruction::transfer(&key(1), &key(2), 7);
    let decoders: [&dyn Decoder; 3] = [&SystemDecoder::new(), &MemoDecoder::v2(), &MemoDecoder::v1()];

    // Not base58 (`0`, `O`, `I` and `l` are not in the alphabet).
    for program in [SYSTEM_PROGRAM_ID, MEMO_PROGRAM_ID, MEMO_V1_PROGRAM_ID] {
        let mut ix = row(program, vec![key(1).to_string(), key(2).to_string()], &transfer.data);
        ix.data_base58 = "0OIl not base58 ☀".into();
        assert!(registry.decode(&ix, &ix.accounts).is_err());
        for decoder in decoders {
            assert!(decoder.decode(&ix, &ix.accounts).is_err());
        }
    }

    // Each decoder claims only its own program id.
    let programs = [SYSTEM_PROGRAM_ID, MEMO_PROGRAM_ID, MEMO_V1_PROGRAM_ID, "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA", "", "not a program id"];
    for decoder in decoders {
        for program in programs {
            let ix = row(program, vec![key(1).to_string(), key(2).to_string()], &transfer.data);
            let own = program == decoder.program_id();
            assert_eq!(decoder.can_decode(program, &transfer.data), own, "{} on {program:?}", decoder.name());
            assert_eq!(decoder.decode(&ix, &ix.accounts).is_ok(), own, "{} on {program:?}", decoder.name());
        }
    }

    // Accounts that are not pubkeys at all are carried as they are, not
    // interpreted: the decoder does not invent or repair them.
    let odd = vec![String::new(), "☀".repeat(100)];
    let ix = row(SYSTEM_PROGRAM_ID, odd.clone(), &transfer.data);
    let result = SystemDecoder::new().decode(&ix, &[]).unwrap();
    assert_eq!(result.decoded_data, json!({ "lamports": 7, "source": odd[0], "destination": odd[1] }));

    // A defaulted row.
    let empty = DeepAnaInstruction::default();
    assert_eq!(registry.decode(&empty, &[]).unwrap(), None);
    for decoder in decoders {
        assert!(decoder.decode(&empty, &[]).is_err());
    }
}
