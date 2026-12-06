//! PRISM's `backfill` event, as FORGE reads it.
//!
//! The backfill announces each committed chunk of historical slots with one
//! `backfill` event (see PRISM's README). FORGE must keep reading the log
//! across such a line and must not treat it as new data: alerts are about
//! what the chain is doing now. The line below is byte for byte what
//! PRISM's change log writes (PRISM's `backfill_event_wire_format` test
//! pins the event part).

use forge::{EnvelopeRecord, EventRecord};

const BACKFILL_LINE: &str = r#"{"id":12,"emitted_at":1761040000,"chain":"solana-devnet","event":"backfill","from_slot":1000,"to_slot":1999,"rows":4321}"#;

#[test]
fn a_backfill_line_parses_as_an_unknown_event_and_is_ignored() {
    let record: EnvelopeRecord = serde_json::from_str(BACKFILL_LINE).expect("the line parses");
    assert_eq!(record.id, 12);
    assert_eq!(record.chain, "solana-devnet");
    assert_eq!(record.event, EventRecord::Unknown);
    // Nothing for the alert engine to act on: no slot, no files.
    assert_eq!(record.event.slot(), None);
    assert_eq!(record.event.kind(), "unknown");
}
