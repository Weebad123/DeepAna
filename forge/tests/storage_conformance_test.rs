//! The storage conformance suite: every registry and outbox behaviour,
//! written once against the traits ([`RegistryStore`], [`OutboxStore`]) and
//! run on both backends. `conformance!` turns each function into
//! `sqlite::<name>` and `postgres::<name>`.
//!
//! These were the SQLite registry and outbox tests; a behaviour that holds
//! on one backend and not the other fails here.

mod storage_support;

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Barrier};

use forge::outbox::{DELIVERY_ID_PREFIX, MAX_ERROR_LEN, MAX_LIST_LIMIT};
use forge::{
    AlertUpdate, DeliveryStatus, Enqueued, NewSavedQuery, OutboxDepth, ParamKind,
    ParamSpec, Recorded, RegistryStats, StorageBackend,
};
use storage_support::{Backend, SECRET, URL, delivery, new_alert, registry_error, status};

fn none() -> HashSet<String> {
    HashSet::new()
}

fn new_query(name: &str) -> NewSavedQuery {
    NewSavedQuery {
        name: name.into(),
        sql: "SELECT * FROM transfers WHERE mint = {{mint}} LIMIT {{limit}}".into(),
        params: vec![
            ParamSpec { name: "mint".into(), kind: ParamKind::String, required: true, default: None },
            ParamSpec { name: "limit".into(), kind: ParamKind::U64, required: false, default: Some("100".into()) },
        ],
    }
}

fn schema_version(b: &Backend) -> u32 {
    match b.kind() {
        StorageBackend::Sqlite => forge::MIGRATIONS.len() as u32,
        StorageBackend::Postgres => forge::postgres_registry::MIGRATIONS.len() as u32,
    }
}

conformance!(
    reopen_keeps_data_and_version,
    a_second_open_is_refused_while_the_first_is_alive,
    a_schema_from_a_newer_forge_is_refused,
    saved_query_round_trip_and_bind,
    saved_query_errors_map_to_400_404_409,
    list_queries_and_alerts_in_bytewise_name_order,
    alerts_get_uuid_ids_and_start_enabled_without_progress,
    alert_errors_map_to_400_404_409,
    update_alert_changes_only_given_fields_and_keeps_progress,
    deleting_an_alert_frees_its_name_and_cascades,
    advance_progress_only_moves_forward,
    re_enabling_clears_progress_but_a_repeated_enable_does_not,
    the_engine_target_only_rises_and_stats_count,
    enqueue_inserts_once_per_range,
    enqueue_validates,
    held_rows_wait_for_release,
    begin_attempt_records_before_returning_and_leases,
    begin_attempt_skips_busy_alerts_and_takes_the_oldest,
    outcomes_are_guarded_by_attempt,
    failures_retry_until_the_last_attempt,
    an_interrupted_last_attempt_is_failed_not_resent,
    requeue_only_failed_rows,
    last_error_never_holds_secrets_or_urls,
    ties_within_one_millisecond_keep_insertion_order,
    list_and_depth,
    fire_alert_advances_and_enqueues_together,
    a_refire_is_a_duplicate_and_changes_nothing,
    a_stale_fire_without_a_row_is_a_conflict_and_writes_nothing,
    a_fire_after_a_progress_reset_advances_and_reports_the_duplicate,
    a_rejected_fire_writes_nothing,
    concurrent_fires_of_one_range_insert_exactly_once,
    construction_is_checked,
    a_lease_is_held_by_one_holder_until_released_or_expired,
    a_lease_epoch_only_grows,
    instances_are_alive_while_they_heartbeat,
    fenced_writes_are_plain_writes_for_the_lease_holder,
);

// ---------------------------------------------------------------------------
// Opening
// ---------------------------------------------------------------------------

fn reopen_keeps_data_and_version(b: Backend) {
    let id = b.alert("a");
    b.registry.create_query(new_query("q")).unwrap();
    b.registry.advance_progress(&id, 7).unwrap();
    let b = b.reopen();
    assert_eq!(b.registry.schema_version().unwrap(), schema_version(&b));
    assert_eq!(b.registry.get_query("q").unwrap().params.len(), 2);
    assert_eq!(b.registry.get_alert(&id).unwrap().last_evaluated_slot, Some(7));
}

fn a_second_open_is_refused_while_the_first_is_alive(b: Backend) {
    // The one place the backends differ on purpose: SQLite is
    // single-instance, PostgreSQL takes any number.
    if b.kind() == StorageBackend::Postgres {
        let second = b.open_again().expect("several instances may share a PostgreSQL database");
        assert_ne!(second.instance_id(), b.registry.instance_id(), "each has its own identity");
        return;
    }
    let (code, message) = registry_error(b.open_again());
    assert_eq!(code, 409);
    assert!(message.contains("second FORGE"), "{message}");
}

fn a_schema_from_a_newer_forge_is_refused(b: Backend) {
    b.force_schema_version(99);
    assert_eq!(b.registry.schema_version().unwrap(), 99);
    let (code, message) = registry_error(b.try_reopen().map(drop));
    assert_eq!(code, 409);
    assert!(message.contains("newer"), "{message}");
}

// ---------------------------------------------------------------------------
// Saved queries
// ---------------------------------------------------------------------------

fn saved_query_round_trip_and_bind(b: Backend) {
    let created = b.registry.create_query(new_query("by-mint")).unwrap();
    assert_eq!(created.created_at, created.updated_at);
    let fetched = b.registry.get_query("by-mint").unwrap();
    assert_eq!(fetched, created);
    let supplied = HashMap::from([("mint".to_owned(), "So1".to_owned())]);
    assert_eq!(fetched.bind(&supplied).unwrap(), "SELECT * FROM transfers WHERE mint = 'So1' LIMIT 100");
}

fn saved_query_errors_map_to_400_404_409(b: Backend) {
    b.registry.create_query(new_query("q")).unwrap();
    let (code, message) = registry_error(b.registry.create_query(new_query("q")));
    assert_eq!((code, message.as_str()), (409, r#"conflict: a saved query named "q" already exists"#));
    assert_eq!(status(b.registry.get_query("missing")), 404);
    assert_eq!(status(b.registry.delete_query("missing")), 404);
    let mut bad = new_query("bad");
    bad.sql = "SELECT 1; DROP TABLE t".into();
    assert_eq!(status(b.registry.create_query(bad)), 400);
    assert_eq!(status(b.registry.get_query("bad")), 404, "a rejected create stores nothing");
}

fn list_queries_and_alerts_in_bytewise_name_order(b: Backend) {
    // Bytewise: uppercase before lowercase, '-' before digits before '_'.
    let names = ["b", "a", "c", "B", "Z", "a_1", "a-1", "a1"];
    for name in names {
        b.registry.create_query(new_query(name)).unwrap();
        b.alert(name);
    }
    let mut expected: Vec<&str> = names.to_vec();
    expected.sort_unstable();
    let queries: Vec<_> = b.registry.list_queries().unwrap().into_iter().map(|q| q.name).collect();
    let alerts: Vec<_> = b.registry.list_alerts().unwrap().into_iter().map(|a| a.name).collect();
    assert_eq!(queries, expected);
    assert_eq!(alerts, expected);
    b.registry.delete_query("b").unwrap();
    assert_eq!(b.registry.list_queries().unwrap().len(), names.len() - 1);
}

// ---------------------------------------------------------------------------
// Alerts
// ---------------------------------------------------------------------------

fn alerts_get_uuid_ids_and_start_enabled_without_progress(b: Backend) {
    let a = b.registry.create_alert(new_alert("a")).unwrap();
    let c = b.registry.create_alert(new_alert("c")).unwrap();
    assert_ne!(a.id, c.id);
    assert_eq!(uuid::Uuid::parse_str(&a.id).unwrap().get_version_num(), 4);
    assert!(a.enabled && !a.wait_for_final);
    assert_eq!(a.last_evaluated_slot, None);
    assert_eq!(b.registry.get_alert(&a.id).unwrap(), a);
    assert_eq!(b.registry.get_alert(&a.id).unwrap().secret, SECRET, "stored as given");
    assert_eq!(b.registry.list_alerts().unwrap(), vec![a, c]);
}

fn alert_errors_map_to_400_404_409(b: Backend) {
    let a = b.registry.create_alert(new_alert("a")).unwrap();
    b.registry.create_alert(new_alert("b")).unwrap();
    let (code, message) = registry_error(b.registry.create_alert(new_alert("a")));
    assert_eq!((code, message.as_str()), (409, r#"conflict: an alert named "a" already exists"#));
    assert_eq!(status(b.registry.get_alert("nope")), 404);
    assert_eq!(status(b.registry.delete_alert("nope")), 404);
    assert_eq!(status(b.registry.set_enabled("nope", true)), 404);
    assert_eq!(status(b.registry.update_alert("nope", AlertUpdate::default())), 404);
    let rename = AlertUpdate { name: Some("b".into()), ..AlertUpdate::default() };
    assert_eq!(status(b.registry.update_alert(&a.id, rename)), 409);
    let mut missing_from = new_alert("c");
    missing_from.sql = "SELECT * FROM t WHERE slot <= {{to_slot}}".into();
    let (code, message) = registry_error(b.registry.create_alert(missing_from));
    assert_eq!(code, 400);
    assert!(message.contains("from_slot"), "{message}");
    let mut creds = new_alert("c");
    creds.webhook_url = "https://user:pw@hooks.example.com".into();
    assert_eq!(status(b.registry.create_alert(creds)), 400);
}

fn update_alert_changes_only_given_fields_and_keeps_progress(b: Backend) {
    let a = b.registry.create_alert(new_alert("a")).unwrap();
    b.registry.advance_progress(&a.id, 42).unwrap();
    let updated = b
        .registry
        .update_alert(
            &a.id,
            AlertUpdate {
                webhook_url: Some("http://127.0.0.1:9000/hook".into()),
                wait_for_final: Some(true),
                ..AlertUpdate::default()
            },
        )
        .unwrap();
    assert_eq!(updated.webhook_url, "http://127.0.0.1:9000/hook");
    assert!(updated.wait_for_final);
    assert_eq!((updated.name.as_str(), updated.last_evaluated_slot), ("a", Some(42)));
    assert_eq!(b.registry.get_alert(&a.id).unwrap(), updated);
    let bad = AlertUpdate { name: Some("renamed".into()), sql: Some("SELECT 1".into()), ..AlertUpdate::default() };
    assert_eq!(status(b.registry.update_alert(&a.id, bad)), 400);
    assert_eq!(b.registry.get_alert(&a.id).unwrap(), updated, "an invalid update changes nothing");
}

fn deleting_an_alert_frees_its_name_and_cascades(b: Backend) {
    let outbox = b.outbox(3);
    let a = b.alert("a");
    let id = outbox.enqueue(&delivery(&a, 1, false), 0).unwrap().delivery_id().to_owned();
    b.registry.delete_alert(&a).unwrap();
    assert_eq!(status(b.registry.get_alert(&a)), 404);
    assert_eq!(status(outbox.get(&id)), 404, "its deliveries go with it");
    b.alert("a");
}

// ---------------------------------------------------------------------------
// Alert state
// ---------------------------------------------------------------------------

fn advance_progress_only_moves_forward(b: Backend) {
    let id = b.alert("a");
    b.registry.advance_progress(&id, 10).unwrap();
    b.registry.advance_progress(&id, 11).unwrap();
    for stale in [11, 10, 0] {
        let (code, message) = registry_error(b.registry.advance_progress(&id, stale));
        assert_eq!(code, 409, "{stale}");
        assert!(message.contains("already evaluated through slot 11"), "{message}");
    }
    assert_eq!(b.registry.get_alert(&id).unwrap().last_evaluated_slot, Some(11));
    assert_eq!(status(b.registry.advance_progress("nope", 1)), 404);
    assert_eq!(status(b.registry.advance_progress(&id, u64::MAX)), 400);
    assert_eq!(b.registry.advance_progress(&id, i64::MAX as u64).map(drop).ok(), Some(()));
}

fn re_enabling_clears_progress_but_a_repeated_enable_does_not(b: Backend) {
    let id = b.alert("a");
    b.registry.advance_progress(&id, 500).unwrap();
    assert_eq!(b.registry.set_enabled(&id, true).unwrap().last_evaluated_slot, Some(500));
    let disabled = b.registry.set_enabled(&id, false).unwrap();
    assert!(!disabled.enabled);
    assert_eq!(disabled.last_evaluated_slot, Some(500));
    let enabled = b.registry.set_enabled(&id, true).unwrap();
    assert!(enabled.enabled);
    assert_eq!(enabled.last_evaluated_slot, None);
    assert_eq!(enabled.next_range(9_000, 9_010), Some((9_000, 9_010)));
    b.registry.advance_progress(&id, 1).unwrap();
}

fn the_engine_target_only_rises_and_stats_count(b: Backend) {
    assert_eq!(b.registry.engine_target().unwrap(), None);
    b.registry.raise_engine_target(100).unwrap();
    b.registry.raise_engine_target(90).unwrap();
    assert_eq!(b.registry.engine_target().unwrap(), Some(100));
    b.registry.raise_engine_target(120).unwrap();
    assert_eq!(b.registry.engine_target().unwrap(), Some(120));
    assert_eq!(status(b.registry.raise_engine_target(u64::MAX)), 400);
    b.alert("a");
    b.registry.create_query(new_query("q")).unwrap();
    assert_eq!(
        b.registry.stats().unwrap(),
        RegistryStats { backend: b.kind(), schema_version: schema_version(&b), alerts: 1, saved_queries: 1 }
    );
    assert_eq!(b.registry.backend(), b.kind());
}

// ---------------------------------------------------------------------------
// Outbox
// ---------------------------------------------------------------------------

fn enqueue_inserts_once_per_range(b: Backend) {
    let outbox = b.outbox(3);
    let (a1, a2) = (b.alert("a1"), b.alert("a2"));
    let first = outbox.enqueue(&delivery(&a1, 10, false), 5).unwrap();
    let Enqueued::Inserted { delivery_id } = &first else { panic!("{first:?}") };
    assert!(delivery_id.starts_with(DELIVERY_ID_PREFIX) && delivery_id.len() == 36, "{delivery_id}");
    let again = outbox.enqueue(&delivery(&a1, 10, false), 6).unwrap();
    assert_eq!(again, Enqueued::Duplicate { delivery_id: delivery_id.clone() });
    assert!(matches!(outbox.enqueue(&delivery(&a2, 10, false), 6).unwrap(), Enqueued::Inserted { .. }));
    let row = outbox.get(delivery_id).unwrap();
    assert_eq!((row.status, row.attempts, row.next_attempt_at, row.created_at), (DeliveryStatus::Pending, 0, 5, 5));
    assert_eq!(outbox.backend(), b.kind());
}

fn enqueue_validates(b: Backend) {
    let outbox = b.outbox(3);
    let a1 = b.alert("a1");
    let mut bad = delivery(&a1, 1, false);
    bad.payload = "{not json".into();
    assert_eq!(status(outbox.enqueue(&bad, 0)), 400);
    assert_eq!(status(outbox.enqueue(&delivery("", 1, false), 0)), 400);
    assert_eq!(status(outbox.enqueue(&delivery(&a1, u64::MAX, false), 0)), 400);
    let mut far = delivery(&a1, 1, false);
    far.release_after_slot = Some(i64::MAX as u64 + 1);
    assert_eq!(status(outbox.enqueue(&far, 0)), 400);
    // The foreign key: a storage failure, as on SQLite.
    assert_eq!(status(outbox.enqueue(&delivery("nope", 1, false), 0)), 500);
    assert!(outbox.list(&a1, 10).unwrap().is_empty());
}

fn held_rows_wait_for_release(b: Backend) {
    let outbox = b.outbox(3);
    let a1 = b.alert("a1");
    let held = outbox.enqueue(&delivery(&a1, 10, true), 0).unwrap();
    outbox.enqueue(&delivery(&a1, 20, true), 0).unwrap();
    assert_eq!(outbox.get(held.delivery_id()).unwrap().status, DeliveryStatus::Held);
    assert_eq!(outbox.begin_attempt(i64::MAX, &none()).unwrap(), None, "held rows are never claimed");
    assert_eq!(outbox.release_up_to(9, 100).unwrap(), 0);
    assert_eq!(outbox.release_up_to(10, 100).unwrap(), 1);
    assert_eq!(outbox.release_up_to(10, 200).unwrap(), 0, "idempotent");
    let row = outbox.get(held.delivery_id()).unwrap();
    assert_eq!((row.status, row.next_attempt_at), (DeliveryStatus::Pending, 100));
    assert_eq!(outbox.release_up_to(1_000, 300).unwrap(), 1);
    assert_eq!(status(outbox.release_up_to(u64::MAX, 0)), 400);
}

fn begin_attempt_records_before_returning_and_leases(b: Backend) {
    let outbox = b.outbox(3);
    let a1 = b.alert("a1");
    let id = outbox.enqueue(&delivery(&a1, 1, false), 0).unwrap().delivery_id().to_owned();
    assert_eq!(outbox.begin_attempt(-1, &none()).unwrap(), None, "not yet due");
    let attempt = outbox.begin_attempt(10, &none()).unwrap().unwrap();
    assert_eq!((attempt.attempt, attempt.webhook_url.as_str(), attempt.secret.as_str()), (1, URL, SECRET));
    let row = outbox.get(&id).unwrap();
    assert_eq!((row.attempts, row.last_attempt_at, row.next_attempt_at), (1, Some(10), 10 + 60_000));
    assert_eq!(outbox.begin_attempt(10 + 59_999, &none()).unwrap(), None, "leased");
    assert_eq!(outbox.begin_attempt(10 + 60_000, &none()).unwrap().unwrap().attempt, 2);
}

fn begin_attempt_skips_busy_alerts_and_takes_the_oldest(b: Backend) {
    let outbox = b.outbox(3);
    let (a1, a2) = (b.alert("a1"), b.alert("a2"));
    outbox.enqueue(&delivery(&a1, 1, false), 5).unwrap();
    outbox.enqueue(&delivery(&a2, 1, false), 3).unwrap();
    outbox.enqueue(&delivery(&a1, 2, false), 1).unwrap();
    let first = outbox.begin_attempt(10, &none()).unwrap().unwrap();
    assert_eq!((first.alert_id.as_str(), first.to_slot), (a1.as_str(), 2));
    let second = outbox.begin_attempt(10, &HashSet::from([a1.clone()])).unwrap().unwrap();
    assert_eq!(second.alert_id, a2);
    assert_eq!(outbox.begin_attempt(10, &HashSet::from([a1, a2])).unwrap(), None);
}

fn outcomes_are_guarded_by_attempt(b: Backend) {
    let outbox = b.outbox(5);
    let a1 = b.alert("a1");
    let id = outbox.enqueue(&delivery(&a1, 1, false), 0).unwrap().delivery_id().to_owned();
    let first = outbox.begin_attempt(0, &none()).unwrap().unwrap();
    let second = outbox.begin_attempt(60_000, &none()).unwrap().unwrap();
    assert_eq!(outbox.record_success(&id, first.attempt, 200, 1).unwrap(), Recorded::Stale);
    assert_eq!(outbox.record_failure(&id, first.attempt, Some(500), "x", 9).unwrap(), Recorded::Stale);
    assert_eq!(outbox.get(&id).unwrap().last_status_code, None);
    assert_eq!(outbox.record_success(&id, second.attempt, 204, 70_000).unwrap(), Recorded::Delivered);
    let row = outbox.get(&id).unwrap();
    assert_eq!((row.status, row.delivered_at, row.last_status_code), (DeliveryStatus::Delivered, Some(70_000), Some(204)));
    assert_eq!(outbox.record_success(&id, second.attempt, 200, 1).unwrap(), Recorded::Stale);
    assert_eq!(outbox.record_failure(&id, second.attempt, None, "x", 1).unwrap(), Recorded::Stale);
    assert_eq!(outbox.get(&id).unwrap(), row, "terminal: nothing moves it");
}

fn failures_retry_until_the_last_attempt(b: Backend) {
    let outbox = b.outbox(2);
    let a1 = b.alert("a1");
    let id = outbox.enqueue(&delivery(&a1, 1, false), 0).unwrap().delivery_id().to_owned();
    let a = outbox.begin_attempt(0, &none()).unwrap().unwrap();
    assert_eq!(
        outbox.record_failure(&id, a.attempt, Some(503), "HTTP 503", 1_000).unwrap(),
        Recorded::Retrying { next_attempt_at: 1_000 }
    );
    let row = outbox.get(&id).unwrap();
    assert_eq!((row.status, row.next_attempt_at, row.last_status_code), (DeliveryStatus::Pending, 1_000, Some(503)));
    assert_eq!(outbox.begin_attempt(999, &none()).unwrap(), None);
    let c = outbox.begin_attempt(1_000, &none()).unwrap().unwrap();
    assert_eq!(outbox.record_failure(&id, c.attempt, None, "connection refused", 2_000).unwrap(), Recorded::Failed);
    let row = outbox.get(&id).unwrap();
    assert_eq!((row.status, row.attempts, row.last_status_code), (DeliveryStatus::Failed, 2, None));
    assert_eq!(row.next_attempt_at, 1_000 + 60_000, "a terminal failure keeps the lease time");
    assert_eq!(row.last_error.as_deref(), Some("connection refused"));
    assert_eq!(outbox.begin_attempt(i64::MAX, &none()).unwrap(), None);
}

fn an_interrupted_last_attempt_is_failed_not_resent(b: Backend) {
    let outbox = b.outbox(1);
    let a1 = b.alert("a1");
    let id = outbox.enqueue(&delivery(&a1, 1, false), 0).unwrap().delivery_id().to_owned();
    outbox.begin_attempt(0, &none()).unwrap().unwrap();
    // The process dies here; no outcome is ever recorded.
    outbox.enqueue(&delivery(&a1, 2, false), 60_000).unwrap();
    let next = outbox.begin_attempt(60_000, &none()).unwrap().unwrap();
    assert_eq!(next.to_slot, 2, "the exhausted row is skipped");
    let row = outbox.get(&id).unwrap();
    assert_eq!((row.status, row.attempts), (DeliveryStatus::Failed, 1));
    assert!(row.last_error.unwrap().contains("interrupted"));
}

fn requeue_only_failed_rows(b: Backend) {
    let outbox = b.outbox(1);
    let a1 = b.alert("a1");
    let id = outbox.enqueue(&delivery(&a1, 1, false), 0).unwrap().delivery_id().to_owned();
    let (code, message) = registry_error(outbox.requeue(&id, 0));
    assert_eq!(code, 409);
    assert_eq!(message, format!("conflict: delivery {id} is pending; only failed deliveries can be requeued"));
    assert_eq!(status(outbox.requeue("dlv_nope", 0)), 404);
    let a = outbox.begin_attempt(0, &none()).unwrap().unwrap();
    outbox.record_failure(&id, a.attempt, Some(500), "boom", 0).unwrap();
    let row = outbox.requeue(&id, 42).unwrap();
    assert_eq!((row.status, row.attempts, row.next_attempt_at), (DeliveryStatus::Pending, 0, 42));
    assert_eq!(outbox.begin_attempt(42, &none()).unwrap().unwrap().attempt, 1);
}

fn last_error_never_holds_secrets_or_urls(b: Backend) {
    let outbox = b.outbox(3);
    let a1 = b.alert("a1");
    let id = outbox.enqueue(&delivery(&a1, 1, false), 0).unwrap().delivery_id().to_owned();
    let a = outbox.begin_attempt(0, &none()).unwrap().unwrap();
    let nasty = format!(
        "error for {URL}: echoed {SECRET}; path /services/T0/B1/XyZ; query token=abc123\r\n{}",
        "x".repeat(2 * MAX_ERROR_LEN)
    );
    outbox.record_failure(&id, a.attempt, Some(400), &nasty, 1).unwrap();
    let stored = outbox.get(&id).unwrap().last_error.unwrap();
    for leak in [SECRET, URL, "hooks.example.com/services", "/services/T0/B1/XyZ", "token=abc123"] {
        assert!(!stored.contains(leak), "{leak:?} in {stored:?}");
    }
    assert!(stored.len() <= MAX_ERROR_LEN);
    assert!(!stored.chars().any(char::is_control), "{stored:?}");
}

fn ties_within_one_millisecond_keep_insertion_order(b: Backend) {
    let outbox = b.outbox(3);
    let a1 = b.alert("a1");
    let ids: Vec<String> =
        (1..=20).map(|slot| outbox.enqueue(&delivery(&a1, slot, false), 7).unwrap().delivery_id().to_owned()).collect();
    let listed: Vec<String> = outbox.list(&a1, 20).unwrap().into_iter().map(|d| d.delivery_id).collect();
    assert_eq!(listed, ids.iter().rev().cloned().collect::<Vec<_>>());
    assert_eq!(outbox.begin_attempt(7, &none()).unwrap().unwrap().delivery_id, ids[0]);
}

fn list_and_depth(b: Backend) {
    let outbox = b.outbox(1);
    assert_eq!(outbox.depth(0).unwrap(), OutboxDepth::default());
    let (a1, a2) = (b.alert("a1"), b.alert("a2"));
    for slot in 1..=3 {
        outbox.enqueue(&delivery(&a1, slot, false), slot as i64 * 10).unwrap();
    }
    outbox.enqueue(&delivery(&a2, 1, true), 0).unwrap();
    let listed = outbox.list(&a1, 2).unwrap();
    assert_eq!(listed.iter().map(|d| d.to_slot).collect::<Vec<_>>(), [3, 2]);
    assert_eq!(status(outbox.list(&a1, 0)), 400);
    assert_eq!(status(outbox.list(&a1, MAX_LIST_LIMIT + 1)), 400);
    assert!(outbox.list("nope", 10).unwrap().is_empty());

    let a = outbox.begin_attempt(100, &none()).unwrap().unwrap();
    outbox.record_success(&a.delivery_id, a.attempt, 200, 100).unwrap();
    let c = outbox.begin_attempt(100, &none()).unwrap().unwrap();
    outbox.record_failure(&c.delivery_id, c.attempt, None, "x", 0).unwrap();
    assert_eq!(
        outbox.depth(100).unwrap(),
        OutboxDepth { held: 1, pending: 1, delivered: 1, failed: 1, oldest_pending_age_ms: Some(70) }
    );
    let slots = |status| {
        outbox.list_with_status(&a1, 1, Some(status)).unwrap().iter().map(|d| d.to_slot).collect::<Vec<_>>()
    };
    assert_eq!(slots(DeliveryStatus::Delivered), [a.to_slot]);
    assert_eq!(slots(DeliveryStatus::Failed), [c.to_slot]);
    assert_eq!(slots(DeliveryStatus::Pending), [3]);
    assert!(slots(DeliveryStatus::Held).is_empty());
    assert_eq!(outbox.list_with_status(&a2, 10, Some(DeliveryStatus::Held)).unwrap().len(), 1);
}

fn construction_is_checked(b: Backend) {
    use std::time::Duration;
    assert!(b.handle.outbox(0, Duration::from_secs(1)).is_err());
    assert!(b.handle.outbox(1, Duration::ZERO).is_err());
    assert!(b.handle.outbox(1, Duration::MAX).is_err());
    assert_eq!(b.handle.outbox(3, Duration::from_millis(1)).unwrap().max_attempts(), 3);
}

// ---------------------------------------------------------------------------
// fire_alert
// ---------------------------------------------------------------------------

fn fire_alert_advances_and_enqueues_together(b: Backend) {
    let outbox = b.outbox(3);
    let id = b.alert("a");
    let fired = outbox.fire_alert(&id, 10, &delivery(&id, 10, true), 5).unwrap();
    assert!(matches!(fired, Enqueued::Inserted { .. }), "{fired:?}");
    assert_eq!(b.committed_state(&id), (Some(10), 1));
    let row = outbox.get(fired.delivery_id()).unwrap();
    assert_eq!((row.status, row.release_after_slot, row.created_at), (DeliveryStatus::Held, Some(10), 5));
    // The next range moves on.
    assert!(matches!(outbox.fire_alert(&id, 20, &delivery(&id, 20, false), 6).unwrap(), Enqueued::Inserted { .. }));
    assert_eq!(b.committed_state(&id), (Some(20), 2));
}

fn a_refire_is_a_duplicate_and_changes_nothing(b: Backend) {
    let outbox = b.outbox(3);
    let id = b.alert("a");
    let first = outbox.fire_alert(&id, 10, &delivery(&id, 10, false), 5).unwrap();
    let before = (b.registry.get_alert(&id).unwrap(), outbox.get(first.delivery_id()).unwrap());
    let again = outbox.fire_alert(&id, 10, &delivery(&id, 10, false), 99).unwrap();
    assert_eq!(again, Enqueued::Duplicate { delivery_id: first.delivery_id().to_owned() });
    assert_eq!((b.registry.get_alert(&id).unwrap(), outbox.get(first.delivery_id()).unwrap()), before);
    assert_eq!(b.committed_state(&id), (Some(10), 1));
    // Also once progress has moved past it.
    outbox.fire_alert(&id, 20, &delivery(&id, 20, false), 6).unwrap();
    let again = outbox.fire_alert(&id, 10, &delivery(&id, 10, false), 99).unwrap();
    assert_eq!(again.delivery_id(), first.delivery_id());
    assert_eq!(b.committed_state(&id), (Some(20), 2));
}

fn a_stale_fire_without_a_row_is_a_conflict_and_writes_nothing(b: Backend) {
    let outbox = b.outbox(3);
    let id = b.alert("a");
    b.registry.advance_progress(&id, 50).unwrap();
    for stale in [50, 49] {
        let (code, message) = registry_error(outbox.fire_alert(&id, stale, &delivery(&id, stale, false), 0));
        assert_eq!(code, 409, "{stale}");
        assert!(message.contains("already evaluated through slot 50"), "{message}");
    }
    assert_eq!(b.committed_state(&id), (Some(50), 0));
}

fn a_fire_after_a_progress_reset_advances_and_reports_the_duplicate(b: Backend) {
    let outbox = b.outbox(3);
    let id = b.alert("a");
    let first = outbox.fire_alert(&id, 10, &delivery(&id, 10, false), 0).unwrap();
    b.registry.set_enabled(&id, false).unwrap();
    b.registry.set_enabled(&id, true).unwrap();
    assert_eq!(b.committed_state(&id), (None, 1));
    let again = outbox.fire_alert(&id, 10, &delivery(&id, 10, false), 1).unwrap();
    assert_eq!(again, Enqueued::Duplicate { delivery_id: first.delivery_id().to_owned() });
    // Progress moves, so the engine is not stuck re-evaluating the range.
    assert_eq!(b.committed_state(&id), (Some(10), 1));
}

fn a_rejected_fire_writes_nothing(b: Backend) {
    let outbox = b.outbox(3);
    let id = b.alert("a");
    let other = b.alert("b");
    assert_eq!(status(outbox.fire_alert("nope", 1, &delivery("nope", 1, false), 0)), 404);
    assert_eq!(status(outbox.fire_alert(&id, 1, &delivery(&other, 1, false), 0)), 400);
    assert_eq!(status(outbox.fire_alert(&id, 1, &delivery(&id, 2, false), 0)), 400);
    let mut bad = delivery(&id, 1, false);
    bad.payload = "nope".into();
    assert_eq!(status(outbox.fire_alert(&id, 1, &bad, 0)), 400);
    assert_eq!(status(outbox.fire_alert(&id, u64::MAX, &delivery(&id, u64::MAX, false), 0)), 400);
    assert_eq!(b.committed_state(&id), (None, 0));
    assert_eq!(b.committed_state(&other), (None, 0));
}

fn concurrent_fires_of_one_range_insert_exactly_once(b: Backend) {
    const THREADS: usize = 8;
    let outbox = b.outbox(3);
    let id = b.alert("a");
    let barrier = Arc::new(Barrier::new(THREADS));
    let outcomes: Vec<Result<Enqueued, u16>> = std::thread::scope(|scope| {
        let handles: Vec<_> = (0..THREADS)
            .map(|_| {
                let (outbox, id, barrier) = (outbox.clone(), id.clone(), barrier.clone());
                scope.spawn(move || {
                    barrier.wait();
                    outbox.fire_alert(&id, 10, &delivery(&id, 10, false), 0).map_err(|e| status::<()>(Err(e)))
                })
            })
            .collect();
        handles.into_iter().map(|h| h.join().unwrap()).collect()
    });
    let inserted = outcomes.iter().filter(|o| matches!(o, Ok(Enqueued::Inserted { .. }))).count();
    let duplicates = outcomes.iter().filter(|o| matches!(o, Ok(Enqueued::Duplicate { .. }))).count();
    assert_eq!(inserted, 1, "{outcomes:?}");
    assert_eq!(duplicates, THREADS - 1, "{outcomes:?}");
    assert_eq!(b.committed_state(&id), (Some(10), 1));
}

// ---------------------------------------------------------------------------
// Leases and instances
// ---------------------------------------------------------------------------

const TTL: std::time::Duration = std::time::Duration::from_millis(400);

fn a_lease_is_held_by_one_holder_until_released_or_expired(b: Backend) {
    use forge::Acquired;
    let leases = b.registry.leases();
    assert_eq!(leases.lease("l").unwrap(), None);
    assert_eq!(leases.acquire("l", "a", TTL).unwrap(), Acquired::Held { epoch: 1, took_over_from: None, renewed: false });
    assert_eq!(leases.acquire("l", "a", TTL).unwrap(), Acquired::Held { epoch: 1, took_over_from: None, renewed: true });
    let Acquired::Busy { holder, remaining } = leases.acquire("l", "b", TTL).unwrap() else { panic!("must be busy") };
    assert_eq!(holder, "a");
    assert!(remaining <= TTL && remaining > TTL / 4, "{remaining:?}");
    assert!(leases.renew("l", "a", TTL).unwrap());
    assert!(!leases.renew("l", "b", TTL).unwrap());
    assert!(!leases.release("l", "b").unwrap(), "only the holder releases");
    let info = leases.lease("l").unwrap().unwrap();
    assert_eq!((info.holder.as_str(), info.epoch, info.live), ("a", 1, true));

    // Released: free at once, and the old holder cannot renew.
    assert!(leases.release("l", "a").unwrap());
    assert!(!leases.renew("l", "a", TTL).unwrap());
    assert_eq!(
        leases.acquire("l", "b", TTL).unwrap(),
        Acquired::Held { epoch: 2, took_over_from: Some("a".into()), renewed: false }
    );

    // Expired: the same, with nobody doing anything.
    std::thread::sleep(TTL + std::time::Duration::from_millis(100));
    assert!(!leases.lease("l").unwrap().unwrap().live);
    assert!(!leases.renew("l", "b", TTL).unwrap(), "an expired lease cannot be renewed");
    assert_eq!(
        leases.acquire("l", "a", TTL).unwrap(),
        Acquired::Held { epoch: 3, took_over_from: Some("b".into()), renewed: false }
    );
    // Another lease is another lease.
    assert!(leases.acquire("other", "b", TTL).unwrap().is_held());
    let names: Vec<String> = leases.leases().unwrap().into_iter().map(|l| l.name).collect();
    assert_eq!(names, ["l", "other"]);
}

fn a_lease_epoch_only_grows(b: Backend) {
    use forge::Acquired;
    let leases = b.registry.leases();
    let mut last = 0;
    for round in 0..6 {
        let holder = if round % 2 == 0 { "a" } else { "b" };
        let Acquired::Held { epoch, .. } = leases.acquire("l", holder, TTL).unwrap() else { panic!("free") };
        assert!(epoch > last, "{epoch} after {last}");
        last = epoch;
        assert!(leases.release("l", holder).unwrap());
    }
    // Re-acquiring one's own released lease is a new epoch too.
    assert!(matches!(leases.acquire("l", "b", TTL).unwrap(), Acquired::Held { epoch, .. } if epoch > last));
}

fn instances_are_alive_while_they_heartbeat(b: Backend) {
    let leases = b.registry.leases();
    let dead_after = std::time::Duration::from_millis(300);
    leases.heartbeat("i1", "forge", dead_after).unwrap();
    leases.heartbeat("i2", "forge", dead_after).unwrap();
    let rows = leases.instances(dead_after).unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|row| row.alive && row.role == "forge"));
    // i2 stops; three heartbeat intervals later it is dead, i1 is not.
    for _ in 0..4 {
        std::thread::sleep(std::time::Duration::from_millis(100));
        leases.heartbeat("i1", "forge", dead_after).unwrap();
    }
    let rows = leases.instances(dead_after).unwrap();
    let alive = |id: &str| rows.iter().find(|row| row.id == id).unwrap().alive;
    assert!(alive("i1") && !alive("i2"), "{rows:?}");
    leases.remove_instance("i2").unwrap();
    assert_eq!(leases.instances(dead_after).unwrap().len(), 1);
}

fn fenced_writes_are_plain_writes_for_the_lease_holder(b: Backend) {
    use forge::LeaseClaim;
    let outbox = b.outbox(3);
    let id = b.alert("a");
    let leases = b.registry.leases();
    let me = b.registry.instance_id();
    assert!(leases.acquire("alert_engine", &me, std::time::Duration::from_secs(30)).unwrap().is_held());
    let lease = LeaseClaim::new("alert_engine", me);
    b.registry.advance_progress_fenced(&lease, &id, 5).unwrap();
    assert_eq!(status(b.registry.advance_progress_fenced(&lease, &id, 5)), 409, "still monotonic");
    let fired = outbox.fire_alert_fenced(&lease, &id, 10, &delivery(&id, 10, false), 0).unwrap();
    assert!(matches!(fired, Enqueued::Inserted { .. }));
    assert!(matches!(
        outbox.fire_alert_fenced(&lease, &id, 10, &delivery(&id, 10, false), 0).unwrap(),
        Enqueued::Duplicate { .. }
    ));
    b.registry.raise_engine_target_fenced(&lease, 10).unwrap();
    assert_eq!(b.registry.engine_target().unwrap(), Some(10));
    assert_eq!(b.committed_state(&id), (Some(10), 1));
    assert_eq!(outbox.claim_conflicts(), 0);
}
