//! Tests for the cluster setting of `prism::ingestor`: `PRISM_CLUSTER`.

use prism::ingestor::{Cluster, DEFAULT_CLUSTER, PRISM_CLUSTER_ENV, helius_chain_id, parse_cluster};
use prism::types::error::PrismError;

#[test]
fn the_default_cluster_is_devnet() {
    assert_eq!(DEFAULT_CLUSTER, Cluster::Devnet);
    assert_eq!(PRISM_CLUSTER_ENV, "PRISM_CLUSTER");
    assert_eq!(helius_chain_id(&DEFAULT_CLUSTER), "solana-devnet");
}

#[test]
fn every_cluster_has_a_name_in_any_case() {
    for (value, cluster, chain) in [
        ("devnet", Cluster::Devnet, "solana-devnet"),
        ("  Devnet ", Cluster::Devnet, "solana-devnet"),
        ("mainnet", Cluster::MainnetBeta, "solana-mainnet"),
        ("mainnet-beta", Cluster::MainnetBeta, "solana-mainnet"),
        ("MAINNET-BETA", Cluster::MainnetBeta, "solana-mainnet"),
        ("staked-mainnet", Cluster::StakedMainnetBeta, "solana-mainnet"),
        ("staked-mainnet-beta", Cluster::StakedMainnetBeta, "solana-mainnet"),
    ] {
        let parsed = parse_cluster(value).unwrap_or_else(|err| panic!("{value:?}: {err}"));
        assert_eq!(parsed, cluster, "{value:?}");
        assert_eq!(helius_chain_id(&parsed), chain, "{value:?}");
    }
}

#[test]
fn an_unknown_cluster_is_an_error_not_a_silent_default() {
    for value in ["", " ", "testnet", "main", "devnet2", "mainnet beta"] {
        match parse_cluster(value) {
            Err(PrismError::ConfigError { field, reason }) => {
                assert_eq!(field, PRISM_CLUSTER_ENV, "{value:?}");
                assert!(reason.contains("devnet") && reason.contains("mainnet"), "{reason}");
            }
            other => panic!("{value:?} should be refused, got {other:?}"),
        }
    }
}
