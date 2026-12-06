pub mod commitment;
pub mod compaction;
pub mod types;
pub mod storage;
pub mod normalizer;
pub mod decoder;
pub mod ingestor;
pub mod slot_processor;
pub mod adapter;
pub mod account_resolver;
pub mod changelog;
pub mod reconcile;
pub mod metrics;
pub mod metadata;
pub mod stream;
pub mod backfill;

pub fn add(left: u64, right: u64) -> u64 {
    left + right
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn it_works() {
        let result = add(2, 2);
        assert_eq!(result, 4);
    }
}
