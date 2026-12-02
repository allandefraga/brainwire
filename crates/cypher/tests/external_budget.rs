use brainwire_cypher::{ExecError, ExecutionLimits, ExternalQueryBudget, QueryMemoryPool};
use std::sync::{atomic::AtomicBool, atomic::Ordering, Arc};
use std::time::Duration;

fn limits(memory_bytes: usize, timeout: Option<Duration>) -> ExecutionLimits {
    ExecutionLimits {
        memory_bytes,
        timeout,
    }
}

#[test]
fn charge_beyond_limit_is_the_memory_error() {
    let pool = Arc::new(QueryMemoryPool::new(1 << 20));
    let mut budget =
        ExternalQueryBudget::begin(&limits(1000, None), &pool, Arc::default()).unwrap();
    budget.charge(600).unwrap();
    assert!(matches!(
        budget.charge(600),
        Err(ExecError::MemoryLimit { limit: 1000, .. })
    ));
    let small = Arc::new(QueryMemoryPool::new(100));
    let mut budget =
        ExternalQueryBudget::begin(&limits(usize::MAX, None), &small, Arc::default()).unwrap();
    assert!(matches!(
        budget.charge(200),
        Err(ExecError::MemoryPoolExhausted { .. })
    ));
}

#[test]
fn cancel_is_reported() {
    let pool = Arc::new(QueryMemoryPool::new(1 << 20));
    let cancel = Arc::new(AtomicBool::new(false));
    let budget =
        ExternalQueryBudget::begin(&limits(1000, None), &pool, Arc::clone(&cancel)).unwrap();
    budget.check().unwrap();
    cancel.store(true, Ordering::Release);
    assert!(matches!(budget.check(), Err(ExecError::TimedOut)));
}

#[test]
fn deadline_is_reported() {
    let pool = Arc::new(QueryMemoryPool::new(1 << 20));
    let budget = ExternalQueryBudget::begin(
        &limits(1000, Some(Duration::from_millis(20))),
        &pool,
        Arc::default(),
    )
    .unwrap();
    assert!(budget.deadline().is_some());
    budget.check().unwrap();
    std::thread::sleep(Duration::from_millis(40));
    assert!(matches!(budget.check(), Err(ExecError::TimedOut)));
}

#[test]
fn drop_releases_the_pool() {
    let pool = Arc::new(QueryMemoryPool::new(1 << 20));
    let mut budget =
        ExternalQueryBudget::begin(&limits(1 << 20, None), &pool, Arc::default()).unwrap();
    budget.charge(4096).unwrap();
    assert_eq!(pool.usage().reserved_bytes, 4096);
    drop(budget);
    assert_eq!(pool.usage().reserved_bytes, 0);
}
