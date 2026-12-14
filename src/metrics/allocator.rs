/// Global byte accounting requires the executable to register
/// `stats_alloc::INSTRUMENTED_SYSTEM` as its global allocator, as the daemon does.
/// An untouched provider cannot measure this process; never export a synthetic zero.
pub fn allocation_stats() -> serde_json::Value {
    let stats = stats_alloc::INSTRUMENTED_SYSTEM.stats();
    if stats.allocations == 0 {
        return serde_json::Value::Null;
    }
    serde_json::json!({
        "allocator": "system",
        "allocated_bytes": stats.bytes_allocated.checked_sub(stats.bytes_deallocated),
        "allocated_bytes_scope": "sampled net requested Rust global bytes; includes failed requests; non-atomic snapshot; excludes native allocations, allocator overhead and retention",
        "allocation_counters": {
            "provider": "stats_alloc 0.1.10",
            "bytes_allocated": stats.bytes_allocated,
            "bytes_deallocated": stats.bytes_deallocated,
            "allocations": stats.allocations,
            "deallocations": stats.deallocations,
            "reallocations": stats.reallocations,
            "bytes_reallocated": stats.bytes_reallocated,
        },
        "allocator_page_stats": serde_json::Value::Null,
    })
}
