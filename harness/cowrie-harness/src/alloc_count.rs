//! Thread-local counting `GlobalAlloc` wrapper around `std::alloc::System` for enforcing
//! `min_allocs` and `max_allocs` (both in single-threaded CLI runs and parallel `cargo test`).

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};

/// Fast global gate: when 0, `GlobalAlloc` does a single relaxed load and skips TLS entirely.
static ACTIVE_TRACKERS: AtomicUsize = AtomicUsize::new(0);

thread_local! {
    static TRACKING_THIS_THREAD: Cell<bool> = const { Cell::new(false) };
    static THREAD_ALLOC_COUNT: Cell<usize> = const { Cell::new(0) };
}

#[inline]
fn record_alloc() {
    if ACTIVE_TRACKERS.load(Ordering::Relaxed) != 0 {
        let _ = TRACKING_THIS_THREAD.try_with(|flag| {
            if flag.get() {
                let _ = THREAD_ALLOC_COUNT.try_with(|cnt| cnt.set(cnt.get().saturating_add(1)));
            }
        });
    }
}

pub struct CountingAlloc;

unsafe impl GlobalAlloc for CountingAlloc {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        record_alloc();
        System.alloc(layout)
    }

    unsafe fn dealloc(&self, ptr: *mut u8, layout: Layout) {
        System.dealloc(ptr, layout)
    }

    unsafe fn alloc_zeroed(&self, layout: Layout) -> *mut u8 {
        record_alloc();
        System.alloc_zeroed(layout)
    }

    unsafe fn realloc(&self, ptr: *mut u8, layout: Layout, new_size: usize) -> *mut u8 {
        record_alloc();
        System.realloc(ptr, layout, new_size)
    }
}

/// Run `f` while counting heap allocations performed on the calling thread only.
pub fn measure_allocs<T, F: FnOnce() -> T>(f: F) -> (T, usize) {
    THREAD_ALLOC_COUNT.with(|c| c.set(0));
    ACTIVE_TRACKERS.fetch_add(1, Ordering::SeqCst);
    TRACKING_THIS_THREAD.with(|flag| flag.set(true));
    let out = f();
    TRACKING_THIS_THREAD.with(|flag| flag.set(false));
    ACTIVE_TRACKERS.fetch_sub(1, Ordering::SeqCst);
    let count = THREAD_ALLOC_COUNT.with(|c| c.get());
    (out, count)
}

/// Temporarily suspend allocation tracking on the calling thread (e.g. during post-verify re-encode).
pub fn with_tracking_paused<T, F: FnOnce() -> T>(f: F) -> T {
    let was = TRACKING_THIS_THREAD.with(|flag| {
        let prev = flag.get();
        flag.set(false);
        prev
    });
    let out = f();
    if was {
        TRACKING_THIS_THREAD.with(|flag| flag.set(true));
    }
    out
}
