//! The module's allocator: a list of free blocks for each small size, in
//! front of the target's own allocator.
//!
//! A session makes and drops many small values. Taking one from a list and
//! putting it back is a few instructions, where the target's allocator
//! splits and joins blocks. The lists keep their blocks for the next
//! sessions of the instance.

use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::ptr::null_mut;

/// The largest size with a list.
const LARGEST: usize = 512;
/// The sizes are multiples of this, so a block's size is off by less.
const STEP: usize = 16;
/// The alignment of every block of the target's allocator.
const ALIGN: usize = 8;

/// A free block, which holds the next one of its list.
struct Free(*mut Free);

pub(crate) struct Blocks([Cell<*mut Free>; LARGEST / STEP]);

// SAFETY: the module has no threads.
unsafe impl Sync for Blocks {}

impl Blocks {
    pub(crate) const fn new() -> Self {
        Blocks([const { Cell::new(null_mut()) }; LARGEST / STEP])
    }
}

/// The list of blocks for a layout, if it has one.
fn list(layout: Layout) -> Option<usize> {
    (layout.size() <= LARGEST && layout.size() > 0 && layout.align() <= ALIGN)
        .then(|| (layout.size() - 1) / STEP)
}

// SAFETY: a block comes from the target's allocator with at least the size
// and alignment asked for, and is in a list only while nothing uses it.
unsafe impl GlobalAlloc for Blocks {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let Some(list) = list(layout) else {
            // SAFETY: as the caller promises.
            return unsafe { System.alloc(layout) };
        };
        let first = self.0[list].get();
        if first.is_null() {
            // SAFETY: the size isn't 0 and the alignment is a power of two.
            return unsafe {
                System.alloc(Layout::from_size_align_unchecked((list + 1) * STEP, ALIGN))
            };
        }
        // SAFETY: a block in a list holds the next one.
        self.0[list].set(unsafe { (*first).0 });
        first.cast()
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        let Some(list) = list(layout) else {
            // SAFETY: a layout without a list was allocated by `System`.
            return unsafe { System.dealloc(pointer, layout) };
        };
        let block = pointer.cast::<Free>();
        // SAFETY: the block is free, and at least `STEP` bytes aligned to
        // `ALIGN`.
        unsafe { block.write(Free(self.0[list].get())) };
        self.0[list].set(block);
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        // SAFETY: the caller promises that `size` makes a layout.
        let new = unsafe { Layout::from_size_align_unchecked(size, layout.align()) };
        match (list(layout), list(new)) {
            // SAFETY: neither has a list, so the block is `System`'s.
            (None, None) => unsafe { System.realloc(pointer, layout, size) },
            (from, to) if from == to => pointer,
            // SAFETY: the new block doesn't overlap the old one, and both
            // hold the smaller of their sizes.
            _ => unsafe {
                let moved = self.alloc(new);
                if !moved.is_null() {
                    pointer.copy_to_nonoverlapping(moved, layout.size().min(size));
                    self.dealloc(pointer, layout);
                }
                moved
            },
        }
    }
}
