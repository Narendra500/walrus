use std::{
    cmp,
    collections::{
        VecDeque,
        vec_deque::{self, IntoIter},
    },
    iter::FusedIterator,
    ops::{Bound, RangeBounds},
};

use crate::{db::Data, errors::WalrusError};

#[derive(Clone, Debug)]
pub struct ChunkedVec {
    chunks: VecDeque<VecDeque<Data>>,
    chunk_capacity: usize,
    length: usize,
}

pub struct DrainFront<'a> {
    chunked_vec: &'a mut ChunkedVec,
    current_iter: Option<IntoIter<Data>>,
    remaining_to_drain: usize,
}

pub struct Range<'a> {
    chunked_vec: &'a ChunkedVec,
    current_chunk_idx: usize,
    slice_a: &'a [Data],
    slice_b: &'a [Data],
    remaining: usize,
}

impl ChunkedVec {
    /// Get a new list with chunk capacity of 512 elements.
    pub(crate) fn new() -> Self {
        let wrapper = VecDeque::new();
        Self {
            chunks: wrapper,
            chunk_capacity: 512,
            length: 0,
        }
    }

    /// Get a new list with given chunk capacity.
    /// Minimum capacity is clamped to 2.
    pub(crate) fn with_chunk_capacity(chunk_capacity: usize) -> Self {
        let wrapper = VecDeque::new();
        Self {
            chunks: wrapper,
            chunk_capacity: cmp::max(2, chunk_capacity),
            length: 0,
        }
    }

    /// Returns the number of elements in the `ChunkedVec` instance.
    pub fn len(&self) -> usize {
        self.length
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.length == 0
    }

    fn is_chunk_full(&self, chunk: &VecDeque<Data>) -> bool {
        chunk.len() == self.chunk_capacity
    }

    /// Locate the `(chunk_index, inner_index)` for `index` by scanning from the
    /// closer end of the chunk list.
    fn get_chunk_and_inner_index(&self, index: usize) -> Option<(usize, usize)> {
        if index >= self.length {
            return None;
        }

        if index < self.length / 2 {
            // Scan forward from the front chunk.
            let mut remaining = index;
            for (chunk_idx, chunk) in self.chunks.iter().enumerate() {
                let chunk_len = chunk.len();
                if remaining < chunk_len {
                    return Some((chunk_idx, remaining));
                }
                remaining -= chunk_len;
            }
        } else {
            // Scan backward from the back chunk.
            // `dist_from_end` is 1-based (1 for the last element).
            let mut dist_from_end = self.length - index;
            for (chunk_idx, chunk) in self.chunks.iter().enumerate().rev() {
                let chunk_len = chunk.len();
                if dist_from_end <= chunk_len {
                    return Some((chunk_idx, chunk_len - dist_from_end));
                }
                dist_from_end -= chunk_len;
            }
        }

        unreachable!("self.length is out of sync with chunk lengths");
    }

    /// Get `Data` element at `index`.
    /// # Returns
    /// `Data` if index is within range else `WalrusError`.
    pub(crate) fn get_at_index(&self, index: usize) -> Result<Data, WalrusError> {
        let Some((chunk_index, index)) = self.get_chunk_and_inner_index(index) else {
            return Err(WalrusError::IndexOutOfRange);
        };

        Ok(self.chunks[chunk_index][index].clone())
    }

    /// Get immutable reference to the `Data` element at `index`.
    /// # Returns
    /// Reference to `Data` if index is within range else `WalrusError`.
    pub(crate) fn get_at_index_ref(&self, index: usize) -> Result<&Data, WalrusError> {
        let Some((chunk_index, index)) = self.get_chunk_and_inner_index(index) else {
            return Err(WalrusError::IndexOutOfRange);
        };

        Ok(&self.chunks[chunk_index][index])
    }

    /// Appends an owned `Data` element to the front of the first chunk.
    pub(crate) fn push_front(&mut self, value: Data) {
        // If either the front chunk is full or doesn't exist, push a new empty chunk to the front
        // with self.chunk_capacity.
        if self.chunks.front().map_or(true, |c| self.is_chunk_full(c)) {
            self.chunks
                .push_front(VecDeque::with_capacity(self.chunk_capacity));
        }

        self.length += 1;

        // unwrap safe because of check above.
        self.chunks.front_mut().unwrap().push_front(value);
    }

    /// Appends an owned `Data` element to the back of the last chunk.
    pub(crate) fn push_back(&mut self, value: Data) {
        // If either the back chunk is full or doesn't exist, push a new empty chunk to the back
        // with self.chunk_capacity.
        if self.chunks.back().map_or(true, |c| self.is_chunk_full(c)) {
            self.chunks
                .push_back(VecDeque::with_capacity(self.chunk_capacity));
        }

        self.length += 1;

        // unwrap safe because of check above.
        self.chunks.back_mut().unwrap().push_back(value);
    }

    /// Insert a value at the given index by shifting element present at the index to right.
    ///
    /// # Returns
    /// `Walrus::IndexOutOfRange` error if given index exceeds list capacity else `Ok(())`
    pub(crate) fn insert(&mut self, index: usize, value: Data) -> Result<(), WalrusError> {
        if index == self.length {
            self.push_back(value);
            return Ok(());
        }

        // return if index out of range.
        let Some((chunk_index, index)) = self.get_chunk_and_inner_index(index) else {
            return Err(WalrusError::IndexOutOfRange);
        };

        // If target chunk has enough space.
        if self.chunks[chunk_index].len() < self.chunk_capacity {
            if index == 0 {
                self.chunks[chunk_index].push_front(value);
            } else if index == self.chunks[chunk_index].len() {
                self.chunks[chunk_index].push_back(value);
            } else {
                self.chunks[chunk_index].insert(index, value);
            }
        }
        // Target chunk is full so look at the neighbors for space or split chunk into two.
        else {
            // If value is to be inserted at the front of the chunk and left neighbor isn't full
            // then push the value to the back of the left neighbor.
            if index == 0
                && chunk_index != 0
                && self.chunks[chunk_index - 1].len() < self.chunk_capacity
            {
                self.chunks[chunk_index - 1].push_back(value);
            }
            // If value is to be inserted at the back of the chunk and right neighbor isn't full
            // then remove and push the last value of the target chunk to the front of the right neighbor and
            // then push the value to be inserted to the back of the target chunk.
            else if index == self.chunks[chunk_index].len() - 1
                && chunk_index != self.chunks.len() - 1
                && self.chunks[chunk_index + 1].len() < self.chunk_capacity
            {
                // SAFETY: chunk is full therefore contains atleast one element.
                let value_to_shift_right = self.chunks[chunk_index].pop_back().unwrap();
                self.chunks[chunk_index + 1].push_front(value_to_shift_right);
                self.chunks[chunk_index].push_back(value);
            }
            // Since neighbors are full (or don't exist) split the target chunk into two and
            // insert the value in the appropriate half and insert the second half into the list
            // right after target chunk.
            else {
                let chunk_len = self.chunk_capacity;
                let mut second_half = self.chunks[chunk_index].split_off(chunk_len / 2);

                // index is in first half of the chunk.
                if index <= self.chunks[chunk_index].len() {
                    if index == 0 {
                        self.chunks[chunk_index].push_front(value);
                    } else if index == self.chunks[chunk_index].len() {
                        self.chunks[chunk_index].push_back(value);
                    } else {
                        self.chunks[chunk_index].insert(index, value);
                    }
                }
                // index is in second half of the chunk, subtract length of first half from index to
                // adjust for position in second half of the chunk.
                else {
                    let index = index - self.chunks[chunk_index].len();
                    if index == 0 {
                        second_half.push_front(value);
                    } else if index == second_half.len() {
                        second_half.push_back(value);
                    } else {
                        second_half.insert(index, value);
                    }
                }

                // Insert second half of the chunk right after target chunk.
                self.chunks.insert(chunk_index + 1, second_half);
            }
        }

        self.length += 1;

        Ok(())
    }

    /// Attempts to merge chunk at index `chunk_index` with it's next neighbour.
    /// let N be the chunk at `chunk_index` and N+1 be its immediate next neighbour.
    /// Merging happens if len(N) + len(N+1) is less than or equal to `MAX_CHUNK_CAPACITY * 3/4`
    ///
    /// # Returns
    /// `true` if successful else `false`.
    fn merge_chunk_with_next_chunk(&mut self, chunk_index: usize) -> bool {
        if self.chunks.len() == 1 || chunk_index >= self.chunks.len().saturating_sub(1) {
            return false;
        }

        let cur_len = self.chunks[chunk_index].len();
        let next_len = self.chunks[chunk_index + 1].len();

        if cur_len + next_len <= self.chunk_capacity * 3 / 4 {
            // SAFETY: chunk index boundries checked at the beginning of the function.
            let mut next_chunk = self.chunks.remove(chunk_index + 1).unwrap();
            self.chunks[chunk_index].append(&mut next_chunk);

            return true;
        }

        false
    }

    /// Attempts to merge chunk at index `chunk_index` with it's previous neighbour.
    /// let N be the chunk at `chunk_index` and N-1 be its immediate previous neighbour.
    /// Merging happens if len(N) + len(N-1) is less than or equal to `MAX_CHUNK_CAPACITY * 3/4`
    ///
    /// # Returns
    /// `true` if successful else `false`.
    fn merge_chunk_with_prev_chunk(&mut self, chunk_index: usize) -> bool {
        if self.chunks.len() == 1 || chunk_index == 0 {
            return false;
        }

        let cur_len = self.chunks[chunk_index].len();
        let prev_len = self.chunks[chunk_index - 1].len();

        if prev_len + cur_len <= self.chunk_capacity * 3 / 4 {
            // SAFETY: chunk index boundries checked at the beginning of the function.
            let mut cur_chunk = self.chunks.remove(chunk_index).unwrap();
            self.chunks[chunk_index - 1].append(&mut cur_chunk);

            return true;
        }

        false
    }

    /// Checks if current chunk can be merged with any immediate neighbouring chunk and merges if
    /// possible.
    /// let N be the chunk at `chunk_index` and N-1 and N+1 be its immediate neighbours.
    /// Merging happens if len(N) + (len(N-1) OR len(N+1)) less than or equal to `MAX_CHUNK_CAPACITY`
    fn merge_chunks(&mut self, chunk_index: usize) {
        if self.merge_chunk_with_prev_chunk(chunk_index) {
            return;
        }
        self.merge_chunk_with_next_chunk(chunk_index);
    }

    /// Removes the last element of the list and returns it or `None` if list is empty.
    pub(crate) fn pop_back(&mut self) -> Option<Data> {
        if self.is_empty() {
            None
        } else {
            // unwrap safe as list isn't empty and back should contain atleast one `Data` element as
            // empty back chunks are dropped.
            let data = self.chunks.back_mut().unwrap().pop_back();

            if self.chunks.back().is_some_and(|c| c.is_empty()) {
                self.chunks.pop_back();
            }

            self.length -= 1;

            data
        }
    }

    /// Removes the first element of the list and returns it or `None` if list is empty.
    pub(crate) fn pop_front(&mut self) -> Option<Data> {
        if self.is_empty() {
            None
        } else {
            // unwrap safe as list isn't empty and front should contain atleast one `Data` element as
            // empty front chunks are dropped.
            let data = self.chunks.front_mut().unwrap().pop_front();

            if self.chunks.front().is_some_and(|c| c.is_empty()) {
                self.chunks.pop_front();
            }

            self.length -= 1;

            data
        }
    }

    /// Removes and returns the element at the index if index is in range else
    /// `WalrusError::IndexOutOfRange` error is returned.
    pub(crate) fn remove(&mut self, index: usize) -> Result<Data, WalrusError> {
        let Some((chunk_index, index)) = self.get_chunk_and_inner_index(index) else {
            return Err(WalrusError::IndexOutOfRange);
        };

        let chunk = &mut self.chunks[chunk_index];
        let data;

        // index is within range so unwrap is safe.
        if index == 0 {
            data = chunk.pop_front().unwrap();
        } else if index == chunk.len() - 1 {
            data = chunk.pop_back().unwrap();
        } else {
            data = chunk.remove(index).unwrap();
        }

        self.length -= 1;

        if chunk.is_empty() {
            self.chunks.remove(chunk_index);
        } else {
            self.merge_chunks(chunk_index);
        }

        Ok(data)
    }

    /// Appends all elements of `other` to the back of `self`, consuming `other`.
    pub(crate) fn append(&mut self, mut other: VecDeque<Data>) {
        if other.is_empty() {
            return;
        }

        self.length += other.len();

        // Top off the current back chunk if it has remaining capacity.
        if let Some(back) = self.chunks.back_mut() {
            let space = self.chunk_capacity.saturating_sub(back.len());
            if space > 0 {
                if other.len() <= space {
                    back.append(&mut other);
                    return;
                }
                back.extend(other.drain(..space));
            }
        }

        // Fast path: move `other` directly as a chunk without copying.
        // unless its backing is oversized for a single chunk.
        if other.len() <= self.chunk_capacity && other.capacity() <= self.chunk_capacity {
            self.chunks.push_back(other);
            return;
        }

        // Bulk-split remaining elements into full chunks.
        let needed_chunks = other.len().div_ceil(self.chunk_capacity);
        self.chunks.reserve(needed_chunks);

        while !other.is_empty() {
            let take = self.chunk_capacity.min(other.len());
            let mut chunk = VecDeque::with_capacity(self.chunk_capacity);
            chunk.extend(other.drain(..take));
            self.chunks.push_back(chunk);
        }
    }

    /// Immutable iterator across all elements in all chunks from front to back.
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &Data> {
        self.chunks.iter().flatten()
    }

    /// Mutable iterator across all elements in all chunks from front to back.
    pub fn iter_mut(&mut self) -> impl DoubleEndedIterator<Item = &mut Data> {
        self.chunks.iter_mut().flatten()
    }

    /// Drain the count number of elements from the front of the list by taking ownership of them.
    pub fn drain_front(&mut self, count: usize) -> DrainFront<'_> {
        let actual_count = count.min(self.length);
        DrainFront {
            chunked_vec: self,
            current_iter: None,
            remaining_to_drain: actual_count,
        }
    }

    pub fn range<R>(&self, bounds: R) -> Range<'_>
    where
        R: RangeBounds<usize>,
    {
        let start = match bounds.start_bound() {
            Bound::Included(&s) => s,
            Bound::Excluded(&s) => s.saturating_add(1),
            Bound::Unbounded => 0,
        };

        let end = match bounds.end_bound() {
            Bound::Included(&e) => (e.saturating_add(1)).min(self.length),
            Bound::Excluded(&e) => e.min(self.length),
            Bound::Unbounded => self.length,
        };

        if start >= end {
            return Range {
                chunked_vec: self,
                current_chunk_idx: self.chunks.len(),
                slice_a: &[],
                slice_b: &[],
                remaining: 0,
            };
        }

        let remaining = end - start;
        let (chunk_index, index) = self
            .get_chunk_and_inner_index(start)
            .expect("Index within bounds expected valid chunk_index and offset");
        let (slice_a, slice_b) = slice_vecdeque(&self.chunks[chunk_index], index);

        Range {
            chunked_vec: self,
            current_chunk_idx: chunk_index,
            slice_a,
            slice_b,
            remaining,
        }
    }
}

impl PartialEq for ChunkedVec {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl IntoIterator for ChunkedVec {
    type Item = Data;
    type IntoIter = std::iter::Flatten<vec_deque::IntoIter<VecDeque<Data>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.chunks.into_iter().flatten()
    }
}

impl From<VecDeque<Data>> for ChunkedVec {
    fn from(value: VecDeque<Data>) -> Self {
        let mut chunked_vec = Self::new();
        for item in value.into_iter() {
            chunked_vec.push_back(item);
        }
        chunked_vec
    }
}

impl<'a> Iterator for DrainFront<'a> {
    type Item = Data;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining_to_drain == 0 {
            return None;
        }

        // Check if current extracted chunk has any items left if yes return it.
        if let Some(ref mut iter) = self.current_iter {
            if let Some(item) = iter.next() {
                self.remaining_to_drain -= 1;
                return Some(item);
            }
            self.current_iter = None;
        }

        loop {
            // Current chunk exhausted or None; inspect next node.
            let front = self.chunked_vec.chunks.front_mut().expect(
                "remaining_to_drain > 0 with no detached chunk implies at least one chunk remains.",
            );

            // Partial chunk: pop directly.
            if self.remaining_to_drain < front.len() {
                let item = front.pop_front().expect(
                    "front.len() > remaining_to_drain > 0 implies front chunk is non-empty",
                );
                self.chunked_vec.length -= 1;
                self.remaining_to_drain -= 1;
                return Some(item);
            }
            // Entire chunk fits in remaining count so take the entire chunk.
            else {
                let full_chunk =
                    self.chunked_vec.chunks.pop_front().expect(
                        "front chunk presence was just verified via chunks.front_mut() above.",
                    );
                self.chunked_vec.length -= full_chunk.len();

                let mut iter = full_chunk.into_iter();
                if let Some(item) = iter.next() {
                    self.remaining_to_drain -= 1;
                    if iter.len() > 0 {
                        self.current_iter = Some(iter);
                    }
                    return Some(item);
                }
                // Empty chunk (if any existed); continue to the next chunk.
            }
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining_to_drain, Some(self.remaining_to_drain))
    }
}

impl ExactSizeIterator for DrainFront<'_> {}
impl FusedIterator for DrainFront<'_> {}

impl<'a> Drop for DrainFront<'a> {
    fn drop(&mut self) {
        // Elements in `current_iter` are already detached and subtracted from `length`;
        // dropping the `current_iter` field automatically drops them.
        let already_detached = self.current_iter.as_ref().map_or(0, ExactSizeIterator::len);
        let mut to_remove = self.remaining_to_drain - already_detached;
        self.remaining_to_drain = 0;

        while to_remove > 0 {
            let front = self
                .chunked_vec
                .chunks
                .front_mut()
                .expect("to_remove > 0 implies remaining elements still exists in chunks.");

            if to_remove < front.len() {
                self.chunked_vec.length -= to_remove;
                front.drain(..to_remove);
                break;
            } else {
                let full_chunk =
                    self.chunked_vec.chunks.pop_front().expect(
                        "front chunk presence was just verified via chunks.front_mut() above.",
                    );
                self.chunked_vec.length -= full_chunk.len();
                to_remove -= full_chunk.len();
                drop(full_chunk);
            }
        }
    }
}

impl<'a> Iterator for Range<'a> {
    type Item = &'a Data;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        loop {
            // Try to yield from slice_a.
            if let Some((first, rest)) = self.slice_a.split_first() {
                self.slice_a = rest;
                self.remaining -= 1;
                return Some(first);
            }

            // Try to yeild from slice_b.
            if let Some((first, rest)) = self.slice_b.split_first() {
                self.slice_b = rest;
                self.remaining -= 1;
                return Some(first);
            }

            // Current chunk exhausted; advance to next chunk.
            self.current_chunk_idx += 1;
            if self.current_chunk_idx >= self.chunked_vec.chunks.len() {
                return None;
            }

            // Get slices from next chunk.
            let next_chunk = &self.chunked_vec.chunks[self.current_chunk_idx];
            let (s1, s2) = next_chunk.as_slices();
            self.slice_a = s1;
            self.slice_b = s2;
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<'a> ExactSizeIterator for Range<'a> {}

/// Slice VecDeque into two contiguous ring-buffer slices sliced from offset(Inclusive).
fn slice_vecdeque(deque: &VecDeque<Data>, offset: usize) -> (&[Data], &[Data]) {
    let (s1, s2) = deque.as_slices();
    // Offset within range of the first contiguous ring-buffer slice.
    if offset < s1.len() {
        (&s1[offset..], s2)
    }
    // Offset within second slice.
    else {
        let second_offset = offset - s1.len();
        (&[], &s2[second_offset..])
    }
}
