use std::{
    cmp,
    collections::{
        VecDeque,
        vec_deque::{self, IntoIter},
    },
    error::Error,
    fmt,
    iter::FusedIterator,
    ops::{Bound, Index, IndexMut, RangeBounds},
};

/// Error returned when an index exceeds the valid bounds for insertion.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct IndexOutOfRange;

impl fmt::Display for IndexOutOfRange {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("index out of range")
    }
}

impl Error for IndexOutOfRange {}

#[derive(Clone, Debug)]
pub struct ChunkedVec<T> {
    chunks: VecDeque<VecDeque<T>>,
    chunk_capacity: usize,
    length: usize,
}

pub struct DrainFront<'a, T> {
    chunked_vec: &'a mut ChunkedVec<T>,
    current_iter: Option<IntoIter<T>>,
    remaining_to_drain: usize,
}

pub struct Range<'a, T> {
    chunked_vec: &'a ChunkedVec<T>,
    front_chunk_idx: usize,
    front_slice_a: &'a [T],
    front_slice_b: &'a [T],
    back_chunk_idx: usize,
    back_slice_a: &'a [T],
    back_slice_b: &'a [T],
    remaining: usize,
}

impl<T> ChunkedVec<T> {
    /// Get a new list with chunk capacity of 512 elements.
    pub fn new() -> Self {
        let wrapper = VecDeque::new();
        Self {
            chunks: wrapper,
            chunk_capacity: 512,
            length: 0,
        }
    }

    /// Get a new list with given chunk capacity.
    /// Minimum capacity is clamped to 2.
    pub fn with_chunk_capacity(chunk_capacity: usize) -> Self {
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

    pub fn is_empty(&self) -> bool {
        self.length == 0
    }

    /// Returns the configured maximum number of elements per chunk.
    pub fn chunk_capacity(&self) -> usize {
        self.chunk_capacity
    }

    /// Removes all elements from the `ChunkedVec`.
    pub fn clear(&mut self) {
        self.chunks.clear();
        self.length = 0;
    }

    fn is_chunk_full(&self, chunk: &VecDeque<T>) -> bool {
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

    /// Returns an immutable reference to the element at `index`, or `None` if out of bounds.
    pub fn get(&self, index: usize) -> Option<&T> {
        let (chunk_index, inner_index) = self.get_chunk_and_inner_index(index)?;
        Some(&self.chunks[chunk_index][inner_index])
    }

    /// Returns a mutable reference to the element at `index`, or `None` if out of bounds.
    pub fn get_mut(&mut self, index: usize) -> Option<&mut T> {
        let (chunk_index, inner_index) = self.get_chunk_and_inner_index(index)?;
        Some(&mut self.chunks[chunk_index][inner_index])
    }

    /// Returns an immutable reference to the first element, or `None` if empty.
    pub fn front(&self) -> Option<&T> {
        self.chunks.front().and_then(|c| c.front())
    }

    /// Returns a mutable reference to the first element, or `None` if empty.
    pub fn front_mut(&mut self) -> Option<&mut T> {
        self.chunks.front_mut().and_then(|c| c.front_mut())
    }

    /// Returns an immutable reference to the last element, or `None` if empty.
    pub fn back(&self) -> Option<&T> {
        self.chunks.back().and_then(|c| c.back())
    }

    /// Returns a mutable reference to the last element, or `None` if empty.
    pub fn back_mut(&mut self) -> Option<&mut T> {
        self.chunks.back_mut().and_then(|c| c.back_mut())
    }

    /// Appends an owned element to the front of the first chunk.
    pub fn push_front(&mut self, value: T) {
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

    /// Appends an owned element to the back of the last chunk.
    pub fn push_back(&mut self, value: T) {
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

    /// Insert a value at the given index by shifting elements at and after `index` to the right.
    ///
    /// # Returns
    /// `Err(IndexOutOfRange)` if `index > self.len()`, else `Ok(())`.
    pub fn insert(&mut self, index: usize, value: T) -> Result<(), IndexOutOfRange> {
        if index == self.length {
            self.push_back(value);
            return Ok(());
        }

        // Return if index is out of range.
        let Some((chunk_index, index)) = self.get_chunk_and_inner_index(index) else {
            return Err(IndexOutOfRange);
        };

        // If target chunk has enough space.
        if self.chunks[chunk_index].len() < self.chunk_capacity {
            if index == 0 {
                self.chunks[chunk_index].push_front(value);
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

    /// Attempts to merge chunk at index `chunk_index` with its next neighbour.
    /// Let N be the chunk at `chunk_index` and N+1 be its immediate next neighbour.
    /// Merging happens if `len(N) + len(N+1) <= chunk_capacity * 3 / 4`.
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

    /// Attempts to merge chunk at index `chunk_index` with its previous neighbour.
    /// Let N be the chunk at `chunk_index` and N-1 be its immediate previous neighbour.
    /// Merging happens if `len(N) + len(N-1) <= chunk_capacity * 3 / 4`.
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
    fn merge_chunks(&mut self, chunk_index: usize) {
        if self.merge_chunk_with_prev_chunk(chunk_index) {
            return;
        }
        self.merge_chunk_with_next_chunk(chunk_index);
    }

    /// Removes the last element of the list and returns it or `None` if list is empty.
    pub fn pop_back(&mut self) -> Option<T> {
        if self.is_empty() {
            None
        } else {
            // unwrap safe as list isn't empty and back should contain atleast one element as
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
    pub fn pop_front(&mut self) -> Option<T> {
        if self.is_empty() {
            None
        } else {
            // unwrap safe as list isn't empty and front should contain atleast one element as
            // empty front chunks are dropped.
            let data = self.chunks.front_mut().unwrap().pop_front();

            if self.chunks.front().is_some_and(|c| c.is_empty()) {
                self.chunks.pop_front();
            }

            self.length -= 1;

            data
        }
    }

    /// Removes and returns the element at `index`, or `None` if `index` is out of bounds.
    pub fn remove(&mut self, index: usize) -> Option<T> {
        let (chunk_index, index) = self.get_chunk_and_inner_index(index)?;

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

        Some(data)
    }

    /// Appends all elements of `other` to the back of `self`, consuming `other`.
    pub fn append(&mut self, mut other: VecDeque<T>) {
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
    pub fn iter(&self) -> impl DoubleEndedIterator<Item = &T> {
        self.chunks.iter().flatten()
    }

    /// Mutable iterator across all elements in all chunks from front to back.
    pub fn iter_mut(&mut self) -> impl DoubleEndedIterator<Item = &mut T> {
        self.chunks.iter_mut().flatten()
    }

    /// Drain the count number of elements from the front of the list by taking ownership of them.
    pub fn drain_front(&mut self, count: usize) -> DrainFront<'_, T> {
        let actual_count = count.min(self.length);
        DrainFront {
            chunked_vec: self,
            current_iter: None,
            remaining_to_drain: actual_count,
        }
    }

    pub fn range<R>(&self, bounds: R) -> Range<'_, T>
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
                front_chunk_idx: self.chunks.len(),
                front_slice_a: &[],
                front_slice_b: &[],
                back_chunk_idx: 0,
                back_slice_a: &[],
                back_slice_b: &[],
                remaining: 0,
            };
        }

        let remaining = end - start;
        let (front_chunk_idx, front_offset) = self
            .get_chunk_and_inner_index(start)
            .expect("Index within bounds expected valid chunk_index and offset");
        let (front_slice_a, front_slice_b) =
            slice_vecdeque_from(&self.chunks[front_chunk_idx], front_offset);

        let (back_chunk_idx, last_offset) = self
            .get_chunk_and_inner_index(end - 1)
            .expect("Index within bounds expected valid chunk_index and offset");
        let (back_slice_a, back_slice_b) =
            slice_vecdeque_to(&self.chunks[back_chunk_idx], last_offset + 1);

        Range {
            chunked_vec: self,
            front_chunk_idx,
            front_slice_a,
            front_slice_b,
            back_chunk_idx,
            back_slice_a,
            back_slice_b,
            remaining,
        }
    }
}

impl<T> Default for ChunkedVec<T> {
    fn default() -> Self {
        Self::new()
    }
}

impl<T: PartialEq> PartialEq for ChunkedVec<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && self.iter().eq(other.iter())
    }
}

impl<T: Eq> Eq for ChunkedVec<T> {}

impl<T> Index<usize> for ChunkedVec<T> {
    type Output = T;

    fn index(&self, index: usize) -> &Self::Output {
        self.get(index).expect("index out of bounds")
    }
}

impl<T> IndexMut<usize> for ChunkedVec<T> {
    fn index_mut(&mut self, index: usize) -> &mut Self::Output {
        self.get_mut(index).expect("index out of bounds")
    }
}

impl<T> Extend<T> for ChunkedVec<T> {
    fn extend<I: IntoIterator<Item = T>>(&mut self, iter: I) {
        let mut iter = iter.into_iter();

        // Top off the current back chunk if it has remaining capacity.
        if let Some(back) = self.chunks.back_mut() {
            let space = self.chunk_capacity.saturating_sub(back.len());
            if space > 0 {
                let before = back.len();
                back.extend(iter.by_ref().take(space));
                self.length += back.len() - before;
                if back.len() < self.chunk_capacity {
                    return;
                }
            }
        }

        let (lower, _) = iter.size_hint();
        if lower > 0 {
            self.chunks.reserve(lower.div_ceil(self.chunk_capacity));
        }

        while let Some(first) = iter.next() {
            let mut chunk = VecDeque::with_capacity(self.chunk_capacity);
            chunk.push_back(first);
            chunk.extend(iter.by_ref().take(self.chunk_capacity - 1));
            self.length += chunk.len();
            self.chunks.push_back(chunk);
        }
    }
}

impl<T> FromIterator<T> for ChunkedVec<T> {
    fn from_iter<I: IntoIterator<Item = T>>(iter: I) -> Self {
        let mut chunked_vec = Self::new();
        chunked_vec.extend(iter);
        chunked_vec
    }
}

impl<T> IntoIterator for ChunkedVec<T> {
    type Item = T;
    type IntoIter = std::iter::Flatten<vec_deque::IntoIter<VecDeque<T>>>;

    fn into_iter(self) -> Self::IntoIter {
        self.chunks.into_iter().flatten()
    }
}

impl<T> From<VecDeque<T>> for ChunkedVec<T> {
    fn from(value: VecDeque<T>) -> Self {
        let mut chunked_vec = Self::new();
        chunked_vec.append(value);
        chunked_vec
    }
}

impl<T> From<Vec<T>> for ChunkedVec<T> {
    fn from(value: Vec<T>) -> Self {
        Self::from(VecDeque::from(value))
    }
}

impl<'a, T> Iterator for DrainFront<'a, T> {
    type Item = T;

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

impl<T> ExactSizeIterator for DrainFront<'_, T> {}
impl<T> FusedIterator for DrainFront<'_, T> {}

impl<'a, T> Drop for DrainFront<'a, T> {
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

impl<'a, T> Iterator for Range<'a, T> {
    type Item = &'a T;

    fn next(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        loop {
            // Try to yield from front_slice_a.
            if let Some((first, rest)) = self.front_slice_a.split_first() {
                self.front_slice_a = rest;
                self.remaining -= 1;
                return Some(first);
            }

            // Try to yield from front_slice_b.
            if let Some((first, rest)) = self.front_slice_b.split_first() {
                self.front_slice_b = rest;
                self.remaining -= 1;
                return Some(first);
            }

            // Current chunk exhausted; advance to next chunk.
            self.front_chunk_idx += 1;
            if self.front_chunk_idx >= self.chunked_vec.chunks.len() {
                return None;
            }

            // Get slices from next chunk.
            let next_chunk = &self.chunked_vec.chunks[self.front_chunk_idx];
            let (s1, s2) = next_chunk.as_slices();
            self.front_slice_a = s1;
            self.front_slice_b = s2;
        }
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        (self.remaining, Some(self.remaining))
    }
}

impl<'a, T> DoubleEndedIterator for Range<'a, T> {
    fn next_back(&mut self) -> Option<Self::Item> {
        if self.remaining == 0 {
            return None;
        }

        loop {
            if let Some((last, rest)) = self.back_slice_b.split_last() {
                self.back_slice_b = rest;
                self.remaining -= 1;
                return Some(last);
            }

            if let Some((last, rest)) = self.back_slice_a.split_last() {
                self.back_slice_a = rest;
                self.remaining -= 1;
                return Some(last);
            }

            if self.back_chunk_idx == 0 {
                return None;
            }
            self.back_chunk_idx -= 1;

            let prev_chunk = &self.chunked_vec.chunks[self.back_chunk_idx];
            let (s1, s2) = prev_chunk.as_slices();
            self.back_slice_a = s1;
            self.back_slice_b = s2;
        }
    }
}

impl<'a, T> ExactSizeIterator for Range<'a, T> {}
impl<'a, T> FusedIterator for Range<'a, T> {}

/// Slice VecDeque into two contiguous ring-buffer slices starting at `offset` (inclusive).
fn slice_vecdeque_from<T>(deque: &VecDeque<T>, offset: usize) -> (&[T], &[T]) {
    let (s1, s2) = deque.as_slices();
    if offset < s1.len() {
        (&s1[offset..], s2)
    } else {
        let second_offset = offset - s1.len();
        (&[], &s2[second_offset..])
    }
}

/// Slice VecDeque into two contiguous ring-buffer slices ending at `end` (exclusive).
fn slice_vecdeque_to<T>(deque: &VecDeque<T>, end: usize) -> (&[T], &[T]) {
    let (s1, s2) = deque.as_slices();
    if end <= s1.len() {
        (&s1[..end], &[])
    } else {
        (s1, &s2[..end - s1.len()])
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_from_collect_extend_and_eq() {
        let a: ChunkedVec<i32> = (0..15).collect();
        let mut b = ChunkedVec::with_chunk_capacity(4);
        b.extend(0..10);
        b.extend(10..15);
        assert_eq!(a, b);
        assert_eq!(ChunkedVec::<i32>::default().len(), 0);
        assert_eq!(ChunkedVec::from((0..15).collect::<Vec<_>>()), a);
        assert_eq!(ChunkedVec::from((0..15).collect::<VecDeque<_>>()), a);
    }

    #[test]
    fn get_get_mut_front_back_and_clear() {
        let mut vec = ChunkedVec::with_chunk_capacity(3);
        assert_eq!(vec.front(), None);
        assert_eq!(vec.back(), None);
        assert_eq!(vec.get(0), None);

        vec.extend(0..8);
        assert_eq!(vec.chunk_capacity(), 3);
        assert_eq!(vec.front(), Some(&0));
        assert_eq!(vec.back(), Some(&7));
        for i in 0..8 {
            assert_eq!(vec.get(i), Some(&i));
        }
        assert_eq!(vec.get(8), None);

        *vec.front_mut().unwrap() = 100;
        *vec.back_mut().unwrap() = 200;
        *vec.get_mut(3).unwrap() = 300;
        vec[4] = 400;
        assert_eq!(vec[0], 100);
        assert_eq!(vec[3], 300);
        assert_eq!(vec[4], 400);
        assert_eq!(vec[7], 200);

        vec.clear();
        assert!(vec.is_empty());
        assert_eq!(vec.front(), None);
        assert_eq!(vec.back(), None);
    }

    #[test]
    fn insert_and_remove_across_chunks() {
        let mut vec = ChunkedVec::with_chunk_capacity(4);
        vec.extend(0..12);

        assert_eq!(vec.insert(13, 99), Err(IndexOutOfRange));
        assert_eq!(vec.insert(12, 12), Ok(()));
        assert_eq!(vec.insert(0, -1), Ok(()));
        assert_eq!(vec.insert(5, 500), Ok(()));
        assert_eq!(vec.insert(8, 800), Ok(()));

        let mut expected: Vec<i32> = (0..12).collect();
        expected.push(12);
        expected.insert(0, -1);
        expected.insert(5, 500);
        expected.insert(8, 800);
        assert_eq!(vec.iter().copied().collect::<Vec<_>>(), expected);

        assert_eq!(vec.remove(100), None);
        for idx in [8, 5, 0, vec.len() - 4] {
            let v = vec.remove(idx);
            let e = expected.remove(idx);
            assert_eq!(v, Some(e));
        }
        assert_eq!(vec.iter().copied().collect::<Vec<_>>(), expected);
    }

    #[test]
    fn append_fast_paths_and_bulk_split() {
        let mut vec = ChunkedVec::with_chunk_capacity(4);
        vec.extend(0..2);

        // Fits in existing back chunk.
        vec.append(VecDeque::from([2, 3]));
        // Oversized capacity triggers chunked copy instead of pinning large allocation.
        let mut oversized = VecDeque::with_capacity(64);
        oversized.extend([4, 5]);
        vec.append(oversized);
        // Multi-chunk append.
        vec.append((6..17).collect());

        assert_eq!(vec.len(), 17);
        assert_eq!(
            vec.iter().copied().collect::<Vec<_>>(),
            (0..17).collect::<Vec<_>>()
        );
    }

    #[test]
    fn drain_front_drop_and_leak_safety() {
        let mut vec: ChunkedVec<usize> = ChunkedVec::with_chunk_capacity(4);
        vec.extend(0..15);

        // Partial consume + drop removes remaining items.
        {
            let mut drain = vec.drain_front(9);
            assert_eq!(drain.len(), 9);
            assert_eq!(drain.next(), Some(0));
            assert_eq!(drain.next(), Some(1));
            assert_eq!(drain.len(), 7);
        }
        assert_eq!(vec.len(), 6);
        assert_eq!(
            vec.iter().copied().collect::<Vec<_>>(),
            vec![9, 10, 11, 12, 13, 14]
        );

        // Leaking DrainFront mid-chunk preserves `len()` invariant.
        let mut drain = vec.drain_front(5);
        assert_eq!(drain.next(), Some(9));
        std::mem::forget(drain);
        assert_eq!(vec.len(), vec.iter().count());
    }

    #[test]
    fn range_forward_backward_and_bounds() {
        let mut vec = ChunkedVec::with_chunk_capacity(4);
        vec.extend(0..12);

        let mut r = vec.range(2..10);
        assert_eq!(r.len(), 8);
        assert_eq!(r.next(), Some(&2));
        assert_eq!(r.next_back(), Some(&9));
        assert_eq!(r.next(), Some(&3));
        assert_eq!(r.next_back(), Some(&8));
        assert_eq!(r.len(), 4);
        assert_eq!(r.copied().collect::<Vec<_>>(), vec![4, 5, 6, 7]);

        assert_eq!(vec.range(5..=7).copied().collect::<Vec<_>>(), vec![5, 6, 7]);
        assert_eq!(vec.range(usize::MAX..).len(), 0);
        assert_eq!(vec.range(..=usize::MAX).len(), 12);
        assert_eq!(vec.range(8..3).len(), 0);
    }
}
