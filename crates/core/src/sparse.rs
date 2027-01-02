//! Compact sparse adjacency matrices for graph algorithms.
//!
//! The persistent graph remains the source of truth. This CSR projection is
//! intentionally small and rebuildable, so analytics can use matrix math
//! without turning a mostly-empty graph into a dense allocation.

/// Bytes [`Rows`] holds per row, beside its items.
pub const ROW_BYTES: usize = std::mem::size_of::<Span>();
/// Items of the largest block [`Rows`] adds at once, unless one row is longer.
const BLOCK: usize = 1 << 20;
const FIRST_BLOCK: usize = 16;

#[derive(Debug, Clone, Copy)]
struct Span {
    block: u32,
    start: u32,
    len: u32,
}

/// One list of items per row, appended in row order: [`ROW_BYTES`] per row, and the items in
/// blocks, so that a list of unknown length grows without being copied or doubled. At most a
/// quarter of the room, and one block, is unused.
///
/// `control` gets the bytes of every allocation before it is made, and 0 at checkpoints.
#[derive(Debug, Clone)]
pub struct Rows<T> {
    spans: Vec<Span>,
    blocks: Vec<Vec<T>>,
    /// Where the open row starts in the last block.
    open: usize,
    /// Items the blocks have room for, and items of the finished rows.
    room: usize,
    items: usize,
}

/// An entry of a row: where it leads and how much it weighs.
pub trait Entry: Copy {
    fn column(&self) -> usize;
    fn weight(&self) -> f64;
}
/// A bare column weighs 1.
impl Entry for u32 {
    fn column(&self) -> usize {
        *self as usize
    }
    fn weight(&self) -> f64 {
        1.0
    }
}
impl Entry for (u32, f32) {
    fn column(&self) -> usize {
        self.0 as usize
    }
    fn weight(&self) -> f64 {
        f64::from(self.1)
    }
}
/// A column and a double in 12 bytes, where a pair of them would take 16.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct Weighted {
    column: u32,
    bits: [u32; 2],
}
impl Weighted {
    pub fn new(column: u32, weight: f64) -> Self {
        let bits = weight.to_bits();
        Self {
            column,
            bits: [(bits >> 32) as u32, bits as u32],
        }
    }
}
impl Entry for Weighted {
    fn column(&self) -> usize {
        self.column as usize
    }
    fn weight(&self) -> f64 {
        f64::from_bits(u64::from(self.bits[0]) << 32 | u64::from(self.bits[1]))
    }
}

impl<T: PartialEq> PartialEq for Rows<T> {
    fn eq(&self, other: &Self) -> bool {
        self.len() == other.len() && (0..self.len()).all(|row| self.row(row) == other.row(row))
    }
}

impl<T> Default for Rows<T> {
    fn default() -> Self {
        Self {
            spans: Vec::new(),
            blocks: Vec::new(),
            open: 0,
            room: 0,
            items: 0,
        }
    }
}

impl<T> Rows<T> {
    /// Finished rows.
    pub fn len(&self) -> usize {
        self.spans.len()
    }
    pub fn is_empty(&self) -> bool {
        self.spans.is_empty()
    }
    /// Items of every finished row.
    pub fn items(&self) -> usize {
        self.items
    }
    pub fn row(&self, row: usize) -> &[T] {
        let Span { block, start, len } = self.spans[row];
        if len == 0 {
            return &[];
        }
        &self.blocks[block as usize][start as usize..][..len as usize]
    }
    /// Bytes held, without what the allocator adds.
    pub fn allocated_bytes(&self) -> usize {
        self.spans.capacity() * ROW_BYTES + self.room * std::mem::size_of::<T>()
    }
}

fn reserved<T, E: From<SparseMatrixError>>(count: usize) -> Result<Vec<T>, E> {
    let mut items = Vec::new();
    items
        .try_reserve_exact(count)
        .map_err(|_| SparseMatrixError::Capacity)?;
    Ok(items)
}

impl<T: Copy> Rows<T> {
    /// Room for `rows` rows.
    pub fn with_rows<E: From<SparseMatrixError>>(
        rows: usize,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Self, E> {
        if rows > u32::MAX as usize {
            return Err(SparseMatrixError::Capacity.into());
        }
        control(rows * ROW_BYTES)?;
        Ok(Self {
            spans: reserved(rows)?,
            ..Self::default()
        })
    }
    /// Adds an item to the open row.
    #[inline]
    pub fn push<E: From<SparseMatrixError>>(
        &mut self,
        item: T,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<(), E> {
        if self.blocks.last().is_none_or(|b| b.len() == b.capacity()) {
            self.grow(control)?;
        }
        self.blocks.last_mut().expect("a block").push(item);
        Ok(())
    }
    /// A new block, to which the open row moves: a row is always in one piece.
    fn grow<E: From<SparseMatrixError>>(
        &mut self,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<(), E> {
        let open = self.blocks.last().map_or(0, |b| b.len() - self.open);
        let room = (self.room / 4).clamp(FIRST_BLOCK, BLOCK).max(2 * open);
        if open >= u32::MAX as usize / 2 || self.blocks.len() == u32::MAX as usize {
            return Err(SparseMatrixError::Capacity.into());
        }
        control(room * std::mem::size_of::<T>())?;
        let mut block = reserved::<T, E>(room)?;
        if let Some(last) = self.blocks.last_mut() {
            block.extend_from_slice(&last[self.open..]);
            last.truncate(self.open);
            if last.is_empty() {
                self.room -= last.capacity();
                self.blocks.pop();
            }
        }
        self.room += block.capacity();
        self.blocks.push(block);
        self.open = 0;
        Ok(())
    }
    /// The items of the open row.
    pub fn open_row(&mut self) -> &mut [T] {
        let open = self.open;
        self.blocks.last_mut().map_or(&mut [], |b| &mut b[open..])
    }
    /// Ends the open row, of which the first `keep` items stay.
    pub fn end_row(&mut self, keep: usize) {
        let block = self.blocks.len().saturating_sub(1) as u32;
        if let Some(last) = self.blocks.last_mut() {
            last.truncate(self.open + keep);
        }
        self.spans.push(Span {
            block,
            start: self.open as u32,
            len: keep as u32,
        });
        self.open += keep;
        self.items += keep;
    }
}

impl<T: Entry> Rows<T> {
    /// For each of `columns` columns the rows that lead to it, ascending, in one exact block.
    pub fn transposed<E: From<SparseMatrixError>>(
        &self,
        columns: usize,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Rows<u32>, E> {
        if self.items > u32::MAX as usize {
            return Err(SparseMatrixError::Capacity.into());
        }
        let mut found = Rows::with_rows(columns, control)?;
        found.spans.resize(
            columns,
            Span {
                block: 0,
                start: 0,
                len: 0,
            },
        );
        for row in 0..self.len() {
            control(0)?;
            for item in self.row(row) {
                found.spans[item.column()].len += 1;
            }
        }
        let mut start = 0;
        for span in &mut found.spans {
            span.start = start;
            start += std::mem::take(&mut span.len);
        }
        control(self.items * std::mem::size_of::<u32>())?;
        let mut block = reserved::<u32, E>(self.items)?;
        block.resize(self.items, 0);
        for row in 0..self.len() {
            control(0)?;
            for item in self.row(row) {
                let span = &mut found.spans[item.column()];
                block[(span.start + span.len) as usize] = row as u32;
                span.len += 1;
            }
        }
        found.room = block.capacity();
        found.items = block.len();
        found.open = block.len();
        found.blocks.push(block);
        Ok(found)
    }

    /// Weak connectivity ignores direction and weights. Union by size and path compression use
    /// 3*N usize slots of requested backing storage, including results; allocator overhead is
    /// excluded. Checks before allocation and after at most 1024 node/edge/root steps.
    pub fn weak_components_with_check(
        &self,
        should_stop: impl FnMut() -> bool,
    ) -> Result<ComponentsResult, SparseMatrixError> {
        let mut check = ComponentCheck {
            should_stop,
            remaining: 0,
        };
        let mut parents = check.buffer(self.len())?;
        for node in 0..self.len() {
            check.step()?;
            parents.push(node);
        }
        let mut sizes = check.filled(self.len(), 1usize)?;
        for row in 0..self.len() {
            check.step()?;
            for item in self.row(row) {
                check.step()?;
                let mut a = component_root(&mut parents, row, &mut check)?;
                let mut b = component_root(&mut parents, item.column(), &mut check)?;
                if a != b {
                    if sizes[a] < sizes[b] {
                        std::mem::swap(&mut a, &mut b);
                    }
                    parents[b] = a;
                    sizes[a] += sizes[b];
                }
            }
        }
        let mut minima = check.filled(self.len(), usize::MAX)?;
        for node in 0..self.len() {
            check.step()?;
            let root = component_root(&mut parents, node, &mut check)?;
            parents[node] = root;
            minima[root] = minima[root].min(node);
        }
        for size in &mut sizes {
            check.step()?;
            *size = 0;
        }
        for parent in &mut parents {
            check.step()?;
            *parent = minima[*parent];
            sizes[*parent] += 1;
        }
        check.check()?;
        Ok(ComponentsResult {
            components: parents,
            sizes,
        })
    }

    /// See [`SparseMatrix::pagerank_until`]. Every column must be a row and no weight negative.
    pub fn pagerank_with_check(
        &self,
        max_iterations: usize,
        damping: f64,
        tolerance: f64,
        should_stop: impl FnMut() -> bool,
    ) -> Result<PageRankResult, SparseMatrixError> {
        let mut check = ComponentCheck {
            should_stop,
            remaining: 0,
        };
        if !(0.0..=1.0).contains(&damping) || !damping.is_finite() {
            return Err(SparseMatrixError::InvalidDamping);
        }
        if max_iterations == 0 || max_iterations > 1000 {
            return Err(SparseMatrixError::InvalidIterations);
        }
        if !tolerance.is_finite() || tolerance < 0.0 {
            return Err(SparseMatrixError::InvalidTolerance);
        }
        if self.is_empty() {
            return Ok(PageRankResult {
                scores: vec![],
                iterations: 0,
                converged: true,
                residual: 0.0,
            });
        }
        let n = self.len() as f64;
        let mut rank = vec![1.0 / n; self.len()];
        let mut next = vec![0.0; self.len()];
        let totals: Vec<f64> = (0..self.len())
            .map(|row| self.row(row).iter().map(Entry::weight).sum())
            .collect();
        let mut residual = 0.0;
        for iteration in 1..=max_iterations {
            let dangling: f64 = totals
                .iter()
                .zip(&rank)
                .filter(|(total, _)| **total == 0.0)
                .map(|(_, rank)| rank)
                .sum();
            let base = (1.0 - damping) / n + damping * dangling / n;
            next.fill(base);
            check.check()?;
            for (row, source_rank) in rank.iter().copied().enumerate() {
                check.step()?;
                let total = totals[row];
                if total == 0.0 {
                    continue;
                }
                for item in self.row(row) {
                    next[item.column()] += damping * source_rank * (item.weight() / total);
                }
            }
            residual = rank.iter().zip(&next).map(|(a, b)| (a - b).abs()).sum();
            std::mem::swap(&mut rank, &mut next);
            if tolerance > 0.0 && residual <= tolerance {
                return Ok(PageRankResult {
                    scores: rank,
                    iterations: iteration,
                    converged: true,
                    residual,
                });
            }
        }
        Ok(PageRankResult {
            scores: rank,
            iterations: max_iterations,
            converged: false,
            residual,
        })
    }

    /// Dijkstra's algorithm: the least sum of weights from `source` to every row, infinite where
    /// it does not lead. No weight may be negative.
    pub fn distances<E: From<SparseMatrixError>>(
        &self,
        source: usize,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Vec<f64>, E> {
        control(self.len() * std::mem::size_of::<f64>())?;
        let mut best: Vec<f64> = reserved(self.len())?;
        best.resize(self.len(), f64::INFINITY);
        best[source] = 0.0;
        // Weights are never negative, so their bits sort as they do.
        let mut heap = std::collections::BinaryHeap::new();
        heap.push(std::cmp::Reverse((0u64, source as u32)));
        while let Some(std::cmp::Reverse((bits, row))) = heap.pop() {
            control(0)?;
            let so_far = f64::from_bits(bits);
            if so_far > best[row as usize] {
                continue;
            }
            for item in self.row(row as usize) {
                let total = so_far + item.weight();
                if total < best[item.column()] {
                    best[item.column()] = total;
                    if heap.len() == heap.capacity() {
                        let more = heap.len().max(FIRST_BLOCK);
                        control(more * std::mem::size_of::<(u64, u32)>())?;
                        heap.try_reserve_exact(more)
                            .map_err(|_| SparseMatrixError::Capacity)?;
                    }
                    heap.push(std::cmp::Reverse((total.to_bits(), item.column() as u32)));
                }
            }
        }
        Ok(best)
    }
}

/// Entries in row order, by column within a row, each coordinate once: 8 bytes per entry.
#[derive(Debug, Clone, PartialEq)]
pub struct SparseMatrix {
    cols: usize,
    entries: Rows<(u32, f32)>,
}

/// Builds a [`SparseMatrix`] row by row, without a second copy of its entries.
pub struct SparseMatrixBuilder {
    rows: usize,
    matrix: SparseMatrix,
    /// The longest row whose sorting was charged.
    sorted: usize,
}

impl SparseMatrixBuilder {
    pub fn new<E: From<SparseMatrixError>>(
        rows: usize,
        cols: usize,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<Self, E> {
        if cols > u32::MAX as usize {
            return Err(SparseMatrixError::Capacity.into());
        }
        Ok(Self {
            rows,
            matrix: SparseMatrix {
                cols,
                entries: Rows::with_rows(rows, control)?,
            },
            sorted: 0,
        })
    }
    /// Adds to `(row, col)`. Rows come in ascending order, the columns of one in any.
    pub fn add<E: From<SparseMatrixError>>(
        &mut self,
        row: usize,
        col: usize,
        value: f32,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<(), E> {
        if row >= self.rows || col >= self.matrix.cols || row < self.matrix.entries.len() {
            return Err(SparseMatrixError::IndexOutOfBounds { row, col }.into());
        }
        if !value.is_finite() {
            return Err(SparseMatrixError::NonFiniteValue.into());
        }
        self.end_rows(row, control)?;
        self.matrix.entries.push((col as u32, value), control)
    }
    /// Ends the open rows below `row`: duplicates are summed in the order they came.
    fn end_rows<E: From<SparseMatrixError>>(
        &mut self,
        row: usize,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<(), E> {
        while self.matrix.entries.len() < row {
            let open = self.matrix.entries.open_row();
            if !open.is_sorted_by_key(|e| e.0) {
                // The room a stable sort takes.
                if open.len() > self.sorted {
                    control((open.len() - self.sorted) * std::mem::size_of::<(u32, f32)>())?;
                    self.sorted = open.len();
                }
                open.sort_by_key(|e| e.0);
            }
            let (mut kept, mut next) = (0, 0);
            while next < open.len() {
                let (col, mut sum) = open[next];
                next += 1;
                while next < open.len() && open[next].0 == col {
                    sum += open[next].1;
                    if !sum.is_finite() {
                        return Err(SparseMatrixError::NonFiniteValue.into());
                    }
                    next += 1;
                }
                if sum != 0.0 {
                    open[kept] = (col, sum);
                    kept += 1;
                }
            }
            self.matrix.entries.end_row(kept);
        }
        Ok(())
    }
    pub fn finish<E: From<SparseMatrixError>>(
        mut self,
        control: &mut impl FnMut(usize) -> Result<(), E>,
    ) -> Result<SparseMatrix, E> {
        self.end_rows(self.rows, control)?;
        Ok(self.matrix)
    }
}

#[derive(Debug, Clone, PartialEq)]
pub struct PageRankResult {
    pub scores: Vec<f64>,
    pub iterations: usize,
    pub converged: bool,
    /// L1 distance between the final two iterations.
    pub residual: f64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ComponentsResult {
    /// Minimum CSR node index of each node's component.
    pub components: Vec<usize>,
    /// Component size at its representative; zero at other indices.
    pub sizes: Vec<usize>,
}

struct ComponentCheck<F> {
    should_stop: F,
    remaining: usize,
}
impl<F: FnMut() -> bool> ComponentCheck<F> {
    fn check(&mut self) -> Result<(), SparseMatrixError> {
        if (self.should_stop)() {
            return Err(SparseMatrixError::Interrupted);
        }
        self.remaining = 1024;
        Ok(())
    }
    fn step(&mut self) -> Result<(), SparseMatrixError> {
        if self.remaining == 0 {
            self.check()?;
        }
        self.remaining -= 1;
        Ok(())
    }
    fn buffer<T>(&mut self, count: usize) -> Result<Vec<T>, SparseMatrixError> {
        self.check()?;
        let mut values = Vec::new();
        values
            .try_reserve_exact(count)
            .map_err(|_| SparseMatrixError::Capacity)?;
        Ok(values)
    }
    fn filled<T: Copy>(&mut self, count: usize, value: T) -> Result<Vec<T>, SparseMatrixError> {
        let mut values = self.buffer(count)?;
        for _ in 0..count {
            self.step()?;
            values.push(value);
        }
        Ok(values)
    }
}

fn component_root<F: FnMut() -> bool>(
    parents: &mut [usize],
    mut node: usize,
    check: &mut ComponentCheck<F>,
) -> Result<usize, SparseMatrixError> {
    while parents[node] != node {
        check.step()?;
        parents[node] = parents[parents[node]];
        node = parents[node];
    }
    Ok(node)
}

impl SparseMatrix {
    /// Builds a CSR matrix from `(row, column, value)` entries.
    /// Duplicate coordinates are summed, which is useful when several graph
    /// events contribute weight to the same pair of nodes.
    pub fn from_entries(
        rows: usize,
        cols: usize,
        entries: impl IntoIterator<Item = (usize, usize, f32)>,
    ) -> Result<Self, SparseMatrixError> {
        let control = &mut |_| Ok::<_, SparseMatrixError>(());
        let mut matrix = SparseMatrixBuilder::new(rows, cols, control)?;
        let mut entries: Vec<_> = entries.into_iter().collect();
        entries.sort_by_key(|&(row, _, _)| row);
        for (row, col, value) in entries {
            matrix.add(row, col, value, control)?;
        }
        matrix.finish(control)
    }

    pub fn shape(&self) -> (usize, usize) {
        (self.entries.len(), self.cols)
    }
    pub fn non_zero_count(&self) -> usize {
        self.entries.items()
    }

    /// Bytes held by the rows and their entries; excludes allocator metadata and
    /// temporary construction/algorithm buffers. Not process RSS.
    pub fn allocated_bytes(&self) -> usize {
        self.entries.allocated_bytes()
    }

    /// Directed, unweighted shortest hop depths over nonzero CSR entries.
    /// O(rows + visited entries) time and O(rows) temporary storage.
    pub fn breadth_first(
        &self,
        source: usize,
        max_depth: usize,
    ) -> Result<Vec<Option<usize>>, SparseMatrixError> {
        self.breadth_first_with(source, max_depth, |_, _| false)
    }

    /// One minimum-hop directed path; weights do not affect the chosen route.
    /// Ties follow CSR column order. No path within max_depth returns None.
    pub fn shortest_path(
        &self,
        source: usize,
        target: usize,
        max_depth: usize,
    ) -> Result<Option<Vec<usize>>, SparseMatrixError> {
        if target >= self.entries.len() {
            return Err(SparseMatrixError::IndexOutOfBounds {
                row: target,
                col: target,
            });
        }
        self.validate_bfs_source(source)?;
        if source == target {
            return Ok(Some(vec![source]));
        }
        let mut parents = vec![None; self.entries.len()];
        let depths = self.breadth_first_with(source, max_depth, |parent, node| {
            parents[node] = Some(parent);
            node == target
        })?;
        if depths[target].is_none() {
            return Ok(None);
        }
        let mut path = vec![target];
        let mut node = target;
        while node != source {
            node = parents[node].expect("visited non-source node has parent");
            path.push(node);
        }
        path.reverse();
        Ok(Some(path))
    }

    fn breadth_first_with(
        &self,
        source: usize,
        max_depth: usize,
        mut discover: impl FnMut(usize, usize) -> bool,
    ) -> Result<Vec<Option<usize>>, SparseMatrixError> {
        self.validate_bfs_source(source)?;
        let mut depths = vec![None; self.entries.len()];
        let mut queue = std::collections::VecDeque::from([source]);
        depths[source] = Some(0);
        while let Some(row) = queue.pop_front() {
            let depth = depths[row].expect("queued node has a depth");
            if depth >= max_depth {
                continue;
            }
            for &(target, _) in self.entries.row(row) {
                let target = target as usize;
                if depths[target].is_none() {
                    depths[target] = Some(depth + 1);
                    if discover(row, target) {
                        return Ok(depths);
                    }
                    queue.push_back(target);
                }
            }
        }
        Ok(depths)
    }

    fn validate_bfs_source(&self, source: usize) -> Result<(), SparseMatrixError> {
        self.validate_square()?;
        if source >= self.entries.len() {
            return Err(SparseMatrixError::IndexOutOfBounds {
                row: source,
                col: source,
            });
        }
        Ok(())
    }

    /// Weak connectivity ignores direction and weights of nonzero CSR entries.
    /// Union by size and path compression use 3*N usize slots of requested
    /// backing storage, including results; allocator overhead is excluded.
    pub fn weak_components(&self) -> Result<ComponentsResult, SparseMatrixError> {
        self.weak_components_with_check(|| false)
    }

    /// See [`Rows::weak_components_with_check`].
    pub fn weak_components_with_check(
        &self,
        should_stop: impl FnMut() -> bool,
    ) -> Result<ComponentsResult, SparseMatrixError> {
        self.validate_square()?;
        self.entries.weak_components_with_check(should_stop)
    }

    /// Iterative Kosaraju traversal over nonzero directed topology, including isolates.
    /// Requested algorithm storage is at most 60*N + 4*NNZ bytes on 64-bit
    /// platforms, excluding the input CSR, allocator metadata and result clones.
    pub fn strong_components(&self) -> Result<ComponentsResult, SparseMatrixError> {
        self.strong_components_with_check(|| false)
    }

    /// Checks before allocation and after at most 1024 node/edge steps.
    pub fn strong_components_with_check(
        &self,
        should_stop: impl FnMut() -> bool,
    ) -> Result<ComponentsResult, SparseMatrixError> {
        self.validate_square()?;
        let rows = self.entries.len();
        let mut check = ComponentCheck {
            should_stop,
            remaining: 0,
        };
        let mut visited = check.filled(rows, false)?;
        let mut order = check.buffer(rows)?;
        let mut frames = check.buffer::<(usize, usize)>(rows)?;
        for start in 0..rows {
            check.step()?;
            if visited[start] {
                continue;
            }
            visited[start] = true;
            frames.push((start, 0));
            while let Some(&(node, edge)) = frames.last() {
                check.step()?;
                if let Some(&(target, _)) = self.entries.row(node).get(edge) {
                    frames.last_mut().expect("nonempty frames").1 += 1;
                    let target = target as usize;
                    if !visited[target] {
                        visited[target] = true;
                        frames.push((target, 0));
                    }
                } else {
                    frames.pop();
                    order.push(node);
                }
            }
        }
        drop(visited);
        drop(frames);
        let sources = self.entries.transposed(rows, &mut |_| check.step())?;
        let mut components = check.filled(rows, usize::MAX)?;
        let mut sizes = check.filled(rows, 0usize)?;
        let mut minima = check.filled(rows, usize::MAX)?;
        let mut stack = check.buffer(rows)?;
        for &start in order.iter().rev() {
            check.step()?;
            if components[start] != usize::MAX {
                continue;
            }
            components[start] = start;
            stack.push(start);
            while let Some(node) = stack.pop() {
                check.step()?;
                minima[start] = minima[start].min(node);
                sizes[start] += 1;
                for &target in sources.row(node) {
                    check.step()?;
                    let target = target as usize;
                    if components[target] == usize::MAX {
                        components[target] = start;
                        stack.push(target);
                    }
                }
            }
        }
        for component in &mut components {
            check.step()?;
            *component = minima[*component];
        }
        for root in 0..rows {
            check.step()?;
            if sizes[root] != 0 && minima[root] != root {
                sizes[minima[root]] = sizes[root];
                sizes[root] = 0;
            }
        }
        check.check()?;
        Ok(ComponentsResult { components, sizes })
    }

    fn validate_square(&self) -> Result<(), SparseMatrixError> {
        let (rows, cols) = self.shape();
        if rows != cols {
            return Err(SparseMatrixError::NotSquare { rows, cols });
        }
        Ok(())
    }

    /// Multiplies the sparse matrix by a dense vector without materializing
    /// zero entries.
    pub fn matvec(&self, vector: &[f32]) -> Result<Vec<f32>, SparseMatrixError> {
        if vector.len() != self.cols {
            return Err(SparseMatrixError::VectorLength {
                expected: self.cols,
                actual: vector.len(),
            });
        }
        if vector.iter().any(|value| !value.is_finite()) {
            return Err(SparseMatrixError::NonFiniteValue);
        }
        let mut output = vec![0.0; self.entries.len()];
        for (row, slot) in output.iter_mut().enumerate() {
            let mut sum = 0.0_f64;
            for &(col, value) in self.entries.row(row) {
                sum += f64::from(value) * f64::from(vector[col as usize]);
            }
            *slot = sum as f32;
            if !slot.is_finite() {
                return Err(SparseMatrixError::NonFiniteValue);
            }
        }
        Ok(output)
    }

    /// Runs a small, allocation-bounded PageRank iteration over a square
    /// adjacency matrix. Edge values are treated as non-negative weights and
    /// normalized per source row; dangling rows distribute their rank evenly.
    pub fn pagerank(&self, iterations: usize, damping: f32) -> Result<Vec<f32>, SparseMatrixError> {
        Ok(self
            .pagerank_until(iterations, f64::from(damping), 0.0)?
            .scores
            .into_iter()
            .map(|value| value as f32)
            .collect())
    }

    /// Weighted PageRank with f64 accumulation and optional L1 convergence.
    /// A tolerance of zero performs exactly `max_iterations` iterations.
    /// Temporary algorithm storage is O(rows), with two reusable rank buffers.
    pub fn pagerank_until(
        &self,
        max_iterations: usize,
        damping: f64,
        tolerance: f64,
    ) -> Result<PageRankResult, SparseMatrixError> {
        self.pagerank_with_check(max_iterations, damping, tolerance, || false)
    }

    /// [`Self::pagerank_until`], asking `should_stop` at least every 1024 rows.
    pub fn pagerank_with_check(
        &self,
        max_iterations: usize,
        damping: f64,
        tolerance: f64,
        should_stop: impl FnMut() -> bool,
    ) -> Result<PageRankResult, SparseMatrixError> {
        self.validate_square()?;
        if (0..self.entries.len()).any(|row| self.entries.row(row).iter().any(|e| e.1 < 0.0)) {
            return Err(SparseMatrixError::NegativeWeight);
        }
        self.entries
            .pagerank_with_check(max_iterations, damping, tolerance, should_stop)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SparseMatrixError {
    #[error("matrix dimensions or allocation exceed addressable capacity")]
    Capacity,
    #[error("graph computation interrupted")]
    Interrupted,
    #[error("PageRank maxIterations must be between 1 and 1000")]
    InvalidIterations,
    #[error("PageRank tolerance must be finite and non-negative")]
    InvalidTolerance,
    #[error("matrix index ({row}, {col}) is out of bounds")]
    IndexOutOfBounds { row: usize, col: usize },
    #[error("matrix values must be finite")]
    NonFiniteValue,
    #[error("vector length {actual} does not match matrix columns {expected}")]
    VectorLength { expected: usize, actual: usize },
    #[error("matrix must be square for graph algorithms, got {rows}x{cols}")]
    NotSquare { rows: usize, cols: usize },
    #[error("PageRank damping must be finite and between 0 and 1")]
    InvalidDamping,
    #[error("PageRank does not accept negative edge weights")]
    NegativeWeight,
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn shortest_path_returns_minimum_hops_and_handles_cycles_bounds_and_isolation() {
        let matrix = SparseMatrix::from_entries(
            5,
            5,
            [
                (0, 1, 2.0),
                (1, 2, 1.0),
                (0, 3, 1.0),
                (3, 2, 1.0),
                (2, 0, 1.0),
            ],
        )
        .unwrap();
        assert_eq!(matrix.shortest_path(0, 2, 2).unwrap(), Some(vec![0, 1, 2]));
        assert_eq!(matrix.shortest_path(0, 0, 0).unwrap(), Some(vec![0]));
        assert_eq!(matrix.shortest_path(0, 2, 1).unwrap(), None);
        assert_eq!(matrix.shortest_path(0, 4, 10).unwrap(), None);
        assert!(matrix.shortest_path(0, 5, 2).is_err());
        assert!(SparseMatrix::from_entries(2, 3, [])
            .unwrap()
            .shortest_path(0, 1, 1)
            .is_err());
    }

    #[test]
    fn breadth_first_finds_shortest_directed_depths_and_stops_at_limit() {
        let graph = SparseMatrix::from_entries(
            6,
            6,
            [
                (0, 1, 1.0),
                (0, 2, 1.0),
                (1, 3, 1.0),
                (2, 3, 1.0),
                (3, 0, 1.0),
                (3, 4, 1.0),
            ],
        )
        .unwrap();
        assert_eq!(
            graph.breadth_first(0, 10).unwrap(),
            vec![Some(0), Some(1), Some(1), Some(2), Some(3), None]
        );
        assert_eq!(
            graph.breadth_first(0, 1).unwrap(),
            vec![Some(0), Some(1), Some(1), None, None, None]
        );
        assert_eq!(
            graph.breadth_first(0, 0).unwrap(),
            vec![Some(0), None, None, None, None, None]
        );
        assert_eq!(
            graph.breadth_first(5, 10).unwrap(),
            vec![None, None, None, None, None, Some(0)]
        );
        assert!(graph.breadth_first(6, 10).is_err());
        assert!(SparseMatrix::from_entries(2, 3, [])
            .unwrap()
            .breadth_first(0, 10)
            .is_err());
    }

    proptest! {
        #[test]
        fn breadth_first_matches_independent_all_pairs_shortest_hops(
            entries in prop::collection::vec((0usize..7, 0usize..7, 0u8..3), 0..50),
            source in 0usize..7, max_depth in 0usize..8,
        ) {
            let mut hops = [[16usize; 7]; 7];
            for (node, row) in hops.iter_mut().enumerate() { row[node] = 0; }
            for &(from, to, weight) in &entries {
                if weight > 0 { hops[from][to] = hops[from][to].min(1); }
            }
            for via in 0..7 {
                for from in 0..7 {
                    for to in 0..7 {
                        hops[from][to] = hops[from][to].min(hops[from][via] + hops[via][to]);
                    }
                }
            }
            let sparse = SparseMatrix::from_entries(7, 7, entries.iter().map(|&(from, to, weight)| (from, to, f32::from(weight)))).unwrap();
            let expected: Vec<_> = hops[source].iter().map(|depth| (*depth <= max_depth).then_some(*depth)).collect();
            prop_assert_eq!(sparse.breadth_first(source, max_depth).unwrap(), expected.clone());
            for (target,depth) in expected.iter().enumerate() {
                let path=sparse.shortest_path(source,target,max_depth).unwrap();
                prop_assert_eq!(path.as_ref().map(|p|p.len()-1),*depth);
                if let Some(path)=path { prop_assert_eq!(path[0],source); prop_assert_eq!(*path.last().unwrap(),target);
                    for pair in path.windows(2) { prop_assert!(entries.iter().any(|&(from,to,weight)|from==pair[0]&&to==pair[1]&&weight>0)); }
                }
            }
        }

        #[test]
        fn pagerank_matches_independent_dense_reference(entries in prop::collection::vec((0usize..7, 0usize..7, 0u8..20), 0..60)) {
            let mut dense = [[0.0_f64; 7]; 7];
            for &(r, c, w) in &entries { dense[r][c] += f64::from(w); }
            let sparse = SparseMatrix::from_entries(7, 7, entries.iter().map(|&(r, c, w)| (r, c, f32::from(w)))).unwrap();
            let mut reference = [1.0 / 7.0; 7];
            for _ in 0..25 {
                let mut next = [0.15 / 7.0; 7];
                for r in 0..7 {
                    let total: f64 = dense[r].iter().sum();
                    for (c, slot) in next.iter_mut().enumerate() {
                        *slot += 0.85 * reference[r] * if total == 0.0 { 1.0 / 7.0 } else { dense[r][c] / total };
                    }
                }
                reference = next;
            }
            let result = sparse.pagerank_until(25, 0.85, 0.0).unwrap();
            prop_assert_eq!(result.iterations, 25);
            for (actual, expected) in result.scores.iter().zip(reference) {
                prop_assert!((actual - expected).abs() < 1e-12);
            }
            prop_assert!((result.scores.iter().sum::<f64>() - 1.0).abs() < 1e-12);
        }
    }

    #[test]
    fn pagerank_validates_options_and_reports_convergence() {
        let square = SparseMatrix::from_entries(2, 2, [(0, 1, 1.0), (1, 0, 1.0)]).unwrap();
        let result = square.pagerank_until(100, 0.85, 1e-10).unwrap();
        assert_eq!(result.iterations, 1);
        assert!(result.converged);
        assert_eq!(result.residual, 0.0);
        let mut asked = 0;
        assert_eq!(
            square.pagerank_with_check(100, 0.85, 0.0, || {
                asked += 1;
                asked > 3
            }),
            Err(SparseMatrixError::Interrupted)
        );
        assert_eq!(asked, 4);
        for damping in [-1.0, 1.1, f64::NAN, f64::INFINITY] {
            assert!(square.pagerank_until(20, damping, 1e-8).is_err());
        }
        for tolerance in [-1.0, f64::NAN, f64::INFINITY] {
            assert!(square.pagerank_until(20, 0.85, tolerance).is_err());
        }
        for iterations in [0, 1001] {
            assert!(square.pagerank_until(iterations, 0.85, 1e-8).is_err());
        }
        assert!(SparseMatrix::from_entries(2, 3, [])
            .unwrap()
            .pagerank(10, 0.85)
            .is_err());
        assert!(SparseMatrix::from_entries(1, 1, [(0, 0, -1.0)])
            .unwrap()
            .pagerank(10, 0.85)
            .is_err());
        assert!(SparseMatrix::from_entries(0, 0, [])
            .unwrap()
            .pagerank_until(1, 0.85, 0.0)
            .unwrap()
            .scores
            .is_empty());
    }

    #[test]
    fn zero_weights_and_cancellation_do_not_store_zero_coordinates() {
        let matrix =
            SparseMatrix::from_entries(2, 2, [(0, 1, 0.0), (1, 0, 2.0), (1, 0, -2.0)]).unwrap();
        assert_eq!(matrix.non_zero_count(), 0);
        let rank = matrix.pagerank(20, 0.85).unwrap();
        assert!((rank.iter().sum::<f32>() - 1.0).abs() < 1e-6);
        assert_eq!(rank, [0.5, 0.5]);
    }

    #[test]
    fn duplicate_overflow_is_an_error_and_large_row_sums_preserve_mass() {
        assert!(SparseMatrix::from_entries(1, 1, [(0, 0, f32::MAX), (0, 0, f32::MAX)]).is_err());
        let matrix =
            SparseMatrix::from_entries(3, 3, [(0, 1, f32::MAX), (0, 2, f32::MAX)]).unwrap();
        let ranks = matrix.pagerank(30, 0.85).unwrap();
        assert!(ranks.iter().all(|x| x.is_finite()));
        assert!((ranks.iter().sum::<f32>() - 1.0).abs() < 1e-6);
        assert!(ranks[1] > ranks[0]);
    }

    #[test]
    fn impossible_shape_is_an_error_without_panicking() {
        assert!(SparseMatrix::from_entries(usize::MAX, 0, []).is_err());
    }

    #[test]
    fn invalid_matvec_inputs_and_overflow_are_errors() {
        let matrix = SparseMatrix::from_entries(1, 1, [(0, 0, f32::MAX)]).unwrap();
        assert!(matrix.matvec(&[f32::NAN]).is_err());
        assert!(matrix.matvec(&[2.0]).is_err());
    }

    #[test]
    fn builds_csr_and_sums_duplicate_edges() {
        let matrix =
            SparseMatrix::from_entries(3, 3, [(0, 1, 1.0), (0, 1, 2.0), (2, 0, 4.0)]).unwrap();
        assert_eq!(matrix.shape(), (3, 3));
        assert_eq!(matrix.non_zero_count(), 2);
        assert_eq!(matrix.matvec(&[2.0, 3.0, 5.0]).unwrap(), [9.0, 0.0, 8.0]);
    }

    #[test]
    fn rejects_bad_indices_and_vector_shape() {
        assert!(matches!(
            SparseMatrix::from_entries(2, 2, [(2, 0, 1.0)]),
            Err(SparseMatrixError::IndexOutOfBounds { .. })
        ));
        let matrix = SparseMatrix::from_entries(2, 2, []).unwrap();
        assert!(matches!(
            matrix.matvec(&[1.0]),
            Err(SparseMatrixError::VectorLength { .. })
        ));
    }

    #[test]
    fn pagerank_converges_on_a_small_graph() {
        let matrix =
            SparseMatrix::from_entries(3, 3, [(0, 1, 1.0), (1, 2, 1.0), (2, 1, 1.0)]).unwrap();
        let rank = matrix.pagerank(30, 0.85).unwrap();
        assert!(rank[1] > rank[0]);
        assert!(rank[1] > rank[2] * 0.9);
        assert!((rank.iter().sum::<f32>() - 1.0).abs() < 0.0001);
    }
    #[test]
    fn components_are_canonical_and_include_isolates_self_loops_and_directed_cycles() {
        let matrix = SparseMatrix::from_entries(
            7,
            7,
            [
                (0, 1, 1.0),
                (1, 0, 2.0),
                (1, 2, -1.0),
                (2, 3, 1.0),
                (3, 2, 1.0),
                (4, 4, 1.0),
                (0, 1, 1.0),
            ],
        )
        .unwrap();
        assert_eq!(
            matrix.weak_components().unwrap(),
            ComponentsResult {
                components: vec![0, 0, 0, 0, 4, 5, 6],
                sizes: vec![4, 0, 0, 0, 1, 1, 1]
            }
        );
        assert_eq!(
            matrix.strong_components().unwrap(),
            ComponentsResult {
                components: vec![0, 0, 2, 2, 4, 5, 6],
                sizes: vec![2, 0, 2, 0, 1, 1, 1]
            }
        );
        let empty = SparseMatrix::from_entries(0, 0, []).unwrap();
        assert!(empty.weak_components().unwrap().components.is_empty());
        assert!(empty.strong_components().unwrap().sizes.is_empty());
        let nonsquare = SparseMatrix::from_entries(2, 3, []).unwrap();
        assert!(matches!(
            nonsquare.weak_components(),
            Err(SparseMatrixError::NotSquare { .. })
        ));
        assert!(matches!(
            nonsquare.strong_components(),
            Err(SparseMatrixError::NotSquare { .. })
        ));
    }

    #[test]
    fn components_handle_100k_chain_and_ring_without_recursive_dfs() {
        let n = 100_000;
        let chain = SparseMatrix::from_entries(n, n, (0..n - 1).map(|i| (i, i + 1, 1.0))).unwrap();
        assert_eq!(chain.weak_components().unwrap().sizes[0], n);
        assert_eq!(
            chain.strong_components().unwrap().components,
            (0..n).collect::<Vec<_>>()
        );
        let ring = SparseMatrix::from_entries(n, n, (0..n).map(|i| (i, (i + 1) % n, 1.0))).unwrap();
        let result = ring.strong_components().unwrap();
        assert_eq!(result.components, vec![0; n]);
        assert_eq!(result.sizes[0], n);
    }

    #[test]
    fn component_checks_interrupt_before_allocation_and_during_high_degree_work() {
        let matrix =
            SparseMatrix::from_entries(10_000, 10_000, (1..10_000).map(|i| (0, i, 1.0))).unwrap();
        assert_eq!(
            matrix.weak_components_with_check(|| true),
            Err(SparseMatrixError::Interrupted)
        );
        assert_eq!(
            matrix.strong_components_with_check(|| true),
            Err(SparseMatrixError::Interrupted)
        );
        for limit in [2, 10, 30, 60] {
            let mut calls = 0;
            assert_eq!(
                matrix.weak_components_with_check(|| {
                    calls += 1;
                    calls > limit
                }),
                Err(SparseMatrixError::Interrupted)
            );
            let mut calls = 0;
            assert_eq!(
                matrix.strong_components_with_check(|| {
                    calls += 1;
                    calls > limit
                }),
                Err(SparseMatrixError::Interrupted)
            );
        }
    }

    proptest! {
        #[test]
        fn components_match_independent_dense_reachability(entries in prop::collection::vec((0usize..7,0usize..7),0..50)) {
            let matrix=SparseMatrix::from_entries(7,7,entries.iter().map(|&(a,b)|(a,b,1.0))).unwrap();
            let mut directed=[[false;7];7];let mut undirected=[[false;7];7];
            for i in 0..7 {directed[i][i]=true;undirected[i][i]=true;}
            for &(a,b) in &entries {directed[a][b]=true;undirected[a][b]=true;undirected[b][a]=true;}
            for via in 0..7 {for a in 0..7 {for b in 0..7 {directed[a][b]|=directed[a][via]&&directed[via][b];undirected[a][b]|=undirected[a][via]&&undirected[via][b];}}}
            for (result,strong) in [(matrix.weak_components().unwrap(),false),(matrix.strong_components().unwrap(),true)] {
                let mut expected=vec![0;7];let mut sizes=vec![0;7];
                for a in 0..7 {expected[a]=(0..7).find(|&b|if strong{directed[a][b]&&directed[b][a]}else{undirected[a][b]}).unwrap();sizes[expected[a]]+=1;}
                prop_assert_eq!(result.components,expected);prop_assert_eq!(result.sizes,sizes);
            }
        }
    }
}
