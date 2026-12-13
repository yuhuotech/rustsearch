use bincode::Options;
use rand::Rng;
use roaring::RoaringBitmap;
use rs_common::{DocId, Result, RsError, simd_cosine_f32, simd_dot_f32, simd_l2_sq_f32};
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashSet};

const MAX_HNSW_DESERIALIZE_BYTES: u64 = 256 * 1024 * 1024;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum SimilarityMetric {
    Cosine,
    L2Norm,
    DotProduct,
}

impl SimilarityMetric {
    pub fn from_es_str(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "l2_norm" | "l2" | "euclidean" => SimilarityMetric::L2Norm,
            "dot_product" | "dot" => SimilarityMetric::DotProduct,
            _ => SimilarityMetric::Cosine,
        }
    }

    /// Distance to minimize during HNSW graph traversal (lower is closer).
    #[inline]
    pub fn distance(&self, a: &[f32], b: &[f32]) -> f32 {
        match self {
            SimilarityMetric::Cosine => 1.0 - simd_cosine_f32(a, b),
            SimilarityMetric::L2Norm => simd_l2_sq_f32(a, b),
            SimilarityMetric::DotProduct => -simd_dot_f32(a, b),
        }
    }

    /// Converts raw distance into Elasticsearch-compatible positive relevance score (higher is better).
    #[inline]
    pub fn distance_to_es_score(&self, dist: f32) -> f32 {
        if dist.is_nan() {
            return 0.0;
        }
        match self {
            SimilarityMetric::Cosine => ((2.0 - dist) * 0.5).max(0.0),
            SimilarityMetric::L2Norm => {
                if !dist.is_finite() {
                    return 0.0;
                }
                1.0 / (1.0 + dist.max(0.0))
            }
            SimilarityMetric::DotProduct => {
                let dot = -dist;
                if !dot.is_finite() {
                    return if dot.is_sign_positive() { f32::MAX } else { 0.0 };
                }
                if dot >= 0.0 {
                    dot + 1.0
                } else {
                    1.0 / (1.0 - dot)
                }
            }
        }
    }
}

/// Scalar Quantization (SQ8) parameters: 4x smaller than f32 with minimal recall loss.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Sq8Quantizer {
    pub dims: usize,
    pub mins: Vec<f32>,
    pub inv_scales: Vec<f32>,
    pub scales: Vec<f32>,
}

impl Sq8Quantizer {
    pub fn fit(dims: usize, vectors: &[&[f32]]) -> Self {
        let mut mins = vec![f64::INFINITY; dims];
        let mut maxs = vec![f64::NEG_INFINITY; dims];
        for v in vectors {
            if v.len() < dims {
                continue;
            }
            for i in 0..dims {
                let x = v[i] as f64;
                if !x.is_finite() {
                    continue;
                }
                if x < mins[i] {
                    mins[i] = x;
                }
                if x > maxs[i] {
                    maxs[i] = x;
                }
            }
        }
        let mut out_mins = vec![0.0f32; dims];
        let mut scales = vec![1.0f32; dims];
        let mut inv_scales = vec![0.0f32; dims];
        for i in 0..dims {
            if !mins[i].is_finite() || !maxs[i].is_finite() {
                out_mins[i] = 0.0;
                scales[i] = 1.0;
                inv_scales[i] = 0.0;
            } else {
                let span = (maxs[i] - mins[i]).max(1e-8);
                let scale = span / 255.0;
                let inv_scale = 255.0 / span;
                out_mins[i] = mins[i] as f32;
                scales[i] = if scale.is_finite() && (scale as f32).is_finite() {
                    scale as f32
                } else {
                    1.0
                };
                inv_scales[i] = if inv_scale.is_finite() && (inv_scale as f32).is_finite() {
                    inv_scale as f32
                } else {
                    0.0
                };
            }
        }
        Self {
            dims,
            mins: out_mins,
            inv_scales,
            scales,
        }
    }

    #[inline]
    pub fn quantize(&self, v: &[f32]) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.dims);
        for i in 0..self.dims {
            let diff = (v[i] as f64) - (self.mins[i] as f64);
            let q = (diff * (self.inv_scales[i] as f64)).clamp(0.0, 255.0);
            out.push(q.round() as u8);
        }
        out
    }

    #[inline]
    pub fn dequantize_into(&self, q: &[u8], out: &mut Vec<f32>) {
        out.clear();
        out.reserve(self.dims);
        for i in 0..self.dims {
            let val = (self.mins[i] as f64) + (q[i] as f64) * (self.scales[i] as f64);
            out.push(val.clamp(f32::MIN as f64, f32::MAX as f64) as f32);
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
struct HnswNode {
    doc_id: DocId,
    /// Per-layer neighbor indices into `HnswIndex::nodes`.
    layers: Vec<Vec<u32>>,
}

/// Persistent HNSW graph index backed by SQ8 quantized vectors for compact `.rseg` embedding.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HnswIndex {
    pub dims: usize,
    pub metric: SimilarityMetric,
    pub m: usize,
    pub ef_construction: usize,
    pub entry_point: Option<u32>,
    pub max_level: usize,
    quantizer: Sq8Quantizer,
    /// Flat row-major SQ8 quantized vectors: `nodes.len() * dims` bytes.
    sq8_vectors: Vec<u8>,
    nodes: Vec<HnswNode>,
}

#[derive(Clone, Copy)]
struct HeapItem {
    dist: f32,
    node_idx: u32,
}

impl PartialEq for HeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.node_idx == other.node_idx && self.dist.to_bits() == other.dist.to_bits()
    }
}
impl Eq for HeapItem {}
impl PartialOrd for HeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for HeapItem {
    // Max-heap by distance (largest distance pops first -> ideal for keeping top-k closest)
    fn cmp(&self, other: &Self) -> Ordering {
        self.dist
            .total_cmp(&other.dist)
            .then_with(|| self.node_idx.cmp(&other.node_idx))
    }
}

#[derive(Clone, Copy)]
struct MinHeapItem(HeapItem);
impl PartialEq for MinHeapItem {
    fn eq(&self, other: &Self) -> bool {
        self.0 == other.0
    }
}
impl Eq for MinHeapItem {}
impl PartialOrd for MinHeapItem {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for MinHeapItem {
    // Min-heap by distance (closest pops first -> ideal for greedy candidate exploration)
    fn cmp(&self, other: &Self) -> Ordering {
        other.0.cmp(&self.0)
    }
}

impl HnswIndex {
    pub fn build(
        dims: usize,
        metric: SimilarityMetric,
        items: &[(DocId, Vec<f32>)],
    ) -> Result<Self> {
        if dims == 0 {
            return Err(RsError::IllegalArgument("vector dims must be > 0".into()));
        }
        let m = 16usize;
        let ef_construction = 64usize;

        // Validate all vector dimensions and finiteness before fitting quantizer.
        for (_, v) in items {
            if v.len() != dims {
                return Err(RsError::MapperParsing(format!(
                    "vector dims mismatch: expected {dims}, got {}",
                    v.len()
                )));
            }
            if v.iter().any(|x| !x.is_finite()) {
                return Err(RsError::MapperParsing(
                    "dense_vector elements must be finite numbers".into(),
                ));
            }
        }

        let refs: Vec<&[f32]> = items.iter().map(|(_, v)| v.as_slice()).collect();
        let quantizer = Sq8Quantizer::fit(dims, &refs);
        let total_sq8 = items
            .len()
            .checked_mul(dims)
            .ok_or_else(|| RsError::IllegalArgument("vector index size overflow".into()))?;
        let mut sq8_vectors = Vec::with_capacity(total_sq8);
        for (_, v) in items {
            sq8_vectors.extend_from_slice(&quantizer.quantize(v));
        }

        let mut index = Self {
            dims,
            metric,
            m,
            ef_construction,
            entry_point: None,
            max_level: 0,
            quantizer,
            sq8_vectors,
            nodes: Vec::with_capacity(items.len()),
        };

        let mut rng = rand::thread_rng();
        let ml = 1.0 / (m as f64).ln();
        let mut scratch = Vec::with_capacity(dims);

        for (i, (doc_id, vec)) in items.iter().enumerate() {
            let node_idx = i as u32;
            let u: f64 = rng.r#gen::<f64>().max(1e-12);
            let level = ((-u.ln()) * ml).floor() as usize;
            index.nodes.push(HnswNode {
                doc_id: *doc_id,
                layers: vec![Vec::new(); level + 1],
            });

            if index.entry_point.is_none() {
                index.entry_point = Some(node_idx);
                index.max_level = level;
                continue;
            }

            let mut cur_ep = index.entry_point.unwrap();
            let mut cur_dist = index.dist_to_node(vec, cur_ep, &mut scratch);

            // Greedy descent on upper layers
            for l in (level + 1..=index.max_level).rev() {
                loop {
                    let mut improved = false;
                    let neighbors = index.nodes[cur_ep as usize].layers[l].clone();
                    for nb in neighbors {
                        let d = index.dist_to_node(vec, nb, &mut scratch);
                        if d < cur_dist {
                            cur_dist = d;
                            cur_ep = nb;
                            improved = true;
                        }
                    }
                    if !improved {
                        break;
                    }
                }
            }

            let top_connect = level.min(index.max_level);
            for l in (0..=top_connect).rev() {
                let candidates = index.search_layer(vec, cur_ep, ef_construction, l, &mut scratch);
                let max_conn = if l == 0 { m * 2 } else { m };
                let cand_pairs: Vec<(f32, u32)> = candidates
                    .iter()
                    .map(|c| (c.dist, c.node_idx))
                    .collect();
                let selected = index.select_neighbors_heuristic(&cand_pairs, max_conn);

                if let Some(first) = candidates.first() {
                    cur_ep = first.node_idx;
                }

                index.nodes[node_idx as usize].layers[l] = selected.clone();
                for nb in selected {
                    let needs_prune = {
                        let nb_layers = &mut index.nodes[nb as usize].layers;
                        if l < nb_layers.len() {
                            nb_layers[l].push(node_idx);
                            nb_layers[l].len() > max_conn
                        } else {
                            false
                        }
                    };
                    if needs_prune {
                        let existing = index.nodes[nb as usize].layers[l].clone();
                        let nb_vec = index.dequantize_node(nb);
                        let mut scored: Vec<(f32, u32)> = existing
                            .iter()
                            .map(|&other| {
                                (index.dist_to_node(&nb_vec, other, &mut scratch), other)
                            })
                            .collect();
                        scored.sort_by(|a, b| a.0.total_cmp(&b.0));
                        index.nodes[nb as usize].layers[l] =
                            index.select_neighbors_heuristic(&scored, max_conn);
                    }
                }
            }

            if level > index.max_level {
                index.max_level = level;
                index.entry_point = Some(node_idx);
            }
        }

        Ok(index)
    }

    pub fn len(&self) -> usize {
        self.nodes.len()
    }

    pub fn is_empty(&self) -> bool {
        self.nodes.is_empty()
    }

    /// Exports all stored vectors by dequantizing SQ8 rows, enabling zero-JSON direct segment merges.
    pub fn iter_dequantized_vectors(&self) -> Vec<(DocId, Vec<f32>)> {
        let mut out = Vec::with_capacity(self.nodes.len());
        let mut buf = Vec::with_capacity(self.dims);
        for (i, node) in self.nodes.iter().enumerate() {
            let start = i * self.dims;
            let end = start + self.dims;
            if end <= self.sq8_vectors.len() {
                self.quantizer
                    .dequantize_into(&self.sq8_vectors[start..end], &mut buf);
                out.push((node.doc_id, buf.clone()));
            }
        }
        out
    }

    fn dequantize_node(&self, node_idx: u32) -> Vec<f32> {
        let mut out = Vec::with_capacity(self.dims);
        let start = node_idx as usize * self.dims;
        self.quantizer
            .dequantize_into(&self.sq8_vectors[start..start + self.dims], &mut out);
        out
    }

    #[inline]
    fn dist_to_node(&self, query: &[f32], node_idx: u32, scratch: &mut Vec<f32>) -> f32 {
        let start = node_idx as usize * self.dims;
        self.quantizer
            .dequantize_into(&self.sq8_vectors[start..start + self.dims], scratch);
        self.metric.distance(query, scratch)
    }

    /// Standard HNSW Algorithm 4 (`SELECT-NEIGHBORS-HEURISTIC`, with `keepPrunedConnections=true`).
    /// Preserves diverse long-range / cross-cluster bridges so distinct vector clusters never become
    /// unreachable islands after pruning, then backfills remaining slots with the closest candidates.
    fn select_neighbors_heuristic(&self, sorted_candidates: &[(f32, u32)], max_conn: usize) -> Vec<u32> {
        if sorted_candidates.len() <= max_conn {
            return sorted_candidates.iter().map(|&(_, id)| id).collect();
        }
        let dims = self.dims;
        let mut selected = Vec::with_capacity(max_conn);
        let mut selected_vecs = Vec::with_capacity(max_conn * dims);
        let mut discarded = Vec::with_capacity(sorted_candidates.len());
        let mut cand_vec = Vec::with_capacity(dims);

        for &(dist_to_base, cand_id) in sorted_candidates {
            if selected.len() >= max_conn {
                break;
            }
            let start = cand_id as usize * dims;
            self.quantizer
                .dequantize_into(&self.sq8_vectors[start..start + dims], &mut cand_vec);

            let mut closer_to_existing = false;
            for sel_chunk in selected_vecs.chunks_exact(dims) {
                if self.metric.distance(&cand_vec, sel_chunk) < dist_to_base {
                    closer_to_existing = true;
                    break;
                }
            }
            if !closer_to_existing {
                selected.push(cand_id);
                selected_vecs.extend_from_slice(&cand_vec);
            } else {
                discarded.push(cand_id);
            }
        }

        for cand_id in discarded {
            if selected.len() >= max_conn {
                break;
            }
            selected.push(cand_id);
        }
        selected
    }

    fn search_layer(
        &self,
        query: &[f32],
        entry: u32,
        ef: usize,
        layer: usize,
        scratch: &mut Vec<f32>,
    ) -> Vec<HeapItem> {
        let mut visited = HashSet::with_capacity(ef * 2);
        let mut candidates = BinaryHeap::<MinHeapItem>::new();
        let mut results = BinaryHeap::<HeapItem>::new();

        let d0 = self.dist_to_node(query, entry, scratch);
        let item0 = HeapItem {
            dist: d0,
            node_idx: entry,
        };
        visited.insert(entry);
        candidates.push(MinHeapItem(item0));
        results.push(item0);

        while let Some(MinHeapItem(cur)) = candidates.pop() {
            let worst_dist = results.peek().map(|x| x.dist).unwrap_or(f32::INFINITY);
            if cur.dist > worst_dist && results.len() >= ef {
                break;
            }
            if layer < self.nodes[cur.node_idx as usize].layers.len() {
                for &nb in &self.nodes[cur.node_idx as usize].layers[layer] {
                    if !visited.insert(nb) {
                        continue;
                    }
                    let d = self.dist_to_node(query, nb, scratch);
                    let worst = results.peek().map(|x| x.dist).unwrap_or(f32::INFINITY);
                    if results.len() < ef || d < worst {
                        let item = HeapItem {
                            dist: d,
                            node_idx: nb,
                        };
                        candidates.push(MinHeapItem(item));
                        results.push(item);
                        if results.len() > ef {
                            results.pop();
                        }
                    }
                }
            }
        }

        let mut vec: Vec<HeapItem> = results.into_vec();
        vec.sort_by(|a, b| a.dist.total_cmp(&b.dist));
        vec
    }

    /// Searches Top-K nearest live documents, optionally pre-filtered by `allowed_docs`.
    /// Returns `(doc_id, es_score)` sorted descending by relevance score.
    pub fn search(
        &self,
        query: &[f32],
        k: usize,
        num_candidates: usize,
        allowed_docs: &RoaringBitmap,
    ) -> Result<Vec<(DocId, f32)>> {
        if query.len() != self.dims {
            return Err(RsError::IllegalArgument(format!(
                "knn query_vector dims mismatch: expected {}, got {}",
                self.dims,
                query.len()
            )));
        }
        if query.iter().any(|x| !x.is_finite()) {
            return Err(RsError::IllegalArgument(
                "knn query_vector must contain only finite numbers".into(),
            ));
        }
        let Some(mut ep) = self.entry_point else {
            return Ok(Vec::new());
        };
        if k == 0 || allowed_docs.is_empty() || self.nodes.is_empty() {
            return Ok(Vec::new());
        }

        let k_capped = k.min(self.nodes.len()).min(10_000);
        let ef = num_candidates
            .min(100_000)
            .max(k_capped.saturating_mul(2))
            .max(32)
            .min(self.nodes.len());
        let mut scratch = Vec::with_capacity(self.dims);

        // Exact pre-filtered scan fallback when filter is highly selective or graph is small:
        // guarantees 100% recall and avoids unbounded HNSW graph expansion trying to fill k.
        let allowed_len = allowed_docs.len() as usize;
        if allowed_len <= (k_capped.saturating_mul(8)).max(64)
            || (allowed_len * 20 <= self.nodes.len() && self.nodes.len() <= 100_000)
        {
            let mut best = BinaryHeap::<HeapItem>::with_capacity(k_capped + 1);
            for (idx, node) in self.nodes.iter().enumerate() {
                if !allowed_docs.contains(node.doc_id) {
                    continue;
                }
                let d = self.dist_to_node(query, idx as u32, &mut scratch);
                let item = HeapItem {
                    dist: d,
                    node_idx: idx as u32,
                };
                if best.len() < k_capped {
                    best.push(item);
                } else if let Some(worst) = best.peek() {
                    if d.total_cmp(&worst.dist) == Ordering::Less {
                        best.pop();
                        best.push(item);
                    }
                }
            }
            let mut results: Vec<HeapItem> = best.into_vec();
            results.sort_by(|a, b| a.dist.total_cmp(&b.dist));
            return Ok(results
                .into_iter()
                .map(|item| {
                    let doc_id = self.nodes[item.node_idx as usize].doc_id;
                    (doc_id, self.metric.distance_to_es_score(item.dist))
                })
                .collect());
        }

        let mut cur_dist = self.dist_to_node(query, ep, &mut scratch);

        for l in (1..=self.max_level).rev() {
            loop {
                let mut improved = false;
                for &nb in &self.nodes[ep as usize].layers[l] {
                    let d = self.dist_to_node(query, nb, &mut scratch);
                    if d < cur_dist {
                        cur_dist = d;
                        ep = nb;
                        improved = true;
                    }
                }
                if !improved {
                    break;
                }
            }
        }

        // Filtered search at layer 0: allow traversing filtered-out bridge nodes so graph connectivity holds.
        let mut visited = HashSet::with_capacity(ef.saturating_mul(2).min(self.nodes.len()));
        let mut candidates = BinaryHeap::<MinHeapItem>::new();
        let mut best = BinaryHeap::<HeapItem>::new();

        let d0 = self.dist_to_node(query, ep, &mut scratch);
        visited.insert(ep);
        candidates.push(MinHeapItem(HeapItem {
            dist: d0,
            node_idx: ep,
        }));
        if allowed_docs.contains(self.nodes[ep as usize].doc_id) {
            best.push(HeapItem {
                dist: d0,
                node_idx: ep,
            });
        }

        let max_expansions = (ef.saturating_mul(8)).max(512).min(self.nodes.len().saturating_mul(2));
        let hard_expansion_cap = (max_expansions.saturating_mul(4)).min(self.nodes.len());
        let mut expansions = 0usize;

        while let Some(MinHeapItem(cur)) = candidates.pop() {
            let worst = best.peek().map(|x| x.dist).unwrap_or(f32::INFINITY);
            if best.len() >= ef && cur.dist > worst {
                break;
            }
            expansions += 1;
            if (expansions > max_expansions && best.len() >= k_capped)
                || expansions > hard_expansion_cap
            {
                break;
            }
            for &nb in &self.nodes[cur.node_idx as usize].layers[0] {
                if !visited.insert(nb) {
                    continue;
                }
                let d = self.dist_to_node(query, nb, &mut scratch);
                let worst_now = best.peek().map(|x| x.dist).unwrap_or(f32::INFINITY);
                if best.len() < ef || d < worst_now {
                    candidates.push(MinHeapItem(HeapItem {
                        dist: d,
                        node_idx: nb,
                    }));
                    if allowed_docs.contains(self.nodes[nb as usize].doc_id) {
                        best.push(HeapItem {
                            dist: d,
                            node_idx: nb,
                        });
                        if best.len() > ef {
                            best.pop();
                        }
                    }
                }
            }
        }

        let mut results: Vec<HeapItem> = best.into_vec();
        results.sort_by(|a, b| a.dist.total_cmp(&b.dist));
        results.truncate(k_capped);

        Ok(results
            .into_iter()
            .map(|item| {
                let doc_id = self.nodes[item.node_idx as usize].doc_id;
                (doc_id, self.metric.distance_to_es_score(item.dist))
            })
            .collect())
    }

    pub fn to_bytes(&self) -> Result<Vec<u8>> {
        bincode::serialize(self)
            .map_err(|e| RsError::Internal(format!("hnsw serialize error: {e}")))
    }

    pub fn from_bytes(bytes: &[u8]) -> Result<Self> {
        let idx: Self = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .allow_trailing_bytes()
            .with_limit(MAX_HNSW_DESERIALIZE_BYTES)
            .deserialize(bytes)
            .map_err(|e| RsError::CorruptData(format!("hnsw deserialize error: {e}")))?;
        idx.validate_invariants()?;
        Ok(idx)
    }

    fn validate_invariants(&self) -> Result<()> {
        if self.dims == 0 {
            return Err(RsError::CorruptData("hnsw dims is zero".into()));
        }
        if self.quantizer.dims != self.dims
            || self.quantizer.mins.len() != self.dims
            || self.quantizer.scales.len() != self.dims
            || self.quantizer.inv_scales.len() != self.dims
        {
            return Err(RsError::CorruptData(
                "hnsw quantizer dimension mismatch".into(),
            ));
        }
        if self.quantizer.mins.iter().any(|x| !x.is_finite())
            || self.quantizer.scales.iter().any(|x| !x.is_finite())
            || self.quantizer.inv_scales.iter().any(|x| !x.is_finite())
        {
            return Err(RsError::CorruptData(
                "hnsw quantizer contains non-finite parameters".into(),
            ));
        }
        let expected_sq8 = self
            .nodes
            .len()
            .checked_mul(self.dims)
            .ok_or_else(|| RsError::CorruptData("hnsw sq8 buffer size overflow".into()))?;
        if self.sq8_vectors.len() != expected_sq8 {
            return Err(RsError::CorruptData(format!(
                "hnsw sq8 vector buffer length mismatch: expected {expected_sq8}, got {}",
                self.sq8_vectors.len()
            )));
        }
        if let Some(ep) = self.entry_point {
            let ep_i = ep as usize;
            if ep_i >= self.nodes.len() {
                return Err(RsError::CorruptData(format!(
                    "hnsw entry_point {ep_i} out of bounds ({})",
                    self.nodes.len()
                )));
            }
            if self.max_level >= self.nodes[ep_i].layers.len() {
                return Err(RsError::CorruptData(format!(
                    "hnsw max_level {} exceeds entry_point layers ({})",
                    self.max_level,
                    self.nodes[ep_i].layers.len()
                )));
            }
        } else if !self.nodes.is_empty() {
            return Err(RsError::CorruptData(
                "hnsw has nodes but missing entry_point".into(),
            ));
        }
        for (i, node) in self.nodes.iter().enumerate() {
            if node.layers.is_empty() {
                return Err(RsError::CorruptData(format!(
                    "hnsw node {i} has empty layers"
                )));
            }
            for (l, nbs) in node.layers.iter().enumerate() {
                for &nb in nbs {
                    let nb_i = nb as usize;
                    if nb_i >= self.nodes.len() || l >= self.nodes[nb_i].layers.len() {
                        return Err(RsError::CorruptData(format!(
                            "hnsw node {i} layer {l} has invalid neighbor {nb_i}"
                        )));
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hnsw_sq8_build_search_filter_and_serialize() {
        let mut items = Vec::new();
        for i in 0..200u32 {
            let angle = (i as f32) * 0.05;
            items.push((i, vec![angle.cos(), angle.sin(), (i % 10) as f32 * 0.05, 0.5]));
        }
        let hnsw = HnswIndex::build(4, SimilarityMetric::Cosine, &items).unwrap();
        let bytes = hnsw.to_bytes().unwrap();
        let loaded = HnswIndex::from_bytes(&bytes).unwrap();

        let mut allowed = RoaringBitmap::new();
        allowed.insert_range(0..200);
        let hits = loaded.search(&items[42].1, 5, 50, &allowed).unwrap();
        assert!(!hits.is_empty());
        assert_eq!(hits[0].0, 42, "exact self-match must rank #1");
        assert!(hits[0].1 > 0.98);

        // Filtered search excluding doc 42
        allowed.remove(42);
        let filtered = loaded.search(&items[42].1, 3, 50, &allowed).unwrap();
        assert!(filtered.iter().all(|(d, _)| *d != 42));
    }

    #[test]
    fn test_hnsw_validation_sq8_overflow_nan_corrupt_and_selective_filter() {
        // 1. Short vector (< dims) must return Err, never panic inside Sq8Quantizer::fit
        let bad_items = vec![(0u32, vec![1.0_f32, 2.0])];
        assert!(HnswIndex::build(4, SimilarityMetric::Cosine, &bad_items).is_err());

        // 2. Non-finite vector element must be rejected at build time
        let nan_items = vec![(0u32, vec![1.0_f32, f32::NAN, 0.0, 0.0])];
        assert!(HnswIndex::build(4, SimilarityMetric::L2Norm, &nan_items).is_err());

        // 3. Large range [-3e38, 3e38] must not overflow SQ8 span to Inf/NaN
        let wide_items = vec![
            (0u32, vec![-3e38_f32, 0.0]),
            (1u32, vec![3e38_f32, 0.0]),
        ];
        let wide_idx = HnswIndex::build(2, SimilarityMetric::L2Norm, &wide_items).unwrap();
        let mut all2 = RoaringBitmap::new();
        all2.insert_range(0..2);
        let hits = wide_idx.search(&[3e38_f32, 0.0], 2, 16, &all2).unwrap();
        assert_eq!(hits.len(), 2);
        assert!(hits.iter().all(|(_, s)| s.is_finite()), "scores had NaN/Inf: {hits:?}");

        // 4. NaN query vector must be rejected instead of scoring 1.0 under L2
        assert!(
            wide_idx.search(&[f32::NAN, 0.0], 2, 16, &all2).is_err(),
            "NaN query vector was accepted"
        );

        // 5. Corrupted serialized HNSW with out-of-bounds neighbor index must fail from_bytes
        let mut bad_idx = wide_idx.clone();
        bad_idx.nodes[0].layers[0].push(9999);
        let bad_bytes = bad_idx.to_bytes().unwrap();
        assert!(
            HnswIndex::from_bytes(&bad_bytes).is_err(),
            "corrupted HNSW neighbor index passed from_bytes"
        );

        // 6. Highly selective filter (only 1 allowed doc out of 200) must return exact match
        let mut items = Vec::new();
        for i in 0..200u32 {
            items.push((i, vec![(i as f32) * 0.01, 1.0, 0.5, 0.25]));
        }
        let idx = HnswIndex::build(4, SimilarityMetric::L2Norm, &items).unwrap();
        let mut one = RoaringBitmap::new();
        one.insert(199);
        let res = idx.search(&items[199].1, 5, 16, &one).unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(res[0].0, 199);
    }
}

#[cfg(test)]
mod lib_tests;
