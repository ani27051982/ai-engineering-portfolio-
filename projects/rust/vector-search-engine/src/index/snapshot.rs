// Author: Animesh Kumar Dubey

//! Versioned binary snapshot of an [`Hnsw`] index.
//!
//! Layout (all integers little endian):
//!
//! ```text
//! magic        8 bytes   "VSEHNSW\0"
//! version      u32       FORMAT_VERSION
//! content      32 bytes  SHA-256 of the documents the graph was built from
//! dim          u32
//! metric       u8        Metric::code
//! m            u32
//! ef_constr.   u32
//! ef_search    u32
//! seed         u64
//! rng_state    u64       so inserts after a load draw the same levels as before
//! node_count   u32
//! entry        u32       u32::MAX when empty
//! max_level    u32
//! per node:
//!   id         u32 length + UTF-8 bytes
//!   deleted    u8
//!   level      u8
//!   vector     dim x f32
//!   metadata   u32 length + JSON bytes
//!   links      for each layer 0..=level: u32 count + count x u32
//! crc32        u32       CRC-32 (IEEE) of every byte before it
//! ```
//!
//! Version 2 added the content digest. Version 1 snapshots are not read: the engine that wrote
//! them could save a graph with missing or outdated vectors, or one without links, so
//! they are rebuilt from the stored chunks.
//!
//! Loading checks the magic, the version, the checksum, every length against the bytes
//! left, and the graph's invariants, so a truncated or corrupted snapshot is rejected
//! rather than producing a broken index.

use sha2::{Digest, Sha256};

use super::filter::Metadata;
use super::hnsw::{FilterPolicy, Hnsw, HnswParams};
use super::metric::Metric;
use super::rng::SplitMix64;

/// Magic bytes at the start of every snapshot.
pub const MAGIC: &[u8; 8] = b"VSEHNSW\0";
/// Current format version.
pub const FORMAT_VERSION: u32 = 2;
/// Digest of the documents a graph was built from (see [`content_digest`]).
pub type ContentDigest = [u8; 32];

/// Why a snapshot could not be read.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum SnapshotError {
    /// The bytes do not start with [`MAGIC`].
    #[error("not an index snapshot (bad magic)")]
    BadMagic,
    /// Written by a newer or unknown format version.
    #[error("snapshot format version {0} is not supported (this build reads {FORMAT_VERSION})")]
    UnsupportedVersion(u32),
    /// The CRC-32 does not match.
    #[error("snapshot checksum mismatch: stored {stored:08x}, computed {computed:08x}")]
    Checksum {
        /// CRC stored in the trailer.
        stored: u32,
        /// CRC of the bytes read.
        computed: u32,
    },
    /// The data ended early or a field is out of range.
    #[error("malformed snapshot: {0}")]
    Malformed(String),
}

struct Writer {
    buf: Vec<u8>,
}

impl Writer {
    fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }
    fn u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    fn u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }
    fn bytes(&mut self, b: &[u8]) {
        self.u32(b.len() as u32);
        self.buf.extend_from_slice(b);
    }
}

struct Reader<'a> {
    buf: &'a [u8],
    pos: usize,
}

impl<'a> Reader<'a> {
    fn take(&mut self, n: usize, what: &str) -> Result<&'a [u8], SnapshotError> {
        if self.buf.len() - self.pos < n {
            return Err(SnapshotError::Malformed(format!("truncated while reading {what}")));
        }
        let out = &self.buf[self.pos..self.pos + n];
        self.pos += n;
        Ok(out)
    }
    fn u8(&mut self, what: &str) -> Result<u8, SnapshotError> {
        Ok(self.take(1, what)?[0])
    }
    fn u32(&mut self, what: &str) -> Result<u32, SnapshotError> {
        let b = self.take(4, what)?;
        Ok(u32::from_le_bytes([b[0], b[1], b[2], b[3]]))
    }
    fn u64(&mut self, what: &str) -> Result<u64, SnapshotError> {
        let b = self.take(8, what)?;
        let mut a = [0u8; 8];
        a.copy_from_slice(b);
        Ok(u64::from_le_bytes(a))
    }
    fn bytes(&mut self, what: &str) -> Result<&'a [u8], SnapshotError> {
        let n = self.u32(what)? as usize;
        self.take(n, what)
    }
}

/// Digest over the documents behind a graph: id, content hash and number of chunks of
/// each. A snapshot whose digest differs from the store's documents is not used, even if
/// its version and its ids match.
pub fn content_digest<'a>(docs: impl Iterator<Item = (&'a str, &'a str, u32)>) -> ContentDigest {
    let mut docs: Vec<_> = docs.collect();
    docs.sort_unstable();
    let mut sha = Sha256::new();
    for (id, content, chunks) in docs {
        for part in [id, content] {
            sha.update((part.len() as u64).to_le_bytes());
            sha.update(part.as_bytes());
        }
        sha.update(chunks.to_le_bytes());
    }
    sha.finalize().into()
}

/// The content digest in a snapshot's header.
pub fn stored_digest(bytes: &[u8]) -> Option<ContentDigest> {
    bytes.get(12..44)?.try_into().ok()
}

/// Serialises an index together with the digest of the documents it was built from.
pub fn to_bytes(h: &Hnsw, content: &ContentDigest) -> Vec<u8> {
    let mut w = Writer { buf: Vec::with_capacity(96 + h.vectors.len() * 4 + h.node_count() * 160) };
    w.buf.extend_from_slice(MAGIC);
    w.u32(FORMAT_VERSION);
    w.buf.extend_from_slice(content);
    w.u32(h.dim as u32);
    w.u8(h.metric.code());
    w.u32(h.params.m as u32);
    w.u32(h.params.ef_construction as u32);
    w.u32(h.params.ef_search as u32);
    w.u64(h.params.seed);
    w.u64(h.rng.state());
    w.u32(h.node_count() as u32);
    w.u32(h.entry.unwrap_or(u32::MAX));
    w.u32(h.max_level as u32);
    for n in 0..h.node_count() {
        w.bytes(h.ids[n].as_bytes());
        w.u8(u8::from(h.deleted[n]));
        w.u8(h.levels[n]);
        for x in &h.vectors[n * h.dim..(n + 1) * h.dim] {
            w.buf.extend_from_slice(&x.to_le_bytes());
        }
        let meta =
            if h.metadata[n].is_empty() { Vec::new() } else { serde_json::to_vec(&h.metadata[n]).unwrap_or_default() };
        w.bytes(&meta);
        for layer in &h.links[n] {
            w.u32(layer.len() as u32);
            for nb in layer {
                w.u32(*nb);
            }
        }
    }
    let crc = crc32fast::hash(&w.buf);
    w.u32(crc);
    w.buf
}

/// Reads an index written by [`to_bytes`].
pub fn from_bytes(bytes: &[u8]) -> Result<Hnsw, SnapshotError> {
    if bytes.len() < MAGIC.len() + 8 || &bytes[..MAGIC.len()] != MAGIC {
        return Err(SnapshotError::BadMagic);
    }
    let version = u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]);
    if version != FORMAT_VERSION {
        return Err(SnapshotError::UnsupportedVersion(version));
    }
    let (body, trailer) = bytes.split_at(bytes.len() - 4);
    let stored = u32::from_le_bytes([trailer[0], trailer[1], trailer[2], trailer[3]]);
    let computed = crc32fast::hash(body);
    if stored != computed {
        return Err(SnapshotError::Checksum { stored, computed });
    }
    let mut r = Reader { buf: body, pos: MAGIC.len() + 4 };
    let bad = |m: String| SnapshotError::Malformed(m);
    r.take(32, "content digest")?;

    let dim = r.u32("dim")? as usize;
    let metric = Metric::from_code(r.u8("metric")?).ok_or_else(|| bad("unknown metric".into()))?;
    let params = HnswParams {
        m: r.u32("m")? as usize,
        ef_construction: r.u32("ef_construction")? as usize,
        ef_search: r.u32("ef_search")? as usize,
        seed: r.u64("seed")?,
    };
    let rng_state = r.u64("rng state")?;
    let count = r.u32("node count")? as usize;
    let entry = r.u32("entry")?;
    let max_level = r.u32("max level")? as usize;

    let mut h = Hnsw::new(dim, metric, params).map_err(|e| bad(e.to_string()))?;
    // Every node takes at least 14 bytes, which bounds allocations by the input size.
    if count > body.len() / 14 {
        return Err(bad(format!("node count {count} does not fit in {} bytes", body.len())));
    }
    h.vectors.reserve(count * dim);
    for n in 0..count {
        let id = std::str::from_utf8(r.bytes("id")?).map_err(|_| bad(format!("node {n} id is not UTF-8")))?;
        let deleted = match r.u8("deleted flag")? {
            0 => false,
            1 => true,
            other => return Err(bad(format!("node {n} has deleted flag {other}"))),
        };
        let level = r.u8("level")?;
        if level as usize > max_level {
            return Err(bad(format!("node {n} level {level} above max level {max_level}")));
        }
        let raw = r.take(dim * 4, "vector")?;
        for c in raw.chunks_exact(4) {
            h.vectors.push(f32::from_le_bytes([c[0], c[1], c[2], c[3]]));
        }
        let meta_bytes = r.bytes("metadata")?;
        let meta: Metadata = if meta_bytes.is_empty() {
            Metadata::new()
        } else {
            serde_json::from_slice(meta_bytes).map_err(|e| bad(format!("node {n} metadata: {e}")))?
        };
        let mut layers = Vec::with_capacity(level as usize + 1);
        for _ in 0..=level {
            let len = r.u32("link count")? as usize;
            let raw = r.take(len * 4, "links")?;
            let links: Vec<u32> = raw.chunks_exact(4).map(|c| u32::from_le_bytes([c[0], c[1], c[2], c[3]])).collect();
            if links.iter().any(|&l| l as usize >= count) {
                return Err(bad(format!("node {n} links to a node out of range")));
            }
            layers.push(links);
        }
        h.ids.push(id.to_string());
        h.deleted.push(deleted);
        h.levels.push(level);
        h.metadata.push(meta);
        h.links.push(layers);
        if deleted {
            h.deleted_count += 1;
        } else if h.id_to_node.insert(id.to_string(), n as u32).is_some() {
            return Err(bad(format!("id {id:?} is live twice")));
        }
    }
    if r.pos != body.len() {
        return Err(bad(format!("{} trailing bytes", body.len() - r.pos)));
    }
    h.entry = if entry == u32::MAX { None } else { Some(entry) };
    h.max_level = max_level;
    h.rng = SplitMix64::new(rng_state);
    h.policy = FilterPolicy::default();
    h.check_invariants().map_err(bad)?;
    Ok(h)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::index::hnsw::SearchRequest;
    use serde_json::json;

    const CONTENT: ContentDigest = [7; 32];

    fn sample() -> Hnsw {
        let mut r = SplitMix64::new(5);
        let mut h = Hnsw::new(8, Metric::Cosine, HnswParams::default()).unwrap();
        for i in 0..300 {
            let v: Vec<f32> = (0..8).map(|_| r.gaussian() as f32).collect();
            let meta = if i % 2 == 0 { json!({"i": i, "tag": "even"}) } else { json!({}) };
            h.insert(&format!("doc-{i}"), &v, meta.as_object().cloned().unwrap()).unwrap();
        }
        for i in (0..300).step_by(7) {
            h.delete(&format!("doc-{i}"));
        }
        h
    }

    #[test]
    fn round_trip_preserves_graph_and_results() {
        let h = sample();
        let bytes = to_bytes(&h, &CONTENT);
        let back = from_bytes(&bytes).unwrap();
        assert_eq!(back.links, h.links);
        assert_eq!(back.ids, h.ids);
        assert_eq!(back.deleted, h.deleted);
        assert_eq!(back.vectors, h.vectors);
        assert_eq!(back.metadata, h.metadata);
        assert_eq!(back.len(), h.len());
        assert_eq!(back.entry, h.entry);
        let q = [0.3, -0.1, 0.5, 0.2, -0.4, 0.0, 0.1, 0.9];
        let req = SearchRequest { vector: &q, k: 10, ef: Some(50), filter: None };
        assert_eq!(back.search(&req).unwrap().hits, h.search(&req).unwrap().hits);
        // Re-serialising gives identical bytes.
        assert_eq!(to_bytes(&back, &CONTENT), bytes);
    }

    #[test]
    fn inserts_after_load_match_inserts_without_the_round_trip() {
        let mut a = sample();
        let mut b = from_bytes(&to_bytes(&a, &CONTENT)).unwrap();
        for i in 0..20 {
            let v = vec![i as f32, 1.0, 0.0, 0.5, 0.0, 0.0, 0.0, 1.0];
            a.insert(&format!("new-{i}"), &v, Metadata::new()).unwrap();
            b.insert(&format!("new-{i}"), &v, Metadata::new()).unwrap();
        }
        assert_eq!(a.links, b.links);
    }

    #[test]
    fn empty_index_round_trips() {
        let h = Hnsw::new(3, Metric::L2, HnswParams::default()).unwrap();
        let back = from_bytes(&to_bytes(&h, &CONTENT)).unwrap();
        assert!(back.is_empty());
        assert_eq!(back.metric(), Metric::L2);
    }

    #[test]
    fn rejects_corruption_truncation_and_wrong_version() {
        let bytes = to_bytes(&sample(), &CONTENT);
        let mut flipped = bytes.clone();
        flipped[200] ^= 0x40;
        assert!(matches!(from_bytes(&flipped), Err(SnapshotError::Checksum { .. })));
        assert!(from_bytes(&bytes[..bytes.len() / 2]).is_err());
        assert_eq!(from_bytes(b"not a snapshot at all").unwrap_err(), SnapshotError::BadMagic);
        for other in [1, 3] {
            let mut v = bytes.clone();
            v[8] = other;
            assert_eq!(from_bytes(&v).unwrap_err(), SnapshotError::UnsupportedVersion(u32::from(other)));
        }
    }

    #[test]
    fn the_content_digest_follows_ids_hashes_and_chunk_counts() {
        let digest = |docs: &[(&str, &str, u32)]| content_digest(docs.iter().copied());
        let a = digest(&[("a", "1", 1), ("b", "2", 3)]);
        assert_eq!(a, digest(&[("b", "2", 3), ("a", "1", 1)]), "the order does not matter");
        for other in [
            &[("a", "1", 1)][..],
            &[("a", "1", 1), ("b", "9", 3)],
            &[("a", "1", 1), ("b", "2", 4)],
            &[("a1", "", 1), ("b", "2", 3)],
        ] {
            assert_ne!(a, digest(other), "{other:?}");
        }
        assert_eq!(stored_digest(&to_bytes(&sample(), &a)), Some(a));
        assert_eq!(stored_digest(b"short"), None);
    }

    #[test]
    fn rejects_structurally_invalid_content_with_valid_checksum() {
        // A link pointing past the end, with the CRC recomputed so only validation catches it.
        let mut h = Hnsw::new(2, Metric::L2, HnswParams::default()).unwrap();
        h.insert("a", &[0.0, 0.0], Metadata::new()).unwrap();
        h.insert("b", &[1.0, 0.0], Metadata::new()).unwrap();
        let mut bytes = to_bytes(&h, &CONTENT);
        let body_len = bytes.len() - 4;
        // The last link written is node b's link to node a (value 0); make it 7.
        bytes[body_len - 4..body_len].copy_from_slice(&7u32.to_le_bytes());
        let crc = crc32fast::hash(&bytes[..body_len]);
        bytes[body_len..].copy_from_slice(&crc.to_le_bytes());
        assert!(matches!(from_bytes(&bytes), Err(SnapshotError::Malformed(_))));
    }
}
