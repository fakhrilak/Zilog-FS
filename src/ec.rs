//! Reed-Solomon Erasure Coding (`k + m`) helpers for Zilog-FS.
//!
//! When enabled (e.g., `ec_data_shards = 2`, `ec_parity_shards = 1` on >= 3 active disks),
//! large chunks are split into `k` equal-sized data shards plus `m` parity shards so storage
//! overhead drops from `2.0x` (replication=2) to `1.5x` (`EC 2+1`) while still tolerating
//! `m` simultaneous disk failures.

use crate::error::{Result, ZilogError};
use reed_solomon_erasure::galois_8::ReedSolomon;
use serde::{Deserialize, Serialize};

/// Describes how a single chunk is stored as Reed-Solomon shards across disks.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct EcStripe {
    /// Number of data shards (`k`).
    pub data_shards: usize,
    /// Number of parity shards (`m`).
    pub parity_shards: usize,
    /// Byte length of each shard (all shards have identical length).
    pub shard_size: usize,
    /// Original unpadded payload byte length of the chunk.
    pub original_size: u64,
}

/// Computes the equal shard size (rounded up to a multiple of `block_size`) for `original_size`.
pub fn calc_shard_size(original_size: usize, data_shards: usize, block_size: usize) -> usize {
    let raw = original_size.div_ceil(data_shards.max(1));
    let bs = block_size.max(1);
    raw.div_ceil(bs) * bs
}

/// Encodes `data` into `data_shards + parity_shards` equal-sized shards.
pub fn encode_stripe(
    data: &[u8],
    data_shards: usize,
    parity_shards: usize,
    block_size: usize,
) -> Result<(EcStripe, Vec<Vec<u8>>)> {
    if data_shards == 0 || parity_shards == 0 {
        return Err(ZilogError::MetadataDb(
            "EC requires data_shards >= 1 and parity_shards >= 1".into(),
        ));
    }
    let shard_size = calc_shard_size(data.len(), data_shards, block_size);
    let total = data_shards + parity_shards;
    let mut shards: Vec<Vec<u8>> = Vec::with_capacity(total);

    for i in 0..data_shards {
        let start = i * shard_size;
        let end = (start + shard_size).min(data.len());
        let mut s = vec![0u8; shard_size];
        if start < data.len() {
            s[..end - start].copy_from_slice(&data[start..end]);
        }
        shards.push(s);
    }
    for _ in 0..parity_shards {
        shards.push(vec![0u8; shard_size]);
    }

    let rs = ReedSolomon::new(data_shards, parity_shards)
        .map_err(|e| ZilogError::MetadataDb(format!("EC init error: {e}")))?;
    rs.encode(&mut shards)
        .map_err(|e| ZilogError::MetadataDb(format!("EC encode error: {e}")))?;

    Ok((
        EcStripe {
            data_shards,
            parity_shards,
            shard_size,
            original_size: data.len() as u64,
        },
        shards,
    ))
}

/// Reconstructs all missing shards in `shards` and returns the full `k + m` shard vectors.
/// Succeeds whenever at least `stripe.data_shards` shards are present.
pub fn reconstruct_shards(
    stripe: &EcStripe,
    mut shards: Vec<Option<Vec<u8>>>,
) -> Result<Vec<Vec<u8>>> {
    let expected = stripe.data_shards + stripe.parity_shards;
    if shards.len() != expected {
        return Err(ZilogError::MetadataDb(format!(
            "EC shard count mismatch: expected {expected}, got {}",
            shards.len()
        )));
    }
    let present = shards.iter().filter(|s| s.is_some()).count();
    if present < stripe.data_shards {
        return Err(ZilogError::NoHealthyReplica(format!(
            "EC needs {} shards, only {present} available",
            stripe.data_shards
        )));
    }
    if present < expected {
        let rs = ReedSolomon::new(stripe.data_shards, stripe.parity_shards)
            .map_err(|e| ZilogError::MetadataDb(format!("EC init error: {e}")))?;
        rs.reconstruct(&mut shards)
            .map_err(|e| ZilogError::NoHealthyReplica(format!("EC reconstruct failed: {e}")))?;
    }
    shards
        .into_iter()
        .map(|s| s.ok_or_else(|| ZilogError::NoHealthyReplica("missing reconstructed shard".into())))
        .collect()
}

/// Reconstructs the original payload from `shards` (missing shards are `None`).
/// Succeeds whenever at least `stripe.data_shards` shards are present.
pub fn decode_stripe(stripe: &EcStripe, shards: Vec<Option<Vec<u8>>>) -> Result<Vec<u8>> {
    let full = reconstruct_shards(stripe, shards)?;
    let orig = stripe.original_size as usize;
    let mut out = Vec::with_capacity(orig);
    for bytes in full.into_iter().take(stripe.data_shards) {
        let remaining = orig.saturating_sub(out.len());
        if remaining == 0 {
            break;
        }
        out.extend_from_slice(&bytes[..bytes.len().min(remaining)]);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ec_2_plus_1_roundtrip_and_single_loss_recovery() {
        let payload: Vec<u8> = (0..10_000).map(|i| (i * 37 % 251) as u8).collect();
        let (stripe, shards) = encode_stripe(&payload, 2, 1, 4096).unwrap();
        assert_eq!(shards.len(), 3);
        assert_eq!(stripe.shard_size, 8192);

        // No missing shards
        let ok = decode_stripe(&stripe, shards.iter().cloned().map(Some).collect()).unwrap();
        assert_eq!(ok, payload);

        // Missing data shard 0
        let mut s = shards.iter().cloned().map(Some).collect::<Vec<_>>();
        s[0] = None;
        assert_eq!(decode_stripe(&stripe, s).unwrap(), payload);

        // Missing data shard 1
        let mut s = shards.iter().cloned().map(Some).collect::<Vec<_>>();
        s[1] = None;
        assert_eq!(decode_stripe(&stripe, s).unwrap(), payload);

        // Missing parity shard 2
        let mut s = shards.iter().cloned().map(Some).collect::<Vec<_>>();
        s[2] = None;
        assert_eq!(decode_stripe(&stripe, s).unwrap(), payload);

        // Two missing shards must fail
        let mut s = shards.into_iter().map(Some).collect::<Vec<_>>();
        s[0] = None;
        s[2] = None;
        assert!(decode_stripe(&stripe, s).is_err());
    }
}
