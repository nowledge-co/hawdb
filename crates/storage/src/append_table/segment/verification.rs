// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Verify both immutable bindings against the same bytes in one sequential pass.
use super::AppendTableError;
use hawdb_integrity::{
    crc32c, crc32c_combine, Crc32cHasher, IntegrityDigest, IntegrityHasher, Sha256Hasher,
};
use std::io::Read;
use std::sync::{mpsc, Arc, Mutex};

const SERIAL_CHUNK: usize = 64 * 1024;
// L2-friendly 128 KiB double buffers bound helper memory to 256 KiB while
// keeping startup/tail pipeline bubbles small down to 512 KiB segments.
const CHUNK: usize = 128 * 1024;
const PARALLEL_MIN: usize = 512 * 1024;
type Digests = (IntegrityDigest, IntegrityDigest);

// Capture only a small descriptor directory during the authenticated
// sequential read. Do not allocate an arbitrary unverified header length.
pub(super) fn with_directory(
    file: &mut impl Read,
    header: &[u8],
    length: usize,
    directory_len: usize,
) -> Result<(Digests, Option<Vec<u8>>), AppendTableError> {
    if directory_len > CHUNK {
        return stream(file, header, length).map(|d| (d, None));
    }
    let mut directory = vec![0; directory_len];
    read(file, &mut directory)?;
    let digests = stream(&mut directory.as_slice().chain(file), header, length)?;
    Ok((digests, Some(directory)))
}

fn stream(file: &mut impl Read, header: &[u8], length: usize) -> Result<Digests, AppendTableError> {
    if length < PARALLEL_MIN || cfg!(target_family = "wasm") {
        return serial(file, header, length);
    }
    // Concurrent opens must never queue behind a helper or spawn one per database.
    static HELPER: Mutex<()> = Mutex::new(());
    let parallelism = std::thread::available_parallelism()
        .map(std::num::NonZeroUsize::get)
        .unwrap_or(1);
    stream_with_parallelism(file, header, length, parallelism, &HELPER)
}

fn stream_with_parallelism(
    file: &mut impl Read,
    header: &[u8],
    length: usize,
    parallelism: usize,
    helper_permit: &Mutex<()>,
) -> Result<Digests, AppendTableError> {
    if length >= PARALLEL_MIN
        && !cfg!(target_family = "wasm")
        && parallelism > 1
        && let Ok(_permit) = helper_permit.try_lock()
    {
        return pipelined(file, header, length);
    }
    serial(file, header, length)
}

fn serial(file: &mut impl Read, header: &[u8], length: usize) -> Result<Digests, AppendTableError> {
    let header_crc = crc32c(header);
    let mut artifact_sha = Sha256Hasher::new();
    artifact_sha.update(header);
    let mut body_crc = Crc32cHasher::new();
    let mut body_sha = Sha256Hasher::new();
    let mut remaining = length;
    let mut buffer = vec![0; remaining.min(SERIAL_CHUNK)];
    while remaining != 0 {
        let n = remaining.min(SERIAL_CHUNK);
        read(file, &mut buffer[..n])?;
        let chunk = &buffer[..n];
        body_crc.update(chunk);
        artifact_sha.update(chunk);
        body_sha.update(chunk);
        remaining -= n;
    }
    let body_crc = hawdb_integrity::Crc32c::new(body_crc.finish_u32());
    let artifact_crc = crc32c_combine(header_crc, body_crc, length);
    Ok((
        IntegrityDigest {
            crc32c: artifact_crc,
            sha256: artifact_sha.finish(),
        },
        IntegrityDigest {
            crc32c: body_crc,
            sha256: body_sha.finish(),
        },
    ))
}

fn read(file: &mut impl Read, bytes: &mut [u8]) -> Result<(), AppendTableError> {
    file.read_exact(bytes)
        .map_err(|error| AppendTableError::from_io("stream append segment", error))
}

fn helper_failed() -> AppendTableError {
    AppendTableError::Admission("append segment verification worker stopped".into())
}

fn pipelined(
    file: &mut impl Read,
    header: &[u8],
    length: usize,
) -> Result<Digests, AppendTableError> {
    let header_crc = crc32c(header);
    std::thread::scope(|scope| {
        // Two reusable buffers shared via Arc so the worker can start hashing
        // each chunk immediately after `read_exact` completes while the admitting
        // thread hashes the same L2/L3-hot bytes for the full-artifact SHA-256.
        // The worker computes the single body CRC32C pass to balance the
        // admitting thread's read syscalls; the full-artifact CRC32C is derived
        // via `crc32c_combine(crc32c(header), body_crc, length)`.
        let (send, chunks) = mpsc::sync_channel::<(Arc<Vec<u8>>, usize)>(2);
        let (recycle, free) = mpsc::sync_channel::<Arc<Vec<u8>>>(2);
        for _ in 0..2 {
            recycle
                .send(Arc::new(vec![0; CHUNK]))
                .map_err(|_| helper_failed())?;
        }
        let worker = std::thread::Builder::new()
            .name("hawdb-append-verify".into())
            .spawn_scoped(scope, move || {
                let mut body = IntegrityHasher::new();
                for (bytes, len) in chunks {
                    body.update(&bytes[..len]);
                    if recycle.send(bytes).is_err() {
                        break;
                    }
                }
                body.finish()
            });
        let Ok(worker) = worker else {
            // No bytes have been consumed if the host refuses another thread.
            return serial(file, header, length);
        };
        let mut artifact_sha = Sha256Hasher::new();
        artifact_sha.update(header);
        let mut remaining = length;
        let result = (|| {
            while remaining != 0 {
                let mut arc_buffer = free.recv().map_err(|_| helper_failed())?;
                // Unique ownership is invariant: the admitting thread drops its
                // previous Arc before calling `free.recv()`, and the worker
                // moves its only Arc into `recycle` after finishing the chunk.
                let buffer = Arc::get_mut(&mut arc_buffer).ok_or_else(helper_failed)?;
                let n = remaining.min(CHUNK);
                read(file, &mut buffer[..n])?;
                let shared = Arc::clone(&arc_buffer);
                send.send((shared, n)).map_err(|_| helper_failed())?;
                artifact_sha.update(&arc_buffer[..n]);
                drop(arc_buffer);
                remaining -= n;
            }
            Ok::<_, AppendTableError>(artifact_sha.finish())
        })();

        drop(send);
        let body = worker.join().map_err(|_| helper_failed())?;
        let artifact_sha = result?;
        let artifact_crc = crc32c_combine(header_crc, body.crc32c, length);
        Ok((
            IntegrityDigest {
                crc32c: artifact_crc,
                sha256: artifact_sha,
            },
            body,
        ))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_integrity::integrity_digest;

    #[test]
    fn capture_directory_is_bounded_and_preserves_both_bindings() {
        let header = b"header";
        let body = vec![7; PARALLEL_MIN + 1];
        for len in [0, 17, CHUNK, CHUNK + 1] {
            let mut input = body.as_slice();
            let ((artifact, payload), directory) =
                with_directory(&mut input, header, body.len(), len).unwrap();
            assert!(input.is_empty());
            assert_eq!(
                artifact,
                integrity_digest(&[header.as_slice(), &body].concat())
            );
            assert_eq!(payload, integrity_digest(&body));
            assert_eq!(directory.as_deref(), (len <= CHUNK).then_some(&body[..len]));
        }
        assert!(with_directory(&mut &body[..5], header, body.len(), 17).is_err());
    }

    #[test]
    fn streamed_bindings_match_whole_bytes_at_chunk_and_launch_boundaries() {
        let header = [0x56; 88];
        let payload: Vec<u8> = (0..PARALLEL_MIN + 17).map(|i| (i % 251) as u8).collect();
        for len in [
            0,
            1,
            SERIAL_CHUNK - 1,
            SERIAL_CHUNK,
            SERIAL_CHUNK + 1,
            CHUNK - 1,
            CHUNK,
            CHUNK + 1,
            PARALLEL_MIN - 1,
            PARALLEL_MIN,
            PARALLEL_MIN + 17,
        ] {
            let mut body = &payload[..len];
            let expected = (
                integrity_digest(&[header.as_slice(), body].concat()),
                integrity_digest(body),
            );
            let mut input = payload.as_slice();
            assert_eq!(stream(&mut input, &header, len).unwrap(), expected);
            assert_eq!(input.len(), payload.len() - len);
            assert_eq!(serial(&mut body, &header, len).unwrap(), expected);
            if !cfg!(target_family = "wasm") {
                assert_eq!(
                    pipelined(&mut &payload[..len], &header, len).unwrap(),
                    expected
                );
            }
        }
    }

    #[test]
    #[cfg(not(target_family = "wasm"))]
    fn deterministic_eligibility_and_single_helper_permit() {
        use std::sync::Barrier;

        struct RecordingReader<'a> {
            bytes: &'a [u8],
            first_request: Option<usize>,
            barrier: Option<&'a Barrier>,
        }

        impl Read for RecordingReader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.first_request.is_none() {
                    self.first_request = Some(buf.len());
                    if let Some(barrier) = self.barrier {
                        // Hold any acquired permit until both readers chose a path.
                        barrier.wait();
                    }
                }
                self.bytes.read(buf)
            }
        }

        let payload = vec![0x75; PARALLEL_MIN];
        let digest = integrity_digest(&payload);
        let permit = Mutex::new(());

        // Below threshold stays serial even on multicore hosts.
        let mut small = RecordingReader {
            bytes: &payload[..PARALLEL_MIN - 1],
            first_request: None,
            barrier: None,
        };
        let expected_small = integrity_digest(&payload[..PARALLEL_MIN - 1]);
        assert_eq!(
            stream_with_parallelism(&mut small, &[], PARALLEL_MIN - 1, 8, &permit).unwrap(),
            (expected_small, expected_small)
        );
        assert_eq!(small.first_request, Some(SERIAL_CHUNK));

        // Single-core host stays serial even at/above threshold.
        let mut single_core = RecordingReader {
            bytes: &payload,
            first_request: None,
            barrier: None,
        };
        assert_eq!(
            stream_with_parallelism(&mut single_core, &[], payload.len(), 1, &permit).unwrap(),
            (digest, digest)
        );
        assert_eq!(single_core.first_request, Some(SERIAL_CHUNK));

        // Eligible multicore call deterministically launches the pipelined path.
        let mut multicore = RecordingReader {
            bytes: &payload,
            first_request: None,
            barrier: None,
        };
        assert_eq!(
            stream_with_parallelism(&mut multicore, &[], payload.len(), 2, &permit).unwrap(),
            (digest, digest)
        );
        assert_eq!(multicore.first_request, Some(CHUNK));

        // Simultaneous eligible calls observe exactly one pipelined and one serial reader.
        let start = Barrier::new(2);
        let verify = || {
            let mut reader = RecordingReader {
                bytes: &payload,
                first_request: None,
                barrier: Some(&start),
            };
            let result =
                stream_with_parallelism(&mut reader, &[], payload.len(), 2, &permit).unwrap();
            assert_eq!(result, (digest, digest));
            reader.first_request.unwrap()
        };
        std::thread::scope(|scope| {
            let other = scope.spawn(verify);
            let mut sizes = [verify(), other.join().unwrap()];
            sizes.sort_unstable();
            assert_eq!(sizes, [SERIAL_CHUNK, CHUNK]);
        });
    }

    #[test]
    fn truncated_stream_drops_outstanding_work_and_preserves_read_error() {
        let payload = vec![0x35; CHUNK * 3 + 7];
        let len = payload.len() + 1;
        let expected = serial(&mut payload.as_slice(), b"header", len).unwrap_err();
        if !cfg!(target_family = "wasm") {
            let actual = pipelined(&mut payload.as_slice(), b"header", len).unwrap_err();
            assert_eq!(actual.to_string(), expected.to_string());
        }
    }
}
