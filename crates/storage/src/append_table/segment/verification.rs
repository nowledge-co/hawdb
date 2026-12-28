// Copyright 2026 Nowledge
// SPDX-License-Identifier: Apache-2.0

//! Verify both immutable bindings against the same bytes in one sequential pass.
use super::AppendTableError;
use hawdb_integrity::{IntegrityDigest, IntegrityHasher};
use std::io::Read;
use std::sync::{mpsc, Mutex};

const SERIAL_CHUNK: usize = 64 * 1024;
// Amortize channel hand-offs while bounding the two reusable buffers to 512 KiB.
const CHUNK: usize = 256 * 1024;
const PARALLEL_MIN: usize = 4 * 1024 * 1024;
type Digests = (IntegrityDigest, IntegrityDigest);

pub(super) fn stream(
    file: &mut impl Read,
    header: &[u8],
    length: usize,
) -> Result<Digests, AppendTableError> {
    // Concurrent opens must never queue behind a helper or spawn one per database.
    static HELPER: Mutex<()> = Mutex::new(());
    if length >= PARALLEL_MIN
        && !cfg!(target_family = "wasm")
        && let Ok(_permit) = HELPER.try_lock()
        && std::thread::available_parallelism().is_ok_and(|n| n.get() > 1)
    {
        return pipelined(file, header, length);
    }
    serial(file, header, length)
}

fn serial(
    file: &mut impl Read,
    header: &[u8],
    mut remaining: usize,
) -> Result<Digests, AppendTableError> {
    let mut artifact = IntegrityHasher::new();
    artifact.update(header);
    let mut body = IntegrityHasher::new();
    let mut buffer = vec![0; remaining.min(SERIAL_CHUNK)];
    while remaining != 0 {
        let n = remaining.min(SERIAL_CHUNK);
        read(file, &mut buffer[..n])?;
        artifact.update(&buffer[..n]);
        body.update(&buffer[..n]);
        remaining -= n;
    }
    Ok((artifact.finish(), body.finish()))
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
    std::thread::scope(|scope| {
        // One buffer per lane. The worker never touches the file, so the descriptor
        // owner and the order of all I/O stay on the admitting thread.
        let (send, chunks) = mpsc::sync_channel::<Vec<u8>>(2);
        let (recycle, free) = mpsc::sync_channel(2);
        for _ in 0..2 {
            recycle.send(vec![0; CHUNK]).map_err(|_| helper_failed())?;
        }
        let worker = std::thread::Builder::new()
            .name("hawdb-append-verify".into())
            .spawn_scoped(scope, move || {
                let mut body = IntegrityHasher::new();
                for bytes in chunks {
                    body.update(&bytes);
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
        let mut artifact = IntegrityHasher::new();
        artifact.update(header);
        let mut remaining = length;
        let result = (|| {
            while remaining != 0 {
                let mut buffer = free.recv().map_err(|_| helper_failed())?;
                buffer.truncate(remaining.min(CHUNK));
                read(file, &mut buffer)?;
                artifact.update(&buffer);
                remaining -= buffer.len();
                send.send(buffer).map_err(|_| helper_failed())?;
            }
            Ok::<_, AppendTableError>(artifact.finish())
        })();

        drop(send);
        let body = worker.join().map_err(|_| helper_failed())?;
        Ok((result?, body))
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use hawdb_integrity::integrity_digest;

    #[test]
    fn streamed_bindings_match_whole_bytes_at_chunk_and_launch_boundaries() {
        let header = [0x56; 88];
        let payload: Vec<u8> = (0..PARALLEL_MIN + 17).map(|i| (i % 251) as u8).collect();
        for len in [
            0,
            1,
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
    fn simultaneous_opens_use_at_most_one_helper() {
        use std::sync::Barrier;

        struct Reader<'a> {
            bytes: &'a [u8],
            first_request: Option<usize>,
            start: &'a Barrier,
        }

        impl Read for Reader<'_> {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                if self.first_request.is_none() {
                    self.first_request = Some(buf.len());
                    // Keep any acquired permit live until both readers chose a path.
                    self.start.wait();
                }
                self.bytes.read(buf)
            }
        }

        let start = Barrier::new(2);
        let payload = vec![0x75; PARALLEL_MIN];
        let digest = integrity_digest(&payload);
        let verify = || {
            let mut reader = Reader {
                bytes: &payload,
                first_request: None,
                start: &start,
            };
            let result = stream(&mut reader, &[], payload.len()).unwrap();
            assert_eq!(result, (digest, digest));
            reader.first_request.unwrap()
        };
        std::thread::scope(|scope| {
            let other = scope.spawn(verify);
            let sizes = [verify(), other.join().unwrap()];
            assert!(sizes.contains(&SERIAL_CHUNK));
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
