# Injectable Zstd implementations

Issue Number: ref #1988

## Scope and ownership

The host may install one process-wide compression backend before the first
compression operation. Installation and first use race through one `OnceLock`:
exactly one backend wins, and subsequent replacement is refused. Existing
contexts, background tasks and process-wide dictionary caches never switch
implementations. No environment variables or dynamic library lookup select it.

The production library has no Zstd implementation or native Zstd dependency,
with default or minimal features. Hosts register their backend through the
facade's typed Rust API. An operation requiring compression without a backend
returns an error; it never emits raw bytes labelled as Zstd. Missing-provider
attempts leave installation possible. Installing a backend does not create or
modify a database.

The contract belongs to `hawdb-storage::compression` and is re-exported by the
HawDB facade. The previous custom-memory adapter is a `test-zstd` fixture only.
Python/MoonBit/C bindings own a separate unpublished
`bindings/compression-zstd` adapter
that depends on the facade. This dependency direction keeps native compression
out of the database library while sharing the binding implementation. Node,
Go and Swift enter through C FFI. An already installed host provider
wins over binding initialization.

## Codec contract

All implementations encode and decode ordinary Zstd frames. This is an
implementation substitution, not a new persistent codec or format version.
Persisted data must remain readable after a backend change across process
restarts. Modern concatenated and skippable frames retain their existing
semantics; pre-1.0 legacy frames remain refused.

The wrapper rejects reported completion before the minimum possible frame
length: an ordinary frame requires a block header and any declared checksum;
a skippable frame requires its declared payload. This is a lower-bound check,
not complete validation of block structure or payload. The host decoder remains
responsible for validating the entire frame and reporting its true boundary.

Object-safe encoder/decoder contexts consume bounded input/output slices and
report consumed bytes, produced bytes and completion. The wrapper validates
reported positions before slicing, rejects stalled operations and incomplete
frames, and poisons a context after a failure. A decoder may be reset explicitly;
an encoder failure cannot be retried into a successful publication.

Encoders support streaming, flush, end-of-frame, pledged content size and
sequential independent frames. Finish reports failures before returning the
sink. Decoders support streaming, frame boundaries, reset and retained workspace
accounting. Each context is owned, `Send + Sync`, and independent of other
contexts created by the same shared factory.

## Resource admission

Workspace bounds belong to the implementation, not a global Zstd-version
constant in Search. Factories expose checked compressor, decoder-context and
frame-buffer bounds. Bounds include backend-owned allocations and must cover
peak live ownership, including replacement overlap if the implementation does
not free before replacement. Search reserves before construction/growth and
checks retained decoder memory after each step.

Decoder accounting splits backend-owned and Rust-owned memory explicitly.
`CompressionDecoder::retained_bytes` reports native context, workspace and
bookkeeping, but excludes the decoder value itself;
`DecoderState` accounts `size_of::<D>()` separately. The
`decoder_context_bytes` bound must include both the boxed Rust state and every
byte reported by `retained_bytes`, plus peak replacement overlap. A provider
that folds `size_of::<Self>()` into `retained_bytes` exceeds that exact bound
and is rejected rather than double-counted silently.

Checkpoint factories receive the existing `CheckpointWorkContext`; a host
implementation must acquire and retain its memory permits before allocation,
release physical ownership before refunding them, and preserve typed refusal.
The test fixture uses Rust allocation callbacks with exact native charging.
The binding adapter uses public Zstd APIs with admitted context/workspace bounds
and frame-dependent buffer growth. It retains permits until physical release. Host implementations own their allocator and bound
correctness; the interface does not intercept arbitrary third-party malloc.

Custom-memory ABI qualification remains private to the test fixture. The
binding adapter separately qualifies its memory bounds. A host backend need
not use `zstd-sys` or either adapter's native version.

## Implementation and verification sequence

1. Introduce the process registry and backend-neutral streaming contract, then
   adapt the existing native implementation without changing its allocation
   callbacks. Preserve codec failure/cleanup regressions.
2. Route all production storage/Search codec and frame-header operations through
   that boundary. Replace Search's implementation-specific bounds with provider
   bounds. Keep budget-denial and incomplete-publication behavior.
3. Keep `test-zstd` disabled in every normal default feature set. Enable it in
   component dev-dependencies and explicitly in Bazel test commands with
   `--//:compression_test_support=true`, leaving `.bazelrc` unchanged. Install
   the binding-owned adapter at Python/C open boundaries. Check an independent
   default-facade consumer's normal dependency graph contains no native codec.
4. Verify initialization races, replacement refusal, cross-implementation frame
   compatibility, malformed progress, truncated streams, exact/short budgets,
   failure cleanup and native/WASM default behavior. Update TEST_INDEX and
   allocator documentation. Run the required final formatting/strict Clippy
   checks before committing; source checks and final-head CI remain separate.

## Non-goals

Per-database backend selection, arbitrary compression formats, dynamic plugins,
dictionary injection, native worker configuration and runtime backend replacement
are outside this change. No existing persistent format is changed.

## Explicit uncompressed storage for fresh databases

Call `hawdb::compression::install_uncompressed_storage()` once before opening
a database or using a compression provider. It competes for the same process
slot as host registration. Selecting this mode requires no native codec.
An unconfigured library still reports a missing provider on first use.

The mode stores relational overflow data verbatim and skips column body
compression. Where the format requires a Zstd frame, the writer emits
RFC 8878 raw blocks in a 1 KiB window with no content size or dictionary.
An ordinary Zstd provider can read these files. This mode has a restricted
reader for its own frame profile and rejects compressed blocks. Use separate
processes and fresh databases for comparisons. Keep using a complete provider
for databases written by a complete provider, including after a writable
reopen. No automatic conversion occurs. Existing integrity checks, admission
limits and sync policies apply. Stored bytes may exceed a compressed size
limit on highly compressible inputs. HawDB makes no on-disk compatibility
promise during development.
