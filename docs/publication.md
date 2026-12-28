# Checkpoint publication protocol

The ATC1 manifest stores epoch, generation, journal position, schema version and a SHA-256 payload digest. Stage an immutable payload by creating its content-derived key, then replace the manifest using the exact conditional version observed before staging. Restore only the published manifest and verify its payload. Abandoned staging leaves orphaned objects, not visible state; garbage collection is not implemented.

Callers must authorize epoch acquisition externally. The manifest rejects lower epochs and non-increasing generations but does not fence writes against an independent authority that has not yet published an epoch. Remote storage adapters must preserve atomic condition semantics and handle uncertain outcomes; this crate's tests use MemoryStore only. The digest detects payload corruption, not malicious manifest modification. Blob immutability and retention must be enforced by trusted callers and provider policies. No live cloud or crash-durability qualification is implied.

Run cargo test --all-targets.
