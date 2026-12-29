//! Versioned snapshot publication over a conditional object-store backend.
//! This protocol rejects manifest races but is not a distributed epoch authority.
use atto_object_store::{Condition, Error as ObjectError, ObjectStore, Version};
use sha2::{Digest, Sha256};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Error {
    Object(ObjectError),
    InvalidManifest,
    NonMonotonic,
    MissingPayload,
    Integrity,
}
impl From<ObjectError> for Error {
    fn from(e: ObjectError) -> Self {
        Self::Object(e)
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Manifest {
    pub epoch: u64,
    pub generation: u64,
    pub journal_position: u64,
    pub schema_version: u32,
    pub digest: [u8; 32],
}
impl Manifest {
    fn validate(&self) -> Result<(), Error> {
        if self.epoch == 0 || self.generation == 0 || self.schema_version == 0 {
            return Err(Error::InvalidManifest);
        }
        Ok(())
    }
    fn encode(&self) -> Vec<u8> {
        let mut result = b"ATC1".to_vec();
        result.extend_from_slice(&self.epoch.to_be_bytes());
        result.extend_from_slice(&self.generation.to_be_bytes());
        result.extend_from_slice(&self.journal_position.to_be_bytes());
        result.extend_from_slice(&self.schema_version.to_be_bytes());
        result.extend_from_slice(&self.digest);
        result
    }
    fn decode(bytes: &[u8]) -> Result<Self, Error> {
        if bytes.len() != 64 || &bytes[..4] != b"ATC1" {
            return Err(Error::InvalidManifest);
        }
        let manifest = Self {
            epoch: u64::from_be_bytes(
                bytes[4..12]
                    .try_into()
                    .map_err(|_| Error::InvalidManifest)?,
            ),
            generation: u64::from_be_bytes(
                bytes[12..20]
                    .try_into()
                    .map_err(|_| Error::InvalidManifest)?,
            ),
            journal_position: u64::from_be_bytes(
                bytes[20..28]
                    .try_into()
                    .map_err(|_| Error::InvalidManifest)?,
            ),
            schema_version: u32::from_be_bytes(
                bytes[28..32]
                    .try_into()
                    .map_err(|_| Error::InvalidManifest)?,
            ),
            digest: bytes[32..64]
                .try_into()
                .map_err(|_| Error::InvalidManifest)?,
        };
        manifest.validate()?;
        Ok(manifest)
    }
}
fn hash(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}
fn hex(bytes: &[u8]) -> String {
    bytes.iter().fold(String::new(), |mut s, b| {
        use std::fmt::Write;
        let _ = write!(&mut s, "{b:02x}");
        s
    })
}
fn head_key(actor: &str) -> String {
    format!("actors/{}/manifest", hex(actor.as_bytes()))
}
fn data_key(actor: &str, m: &Manifest) -> String {
    format!(
        "actors/{}/snapshots/{}/{}",
        hex(actor.as_bytes()),
        m.generation,
        hex(&m.digest)
    )
}
/// A staged payload plus the exact precondition observed before staging.
/// Dropping this value leaves the previous committed manifest unchanged.
pub struct Prepared {
    actor: String,
    manifest: Manifest,
    condition: Condition,
}
pub fn prepare(
    store: &mut impl ObjectStore,
    actor: &str,
    epoch: u64,
    generation: u64,
    journal_position: u64,
    schema_version: u32,
    payload: Vec<u8>,
) -> Result<Prepared, Error> {
    let manifest = Manifest {
        epoch,
        generation,
        journal_position,
        schema_version,
        digest: hash(&payload),
    };
    manifest.validate()?;
    let condition = match store.get(&head_key(actor))? {
        Some(obj) => {
            let previous = Manifest::decode(&obj.bytes)?;
            if epoch < previous.epoch
                || generation <= previous.generation
                || journal_position < previous.journal_position
            {
                return Err(Error::NonMonotonic);
            }
            // A generation or epoch change does not authorize rewriting history.
            if journal_position == previous.journal_position
                && (manifest.digest != previous.digest || schema_version != previous.schema_version)
            {
                return Err(Error::NonMonotonic);
            }
            Condition::Match(obj.version)
        }
        None => Condition::Absent,
    };
    let key = data_key(actor, &manifest);
    match store.put(&key, payload.clone(), Condition::Absent) {
        Ok(_) => {}
        Err(ObjectError::PreconditionFailed) => {
            let existing = store.get(&key)?.ok_or(Error::MissingPayload)?;
            if existing.bytes != payload {
                return Err(Error::Integrity);
            }
        }
        Err(e) => return Err(e.into()),
    }
    Ok(Prepared {
        actor: actor.to_owned(),
        manifest,
        condition,
    })
}
pub fn publish(store: &mut impl ObjectStore, prepared: Prepared) -> Result<Version, Error> {
    let payload = store
        .get(&data_key(&prepared.actor, &prepared.manifest))?
        .ok_or(Error::MissingPayload)?;
    if hash(&payload.bytes) != prepared.manifest.digest {
        return Err(Error::Integrity);
    }
    Ok(store.put(
        &head_key(&prepared.actor),
        prepared.manifest.encode(),
        prepared.condition,
    )?)
}
pub fn restore(
    store: &impl ObjectStore,
    actor: &str,
) -> Result<Option<(Manifest, Vec<u8>)>, Error> {
    let Some(head) = store.get(&head_key(actor))? else {
        return Ok(None);
    };
    let manifest = Manifest::decode(&head.bytes)?;
    let payload = store
        .get(&data_key(actor, &manifest))?
        .ok_or(Error::MissingPayload)?;
    if hash(&payload.bytes) != manifest.digest {
        return Err(Error::Integrity);
    }
    Ok(Some((manifest, payload.bytes)))
}
#[cfg(test)]
mod tests {
    use super::*;
    use atto_object_store::MemoryStore;

    #[test]
    fn staged_payload_is_not_a_commit() {
        let mut store = MemoryStore::default();
        let first = prepare(&mut store, "actor", 1, 1, 1, 1, vec![1]).unwrap();
        publish(&mut store, first).unwrap();
        let staged = prepare(&mut store, "actor", 1, 2, 2, 1, vec![2]).unwrap();
        drop(staged);
        assert_eq!(restore(&store, "actor").unwrap().unwrap().1, vec![1]);
        let retry = prepare(&mut store, "actor", 1, 2, 2, 1, vec![2]).unwrap();
        publish(&mut store, retry).unwrap();
        assert_eq!(restore(&store, "actor").unwrap().unwrap().1, vec![2]);
    }
    #[test]
    fn competing_publishers_cannot_overwrite_winner() {
        let mut store = MemoryStore::default();
        let a = prepare(&mut store, "x", 1, 1, 1, 1, vec![1]).unwrap();
        let b = prepare(&mut store, "x", 2, 1, 1, 1, vec![2]).unwrap();
        publish(&mut store, b).unwrap();
        assert_eq!(
            publish(&mut store, a),
            Err(Error::Object(ObjectError::PreconditionFailed))
        );
        assert_eq!(restore(&store, "x").unwrap().unwrap().1, vec![2]);
        assert!(matches!(
            prepare(&mut store, "x", 1, 2, 2, 1, vec![3]),
            Err(Error::NonMonotonic)
        ));
    }
    #[test]
    fn unchanged_journal_position_cannot_rewrite_payload_or_schema() {
        let mut store = MemoryStore::default();
        let p = prepare(&mut store, "x", 1, 1, 7, 1, vec![1]).unwrap();
        publish(&mut store, p).unwrap();
        assert!(matches!(
            prepare(&mut store, "x", 2, 2, 7, 1, vec![2]),
            Err(Error::NonMonotonic)
        ));
        assert!(matches!(
            prepare(&mut store, "x", 2, 2, 7, 2, vec![1]),
            Err(Error::NonMonotonic)
        ));
        let p = prepare(&mut store, "x", 2, 2, 7, 1, vec![1]).unwrap();
        publish(&mut store, p).unwrap();
        let p = prepare(&mut store, "x", 2, 3, 8, 2, vec![2]).unwrap();
        publish(&mut store, p).unwrap();
        let (m, payload) = restore(&store, "x").unwrap().unwrap();
        assert_eq!(
            (m.epoch, m.journal_position, m.schema_version, payload),
            (2, 8, 2, vec![2])
        );
    }
    #[test]
    fn corrupt_blob_is_rejected() {
        let mut store = MemoryStore::default();
        let p = prepare(&mut store, "x", 1, 1, 1, 1, vec![1]).unwrap();
        let key = data_key("x", &p.manifest);
        publish(&mut store, p).unwrap();
        let old = store.get(&key).unwrap().unwrap();
        store
            .put(&key, vec![9], Condition::Match(old.version))
            .unwrap();
        assert_eq!(restore(&store, "x"), Err(Error::Integrity));
    }
    #[test]
    fn malformed_manifest_is_rejected() {
        let mut store = MemoryStore::default();
        store
            .put(&head_key("x"), vec![1], Condition::Absent)
            .unwrap();
        assert_eq!(restore(&store, "x"), Err(Error::InvalidManifest));
    }
}
