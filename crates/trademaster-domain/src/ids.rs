//! Strongly typed UUIDv7 entity identifiers and validated domain string IDs.

use crate::error::{EconomyError, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Deserializer, Serialize};
use std::cell::Cell;
use std::fmt;
use std::str::FromStr;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{LazyLock, Mutex};
use uuid::{ContextV7, Timestamp, Uuid};

static FALLBACK_COUNTER: AtomicU64 = AtomicU64::new(1);
static SHARED_V7_CONTEXT: LazyLock<Mutex<ContextV7>> =
    LazyLock::new(|| Mutex::new(ContextV7::new()));

/// Generates a strictly monotonic time-ordered UUIDv7 anchored to an authoritative [`DateTime<Utc>`].
pub fn uuid_v7_at(now: DateTime<Utc>) -> Uuid {
    let secs = u64::try_from(now.timestamp().max(0)).unwrap_or(0);
    let nanos = now.timestamp_subsec_nanos();
    let ctx = SHARED_V7_CONTEXT
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let ts = Timestamp::from_unix(&*ctx, secs, nanos);
    Uuid::new_v7(ts)
}

/// Generates a deterministic UUIDv7 from a timestamp and explicit sequence counter
/// (used by deterministic chaos replay tests).
pub fn deterministic_uuid_v7(now: DateTime<Utc>, seq: u64) -> Uuid {
    let millis = u64::try_from(now.timestamp_millis().max(0)).unwrap_or(0);
    let mut bytes = [0u8; 16];
    bytes[0] = ((millis >> 40) & 0xff) as u8;
    bytes[1] = ((millis >> 32) & 0xff) as u8;
    bytes[2] = ((millis >> 24) & 0xff) as u8;
    bytes[3] = ((millis >> 16) & 0xff) as u8;
    bytes[4] = ((millis >> 8) & 0xff) as u8;
    bytes[5] = (millis & 0xff) as u8;
    // Version 7 (0111) + high 12 bits of seq
    let seq_hi = ((seq >> 52) & 0x0fff) as u16;
    bytes[6] = 0x70 | ((seq_hi >> 8) as u8 & 0x0f);
    bytes[7] = (seq_hi & 0xff) as u8;
    // Variant RFC 4122 (10xx) + low 62 bits of seq
    let tail = seq.to_be_bytes();
    bytes[8] = 0x80 | (tail[0] & 0x3f);
    bytes[9..16].copy_from_slice(&tail[1..8]);
    Uuid::from_bytes(bytes)
}

/// Returns the next monotonic local sequence counter for UUID generation.
pub fn next_local_seq() -> u64 {
    FALLBACK_COUNTER.fetch_add(1, Ordering::Relaxed)
}

macro_rules! define_uuid_id {
    ($(#[$meta:meta])* $name:ident) => {
        $(#[$meta])*
        #[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
        #[serde(transparent)]
        pub struct $name(pub Uuid);

        impl $name {
            /// Creates a new time-ordered UUIDv7 at `now`.
            pub fn new_v7(now: DateTime<Utc>) -> Self {
                Self(uuid_v7_at(now))
            }

            /// Creates a deterministic UUIDv7 for seeded simulation replay.
            pub fn deterministic(now: DateTime<Utc>, seq: u64) -> Self {
                Self(deterministic_uuid_v7(now, seq))
            }

            /// Wraps an existing [`Uuid`].
            pub const fn from_uuid(id: Uuid) -> Self {
                Self(id)
            }

            /// Returns the inner [`Uuid`].
            pub const fn as_uuid(self) -> Uuid {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                self.0.fmt(f)
            }
        }

        impl FromStr for $name {
            type Err = EconomyError;

            fn from_str(s: &str) -> Result<Self> {
                Uuid::parse_str(s).map(Self).map_err(|e| EconomyError::InvalidInput {
                    field: stringify!($name).to_string(),
                    reason: format!("invalid UUID: {e}"),
                })
            }
        }

        impl From<Uuid> for $name {
            fn from(value: Uuid) -> Self {
                Self(value)
            }
        }

        impl From<$name> for Uuid {
            fn from(value: $name) -> Self {
                value.0
            }
        }
    };
}

/// Rejects text containing NUL, which PostgreSQL `TEXT` and `JSONB` cannot store.
pub fn reject_nul(field: &str, text: &str) -> Result<()> {
    if text.contains('\0') {
        return Err(EconomyError::InvalidInput {
            field: field.to_string(),
            reason: "must not contain NUL characters".to_string(),
        });
    }
    Ok(())
}

thread_local! {
    static READING_STORED: Cell<bool> = const { Cell::new(false) };
}

/// Runs `read`, in which identifiers are deserialized as [`from_stored`](AccountId::from_stored)
/// reads them, for JSON that an earlier release may have written.
#[doc(hidden)]
pub fn reading_stored<T>(read: impl FnOnce() -> T) -> T {
    struct Restore(bool);
    impl Drop for Restore {
        fn drop(&mut self) {
            READING_STORED.set(self.0);
        }
    }
    let _restore = Restore(READING_STORED.replace(true));
    read()
}

macro_rules! define_string_id {
    ($(#[$meta:meta])* $name:ident, $max_len:expr) => {
        $(#[$meta])*
        #[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize)]
        #[serde(transparent)]
        pub struct $name(String);

        impl<'de> Deserialize<'de> for $name {
            fn deserialize<D: Deserializer<'de>>(deserializer: D) -> std::result::Result<Self, D::Error> {
                let raw = String::deserialize(deserializer)?;
                if READING_STORED.get() { Self::from_stored(raw) } else { Self::new(raw) }
                    .map_err(serde::de::Error::custom)
            }
        }

        impl $name {
            /// Reads an identifier back from where it was stored.
            ///
            /// Release 1.0.0 could store one with surrounding whitespace. It is left out here, as
            /// that release did when reading, while [`Self::new`] refuses it.
            #[doc(hidden)]
            pub fn from_stored(raw: impl AsRef<str>) -> Result<Self> {
                Self::new(raw.as_ref().trim())
            }

            /// Validates and constructs a non-empty bounded identifier without NUL characters or
            /// surrounding whitespace.
            pub fn new(raw: impl Into<String>) -> Result<Self> {
                let value = raw.into();
                if value.trim().is_empty() {
                    return Err(EconomyError::InvalidInput {
                        field: stringify!($name).to_string(),
                        reason: "must not be empty".to_string(),
                    });
                }
                // Removing it would make one owner of two players whose ids the game tells apart.
                if value.trim().len() != value.len() {
                    return Err(EconomyError::InvalidInput {
                        field: stringify!($name).to_string(),
                        reason: "must not begin or end with whitespace".to_string(),
                    });
                }
                if value.len() > $max_len {
                    return Err(EconomyError::InvalidInput {
                        field: stringify!($name).to_string(),
                        reason: format!("exceeds maximum length of {}", $max_len),
                    });
                }
                reject_nul(stringify!($name), &value)?;
                Ok(Self(value))
            }

            /// Returns the underlying string slice.
            pub fn as_str(&self) -> &str {
                &self.0
            }

            /// Consumes the identifier and returns the inner `String`.
            pub fn into_inner(self) -> String {
                self.0
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(&self.0)
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                &self.0
            }
        }

        impl FromStr for $name {
            type Err = EconomyError;

            fn from_str(s: &str) -> Result<Self> {
                Self::new(s)
            }
        }
    };
}

define_uuid_id!(
    /// Unique UUIDv7 identifier for an item instance.
    InstanceId
);
define_uuid_id!(
    /// Unique UUIDv7 identifier for a P2P trade session.
    TradeId
);
define_uuid_id!(
    /// Unique UUIDv7 identifier for a lifecycle economy event.
    EventId
);
define_uuid_id!(
    /// Unique UUIDv7 identifier grouping all side-effects of one atomic commit.
    TxId
);
define_uuid_id!(
    /// Request-level distributed trace identifier.
    CorrelationId
);
define_uuid_id!(
    /// Unique UUIDv7 identifier for a double-entry ledger row.
    EntryId
);
define_uuid_id!(
    /// Pseudonymous UUIDv7 subject identifier for GDPR-safe ledger references.
    SubjectId
);
define_uuid_id!(
    /// Unique UUIDv7 identifier for a cross-FFI prepared optimistic token.
    PreparedTokenId
);
define_uuid_id!(
    /// Unique UUIDv7 identifier for an escrow-backed auction listing.
    ListingId
);
define_uuid_id!(
    /// Unique UUIDv7 identifier for an async anti-RMT risk flag.
    FlagId
);

define_string_id!(
    /// Server/league isolation scope (e.g. `"eu-west-1"`, `"season-4"`).
    RealmId,
    128
);
define_string_id!(
    /// Static item template reference (e.g. `"iron_sword"`).
    TemplateId,
    128
);
define_string_id!(
    /// Owning player or system account identifier.
    AccountId,
    128
);
define_string_id!(
    /// Owning character identifier within an account.
    CharacterId,
    128
);
define_string_id!(
    /// Logical container name (e.g. `"backpack"`, `"bank"`, `"mailbox"`).
    ContainerId,
    128
);
define_string_id!(
    /// Currency identifier (e.g. `"gold"`, `"gems"`).
    CurrencyId,
    64
);
define_string_id!(
    /// Caller-supplied end-to-end idempotency key.
    IdempotencyKey,
    256
);
define_string_id!(
    /// Audited Game Master or admin operator identifier.
    OperatorId,
    128
);
define_string_id!(
    /// Reference ID owning an item lock (trade ID, auction ID, mail ID, etc.).
    LockRef,
    128
);
define_string_id!(
    /// External IAP provider transaction ID (Steam, Apple, Stripe) for chargeback clawbacks.
    ProviderTxId,
    256
);
