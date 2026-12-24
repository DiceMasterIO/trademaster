//! The only place in the workspace that constructs `sqlx` queries.
//!
//! `sqlx` prepares *named* server-side statements by default, even with the client cache
//! disabled, and then never closes them. Behind a transaction pooler that leaks memory on
//! every server connection and makes statements collide between clients. Every statement
//! therefore carries an explicit decision about whether it may be named.

#![allow(clippy::disallowed_methods)]

use sqlx::Postgres;
use sqlx::postgres::{PgArguments, PgRow};
use sqlx::query::{Query, QueryAs, QueryScalar};
use std::fmt;

/// Rendered SQL plus whether the server may keep it as a named prepared statement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SqlText {
    text: String,
    persistent: bool,
}

impl SqlText {
    /// Wraps already rendered SQL. `persistent` must be `false` behind a transaction pooler.
    pub fn new(text: impl Into<String>, persistent: bool) -> Self {
        Self {
            text: text.into(),
            persistent,
        }
    }

    /// Returns the rendered SQL.
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Returns `true` when the statement may be prepared under a name and cached.
    pub fn persistent(&self) -> bool {
        self.persistent
    }
}

impl fmt::Display for SqlText {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.text)
    }
}

mod sealed {
    pub trait Sealed {}
    impl Sealed for super::SqlText {}
    impl Sealed for String {}
    impl Sealed for str {}
}

/// SQL accepted by [`query`], [`query_as`], and [`query_scalar`].
///
/// Bare strings are always sent unnamed, which is safe behind any pooler; use [`SqlText`]
/// (through `PgEconomy::sql`) on hot paths so a direct connection can cache the plan.
pub trait SqlSource: sealed::Sealed {
    /// Returns the rendered SQL.
    fn sql(&self) -> &str;
    /// Returns `true` when the statement may be prepared under a name and cached.
    fn is_persistent(&self) -> bool;
}

impl SqlSource for SqlText {
    fn sql(&self) -> &str {
        &self.text
    }
    fn is_persistent(&self) -> bool {
        self.persistent
    }
}

impl SqlSource for String {
    fn sql(&self) -> &str {
        self
    }
    fn is_persistent(&self) -> bool {
        false
    }
}

impl SqlSource for str {
    fn sql(&self) -> &str {
        self
    }
    fn is_persistent(&self) -> bool {
        false
    }
}

/// Pooling-safe replacement for `sqlx::query`.
pub fn query<'q>(sql: &'q (impl SqlSource + ?Sized)) -> Query<'q, Postgres, PgArguments> {
    sqlx::query(sql.sql()).persistent(sql.is_persistent())
}

/// Pooling-safe replacement for `sqlx::query_as`.
pub fn query_as<'q, O>(sql: &'q (impl SqlSource + ?Sized)) -> QueryAs<'q, Postgres, O, PgArguments>
where
    O: for<'r> sqlx::FromRow<'r, PgRow>,
{
    sqlx::query_as(sql.sql()).persistent(sql.is_persistent())
}

/// Pooling-safe replacement for `sqlx::query_scalar`.
pub fn query_scalar<'q, O>(
    sql: &'q (impl SqlSource + ?Sized),
) -> QueryScalar<'q, Postgres, O, PgArguments>
where
    (O,): for<'r> sqlx::FromRow<'r, PgRow>,
{
    sqlx::query_scalar(sql.sql()).persistent(sql.is_persistent())
}
