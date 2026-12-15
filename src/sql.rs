#[cfg(any(feature = "sqlite", feature = "postgres", feature = "migrate"))]
use std::borrow::Cow;
use std::fmt;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
use std::fmt::Write as _;
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "migrate"))]
use std::sync::Arc;

#[cfg(any(feature = "sqlite", feature = "postgres", feature = "migrate"))]
use sqlx::SqlSafeStr as _;
/// Static SQL using numbered `$1` through `$N` parameters.
/// Every number must occur; repeated and reordered references are supported.
/// Callers build it only from static text. A query extends its own copy at run
/// time with `push`, which appends static fragments, and `push_bind`, which
/// appends generated `$N` placeholders.
#[derive(Clone)]
pub struct Sql {
    #[cfg(any(feature = "sqlite", feature = "migrate"))]
    pub(crate) sqlite:   Cow<'static, str>,
    #[cfg(any(feature = "postgres", feature = "migrate"))]
    pub(crate) postgres: Cow<'static, str>,
}
impl Sql {
    /// Declare a dialect pair with identical binding meanings and result shape.
    pub const fn dialects(sqlite: &'static str, postgres: &'static str) -> Self {
        let _ = (sqlite, postgres);
        #[cfg(any(feature = "sqlite", feature = "migrate"))]
        let sqlite = Cow::Borrowed(sqlite);
        #[cfg(any(feature = "postgres", feature = "migrate"))]
        let postgres = Cow::Borrowed(postgres);
        Self {
            #[cfg(any(feature = "sqlite", feature = "migrate"))]
            sqlite,
            #[cfg(any(feature = "postgres", feature = "migrate"))]
            postgres,
        }
    }
    /// Append `other` to each dialect.
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(crate) fn push(&mut self, other: &Self) {
        #[cfg(any(feature = "sqlite", feature = "migrate"))]
        self.sqlite.to_mut().push_str(&other.sqlite);
        #[cfg(any(feature = "postgres", feature = "migrate"))]
        self.postgres.to_mut().push_str(&other.postgres);
    }
    /// Whether either dialect contains `$` followed by a digit. This also
    /// matches such text inside literals and comments.
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(crate) fn has_placeholder(&self) -> bool {
        let found = |text: &str| {
            text.as_bytes()
                .windows(2)
                .any(|w| w[0] == b'$' && w[1].is_ascii_digit())
        };
        #[cfg(any(feature = "sqlite", feature = "migrate"))]
        if found(&self.sqlite) {
            return true;
        }
        #[cfg(any(feature = "postgres", feature = "migrate"))]
        if found(&self.postgres) {
            return true;
        }
        false
    }
    /// Append `$number` to each dialect.
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(crate) fn push_placeholder(&mut self, number: usize) {
        #[cfg(any(feature = "sqlite", feature = "migrate"))]
        write!(self.sqlite.to_mut(), "${number}").expect("writing to a String cannot fail");
        #[cfg(any(feature = "postgres", feature = "migrate"))]
        write!(self.postgres.to_mut(), "${number}").expect("writing to a String cannot fail");
    }
}
impl From<&'static str> for Sql {
    fn from(sql: &'static str) -> Self {
        Self::dialects(sql, sql)
    }
}
impl fmt::Debug for Sql {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Sql(<redacted>)")
    }
}
/// Static text is passed through. Assembled text is shared because preparation
/// clones it, and it is built only from static fragments and placeholders.
#[cfg(any(feature = "sqlite", feature = "postgres", feature = "migrate"))]
pub(crate) fn sql_str(text: Cow<'static, str>) -> sqlx::SqlStr {
    match text {
        Cow::Borrowed(text) => sqlx::SqlStr::from_static(text),
        Cow::Owned(text) => sqlx::AssertSqlSafe(Arc::<str>::from(text)).into_sql_str(),
    }
}
