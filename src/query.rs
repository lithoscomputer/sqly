use std::fmt;
use std::marker::PhantomData;

#[cfg(feature = "ambient")]
use crate::ScopedDatabase;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
use crate::database::Inner;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
use crate::driver;
#[cfg(any(feature = "sqlite", feature = "postgres"))]
use crate::sql::sql_str;
use crate::value::private::Value;
use crate::{Database, Encode, Error, FromRow, Result, Row, Sql, Transaction};

/// An owned set of bindings and a borrowed execution target.
#[must_use = "queries execute only when a terminal method is awaited"]
pub struct Query<'a, T> {
    pub(crate) target: Target<'a>,
    #[cfg(any(feature = "sqlite", feature = "postgres"))]
    pub(crate) sql:    Sql,
    pub(crate) values: Vec<Value>,
    pub(crate) error:  Option<Error>,
    /// Set by the first `push_bind`; every value then comes from `push_bind`.
    assembled:         bool,
    marker:            PhantomData<fn() -> T>,
}
pub(crate) enum Target<'a> {
    Database(&'a Database),
    Transaction(&'a mut Transaction),
    #[cfg(feature = "ambient")]
    Scoped(&'a ScopedDatabase, bool),
}
/// Portable execution metadata. Trigger counts remain backend-specific.
#[derive(Clone, Copy, Debug)]
pub struct ExecuteResult {
    affected: u64,
}
impl ExecuteResult {
    pub fn rows_affected(&self) -> u64 {
        self.affected
    }
}
pub(crate) enum Mode {
    Execute,
    Optional,
    All,
}
pub(crate) struct Output {
    pub(crate) rows:     Vec<Row>,
    pub(crate) affected: u64,
}
impl<'a, T> Query<'a, T> {
    pub(crate) fn new(db: &'a Database, sql: Sql) -> Self {
        let _ = sql;
        Self {
            target: Target::Database(db),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            sql,
            values: Vec::new(),
            error: None,
            assembled: false,
            marker: PhantomData,
        }
    }
    pub(crate) fn transaction(tx: &'a mut Transaction, sql: Sql) -> Self {
        let _ = sql;
        Self {
            target: Target::Transaction(tx),
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            sql,
            values: Vec::new(),
            error: None,
            assembled: false,
            marker: PhantomData,
        }
    }
    #[cfg(feature = "ambient")]
    pub(crate) fn scoped(db: &'a ScopedDatabase, sql: Sql, read: bool) -> Self {
        let mut query = Self::new(&db.db, sql);
        query.target = Target::Scoped(db, read);
        query
    }
    #[cfg(feature = "ambient")]
    pub(crate) fn values(db: &'a Database, sql: Sql, values: Vec<Value>) -> Self {
        let mut query = Self::new(db, sql);
        query.values = values;
        query
    }
    /// Convert a parameter into owned storage now; surface the first failure
    /// before I/O. A query that uses `push_bind` cannot also use `bind`.
    pub fn bind(mut self, value: impl Encode) -> Self {
        if self.assembled {
            self.fail(Error::MixedPlaceholders);
        } else {
            self.add(value);
        }
        self
    }
    fn add(&mut self, value: impl Encode) {
        if self.error.is_none() {
            match value
                .encode()
                .and_then(super::value::private::Representation::into_value)
            {
                Ok(v) => self.values.push(v),
                Err(e) => self.error = Some(e.at_parameter(self.values.len() + 1)),
            }
        }
    }
    fn fail(&mut self, error: Error) {
        self.error.get_or_insert(error);
    }
    /// Append a static fragment, such as an optional filter or a sort, to
    /// assemble SQL at run time. Fragments accept only `&'static str` or a
    /// `Sql` pair, so request data reaches the statement only through
    /// `push_bind` or `bind`. Each distinct assembled text is a distinct
    /// statement, so assemble from a bounded set of fragments.
    ///
    /// ```
    /// # async fn example(db: &sqly::Database, parent: Option<i64>) -> sqly::Result<()> {
    /// let mut query = db
    ///     .query("SELECT id FROM runs WHERE archived = ")
    ///     .push_bind(false);
    /// if let Some(parent) = parent {
    ///     query = query.push(" AND parent_id = ").push_bind(parent);
    /// }
    /// let rows = query.push(" ORDER BY id DESC").fetch_all().await?;
    /// # Ok(()) }
    /// ```
    ///
    /// Text built at run time does not compile as a fragment:
    ///
    /// ```compile_fail
    /// # fn example(db: &sqly::Database, title: &str) {
    /// let query = db.query("SELECT id FROM runs WHERE title = ").push(format!("'{title}'"));
    /// # }
    /// ```
    #[cfg_attr(
        not(any(feature = "sqlite", feature = "postgres")),
        expect(unused_mut, reason = "builds without a backend store no SQL text")
    )]
    pub fn push(mut self, sql: impl Into<Sql>) -> Self {
        let sql = sql.into();
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        {
            if self.assembled && sql.has_placeholder() {
                self.fail(Error::MixedPlaceholders);
            }
            self.sql.push(&sql);
        }
        #[cfg(not(any(feature = "sqlite", feature = "postgres")))]
        let _ = sql;
        self
    }
    /// Append the next numbered placeholder and bind `value` to it.
    ///
    /// sqly does not parse SQL, so it cannot tell which numbers hand-written
    /// placeholders use. A query that uses `push_bind` therefore binds every
    /// value with it: calling `bind`, or including `$` followed by a digit in
    /// any fragment, even inside a literal or comment, fails with
    /// `MixedPlaceholders` before I/O.
    pub fn push_bind(mut self, value: impl Encode) -> Self {
        if !self.assembled {
            self.assembled = true;
            #[cfg(any(feature = "sqlite", feature = "postgres"))]
            let written = self.sql.has_placeholder();
            #[cfg(not(any(feature = "sqlite", feature = "postgres")))]
            let written = false;
            if written || !self.values.is_empty() {
                self.fail(Error::MixedPlaceholders);
            }
        }
        #[cfg(any(feature = "sqlite", feature = "postgres"))]
        self.sql.push_placeholder(self.values.len() + 1);
        self.add(value);
        self
    }
    pub(crate) async fn run(self, mode: Mode) -> Result<Output> {
        if let Some(error) = self.error {
            return Err(error);
        }
        let db = match self.target {
            Target::Database(db) => db,
            #[cfg(feature = "ambient")]
            Target::Scoped(db, read) => {
                #[cfg(any(feature = "sqlite", feature = "postgres"))]
                return Box::pin(db.run(self.sql, self.values, mode, read)).await;
                #[cfg(not(any(feature = "sqlite", feature = "postgres")))]
                return Box::pin(db.run(Sql::from(""), self.values, mode, read)).await;
            }
            Target::Transaction(tx) => {
                #[cfg(any(feature = "sqlite", feature = "postgres"))]
                return tx.run(self.sql, self.values, mode).await;
                #[cfg(not(any(feature = "sqlite", feature = "postgres")))]
                return tx.run(Sql::from(""), self.values, mode).await;
            }
        };
        db.check().await?;
        match db.inner.as_ref() {
            #[cfg(not(any(feature = "sqlite", feature = "postgres")))]
            _ => {
                let _ = mode;
                match *db.inner {}
            }
            #[cfg(feature = "sqlite")]
            Inner::Sqlite { pool, .. } => {
                driver::sqlite(pool, sql_str(self.sql.sqlite), self.values, mode).await
            }
            #[cfg(feature = "postgres")]
            Inner::Postgres(pool) => {
                driver::postgres(pool, sql_str(self.sql.postgres), self.values, mode).await
            }
        }
    }
}
impl<T: FromRow> Query<'_, T> {
    /// Return the first row, or None when empty. Additional rows are read and
    /// ignored; this does not check uniqueness. Execution begins when awaited.
    /// Buffered conversion errors do not make a transaction rollback-only.
    pub async fn fetch_optional(self) -> Result<Option<T>> {
        self.run(Mode::Optional)
            .await?
            .rows
            .first()
            .map(T::from_row)
            .transpose()
    }
    /// Return the first row, or `RowNotFound` when empty. Additional rows are
    /// read and ignored; this is not an exactly-one-row assertion. See
    /// `fetch_optional`.
    pub async fn fetch_one(self) -> Result<T> {
        self.fetch_optional().await?.ok_or(Error::RowNotFound)
    }
    /// Buffer and convert all rows. Callers must bound the result size.
    /// Conversion stops at the first failure without aborting the transaction.
    pub async fn fetch_all(self) -> Result<Vec<T>> {
        self.run(Mode::All)
            .await?
            .rows
            .iter()
            .map(T::from_row)
            .collect()
    }
}
impl Query<'_, Row> {
    /// Execute when awaited and return affected-row metadata. An ambient query
    /// requires an active scope even when the SQL is SELECT. Database failures
    /// or cancellation make a transaction rollback-only; local encoding and
    /// bind-count errors do not. No automatic retry is performed.
    pub async fn execute(self) -> Result<ExecuteResult> {
        Ok(ExecuteResult {
            affected: self.run(Mode::Execute).await?.affected,
        })
    }
}
impl<T> fmt::Debug for Query<'_, T> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Query")
            .field("bindings", &self.values.len())
            .finish_non_exhaustive()
    }
}
