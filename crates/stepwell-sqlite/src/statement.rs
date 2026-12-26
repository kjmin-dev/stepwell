//! Statements that are known at compile time.

use std::marker::PhantomData;

use stepwell_core::columns::{Column, Decode, Encode, Row, Value};

use crate::schema::Kind;
use crate::{Connection, Error};

/// The text of a statement. Only this crate creates it, so nothing else can run.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Sql(pub(crate) &'static str);

impl Sql {
    /// The text.
    pub const fn as_str(self) -> &'static str {
        self.0
    }
}

/// What a statement looks like to the database.
#[derive(Clone, Copy, Debug)]
pub struct Spec {
    /// Its name in this crate.
    pub name: &'static str,
    /// Its text.
    pub sql: Sql,
    /// What its parameters are compared with or stored in.
    pub params: &'static [Column],
    /// The columns that it returns.
    pub result: &'static [Column],
}

/// A statement that takes `P` and returns rows of `R`.
pub(crate) struct Statement<P, R> {
    pub spec: Spec,
    pub types: PhantomData<fn(P) -> R>,
}

/// Highest number of parameters.
pub(crate) const PARAMS: usize = 24;

/// Defines statements, and a list of all of them. The words in braces are described in
/// [`text`](stepwell_core::columns::text).
macro_rules! statements {
    ($list:ident; $(
        $(#[$doc:meta])*
        $name:ident: $params:ty => $result:ty = $template:expr;
    )*) => {
        $(
            $(#[$doc])*
            pub(crate) static $name: $crate::statement::Statement<$params, $result> = {
                const TEXT: &str = stepwell_core::expand!(
                    $template,
                    stepwell_core::columns::text::Dialect::Sqlite,
                    $params,
                    $result
                );
                const PARAMS: &[stepwell_core::columns::Column] = stepwell_core::columns!($params);
                const {
                    assert!(
                        stepwell_core::columns::text::highest_parameter(TEXT, b'?') == PARAMS.len(),
                        "the statement has another number of parameters"
                    );
                    assert!(PARAMS.len() <= $crate::statement::PARAMS);
                }
                $crate::statement::Statement {
                    spec: $crate::statement::Spec {
                        name: stringify!($name),
                        sql: $crate::statement::Sql(TEXT),
                        params: PARAMS,
                        result: stepwell_core::columns!($result),
                    },
                    types: std::marker::PhantomData,
                }
            };
        )*

        /// All statements of this module.
        pub(crate) static $list: &[&$crate::statement::Spec] = &[$(&$name.spec),*];
    };
}
pub(crate) use statements;

/// Every statement that runs on a database of this kind.
pub fn all(kind: Kind) -> impl Iterator<Item = &'static Spec> {
    use crate::{catalog, dump, graph, pool_rows, schema, view};
    let lists = match kind {
        Kind::Graph => vec![schema::ALL, graph::ALL, view::ALL, dump::ALL],
        Kind::Pool => vec![schema::ALL, pool_rows::ALL],
        Kind::Catalog => vec![schema::ALL, catalog::ALL],
    };
    lists.into_iter().flatten().copied()
}

impl<P: Encode, R: Decode> Statement<P, R> {
    /// Runs the statement and converts its rows.
    pub fn read<C: Connection>(
        &self,
        db: &C,
        params: P::Ref<'_>,
    ) -> Result<Vec<R::Row>, Error<C::Error>> {
        let mut values = [Value::Null; PARAMS];
        P::encode(params, &mut values);
        let (mut rows, mut invalid) = (Vec::new(), None);
        let each = &mut |row: &dyn Row| match R::decode(row, 0) {
            Ok(value) => rows.push(value),
            Err(column) => invalid = Some(column),
        };
        db.query(self.spec.sql, &values[..P::WIDTH], each)?;
        invalid.map_or(Ok(rows), |column| Err(Error::Corrupt(column)))
    }

    /// Runs a statement that returns at most one row.
    pub fn first<C: Connection>(
        &self,
        db: &C,
        params: P::Ref<'_>,
    ) -> Result<Option<R::Row>, Error<C::Error>> {
        Ok(self.read(db, params)?.pop())
    }
}

impl<P: Encode> Statement<P, ()> {
    /// Runs a statement without a result.
    pub fn run<C: Connection>(&self, db: &C, params: P::Ref<'_>) -> Result<(), Error<C::Error>> {
        let mut values = [Value::Null; PARAMS];
        P::encode(params, &mut values);
        Ok(db.execute(self.spec.sql, &values[..P::WIDTH])?)
    }
}
