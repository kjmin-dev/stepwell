//! Statements that are known at compile time.

use std::marker::PhantomData;

use stepwell_core::columns::{Column, Decode, Value};

use crate::batch::{Param, Query, Statement};
use crate::driver::Row;
use crate::error::{Error, Result};

/// Type of a parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ParamType {
    /// An integer.
    Int,
    /// A text.
    Text,
    /// A list of integers.
    Ints,
    /// A list of texts.
    Texts,
}

/// What a statement looks like to the databases.
///
/// Parameters are written as `$1`, and lists occur only as `= ANY($1)`. Most joins are left joins,
/// which start with the first table. The planner of PostgreSQL would sometimes start with all tasks
/// of a graph if the statistics are old.
#[derive(Clone, Copy, Debug)]
pub struct Spec {
    /// Its name in this crate.
    pub name: &'static str,
    /// The text for PostgreSQL.
    pub postgres: &'static str,
    /// The text for MySQL, which gets the values of the parameters before it is sent.
    pub mysql: &'static str,
    /// The types of the parameters.
    pub params: &'static [ParamType],
    /// The columns that it returns.
    pub result: &'static [Column],
}

/// A statement that takes `P` and returns rows of `R`.
pub(crate) struct Select<P, R> {
    pub spec: Spec,
    pub types: PhantomData<fn(P) -> R>,
}

/// Defines statements, and a list of all of them. The words in braces are described in
/// [`text`](stepwell_core::columns::text). If the databases need different statements for the same
/// rows, the one for PostgreSQL comes first.
macro_rules! statements {
    ($list:ident; $(
        $(#[$doc:meta])*
        $name:ident: $params:ty => $result:ty = $postgres:expr $(, mysql $mysql:expr)?;
    )*) => {
        $(
            $(#[$doc])*
            pub(crate) static $name: $crate::statement::Select<$params, $result> = {
                const POSTGRES: &str = stepwell_core::expand!(
                    $postgres,
                    stepwell_core::columns::text::Dialect::Postgres,
                    (),
                    $result
                );
                const MYSQL: &str = stepwell_core::expand!(
                    $crate::statement::either!($postgres $(, $mysql)?),
                    stepwell_core::columns::text::Dialect::Mysql,
                    (),
                    $result
                );
                const PARAMS: &[$crate::statement::ParamType] =
                    <$params as $crate::statement::Params>::TYPES;
                const {
                    let highest = stepwell_core::columns::text::highest_parameter;
                    assert!(
                        highest(POSTGRES, b'$') == PARAMS.len()
                            && highest(MYSQL, b'$') == PARAMS.len(),
                        "the statement has another number of parameters"
                    );
                }
                $crate::statement::Select {
                    spec: $crate::statement::Spec {
                        name: stringify!($name),
                        postgres: POSTGRES,
                        mysql: MYSQL,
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

/// The last one.
macro_rules! either {
    ($first:expr) => {
        $first
    };
    ($first:expr, $second:expr) => {
        $second
    };
}
pub(crate) use {either, statements};

/// Every statement that reads, deletes, or changes rows by a condition. [`Shape`] describes those
/// that write rows one by one.
///
/// [`Shape`]: crate::tables::Shape
pub fn all() -> impl Iterator<Item = &'static Spec> {
    use crate::{batch, database, dispatch, graph, pool, view};
    let lists = [
        batch::ALL,
        database::ALL,
        database::graphs::ALL,
        database::pools::ALL,
        dispatch::ALL,
        graph::ALL,
        pool::ALL,
        view::ALL,
    ];
    lists.into_iter().flatten().copied()
}

/// A parameter with an integer.
pub(crate) enum Int {}
/// A parameter with a text.
pub(crate) enum Text {}
/// A parameter with a list of integers.
pub(crate) enum Ints {}
/// A parameter with a list of texts.
pub(crate) enum Texts {}

/// A parameter.
pub(crate) trait Parameter {
    /// Its value.
    type Of<'a>;
    const TYPE: ParamType;

    fn param(value: Self::Of<'_>) -> Param<'_>;
}

impl Parameter for Int {
    type Of<'a> = i64;
    const TYPE: ParamType = ParamType::Int;

    fn param(value: Self::Of<'_>) -> Param<'_> {
        Param::One(Value::Int(value))
    }
}

impl Parameter for Text {
    type Of<'a> = &'a str;
    const TYPE: ParamType = ParamType::Text;

    fn param(value: Self::Of<'_>) -> Param<'_> {
        Param::One(Value::Text(value))
    }
}

impl Parameter for Ints {
    type Of<'a> = Vec<i64>;
    const TYPE: ParamType = ParamType::Ints;

    fn param(value: Self::Of<'_>) -> Param<'_> {
        Param::Ints(value)
    }
}

impl Parameter for Texts {
    type Of<'a> = Vec<&'a str>;
    const TYPE: ParamType = ParamType::Texts;

    fn param(value: Self::Of<'_>) -> Param<'_> {
        Param::Texts(value)
    }
}

/// The parameters of a statement: one, or a tuple.
pub(crate) trait Params {
    /// Their values.
    type Of<'a>;
    const TYPES: &'static [ParamType];

    fn params(values: Self::Of<'_>) -> Vec<Param<'_>>;
}

impl<P: Parameter> Params for P {
    type Of<'a> = P::Of<'a>;
    const TYPES: &'static [ParamType] = &[P::TYPE];

    fn params(value: P::Of<'_>) -> Vec<Param<'_>> {
        vec![P::param(value)]
    }
}

macro_rules! tuples {
    ($(($($part:ident),*))*) => {$(
        #[allow(non_snake_case, reason = "the values are named like their types")]
        impl<$($part: Parameter),*> Params for ($($part,)*) {
            type Of<'a> = ($($part::Of<'a>,)*);
            const TYPES: &'static [ParamType] = &[$($part::TYPE),*];

            fn params(($($part,)*): Self::Of<'_>) -> Vec<Param<'_>> {
                vec![$($part::param($part)),*]
            }
        }
    )*};
}

tuples! { () (A, B) (A, B, C) (A, B, C, D) }

impl<P: Params, R> Select<P, R> {
    /// The statement with its parameters.
    pub fn with<'a>(&'static self, params: P::Of<'a>) -> Statement<'a> {
        Statement::Sql(&self.spec, P::params(params))
    }
}

#[allow(
    clippy::unused_self,
    reason = "the statement knows the type of its rows"
)]
impl<P: Params, R: Decode> Select<P, R> {
    /// The statement with its parameters, and what to do with each row.
    pub fn each<'a, T>(
        &'static self,
        params: P::Of<'a>,
        add: impl Fn(R::Row, &mut T) + Send + Sync + 'static,
    ) -> Query<'a, T> {
        Query {
            statement: self.with(params),
            each: Box::new(move |row, rows| {
                add(R::decode(row, 0)?, rows);
                Ok(())
            }),
        }
    }

    /// Converts the rows that the statement has returned.
    pub fn rows(&self, rows: &[Row]) -> Result<Vec<R::Row>> {
        let converted: std::result::Result<_, _> =
            rows.iter().map(|row| R::decode(row, 0)).collect();
        converted.map_err(Error::Corrupt)
    }

    /// Converts the first row, if there is one.
    pub fn first(&self, rows: &[Row]) -> Result<Option<R::Row>> {
        let row = rows.first().map(|row| R::decode(row, 0));
        row.transpose().map_err(Error::Corrupt)
    }
}
