//! Columns of the tables, and what statements read from them and write to them. All databases share
//! them.
//!
//! [`tables`] lists every column once: its name, the Rust type of its values, and whether it belongs
//! to the key. Everything else is made from these entries, so it cannot disagree with them:
//!
//! - A type that implements [`Decode`] is what a statement returns. It is a column, a row like
//!   [`TaskRow`](crate::model::TaskRow), or a tuple of both.
//! - A type that implements [`Encode`] is what a statement takes or stores.
//! - [`text`] writes the names of these columns into statements at compile time.
//!
//! The compiler cannot see the tables themselves. The storage crates therefore test every statement
//! on real databases, as `docs/testing.md` describes.

use std::marker::PhantomData;
use std::sync::Arc;

use crate::hash::Hash;
use crate::model::{AttemptState, Condition, GraphState, Outcome, PoolState, TaskState};
use crate::{Bytes, Name};

mod records;
pub mod tables;
pub mod text;

pub use records::{AttemptProgress, GraphProgress, PoolProgress, SlotUse, TaskDefinition};
pub use records::{EVENT_SIZE, Finished, ITEM_SIZE, TaskProgress};

/// A parameter of a statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Value<'a> {
    /// `NULL`
    Null,
    /// `INTEGER`
    Int(i64),
    /// `TEXT`
    Text(&'a str),
    /// `BLOB`
    Blob(&'a [u8]),
}

/// A stored value has another type than its column, or the result has fewer columns.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Mismatch;

/// A row of a result. Columns are numbered from zero, and `None` stands for `NULL`.
pub trait Row {
    /// An integer.
    ///
    /// # Errors
    ///
    /// Fails if the value is not an integer.
    fn int(&self, column: usize) -> Result<Option<i64>, Mismatch>;
    /// A text.
    ///
    /// # Errors
    ///
    /// Fails if the value is not a text.
    fn text(&self, column: usize) -> Result<Option<String>, Mismatch>;
    /// A blob.
    ///
    /// # Errors
    ///
    /// Fails if the value is not a blob.
    fn blob(&self, column: usize) -> Result<Option<Bytes>, Mismatch>;
}

/// The name of the column whose value is invalid.
pub type Invalid = &'static str;
/// A converted value, or the name of the column whose value is invalid.
pub type Read<T> = Result<T, Invalid>;

/// How a value is stored.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Type {
    /// An integer.
    Int,
    /// A text.
    Text,
    /// A blob.
    Blob,
}

/// A column of a table, or an expression.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Column {
    /// The table. Empty for an expression.
    pub table: &'static str,
    /// How statements call the table. Empty if they name its columns alone.
    pub alias: &'static str,
    /// The name. Empty for an expression.
    pub name: &'static str,
    /// How its values are stored.
    pub kind: Type,
    /// Whether it can be `NULL`.
    pub nullable: bool,
    /// Whether it belongs to the key, which identifies a row of a graph or pool.
    pub key: bool,
}

/// Columns in their order.
#[derive(Clone, Copy, Debug)]
pub enum List {
    /// One column.
    One(Column),
    /// The columns of all parts.
    All(&'static [List]),
}

impl List {
    /// The number of columns.
    #[allow(
        clippy::len_without_is_empty,
        reason = "nobody asks whether it is empty"
    )]
    pub const fn len(&self) -> usize {
        match self {
            Self::One(_) => 1,
            Self::All(parts) => {
                let (mut part, mut count) = (0, 0);
                while part < parts.len() {
                    count += parts[part].len();
                    part += 1;
                }
                count
            }
        }
    }

    /// The column at a position.
    const fn get(&self, mut at: usize) -> Column {
        match self {
            Self::One(column) => *column,
            Self::All(parts) => {
                let mut part = 0;
                while at >= parts[part].len() {
                    at -= parts[part].len();
                    part += 1;
                }
                parts[part].get(at)
            }
        }
    }

    /// The columns without nesting. `N` is their number.
    pub const fn columns<const N: usize>(&self) -> [Column; N] {
        let mut columns = [Computed::<i64>::COLUMN; N];
        let mut at = 0;
        while at < N {
            columns[at] = self.get(at);
            at += 1;
        }
        columns
    }
}

/// Whether all of these columns belong to a table.
pub const fn belong_to(columns: &[Column], table: &str) -> bool {
    let mut at = 0;
    while at < columns.len() {
        if !text::is_same(columns[at].table, table) {
            return false;
        }
        at += 1;
    }
    true
}

/// Columns that a statement returns, takes, or stores.
pub trait Columns {
    /// The columns in their order.
    const LIST: List;
    /// Their number.
    const WIDTH: usize = Self::LIST.len();
}

/// Columns that a statement returns.
pub trait Decode: Columns {
    /// What a row is converted into.
    type Row;

    /// Converts the columns that start at this position.
    ///
    /// # Errors
    ///
    /// Returns the name of a column whose value is invalid.
    fn decode(row: &dyn Row, at: usize) -> Read<Self::Row>;

    /// Whether an outer join has found no row, so that even the first column is `NULL`.
    fn is_missing(row: &dyn Row, at: usize) -> bool;
}

/// Columns whose values a statement takes or stores.
pub trait Encode: Columns {
    /// Where the values come from.
    type Ref<'a>;

    /// Puts the values into the first places of `out`, which has at least as many as there are
    /// columns.
    fn encode<'a>(from: Self::Ref<'a>, out: &mut [Value<'a>]);
}

/// A type whose values are stored in one column.
pub trait Cell: Sized {
    /// How values are stored.
    const TYPE: Type;
    /// Whether `NULL` is a value of this type.
    const NULLABLE: bool = false;

    /// Reads a value, or `None` for `NULL`.
    ///
    /// # Errors
    ///
    /// Fails if the stored value has another type or is not allowed.
    fn read(row: &dyn Row, column: usize) -> Result<Option<Self>, Mismatch>;

    /// The value as a parameter.
    fn value(&self) -> Value<'_>;
}

/// Types that are stored as integers: how to convert an integer into the type, and back.
macro_rules! integers {
    ($($type:ty: $from:expr, $to:expr;)*) => {$(
        impl Cell for $type {
            const TYPE: Type = Type::Int;

            fn read(row: &dyn Row, column: usize) -> Result<Option<Self>, Mismatch> {
                let convert = |value: i64| $from(value).ok_or(Mismatch);
                row.int(column)?.map(convert).transpose()
            }

            fn value(&self) -> Value<'_> {
                Value::Int($to(*self))
            }
        }
    )*};
}

integers! {
    i64: Some, std::convert::identity;
    u32: |value| Self::try_from(value).ok(), i64::from;
    u8: |value| Self::try_from(value).ok(), i64::from;
    bool: |value| Some(value != 0), i64::from;
    TaskState: Self::from_code, Self::code;
    AttemptState: Self::from_code, Self::code;
    GraphState: Self::from_code, Self::code;
    PoolState: Self::from_code, Self::code;
    Condition: Self::from_code, Self::code;
    Outcome: Self::from_code, Self::code;
}

impl Cell for Name {
    const TYPE: Type = Type::Text;

    fn read(row: &dyn Row, column: usize) -> Result<Option<Self>, Mismatch> {
        Ok(row.text(column)?.map(|text| Self::trusted(&text)))
    }

    fn value(&self) -> Value<'_> {
        Value::Text(self.as_str())
    }
}

impl Cell for Arc<str> {
    const TYPE: Type = Type::Text;

    fn read(row: &dyn Row, column: usize) -> Result<Option<Self>, Mismatch> {
        Ok(row.text(column)?.map(Self::from))
    }

    fn value(&self) -> Value<'_> {
        Value::Text(self)
    }
}

impl Cell for Bytes {
    const TYPE: Type = Type::Blob;

    fn read(row: &dyn Row, column: usize) -> Result<Option<Self>, Mismatch> {
        row.blob(column)
    }

    fn value(&self) -> Value<'_> {
        Value::Blob(self)
    }
}

impl Cell for Hash {
    const TYPE: Type = Type::Blob;

    fn read(row: &dyn Row, column: usize) -> Result<Option<Self>, Mismatch> {
        let convert = |bytes: Bytes| Self::from_stored(&bytes).ok_or(Mismatch);
        row.blob(column)?.map(convert).transpose()
    }

    fn value(&self) -> Value<'_> {
        Value::Blob(self.as_bytes())
    }
}

impl<T: Cell> Cell for Option<T> {
    const TYPE: Type = T::TYPE;
    const NULLABLE: bool = true;

    fn read(row: &dyn Row, column: usize) -> Result<Option<Self>, Mismatch> {
        T::read(row, column).map(Some)
    }

    fn value(&self) -> Value<'_> {
        self.as_ref().map_or(Value::Null, T::value)
    }
}

/// One column, with the type of its values.
pub trait Field {
    /// The type.
    type Value: Cell + 'static;
    /// The column.
    const COLUMN: Column;
    /// The name with the table, for errors.
    const PATH: Invalid;
}

impl<F: Field> Columns for F {
    const LIST: List = List::One(F::COLUMN);
}

impl<F: Field> Decode for F {
    type Row = F::Value;

    fn decode(row: &dyn Row, at: usize) -> Read<F::Value> {
        F::Value::read(row, at).ok().flatten().ok_or(F::PATH)
    }

    fn is_missing(row: &dyn Row, at: usize) -> bool {
        matches!(F::Value::read(row, at), Ok(None))
    }
}

impl<F: Field> Encode for F {
    type Ref<'a> = &'a F::Value;

    fn encode<'a>(from: &'a F::Value, out: &mut [Value<'a>]) {
        out[0] = from.value();
    }
}

/// An expression, or a parameter that is not compared with one column.
pub struct Computed<T>(PhantomData<T>);

impl<T: Cell + 'static> Field for Computed<T> {
    type Value = T;
    const COLUMN: Column = Column {
        table: "",
        alias: "",
        name: "",
        kind: T::TYPE,
        nullable: T::NULLABLE,
        key: false,
    };
    const PATH: Invalid = "an expression";
}

/// A column that can be `NULL`, in a place where it is not.
pub struct Set<F>(PhantomData<F>);

impl<F: Field<Value = Option<T>>, T: Cell + 'static> Field for Set<F> {
    type Value = T;
    const COLUMN: Column = F::COLUMN;
    const PATH: Invalid = F::PATH;
}

/// A text that is only a parameter.
pub enum Text {}

impl Columns for Text {
    const LIST: List = List::One(<Computed<Name> as Field>::COLUMN);
}

impl Encode for Text {
    type Ref<'a> = &'a str;

    fn encode<'a>(from: &'a str, out: &mut [Value<'a>]) {
        out[0] = Value::Text(from);
    }
}

/// Columns that an outer join may not find, or that are all `NULL` together.
impl<C: Columns> Columns for Option<C> {
    const LIST: List = C::LIST;
}

impl<C: Decode> Decode for Option<C> {
    type Row = Option<C::Row>;

    fn decode(row: &dyn Row, at: usize) -> Read<Self::Row> {
        if C::is_missing(row, at) {
            Ok(None)
        } else {
            C::decode(row, at).map(Some)
        }
    }

    fn is_missing(row: &dyn Row, at: usize) -> bool {
        C::is_missing(row, at)
    }
}

impl<C: Encode> Encode for Option<C> {
    type Ref<'a> = Option<C::Ref<'a>>;

    fn encode<'a>(from: Self::Ref<'a>, out: &mut [Value<'a>]) {
        match from {
            Some(from) => C::encode(from, out),
            None => out[..C::WIDTH].fill(Value::Null),
        }
    }
}

/// Converts the next columns and moves on.
fn next<C: Decode>(row: &dyn Row, at: &mut usize) -> Read<C::Row> {
    let start = *at;
    *at += C::WIDTH;
    C::decode(row, start)
}

/// Stores the next values and moves on.
fn put<'a, C: Encode>(from: C::Ref<'a>, out: &mut [Value<'a>], at: &mut usize) {
    let start = *at;
    *at += C::WIDTH;
    C::encode(from, &mut out[start..]);
}

macro_rules! tuples {
    ($(($first:ident $(, $part:ident)*))*) => {$(
        impl<$first: Columns, $($part: Columns),*> Columns for ($first, $($part),*) {
            const LIST: List = List::All(&[$first::LIST, $($part::LIST),*]);
        }

        impl<$first: Decode, $($part: Decode),*> Decode for ($first, $($part),*) {
            type Row = ($first::Row, $($part::Row),*);

            fn decode(row: &dyn Row, mut at: usize) -> Read<Self::Row> {
                Ok((next::<$first>(row, &mut at)?, $(next::<$part>(row, &mut at)?),*))
            }

            fn is_missing(row: &dyn Row, at: usize) -> bool {
                $first::is_missing(row, at)
            }
        }

        #[allow(non_snake_case, reason = "the values are named like their types")]
        impl<$first: Encode, $($part: Encode),*> Encode for ($first, $($part),*) {
            type Ref<'a> = ($first::Ref<'a>, $($part::Ref<'a>),*);

            fn encode<'a>(($first, $($part),*): Self::Ref<'a>, out: &mut [Value<'a>]) {
                let mut at = 0;
                put::<$first>($first, out, &mut at);
                $(put::<$part>($part, out, &mut at);)*
            }
        }
    )*};
}

tuples! { (A, B) (A, B, C) (A, B, C, D) (A, B, C, D, E) (A, B, C, D, E, F) }

/// The same expression for several values.
impl<C: Columns, const N: usize> Columns for [C; N] {
    const LIST: List = List::All(&[C::LIST; N]);
}

impl<C: Decode, const N: usize> Decode for [C; N] {
    type Row = Vec<C::Row>;

    fn decode(row: &dyn Row, mut at: usize) -> Read<Self::Row> {
        (0..N).map(|_| next::<C>(row, &mut at)).collect()
    }

    fn is_missing(row: &dyn Row, at: usize) -> bool {
        C::is_missing(row, at)
    }
}

/// A statement without parameters or without a result.
impl Columns for () {
    const LIST: List = List::All(&[]);
}

impl Encode for () {
    type Ref<'a> = ();

    fn encode((): (), _: &mut [Value<'_>]) {}
}

#[cfg(test)]
mod tests;
