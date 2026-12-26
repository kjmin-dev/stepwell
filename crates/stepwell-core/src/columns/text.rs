//! Writes the text of statements at compile time.
//!
//! A template is a statement in which these words stand for columns:
//!
//! | Word | Text |
//! |---|---|
//! | `{columns}` | The columns that the statement returns, such as `t.task_no, t.state`. Expressions are left out, so they follow in the template |
//! | `{names}` | The names of the columns that it stores, such as `task_no, state` |
//! | `{values}` | Their parameters, such as `?1, ?2` |
//! | `{set}` | Those that are not in the key with their parameters, such as `state = ?2` |
//!
//! In a template for shared databases, `x IN {SELECT …}` runs the subquery first and finds the rows
//! through an index on `x`.

use super::Column;

/// Who reads the statement.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Dialect {
    /// SQLite. Parameters are written as `?1`.
    Sqlite,
    /// PostgreSQL. Parameters are written as `$1`.
    Postgres,
    /// MySQL. Parameters are written as `$1` and replaced before the statement is sent.
    Mysql,
}

/// Text of a known length. Without space for it, only counts.
struct Writer<const N: usize> {
    bytes: [u8; N],
    len: usize,
}

impl<const N: usize> Writer<N> {
    const fn new() -> Self {
        Self {
            bytes: [0; N],
            len: 0,
        }
    }

    const fn byte(&mut self, byte: u8) {
        if self.len < N {
            self.bytes[self.len] = byte;
        }
        self.len += 1;
    }

    const fn text(&mut self, text: &str) {
        let text = text.as_bytes();
        let mut at = 0;
        while at < text.len() {
            self.byte(text[at]);
            at += 1;
        }
    }

    const fn number(&mut self, number: usize) {
        if number >= 10 {
            self.number(number / 10);
        }
        self.byte(b"0123456789"[number % 10]);
    }

    /// The parameter with this number, counted from zero.
    const fn parameter(&mut self, number: usize, dialect: Dialect) {
        self.byte(match dialect {
            Dialect::Sqlite => b'?',
            Dialect::Postgres | Dialect::Mysql => b'$',
        });
        self.number(number + 1);
    }

    const fn template(&mut self, template: &str, dialect: Dialect, lists: [&[Column]; 2]) {
        let [params, result] = lists;
        let text = template.as_bytes();
        let mut at = 0;
        while at < text.len() {
            if text[at] == b'{' {
                if follows(text, at, "{columns}") {
                    self.columns(result);
                    at += "{columns}".len();
                    continue;
                }
                if follows(text, at, "{names}") {
                    self.params(params, dialect, true, false);
                    at += "{names}".len();
                    continue;
                }
                if follows(text, at, "{values}") {
                    self.params(params, dialect, false, true);
                    at += "{values}".len();
                    continue;
                }
                if follows(text, at, "{set}") {
                    self.params(params, dialect, true, true);
                    at += "{set}".len();
                    continue;
                }
            }
            match (text[at], dialect) {
                (b'{' | b'}', Dialect::Sqlite) => panic!("the template contains an unknown word"),
                (b'{', Dialect::Postgres) => {
                    // This replaces `IN `.
                    assert!(
                        follows(text, at - 3, "IN {"),
                        "only a subquery is in braces"
                    );
                    self.len -= 3;
                    self.text("= ANY(ARRAY(");
                }
                (b'}', Dialect::Postgres) => self.text("))"),
                (b'{', Dialect::Mysql) => self.byte(b'('),
                (b'}', Dialect::Mysql) => self.byte(b')'),
                (byte, _) => self.byte(byte),
            }
            at += 1;
        }
    }

    const fn columns(&mut self, columns: &[Column]) {
        let (mut at, mut separator) = (0, "");
        while at < columns.len() {
            let Column { alias, name, .. } = columns[at];
            if !name.is_empty() {
                self.text(separator);
                self.text(alias);
                if !alias.is_empty() {
                    self.byte(b'.');
                }
                self.text(name);
                separator = ", ";
            }
            at += 1;
        }
    }

    /// Names, parameters, or both. In that case, the key is left out.
    const fn params(&mut self, columns: &[Column], dialect: Dialect, names: bool, values: bool) {
        let (mut at, mut separator) = (0, "");
        while at < columns.len() {
            if !(names && values && columns[at].key) {
                self.text(separator);
                if names {
                    assert!(!columns[at].name.is_empty(), "an expression has no name");
                    self.text(columns[at].name);
                }
                if names && values {
                    self.text(" = ");
                }
                if values {
                    self.parameter(at, dialect);
                }
                separator = ", ";
            }
            at += 1;
        }
    }
}

/// Whether the text continues with a word at this position.
const fn follows(text: &[u8], at: usize, word: &str) -> bool {
    let word = word.as_bytes();
    let mut offset = 0;
    while offset < word.len() {
        if at + offset >= text.len() || text[at + offset] != word[offset] {
            return false;
        }
        offset += 1;
    }
    true
}

/// Whether two texts are equal.
pub(super) const fn is_same(a: &str, b: &str) -> bool {
    a.len() == b.len() && follows(a.as_bytes(), 0, b)
}

/// The length of a template with its columns. `lists` are the parameters and the result.
pub const fn expanded_len(template: &str, dialect: Dialect, lists: [&[Column]; 2]) -> usize {
    let mut writer = Writer::<0>::new();
    writer.template(template, dialect, lists);
    writer.len
}

/// A template with its columns.
pub const fn expanded<const N: usize>(
    template: &str,
    dialect: Dialect,
    lists: [&[Column]; 2],
) -> [u8; N] {
    let mut writer = Writer::<N>::new();
    writer.template(template, dialect, lists);
    writer.bytes
}

/// The length of all parts together.
pub const fn joined_len(parts: &[&str]) -> usize {
    let (mut part, mut len) = (0, 0);
    while part < parts.len() {
        len += parts[part].len();
        part += 1;
    }
    len
}

/// All parts together.
pub const fn joined<const N: usize>(parts: &[&str]) -> [u8; N] {
    let mut writer = Writer::<N>::new();
    let mut part = 0;
    while part < parts.len() {
        writer.text(parts[part]);
        part += 1;
    }
    writer.bytes
}

/// The number of digits.
pub const fn decimal_len(number: usize) -> usize {
    let mut writer = Writer::<0>::new();
    writer.number(number);
    writer.len
}

/// The digits.
pub const fn decimal<const N: usize>(number: usize) -> [u8; N] {
    let mut writer = Writer::<N>::new();
    writer.number(number);
    writer.bytes
}

/// Bytes that were written here as text.
pub const fn utf8(bytes: &[u8]) -> &str {
    match std::str::from_utf8(bytes) {
        Ok(text) => text,
        Err(_) => panic!("the text is not UTF-8"),
    }
}

/// The highest number of a parameter that starts with this sign.
pub const fn highest_parameter(text: &str, sign: u8) -> usize {
    let text = text.as_bytes();
    let (mut at, mut highest) = (0, 0);
    while at < text.len() {
        if text[at] == sign {
            let mut number = 0;
            while at + 1 < text.len() && text[at + 1].is_ascii_digit() {
                number = number * 10 + (text[at + 1] - b'0') as usize;
                at += 1;
            }
            if number > highest {
                highest = number;
            }
        }
        at += 1;
    }
    highest
}

/// Joins constant texts into one.
#[macro_export]
macro_rules! join {
    ($($part:expr),+ $(,)?) => {{
        const PARTS: &[&str] = &[$($part),+];
        const BYTES: [u8; $crate::columns::text::joined_len(PARTS)] =
            $crate::columns::text::joined(PARTS);
        $crate::columns::text::utf8(&BYTES)
    }};
}

/// Writes a constant number as text.
#[macro_export]
macro_rules! decimal {
    ($number:expr) => {{
        const BYTES: [u8; $crate::columns::text::decimal_len($number)] =
            $crate::columns::text::decimal($number);
        $crate::columns::text::utf8(&BYTES)
    }};
}

/// The columns of a type as a constant slice.
#[macro_export]
macro_rules! columns {
    ($type:ty) => {{
        const LIST: $crate::columns::List = <$type as $crate::columns::Columns>::LIST;
        const COLUMNS: [$crate::columns::Column; LIST.len()] = LIST.columns();
        &COLUMNS
    }};
}

/// Replaces the words of a [template](crate::columns::text) by the columns of its parameters and
/// of its result.
#[macro_export]
macro_rules! expand {
    ($template:expr, $dialect:expr, $params:ty, $result:ty) => {{
        const TEMPLATE: &str = $template;
        const LISTS: [&[$crate::columns::Column]; 2] =
            [$crate::columns!($params), $crate::columns!($result)];
        const LEN: usize = $crate::columns::text::expanded_len(TEMPLATE, $dialect, LISTS);
        const BYTES: [u8; LEN] = $crate::columns::text::expanded(TEMPLATE, $dialect, LISTS);
        $crate::columns::text::utf8(&BYTES)
    }};
}
