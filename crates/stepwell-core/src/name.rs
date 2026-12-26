//! Names of graphs, tasks, pools and everything else that users identify.

use std::borrow::Borrow;
use std::fmt;
use std::ops::Deref;
use std::str::FromStr;
use std::sync::Arc;

/// A name with 1 to 128 characters from `A-Z a-z 0-9 . _ ~ : / @ + -`.
///
/// Names are compared byte by byte. Cloning a name is cheap.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Name(Arc<str>);

/// The text is not a valid [`Name`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidName;

impl fmt::Display for InvalidName {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("a name has 1 to 128 characters from A-Z a-z 0-9 . _ ~ : / @ + -")
    }
}

impl std::error::Error for InvalidName {}

impl Name {
    /// Longest name in bytes.
    pub const MAX_LEN: usize = 128;

    /// Checks the text and turns it into a name.
    ///
    /// # Errors
    ///
    /// Returns [`InvalidName`] if the length or a character is not allowed.
    pub fn new(text: &str) -> Result<Self, InvalidName> {
        if Self::is_valid(text) {
            Ok(Self(text.into()))
        } else {
            Err(InvalidName)
        }
    }

    /// Turns text into a name without checking it. For names that were checked when they were
    /// stored.
    pub fn trusted(text: &str) -> Self {
        Self(text.into())
    }

    /// Whether the text is a valid name.
    pub fn is_valid(text: &str) -> bool {
        (1..=Self::MAX_LEN).contains(&text.len())
            && text.bytes().all(|b| {
                b.is_ascii_alphanumeric()
                    || matches!(b, b'.' | b'_' | b'~' | b':' | b'/' | b'@' | b'+' | b'-')
            })
    }

    /// The text of the name.
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl Deref for Name {
    type Target = str;
    fn deref(&self) -> &str {
        &self.0
    }
}

impl Borrow<str> for Name {
    fn borrow(&self) -> &str {
        &self.0
    }
}

impl AsRef<str> for Name {
    fn as_ref(&self) -> &str {
        &self.0
    }
}

impl FromStr for Name {
    type Err = InvalidName;
    fn from_str(text: &str) -> Result<Self, InvalidName> {
        Self::new(text)
    }
}

impl fmt::Display for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.0)
    }
}

impl fmt::Debug for Name {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Debug::fmt(&*self.0, f)
    }
}
