//! The tokens of a SIL statement or SQL text: words, `$variables`,
//! operators, punctuation, numbers and quoted strings, each with its byte
//! range. Quotes (`'…'`, `"…"`, doubled to escape) and `--` comments are
//! skipped as single tokens, so a `$` or `;` inside them is not one.
//!
//! Not handled: a backslash escape inside quotes (`"a\"b"` ends at the
//! escaped quote), backtick-quoted strings (PromQL raw strings), and `--`
//! inside PromQL text (a comment here, not PromQL's `- -x`); a query using
//! them may split or lose a token.

use std::ops::Range;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TokenKind {
    /// An identifier or keyword.
    Word,
    /// `$name`.
    Variable,
    /// A number, with its unit letters (`10s`, `0.05`).
    Number,
    /// A quoted string or identifier.
    Quoted,
    /// `= <> != < <= > >= :=` and arithmetic `+ - * / %`, `~`.
    Operator,
    /// `( ) , . : ; [ ]` and anything else.
    Punctuation,
}

#[derive(Debug, Clone)]
pub(crate) struct Token {
    pub(crate) kind: TokenKind,
    pub(crate) range: Range<usize>,
}

impl Token {
    pub(crate) fn text<'a>(&self, source: &'a str) -> &'a str {
        &source[self.range.clone()]
    }

    /// Whether it is the word `word`, ignoring case.
    pub(crate) fn is_word(&self, source: &str, word: &str) -> bool {
        self.kind == TokenKind::Word && self.text(source).eq_ignore_ascii_case(word)
    }

    pub(crate) fn is(&self, source: &str, text: &str) -> bool {
        self.text(source) == text
    }
}

/// The comparison operators: a free variable beside one is in a scalar position.
pub(crate) const COMPARISONS: [&str; 7] = ["=", "<>", "!=", "<", "<=", ">", ">="];

/// The tokens of `source`, comments dropped.
pub(crate) fn tokens(source: &str) -> Vec<Token> {
    let bytes = source.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        let c = bytes[i];
        let start = i;
        let kind = if c.is_ascii_whitespace() {
            i += 1;
            continue;
        } else if c == b'-' && bytes.get(i + 1) == Some(&b'-') {
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        } else if c == b'\'' || c == b'"' {
            i += 1;
            loop {
                match bytes.get(i) {
                    None => break,
                    Some(&q) if q == c => {
                        if bytes.get(i + 1) == Some(&c) {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    }
                    Some(_) => i += 1,
                }
            }
            TokenKind::Quoted
        } else if c == b'$' {
            i += 1;
            while i < bytes.len() && is_word_byte(bytes[i]) {
                i += 1;
            }
            TokenKind::Variable
        } else if c.is_ascii_digit()
            || (c == b'.' && bytes.get(i + 1).is_some_and(u8::is_ascii_digit))
        {
            while i < bytes.len() && (is_word_byte(bytes[i]) || bytes[i] == b'.') {
                i += 1;
            }
            TokenKind::Number
        } else if is_word_byte(c) {
            while i < bytes.len() && is_word_byte(bytes[i]) {
                i += 1;
            }
            TokenKind::Word
        } else if b"<>!=:".contains(&c) {
            i += 1;
            if matches!(
                (c, bytes.get(i)),
                (b'<', Some(b'=' | b'>'))
                    | (b'>', Some(b'='))
                    | (b'!', Some(b'='))
                    | (b':', Some(b'='))
            ) {
                i += 1;
            }
            if c == b':' && i == start + 1 {
                TokenKind::Punctuation
            } else {
                TokenKind::Operator
            }
        } else if b"+-*/%~|".contains(&c) {
            i += 1;
            TokenKind::Operator
        } else {
            // One character, whatever its UTF-8 length.
            i += source[i..].chars().next().map_or(1, char::len_utf8);
            TokenKind::Punctuation
        };
        out.push(Token {
            kind,
            range: start..i,
        });
    }
    out
}

fn is_word_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

/// The byte offsets of the `;` that end statements, outside quotes and
/// comments.
pub(crate) fn statement_ends(source: &str) -> Vec<usize> {
    tokens(source)
        .into_iter()
        .filter(|token| token.kind == TokenKind::Punctuation && token.is(source, ";"))
        .map(|token| token.range.start)
        .collect()
}
