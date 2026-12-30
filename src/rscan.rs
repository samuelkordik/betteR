//! A small lexer for R code at the prompt: which strings, comments and
//! brackets are still open at the end of a piece of text. Completion and the
//! signature line both build on it, so they agree on what R code looks like.

/// Whether `c` can be part of an R name (`is.na`, `my_var`, `x2`).
pub fn is_ident(c: char) -> bool {
    c.is_alphanumeric() || c == '.' || c == '_'
}

/// Start of the R identifier ending at `pos`.
pub fn word_start(text: &str, pos: usize) -> usize {
    text[..pos].char_indices().rev().take_while(|&(_, c)| is_ident(c)).last().map_or(pos, |(i, _)| i)
}

/// A string, or a backtick-quoted name, that is still open.
#[derive(Debug, PartialEq)]
pub enum Quote {
    /// `"..."`, `'...'` or `` `...` ``, where `\` escapes the next character.
    Plain(char),
    /// A raw string such as `r"(...)"` or `R'--[...]--'`, which ends only at
    /// `close` (here `)"` and `]--'`) and has no escapes.
    Raw { close: String },
}

impl Quote {
    /// The text that would end it.
    pub fn close(&self) -> String {
        match self {
            Quote::Plain(q) => q.to_string(),
            Quote::Raw { close } => close.clone(),
        }
    }

    /// A string (as opposed to a backtick-quoted name).
    pub fn is_string(&self) -> bool {
        !matches!(self, Quote::Plain('`'))
    }
}

/// A bracket that is still open.
#[derive(Debug, PartialEq)]
pub struct Bracket {
    /// `(`, `[` or `{`.
    pub open: char,
    /// Its byte offset.
    pub at: usize,
    /// The commas directly inside it so far: which argument the end is in.
    pub commas: usize,
    /// Byte offset where the current argument starts.
    pub arg_start: usize,
}

impl Bracket {
    pub fn close(&self) -> char {
        match self.open {
            '(' => ')',
            '[' => ']',
            _ => '}',
        }
    }
}

/// What is still open at the end of the scanned text.
#[derive(Debug, Default, PartialEq)]
pub struct Scan {
    /// Open brackets, outermost first.
    pub brackets: Vec<Bracket>,
    pub quote: Option<Quote>,
    /// The text ends in a `#` comment.
    pub comment: bool,
    /// The text ends in an unclosed `%...%` special infix operator.
    pub special: bool,
}

#[derive(Default)]
struct LexState {
    quote: Option<Quote>,
    comment: bool,
    special: bool,
}

/// Walks `text`, skipping strings, backtick names, `#` comments and `%...%`
/// special infix operators, and invokes `on_code` for each remaining character
/// until it returns `false` or the text ends.
fn lex(text: &str, mut on_code: impl FnMut(usize, char) -> bool) -> LexState {
    let mut state = LexState::default();
    let mut chars = text.char_indices();
    // The character before the current one, outside strings, comments and special operators.
    let mut prev: Option<char> = None;
    let mut before_prev: Option<char> = None;
    while let Some((i, c)) = chars.next() {
        if state.comment {
            if c == '\n' {
                state.comment = false;
                before_prev = prev;
                prev = Some(c);
            }
            continue;
        }
        if state.special {
            if c == '%' || c == '\n' {
                state.special = false;
                before_prev = prev;
                prev = Some(c);
            }
            continue;
        }
        match &state.quote {
            Some(Quote::Plain(q)) => {
                if c == '\\' {
                    chars.next();
                } else if c == *q {
                    state.quote = None;
                    before_prev = prev;
                    prev = Some(c);
                }
                continue;
            },
            Some(Quote::Raw { close }) => {
                if text[i..].starts_with(close.as_str()) {
                    // Skip the rest of the closing sequence.
                    for _ in 1..close.chars().count() {
                        chars.next();
                    }
                    let last = close.chars().last();
                    state.quote = None;
                    before_prev = prev;
                    prev = last;
                }
                continue;
            },
            None => {},
        }
        match c {
            '"' | '\'' => {
                let raw_prefix = matches!(prev, Some('r' | 'R')) && !before_prev.is_some_and(is_ident);
                state.quote = Some(raw_prefix.then(|| raw_close(&text[i + 1..], c)).flatten().unwrap_or(Quote::Plain(c)));
            },
            '`' => state.quote = Some(Quote::Plain(c)),
            '#' => state.comment = true,
            '%' => state.special = true,
            _ => {
                if !on_code(i, c) {
                    break;
                }
            },
        }
        before_prev = prev;
        prev = Some(c);
    }
    state
}

/// Scans `text`. A closing bracket closes the innermost open bracket only if
/// it matches it; a stray one is ignored.
pub fn scan(text: &str) -> Scan {
    let mut brackets: Vec<Bracket> = Vec::new();
    let state = lex(text, |i, c| {
        match c {
            '(' | '[' | '{' => brackets.push(Bracket { open: c, at: i, commas: 0, arg_start: i + 1 }),
            ')' | ']' | '}' => {
                if brackets.last().is_some_and(|b| b.close() == c) {
                    brackets.pop();
                }
            },
            ',' => {
                if let Some(top) = brackets.last_mut() {
                    top.commas += 1;
                    top.arg_start = i + 1;
                }
            },
            _ => {},
        }
        true
    });
    Scan { brackets, quote: state.quote, comment: state.comment, special: state.special }
}

/// Byte ranges of the top-level arguments inside the `(` at `open`, up to its
/// matching `)` or the end of `text`.
pub fn arg_spans(text: &str, open: usize) -> Vec<(usize, usize)> {
    let Some(rest) = text.get(open + 1..) else {
        return Vec::new();
    };
    let base = open + 1;
    let mut spans = Vec::new();
    let mut nested: Vec<char> = Vec::new();
    let mut arg_start = base;
    let mut closed_at = None;
    lex(rest, |i, c| {
        let abs = base + i;
        match c {
            '(' => nested.push(')'),
            '[' => nested.push(']'),
            '{' => nested.push('}'),
            ')' if nested.is_empty() => {
                closed_at = Some(abs);
                return false;
            },
            ')' | ']' | '}' => {
                if nested.last() == Some(&c) {
                    nested.pop();
                }
            },
            ',' if nested.is_empty() => {
                spans.push((arg_start, abs));
                arg_start = abs + 1;
            },
            _ => {},
        }
        true
    });
    spans.push((arg_start, closed_at.unwrap_or(text.len())));
    spans
}

/// After `r"`, the dashes and bracket that open a raw string, as the
/// `Quote::Raw` they start; `None` if `rest` doesn't start one.
fn raw_close(rest: &str, quote: char) -> Option<Quote> {
    let dashes = rest.chars().take_while(|&c| c == '-').count();
    let close = match rest[dashes..].chars().next()? {
        '(' => ')',
        '[' => ']',
        '{' => '}',
        _ => return None,
    };
    Some(Quote::Raw { close: format!("{close}{}{quote}", "-".repeat(dashes)) })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn open(text: &str) -> String {
        scan(text).brackets.iter().map(|b| b.open).collect()
    }

    #[test]
    fn dotted_identifiers_are_one_word() {
        assert_eq!(word_start("x <- is.na", 10), 5);
        assert_eq!(word_start("f(", 2), 2);
    }

    #[test]
    fn brackets_in_strings_and_comments_do_not_count() {
        assert_eq!(open("f(\"(\", '[', `{`"), "(");
        assert_eq!(open("f(x) # (\ng("), "(");
        assert_eq!(open("f(\"a\\\"(\""), "(");
    }

    #[test]
    fn only_a_matching_bracket_closes() {
        assert_eq!(open("f(x[1]"), "(");
        assert_eq!(open("f(x]"), "(");
        assert_eq!(open("{f(x)}"), "");
    }

    #[test]
    fn raw_strings_end_only_at_their_closing_sequence() {
        let s = scan("f(r\"(a\\\"b)\", ");
        assert_eq!((s.quote, open("f(r\"(a\\\"b)\", ")), (None, "(".to_string()));
        assert_eq!(scan("f(R'--[x]'").quote.map(|q| q.close()), Some("]--'".to_string()));
        assert_eq!(scan("f(r\"{x}\")").quote, None);
        // `r` that ends a longer name is a plain string after a name.
        assert_eq!(scan("paper\"(").quote, Some(Quote::Plain('"')));
        // `r"` without a bracket is an ordinary string.
        assert_eq!(scan("r\"x").quote, Some(Quote::Plain('"')));
    }

    #[test]
    fn commas_count_arguments_of_the_innermost_bracket() {
        let s = scan("f(a, g(b, c), ");
        assert_eq!(s.brackets.len(), 1);
        assert_eq!((s.brackets[0].commas, s.brackets[0].arg_start), (2, 13));
    }

    #[test]
    fn special_infix_operators_hide_syntax_characters() {
        // Complete forms: commas, brackets, quotes, comments and backslashes inside %...%.
        let s = scan("f(x %,% y, z");
        assert_eq!((s.brackets.len(), s.brackets[0].commas, s.special), (1, 1, false));
        assert_eq!(open("f(x %(% y)"), "");
        assert_eq!(open("f(x %(% y"), "(");
        assert_eq!(scan("f(x %\"% y, z)").brackets, vec![]);
        assert_eq!(scan("f(x %#% y, z)").brackets, vec![]);
        assert_eq!(scan("f(x %\\% y, z)").brackets, vec![]);
        assert_eq!(scan("f(x %% y, z").brackets[0].commas, 1);

        // Incomplete forms leave `special` open and ignore punctuation inside them.
        let s = scan("f(x %,");
        assert_eq!((s.brackets.len(), s.brackets[0].commas, s.special), (1, 0, true));
        let s = scan("f(x %(");
        assert_eq!((open("f(x %("), s.special), ("(".to_string(), true));
        // A newline ends an unterminated special operator (matching R's lexer).
        let s = scan("f(x %a\n, y");
        assert_eq!((s.brackets[0].commas, s.special), (1, false));

        // Percent signs inside quotes and comments do not start special operators.
        assert_eq!(open("f(\"%\", (x)"), "(");
        assert!(!scan("f(\"%\"").special);
        assert_eq!(open("f(x) # %\ng("), "(");
    }

    #[test]
    fn arg_spans_split_top_level_call_arguments() {
        let text = "f(a = 1, x %,% y, g(b = 2, c = 3), z) + h(d = 4)";
        let args: Vec<&str> = arg_spans(text, 1).into_iter().map(|(s, e)| &text[s..e]).collect();
        assert_eq!(args, vec!["a = 1", " x %,% y", " g(b = 2, c = 3)", " z"]);
    }
}
