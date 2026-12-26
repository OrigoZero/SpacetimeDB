//! The bounds of a statement, checked on its tokens before it is parsed.
//!
//! We support a small part of the PostgreSQL dialect.
//! In that part only parentheses nest, and only `AND`, `OR`, comparisons and `JOIN`s form long chains.
//! These have bounds of their own, and a statement may hold a few operators of any other kind.
//! Each bound is for one statement: the counts start anew after a semicolon.

use sqlparser::{
    ast::Statement,
    dialect::PostgreSqlDialect,
    keywords::Keyword,
    parser::Parser,
    tokenizer::{Token, TokenWithLocation, Tokenizer},
};

use super::{errors::RecursionError, recursion::MAX_RECURSION_EXPR, SqlParseResult};

/// How deep may parentheses be nested?
const MAX_PARENTHESES: usize = 64;

/// How many operators may a statement hold that are not part of our dialect?
/// A few are let through, for the parser states better what it does not support.
const MAX_FOREIGN_OPERATORS: usize = 64;

/// How many times may a statement say `SELECT` or `INTERVAL`?
/// It says `SELECT` once in our dialect. The parser reads what follows these in more than one way.
const MAX_READINGS: usize = 8;

/// How many comparisons, `AND`s and `OR`s may a statement hold?
/// An expression has at most [`MAX_RECURSION_EXPR`] `AND`s and `OR`s, with a comparison on each side.
const MAX_OPERATORS: usize = 2 * MAX_RECURSION_EXPR + MAX_JOINS + 2;

/// How many `JOIN`s may a statement hold?
const MAX_JOINS: usize = 256;

/// Parse the statements in `sql`
pub(super) fn parse_statements(sql: &str) -> SqlParseResult<Vec<Statement>> {
    let dialect = PostgreSqlDialect {};
    let tokens = Tokenizer::new(&dialect, sql)
        .tokenize_with_location()
        .map_err(sqlparser::parser::ParserError::from)?;
    check(&tokens)?;
    Ok(Parser::new(&dialect)
        .with_tokens_with_locations(tokens)
        .parse_statements()?)
}

/// What a token counts as, given the tokens around it
#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    /// Part of our dialect, and without a bound
    Free,
    /// A comparison, an `AND` or an `OR`
    Operator,
    Join,
    /// Something the parser reads in more than one way
    Reading,
    /// Anything else
    Foreign,
}

/// The keyword of an unquoted word, and `None` for any other token
fn keyword(token: Option<&Token>) -> Option<Keyword> {
    match token {
        Some(Token::Word(word)) => Some(word.keyword),
        _ => None,
    }
}

fn is_comparison(token: &Token) -> bool {
    matches!(
        token,
        Token::Eq | Token::Neq | Token::Lt | Token::Gt | Token::LtEq | Token::GtEq
    )
}

/// Does a value start after this token, in a statement of our dialect?
fn is_before_value(token: Option<&Token>) -> bool {
    match token {
        None | Some(Token::LParen | Token::Comma) => true,
        Some(Token::Word(word)) => matches!(
            word.keyword,
            Keyword::WHERE | Keyword::ON | Keyword::AND | Keyword::OR | Keyword::LIMIT | Keyword::SELECT
        ),
        Some(token) => is_comparison(token),
    }
}

/// Classify `tokens[i]`
fn kind(tokens: &[&Token], i: usize) -> Kind {
    let before = |n: usize| i.checked_sub(n).map(|i| tokens[i]);
    let after = tokens.get(i + 1).copied();

    match tokens[i] {
        token if is_comparison(token) => Kind::Operator,

        // The name of a column, as in `t.like`
        Token::Word(_) if matches!(before(1), Some(Token::Period)) => Kind::Free,
        Token::Word(word) => match word.keyword {
            Keyword::AND | Keyword::OR => Kind::Operator,
            Keyword::JOIN => Kind::Join,
            Keyword::SELECT | Keyword::INTERVAL => Kind::Reading,
            Keyword::NOT
            | Keyword::IS
            | Keyword::IN
            | Keyword::LIKE
            | Keyword::ILIKE
            | Keyword::BETWEEN
            | Keyword::XOR
            | Keyword::DIV
            | Keyword::COLLATE
            | Keyword::PRIOR
            | Keyword::ARRAY
            | Keyword::UNION
            | Keyword::EXCEPT
            | Keyword::INTERSECT => Kind::Foreign,
            Keyword::AT if keyword(after) == Some(Keyword::TIME) => Kind::Foreign,
            Keyword::SIMILAR if keyword(after) == Some(Keyword::TO) => Kind::Foreign,
            Keyword::OPERATOR if matches!(after, Some(Token::LParen)) => Kind::Foreign,
            _ => Kind::Free,
        },

        // The sign of a number
        Token::Plus | Token::Minus if is_before_value(before(1)) && matches!(after, Some(Token::Number(..))) => {
            Kind::Free
        }
        // `:sender`
        Token::Colon if is_before_value(before(1)) && keyword(after) == Some(Keyword::NoKeyword) => Kind::Free,
        // `t.*`, `COUNT(*)`
        Token::Mul if matches!(before(1), Some(Token::Period | Token::LParen | Token::Comma)) => Kind::Free,
        // `SELECT *`
        Token::Mul
            if keyword(before(1)) == Some(Keyword::SELECT)
                && matches!(before(2), None | Some(Token::LParen | Token::SemiColon)) =>
        {
            Kind::Free
        }

        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::HexStringLiteral(_)
        | Token::Placeholder(_)
        | Token::LParen
        | Token::RParen
        | Token::Comma
        | Token::Period
        | Token::SemiColon
        | Token::EOF => Kind::Free,

        _ => Kind::Foreign,
    }
}

fn check(tokens: &[TokenWithLocation]) -> Result<(), RecursionError> {
    let tokens = tokens
        .iter()
        .map(|token| &token.token)
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .collect::<Vec<_>>();

    let (mut depth, mut foreign, mut readings, mut operators, mut joins) = (0usize, 0usize, 0usize, 0usize, 0usize);

    for (i, token) in tokens.iter().enumerate() {
        match token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),
            Token::SemiColon => (depth, foreign, readings, operators, joins) = (0, 0, 0, 0, 0),
            _ => {}
        }
        match kind(&tokens, i) {
            Kind::Free => {}
            Kind::Operator => operators += 1,
            Kind::Join => joins += 1,
            Kind::Reading => readings += 1,
            Kind::Foreign => foreign += 1,
        }
        if depth > MAX_PARENTHESES
            || foreign > MAX_FOREIGN_OPERATORS
            || readings > MAX_READINGS
            || operators > MAX_OPERATORS
            || joins > MAX_JOINS
        {
            return Err(RecursionError {
                source_: "sql-parser::parse_statements",
            });
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{MAX_FOREIGN_OPERATORS, MAX_JOINS, MAX_PARENTHESES, MAX_READINGS};
    use crate::parser::{errors::SqlParseError, sql::parse_sql, sub::parse_subscription};

    /// Is this statement refused for its shape?
    fn out_of_bounds(sql: &str) -> bool {
        let sql_result = parse_sql(sql).map(|_| ());
        let sub_result = parse_subscription(sql).map(|_| ());
        let refused = |result| matches!(result, Err(SqlParseError::Recursion(_)));
        let refused = (refused(sql_result), refused(sub_result));
        assert_eq!(refused.0, refused.1, "{sql:.80}");
        refused.0
    }

    #[test]
    fn statements_of_our_dialect() {
        let sender = ["a = :sender"; 1600].join(" OR ");
        let signs = ["t.a >= -1 AND t.b <> +2.5"; 800].join(" AND ");
        let parens = format!("{}a = 1{}", "(".repeat(40), ")".repeat(40));
        for filter in [&*sender, &*signs, &*parens, "a = 'x' AND b = X'00' AND c = 0xff"] {
            for sql in [
                format!("SELECT * FROM t WHERE {filter}"),
                format!("SELECT t.* FROM t JOIN s ON t.id = s.id WHERE {filter}").replace(" a ", " t.a "),
            ] {
                assert!(!out_of_bounds(&sql), "{sql:.80}");
            }
        }
        let joins = (0..200)
            .map(|i| format!(" JOIN s AS s{i} ON t.a = s{i}.a"))
            .collect::<String>();
        assert!(!out_of_bounds(&format!("SELECT t.* FROM t{joins}")));

        // Names that are keywords, and are not quoted
        let names = [
            "t.like = 1",
            "t.in = -1",
            "t.at <> 1",
            "at = 1",
            "operator = :sender",
            "t.div = +1",
        ];
        for name in names {
            assert!(!out_of_bounds(&format!(
                "SELECT * FROM t WHERE {}",
                [name; 1600].join(" OR ")
            )));
        }
        let columns = vec!["t.*"; 1_000].join(", ");
        assert!(!out_of_bounds(&format!("SELECT {columns} FROM t")));

        // The counts are those of one statement
        let statements = vec!["SELECT * FROM t"; 100].join(";");
        assert!(!out_of_bounds(&statements));

        let values = vec!["(-1, 'a', 0x01, +2)"; 2_000].join(", ");
        assert!(parse_sql(&format!("INSERT INTO t (a, b, c, d) VALUES {values}")).is_ok());
    }

    #[test]
    fn what_the_parser_does_not_support_is_named() {
        for (sql, message) in [
            ("SELECT * FROM t WHERE NOT a = 1", "Unsupported expression: NOT a = 1"),
            ("SELECT * FROM t WHERE a + 1 = 1", "Unsupported binary operator: +"),
            ("SELECT a + 1 FROM t", "Unsupported projection expression: a + 1"),
            ("SELECT * FROM t WHERE a = - - 1", "Unsupported expression: --1"),
        ] {
            assert_eq!(parse_sql(sql).unwrap_err().to_string(), message);
        }
    }

    #[test]
    fn statements_out_of_bounds() {
        for (start, repeat, end, bound) in [
            ("SELECT * FROM t WHERE ", "NOT ", "a", MAX_FOREIGN_OPERATORS),
            ("SELECT * FROM t WHERE a = ", "- ", "b", MAX_FOREIGN_OPERATORS),
            ("SELECT * FROM t WHERE a", " + 1", "", MAX_FOREIGN_OPERATORS),
            ("SELECT * FROM t WHERE a", " IS NULL", "", MAX_FOREIGN_OPERATORS),
            ("SELECT * FROM t WHERE a", "::int", "", MAX_FOREIGN_OPERATORS),
            ("SELECT 1", "-1", " FROM t", MAX_FOREIGN_OPERATORS),
            ("SELECT 1", "*1", " FROM t", MAX_FOREIGN_OPERATORS),
            ("SELECT a", ":b", " FROM t", MAX_FOREIGN_OPERATORS),
            ("SELECT ", "INTERVAL ", "'1' FROM t", MAX_READINGS - 1),
            ("", "SELECT * FROM ((", "t", MAX_READINGS),
            ("SELECT a ", "* b", " FROM t", MAX_FOREIGN_OPERATORS),
            ("SELECT a ", "* INNER", " FROM t", MAX_FOREIGN_OPERATORS),
            ("SELECT a", " AT TIME ZONE 'x'", " FROM t", MAX_FOREIGN_OPERATORS),
            ("SELECT * FROM ", "(", "t", MAX_PARENTHESES),
            ("SELECT * FROM t", " JOIN t", "", MAX_JOINS),
        ] {
            let sql = |count| format!("{start}{}{end}", repeat.repeat(count));
            assert!(!out_of_bounds(&sql(bound)), "{repeat}");
            assert!(out_of_bounds(&sql(bound + 1)), "{repeat}");
        }
    }
}
