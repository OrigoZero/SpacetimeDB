//! The bounds of a statement, checked on its tokens before it is parsed.
//!
//! We support a small part of the PostgreSQL dialect.
//! In that part only parentheses nest, and only `AND`, `OR`, comparisons and `JOIN`s form long chains.
//! These have bounds of their own, and a statement may hold a few operators of any other kind.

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

/// Does a value or a name end with this token?
fn is_operand(token: &Token) -> bool {
    match token {
        Token::Word(word) => word.keyword == Keyword::NoKeyword,
        Token::Number(..)
        | Token::SingleQuotedString(_)
        | Token::HexStringLiteral(_)
        | Token::Placeholder(_)
        | Token::RParen
        | Token::RBracket => true,
        _ => false,
    }
}

fn check(tokens: &[TokenWithLocation]) -> Result<(), RecursionError> {
    let mut tokens = tokens
        .iter()
        .map(|token| &token.token)
        .filter(|token| !matches!(token, Token::Whitespace(_)))
        .peekable();

    let (mut depth, mut foreign, mut operators, mut joins) = (0usize, 0usize, 0usize, 0usize);
    let mut after_operand = false;

    while let Some(token) = tokens.next() {
        match token {
            Token::LParen => depth += 1,
            Token::RParen => depth = depth.saturating_sub(1),

            Token::Eq | Token::Neq | Token::Lt | Token::Gt | Token::LtEq | Token::GtEq => operators += 1,

            Token::Word(word) => match word.keyword {
                Keyword::AND | Keyword::OR => operators += 1,
                Keyword::JOIN => joins += 1,
                Keyword::NOT
                | Keyword::IS
                | Keyword::IN
                | Keyword::LIKE
                | Keyword::ILIKE
                | Keyword::XOR
                | Keyword::DIV
                | Keyword::COLLATE
                | Keyword::BETWEEN
                | Keyword::INTERVAL
                | Keyword::PRIOR
                | Keyword::ARRAY => foreign += 1,
                _ => {}
            },

            // The sign of a number
            Token::Plus | Token::Minus if !after_operand && matches!(tokens.peek(), Some(Token::Number(..))) => {}
            // `*`, `t.*`, `COUNT(*)`
            Token::Mul if !after_operand => {}
            // `:sender`
            Token::Colon if !after_operand => {}

            Token::Number(..)
            | Token::SingleQuotedString(_)
            | Token::HexStringLiteral(_)
            | Token::Placeholder(_)
            | Token::Comma
            | Token::Period
            | Token::SemiColon
            | Token::EOF => {}

            _ => foreign += 1,
        }

        if depth > MAX_PARENTHESES || foreign > MAX_FOREIGN_OPERATORS || operators > MAX_OPERATORS || joins > MAX_JOINS
        {
            return Err(RecursionError {
                source_: "sql-parser::parse_statements",
            });
        }

        after_operand = is_operand(token);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{MAX_FOREIGN_OPERATORS, MAX_JOINS, MAX_PARENTHESES};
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
            ("SELECT ", "INTERVAL ", "'1' FROM t", MAX_FOREIGN_OPERATORS),
            ("SELECT * FROM ", "(", "t", MAX_PARENTHESES),
            ("SELECT * FROM t", " JOIN t", "", MAX_JOINS),
        ] {
            let sql = |count| format!("{start}{}{end}", repeat.repeat(count));
            assert!(!out_of_bounds(&sql(bound)), "{repeat}");
            assert!(out_of_bounds(&sql(bound + 1)), "{repeat}");
        }
    }
}
