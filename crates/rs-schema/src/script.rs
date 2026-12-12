use regex::Regex;
use rs_common::{Result, RsError};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::HashMap;

const MAX_EXEC_STEPS: usize = 50_000;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum ScriptOp {
    Index,
    Noop,
    Delete,
}

#[derive(Debug, Clone)]
pub struct ScriptOutcome {
    pub op: ScriptOp,
    pub return_value: Value,
}

/// Sandboxed Painless-compatible script specification (inline `source` or stored script `id`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ScriptSpec {
    #[serde(default)]
    pub source: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub id: Option<String>,
    #[serde(default)]
    pub lang: Option<String>,
    #[serde(default)]
    pub params: Map<String, Value>,
}

impl ScriptSpec {
    pub fn from_es_json(val: &Value) -> Result<Self> {
        if let Some(s) = val.as_str() {
            return Ok(Self {
                source: s.to_string(),
                id: None,
                lang: Some("painless".into()),
                params: Map::new(),
            });
        }
        let obj = val
            .as_object()
            .ok_or_else(|| RsError::ParsingException("script must be string or object".into()))?;
        let source = obj
            .get("source")
            .or_else(|| obj.get("inline"))
            .and_then(|v| v.as_str())
            .unwrap_or("")
            .to_string();
        let id = obj.get("id").and_then(|v| v.as_str()).map(|s| s.to_string());
        if source.is_empty() && id.is_none() {
            return Err(RsError::ParsingException(
                "script requires 'source' or 'id'".into(),
            ));
        }
        let lang = obj
            .get("lang")
            .and_then(|v| v.as_str())
            .map(|s| s.to_string());
        let params = obj
            .get("params")
            .and_then(|v| v.as_object())
            .cloned()
            .unwrap_or_default();
        Ok(Self {
            source,
            id,
            lang,
            params,
        })
    }
}

/// Executes a Painless script against a mutable `_source` document, returning whether the doc
/// should be indexed, skipped (`ctx.op = 'noop'`), or deleted (`ctx.op = 'delete'`).
pub fn execute_doc_script_with_op(doc: &mut Value, script: &ScriptSpec) -> Result<ScriptOutcome> {
    if !doc.is_object() {
        return Err(RsError::IllegalArgument(
            "script target document must be a JSON object".into(),
        ));
    }
    let tokens = lex(&script.source)?;
    let mut parser = Parser::new(tokens);
    let stmts = parser.parse_program()?;
    let mut vm = Vm {
        doc,
        params: &script.params,
        locals: HashMap::new(),
        op: ScriptOp::Index,
        steps: 0,
    };
    let ret = match vm.exec_block(&stmts)? {
        Flow::Normal(v) | Flow::Return(v) => v,
        Flow::Break | Flow::Continue => Value::Null,
    };
    Ok(ScriptOutcome {
        op: vm.op,
        return_value: ret,
    })
}

/// Backward-compatible doc mutation entrypoint.
pub fn execute_doc_script(doc: &mut Value, script: &ScriptSpec) -> Result<()> {
    execute_doc_script_with_op(doc, script)?;
    Ok(())
}

/// Evaluates a Painless script expression or multi-statement script returning a JSON Value (for `script_fields`, `runtime_mappings`, `script` query).
pub fn eval_script_value(script: &ScriptSpec, doc: &Value) -> Result<Value> {
    let mut cloned = doc.clone();
    if !cloned.is_object() {
        cloned = Value::Object(Map::new());
    }
    let out = execute_doc_script_with_op(&mut cloned, script)?;
    Ok(out.return_value)
}

/// Evaluates a numeric expression such as `doc['price'].value * params.rate + 10` or full Painless script returning a number.
pub fn eval_numeric_expr(expr: &str, doc: &Value, params: &Map<String, Value>) -> Result<f64> {
    let val = eval_value_expr(expr, doc, params)?;
    Ok(val_as_f64(&val).unwrap_or(0.0))
}

/// Evaluates a boolean expression (used in `bucket_selector`, `script` query, and conditional Ingest `if`).
pub fn eval_bool_expr(expr: &str, doc: &Value, params: &Map<String, Value>) -> Result<bool> {
    let val = eval_value_expr(expr, doc, params)?;
    Ok(val_is_truthy(&val))
}

pub fn eval_value_expr(expr: &str, doc: &Value, params: &Map<String, Value>) -> Result<Value> {
    let tokens = lex(expr)?;
    let mut parser = Parser::new(tokens);
    let stmts = parser.parse_program()?;
    let mut doc_copy = doc.clone();
    if !doc_copy.is_object() {
        doc_copy = Value::Object(Map::new());
    }
    let mut vm = Vm {
        doc: &mut doc_copy,
        params,
        locals: HashMap::new(),
        op: ScriptOp::Index,
        steps: 0,
    };
    match vm.exec_block(&stmts)? {
        Flow::Normal(v) | Flow::Return(v) => Ok(v),
        Flow::Break | Flow::Continue => Ok(Value::Null),
    }
}

// ============================================================================
// Lexer
// ============================================================================

#[derive(Debug, Clone, PartialEq)]
enum Tok {
    Num(f64),
    Str(String),
    Ident(String),
    True,
    False,
    Null,
    Def,
    If,
    Else,
    For,
    While,
    Return,
    Break,
    Continue,
    Plus,
    Minus,
    Star,
    Slash,
    Percent,
    PlusPlus,
    MinusMinus,
    Eq,
    PlusEq,
    MinusEq,
    StarEq,
    SlashEq,
    PercentEq,
    EqEq,
    NotEq,
    Lt,
    LtEq,
    Gt,
    GtEq,
    AndAnd,
    OrOr,
    Bang,
    RegexMatch,
    Question,
    Colon,
    Semi,
    Comma,
    Dot,
    LParen,
    RParen,
    LBrace,
    RBrace,
    LBracket,
    RBracket,
}

fn lex(src: &str) -> Result<Vec<Tok>> {
    let bytes = src.as_bytes();
    let mut i = 0usize;
    let mut out = Vec::new();
    while i < bytes.len() {
        let b = bytes[i];
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        // Comments
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'/' {
            i += 2;
            while i < bytes.len() && bytes[i] != b'\n' {
                i += 1;
            }
            continue;
        }
        if b == b'/' && i + 1 < bytes.len() && bytes[i + 1] == b'*' {
            i += 2;
            while i + 1 < bytes.len() && !(bytes[i] == b'*' && bytes[i + 1] == b'/') {
                i += 1;
            }
            i = (i + 2).min(bytes.len());
            continue;
        }
        // String literal ('...' or "...")
        if b == b'\'' || b == b'"' {
            let quote = b;
            i += 1;
            let mut s = String::new();
            while i < bytes.len() && bytes[i] != quote {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    i += 1;
                    match bytes[i] {
                        b'n' => s.push('\n'),
                        b't' => s.push('\t'),
                        b'r' => s.push('\r'),
                        other => s.push(other as char),
                    }
                    i += 1;
                } else {
                    let ch = src[i..].chars().next().unwrap();
                    s.push(ch);
                    i += ch.len_utf8();
                }
            }
            if i >= bytes.len() {
                return Err(RsError::ParsingException("unterminated string in script".into()));
            }
            i += 1;
            out.push(Tok::Str(s));
            continue;
        }
        // Regex literal /pattern/ when preceded by =~
        if b == b'/' && matches!(out.last(), Some(Tok::RegexMatch)) {
            i += 1;
            let mut pat = String::new();
            while i < bytes.len() && bytes[i] != b'/' {
                if bytes[i] == b'\\' && i + 1 < bytes.len() {
                    pat.push(bytes[i] as char);
                    pat.push(bytes[i + 1] as char);
                    i += 2;
                } else {
                    let ch = src[i..].chars().next().unwrap();
                    pat.push(ch);
                    i += ch.len_utf8();
                }
            }
            if i < bytes.len() {
                i += 1;
            }
            out.push(Tok::Str(pat));
            continue;
        }
        // Number
        if b.is_ascii_digit() {
            let start = i;
            while i < bytes.len() && (bytes[i].is_ascii_digit() || bytes[i] == b'.') {
                i += 1;
            }
            let num: f64 = src[start..i].parse().unwrap_or(0.0);
            // Ignore optional numeric suffix like `10L` or `1.5d`
            if i < bytes.len() && matches!(bytes[i], b'L' | b'l' | b'd' | b'D' | b'f' | b'F') {
                i += 1;
            }
            out.push(Tok::Num(num));
            continue;
        }
        // Two-char operators
        if i + 1 < bytes.len() {
            let two = &src[i..i + 2];
            let tok = match two {
                "==" => Some(Tok::EqEq),
                "!=" => Some(Tok::NotEq),
                "<=" => Some(Tok::LtEq),
                ">=" => Some(Tok::GtEq),
                "&&" => Some(Tok::AndAnd),
                "||" => Some(Tok::OrOr),
                "+=" => Some(Tok::PlusEq),
                "-=" => Some(Tok::MinusEq),
                "*=" => Some(Tok::StarEq),
                "/=" => Some(Tok::SlashEq),
                "%=" => Some(Tok::PercentEq),
                "++" => Some(Tok::PlusPlus),
                "--" => Some(Tok::MinusMinus),
                "=~" => Some(Tok::RegexMatch),
                _ => None,
            };
            if let Some(t) = tok {
                out.push(t);
                i += 2;
                continue;
            }
        }
        // Single-char operators & punctuation
        let single = match b {
            b'+' => Some(Tok::Plus),
            b'-' => Some(Tok::Minus),
            b'*' => Some(Tok::Star),
            b'/' => Some(Tok::Slash),
            b'%' => Some(Tok::Percent),
            b'=' => Some(Tok::Eq),
            b'<' => Some(Tok::Lt),
            b'>' => Some(Tok::Gt),
            b'!' => Some(Tok::Bang),
            b'?' => Some(Tok::Question),
            b':' => Some(Tok::Colon),
            b';' => Some(Tok::Semi),
            b',' => Some(Tok::Comma),
            b'.' => Some(Tok::Dot),
            b'(' => Some(Tok::LParen),
            b')' => Some(Tok::RParen),
            b'{' => Some(Tok::LBrace),
            b'}' => Some(Tok::RBrace),
            b'[' => Some(Tok::LBracket),
            b']' => Some(Tok::RBracket),
            _ => None,
        };
        if let Some(t) = single {
            out.push(t);
            i += 1;
            continue;
        }
        // Identifier / keyword
        if b.is_ascii_alphabetic() || b == b'_' || b == b'$' || b >= 128 {
            let start = i;
            while i < bytes.len() {
                let ch = src[i..].chars().next().unwrap();
                if ch.is_alphanumeric() || ch == '_' || ch == '$' {
                    i += ch.len_utf8();
                } else {
                    break;
                }
            }
            let ident = &src[start..i];
            let tok = match ident {
                "true" => Tok::True,
                "false" => Tok::False,
                "null" => Tok::Null,
                "def" | "var" | "int" | "long" | "double" | "float" | "boolean" | "String"
                | "List" | "Map" => Tok::Def,
                "if" => Tok::If,
                "else" => Tok::Else,
                "for" => Tok::For,
                "while" => Tok::While,
                "return" => Tok::Return,
                "break" => Tok::Break,
                "continue" => Tok::Continue,
                _ => Tok::Ident(ident.to_string()),
            };
            out.push(tok);
            continue;
        }
        return Err(RsError::ParsingException(format!(
            "unexpected character '{}' in script",
            b as char
        )));
    }
    Ok(out)
}

// ============================================================================
// AST & Recursive-Descent Parser
// ============================================================================

#[derive(Debug, Clone)]
enum Stmt {
    VarDecl(String, Option<Expr>),
    If {
        cond: Expr,
        then_branch: Vec<Stmt>,
        else_branch: Option<Vec<Stmt>>,
    },
    While {
        cond: Expr,
        body: Vec<Stmt>,
    },
    ForEach {
        var: String,
        iterable: Expr,
        body: Vec<Stmt>,
    },
    ForClassic {
        init: Option<Box<Stmt>>,
        cond: Option<Expr>,
        step: Option<Expr>,
        body: Vec<Stmt>,
    },
    Return(Option<Expr>),
    Break,
    Continue,
    Expr(Expr),
}

#[derive(Debug, Clone)]
enum Expr {
    Lit(Value),
    Ident(String),
    Array(Vec<Expr>),
    MapLit(Vec<(Expr, Expr)>),
    Unary { op: UnOp, expr: Box<Expr> },
    Binary { op: BinOp, left: Box<Expr>, right: Box<Expr> },
    Ternary { cond: Box<Expr>, then_e: Box<Expr>, else_e: Box<Expr> },
    Assign { target: Box<Expr>, op: AssignOp, value: Box<Expr> },
    PostIncDec { target: Box<Expr>, delta: f64 },
    Member { object: Box<Expr>, field: String },
    Index { object: Box<Expr>, index: Box<Expr> },
    Call { callee: Box<Expr>, args: Vec<Expr> },
}

#[derive(Debug, Clone, Copy)]
enum UnOp {
    Neg,
    Not,
}

#[derive(Debug, Clone, Copy)]
enum BinOp {
    Add,
    Sub,
    Mul,
    Div,
    Mod,
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    And,
    Or,
    Regex,
}

#[derive(Debug, Clone, Copy)]
enum AssignOp {
    Set,
    Add,
    Sub,
    Mul,
    Div,
    Mod,
}

struct Parser {
    toks: Vec<Tok>,
    pos: usize,
}

impl Parser {
    fn new(toks: Vec<Tok>) -> Self {
        Self { toks, pos: 0 }
    }

    fn peek(&self) -> Option<&Tok> {
        self.toks.get(self.pos)
    }

    fn peek_at(&self, offset: usize) -> Option<&Tok> {
        self.toks.get(self.pos + offset)
    }

    fn next(&mut self) -> Option<Tok> {
        if self.pos < self.toks.len() {
            let t = self.toks[self.pos].clone();
            self.pos += 1;
            Some(t)
        } else {
            None
        }
    }

    fn eat(&mut self, expected: &Tok) -> bool {
        if self.peek() == Some(expected) {
            self.pos += 1;
            true
        } else {
            false
        }
    }

    fn expect(&mut self, expected: &Tok) -> Result<()> {
        if self.eat(expected) {
            Ok(())
        } else {
            Err(RsError::ParsingException(format!(
                "expected {:?}, got {:?}",
                expected,
                self.peek()
            )))
        }
    }

    fn parse_program(&mut self) -> Result<Vec<Stmt>> {
        let mut stmts = Vec::new();
        while self.peek().is_some() {
            if self.eat(&Tok::Semi) {
                continue;
            }
            stmts.push(self.parse_stmt()?);
        }
        Ok(stmts)
    }

    fn parse_block_or_single(&mut self) -> Result<Vec<Stmt>> {
        if self.eat(&Tok::LBrace) {
            let mut stmts = Vec::new();
            while self.peek().is_some() && self.peek() != Some(&Tok::RBrace) {
                if self.eat(&Tok::Semi) {
                    continue;
                }
                stmts.push(self.parse_stmt()?);
            }
            self.expect(&Tok::RBrace)?;
            Ok(stmts)
        } else {
            Ok(vec![self.parse_stmt()?])
        }
    }

    fn parse_stmt(&mut self) -> Result<Stmt> {
        match self.peek() {
            Some(Tok::Def) => {
                self.next();
                // Handle `String.valueOf(...)` where `String` was lexed as `Def`
                if self.peek() == Some(&Tok::Dot) {
                    let mut expr = Expr::Ident("String".to_string());
                    expr = self.finish_postfix(expr)?;
                    let full = self.finish_from_primary(expr)?;
                    self.eat(&Tok::Semi);
                    return Ok(Stmt::Expr(full));
                }
                let name = match self.next() {
                    Some(Tok::Ident(s)) => s,
                    other => {
                        return Err(RsError::ParsingException(format!(
                            "expected variable name after declaration, got {other:?}"
                        )));
                    }
                };
                let init = if self.eat(&Tok::Eq) {
                    Some(self.parse_expr()?)
                } else {
                    None
                };
                self.eat(&Tok::Semi);
                Ok(Stmt::VarDecl(name, init))
            }
            Some(Tok::If) => {
                self.next();
                self.expect(&Tok::LParen)?;
                let cond = self.parse_expr()?;
                self.expect(&Tok::RParen)?;
                let then_branch = self.parse_block_or_single()?;
                let else_branch = if self.eat(&Tok::Else) {
                    Some(self.parse_block_or_single()?)
                } else {
                    None
                };
                Ok(Stmt::If {
                    cond,
                    then_branch,
                    else_branch,
                })
            }
            Some(Tok::While) => {
                self.next();
                self.expect(&Tok::LParen)?;
                let cond = self.parse_expr()?;
                self.expect(&Tok::RParen)?;
                let body = self.parse_block_or_single()?;
                Ok(Stmt::While { cond, body })
            }
            Some(Tok::For) => {
                self.next();
                self.expect(&Tok::LParen)?;
                // Detect enhanced for-each: `for (def x : list)` or `for (x : list)`
                let is_for_each = match (self.peek(), self.peek_at(1), self.peek_at(2)) {
                    (Some(Tok::Def), Some(Tok::Ident(_)), Some(Tok::Colon)) => true,
                    (Some(Tok::Ident(_)), Some(Tok::Colon), _) => true,
                    _ => false,
                };
                if is_for_each {
                    self.eat(&Tok::Def);
                    let var = match self.next() {
                        Some(Tok::Ident(s)) => s,
                        _ => return Err(RsError::ParsingException("for-each missing var".into())),
                    };
                    self.expect(&Tok::Colon)?;
                    let iterable = self.parse_expr()?;
                    self.expect(&Tok::RParen)?;
                    let body = self.parse_block_or_single()?;
                    return Ok(Stmt::ForEach {
                        var,
                        iterable,
                        body,
                    });
                }
                let init = if self.eat(&Tok::Semi) {
                    None
                } else {
                    let s = self.parse_stmt()?;
                    Some(Box::new(s))
                };
                let cond = if self.eat(&Tok::Semi) {
                    None
                } else {
                    let c = self.parse_expr()?;
                    self.expect(&Tok::Semi)?;
                    Some(c)
                };
                let step = if self.peek() == Some(&Tok::RParen) {
                    None
                } else {
                    Some(self.parse_expr()?)
                };
                self.expect(&Tok::RParen)?;
                let body = self.parse_block_or_single()?;
                Ok(Stmt::ForClassic {
                    init,
                    cond,
                    step,
                    body,
                })
            }
            Some(Tok::Return) => {
                self.next();
                let val = if self.peek().is_none()
                    || matches!(self.peek(), Some(Tok::Semi | Tok::RBrace))
                {
                    None
                } else {
                    Some(self.parse_expr()?)
                };
                self.eat(&Tok::Semi);
                Ok(Stmt::Return(val))
            }
            Some(Tok::Break) => {
                self.next();
                self.eat(&Tok::Semi);
                Ok(Stmt::Break)
            }
            Some(Tok::Continue) => {
                self.next();
                self.eat(&Tok::Semi);
                Ok(Stmt::Continue)
            }
            _ => {
                let e = self.parse_expr()?;
                self.eat(&Tok::Semi);
                Ok(Stmt::Expr(e))
            }
        }
    }

    fn parse_expr(&mut self) -> Result<Expr> {
        self.parse_assign()
    }

    fn finish_from_primary(&mut self, lhs: Expr) -> Result<Expr> {
        // Minimal continuation when a `String.valueOf(...)` started with `Tok::Def`
        if let Some(op) = self.peek_assign_op() {
            self.next();
            let rhs = self.parse_assign()?;
            return Ok(Expr::Assign {
                target: Box::new(lhs),
                op,
                value: Box::new(rhs),
            });
        }
        Ok(lhs)
    }

    fn peek_assign_op(&self) -> Option<AssignOp> {
        match self.peek()? {
            Tok::Eq => Some(AssignOp::Set),
            Tok::PlusEq => Some(AssignOp::Add),
            Tok::MinusEq => Some(AssignOp::Sub),
            Tok::StarEq => Some(AssignOp::Mul),
            Tok::SlashEq => Some(AssignOp::Div),
            Tok::PercentEq => Some(AssignOp::Mod),
            _ => None,
        }
    }

    fn parse_assign(&mut self) -> Result<Expr> {
        let left = self.parse_ternary()?;
        if let Some(op) = self.peek_assign_op() {
            self.next();
            let right = self.parse_assign()?;
            return Ok(Expr::Assign {
                target: Box::new(left),
                op,
                value: Box::new(right),
            });
        }
        Ok(left)
    }

    fn parse_ternary(&mut self) -> Result<Expr> {
        let cond = self.parse_or()?;
        if self.eat(&Tok::Question) {
            let then_e = self.parse_expr()?;
            self.expect(&Tok::Colon)?;
            let else_e = self.parse_ternary()?;
            return Ok(Expr::Ternary {
                cond: Box::new(cond),
                then_e: Box::new(then_e),
                else_e: Box::new(else_e),
            });
        }
        Ok(cond)
    }

    fn parse_or(&mut self) -> Result<Expr> {
        let mut left = self.parse_and()?;
        while self.eat(&Tok::OrOr) {
            let right = self.parse_and()?;
            left = Expr::Binary {
                op: BinOp::Or,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_and(&mut self) -> Result<Expr> {
        let mut left = self.parse_equality()?;
        while self.eat(&Tok::AndAnd) {
            let right = self.parse_equality()?;
            left = Expr::Binary {
                op: BinOp::And,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_equality(&mut self) -> Result<Expr> {
        let mut left = self.parse_comparison()?;
        loop {
            let op = match self.peek() {
                Some(Tok::EqEq) => BinOp::Eq,
                Some(Tok::NotEq) => BinOp::Ne,
                Some(Tok::RegexMatch) => BinOp::Regex,
                _ => break,
            };
            self.next();
            let right = self.parse_comparison()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_comparison(&mut self) -> Result<Expr> {
        let mut left = self.parse_add()?;
        loop {
            let op = match self.peek() {
                Some(Tok::Lt) => BinOp::Lt,
                Some(Tok::LtEq) => BinOp::Le,
                Some(Tok::Gt) => BinOp::Gt,
                Some(Tok::GtEq) => BinOp::Ge,
                _ => break,
            };
            self.next();
            let right = self.parse_add()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_add(&mut self) -> Result<Expr> {
        let mut left = self.parse_mul()?;
        loop {
            let op = match self.peek() {
                Some(Tok::Plus) => BinOp::Add,
                Some(Tok::Minus) => BinOp::Sub,
                _ => break,
            };
            self.next();
            let right = self.parse_mul()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_mul(&mut self) -> Result<Expr> {
        let mut left = self.parse_unary()?;
        loop {
            let op = match self.peek() {
                Some(Tok::Star) => BinOp::Mul,
                Some(Tok::Slash) => BinOp::Div,
                Some(Tok::Percent) => BinOp::Mod,
                _ => break,
            };
            self.next();
            let right = self.parse_unary()?;
            left = Expr::Binary {
                op,
                left: Box::new(left),
                right: Box::new(right),
            };
        }
        Ok(left)
    }

    fn parse_unary(&mut self) -> Result<Expr> {
        match self.peek() {
            Some(Tok::Minus) => {
                self.next();
                Ok(Expr::Unary {
                    op: UnOp::Neg,
                    expr: Box::new(self.parse_unary()?),
                })
            }
            Some(Tok::Bang) => {
                self.next();
                Ok(Expr::Unary {
                    op: UnOp::Not,
                    expr: Box::new(self.parse_unary()?),
                })
            }
            Some(Tok::Plus) => {
                self.next();
                self.parse_unary()
            }
            _ => self.parse_postfix(),
        }
    }

    fn parse_postfix(&mut self) -> Result<Expr> {
        let primary = self.parse_primary()?;
        self.finish_postfix(primary)
    }

    fn finish_postfix(&mut self, mut expr: Expr) -> Result<Expr> {
        loop {
            if self.eat(&Tok::Dot) {
                let field = match self.next() {
                    Some(Tok::Ident(s)) => s,
                    Some(Tok::Def) => "String".to_string(),
                    other => {
                        return Err(RsError::ParsingException(format!(
                            "expected property name after '.', got {other:?}"
                        )));
                    }
                };
                expr = Expr::Member {
                    object: Box::new(expr),
                    field,
                };
            } else if self.eat(&Tok::LBracket) {
                let index = self.parse_expr()?;
                self.expect(&Tok::RBracket)?;
                expr = Expr::Index {
                    object: Box::new(expr),
                    index: Box::new(index),
                };
            } else if self.eat(&Tok::LParen) {
                let mut args = Vec::new();
                if self.peek() != Some(&Tok::RParen) {
                    loop {
                        args.push(self.parse_expr()?);
                        if !self.eat(&Tok::Comma) {
                            break;
                        }
                    }
                }
                self.expect(&Tok::RParen)?;
                expr = Expr::Call {
                    callee: Box::new(expr),
                    args,
                };
            } else if self.eat(&Tok::PlusPlus) {
                expr = Expr::PostIncDec {
                    target: Box::new(expr),
                    delta: 1.0,
                };
            } else if self.eat(&Tok::MinusMinus) {
                expr = Expr::PostIncDec {
                    target: Box::new(expr),
                    delta: -1.0,
                };
            } else {
                break;
            }
        }
        Ok(expr)
    }

    fn parse_primary(&mut self) -> Result<Expr> {
        match self.next() {
            Some(Tok::Num(n)) => Ok(Expr::Lit(num_to_json(n))),
            Some(Tok::Str(s)) => Ok(Expr::Lit(Value::String(s))),
            Some(Tok::True) => Ok(Expr::Lit(Value::Bool(true))),
            Some(Tok::False) => Ok(Expr::Lit(Value::Bool(false))),
            Some(Tok::Null) => Ok(Expr::Lit(Value::Null)),
            Some(Tok::Ident(s)) => Ok(Expr::Ident(s)),
            Some(Tok::Def) => Ok(Expr::Ident("String".to_string())),
            Some(Tok::LParen) => {
                let e = self.parse_expr()?;
                self.expect(&Tok::RParen)?;
                Ok(e)
            }
            Some(Tok::LBracket) => {
                if self.eat(&Tok::RBracket) {
                    return Ok(Expr::Array(Vec::new()));
                }
                if self.eat(&Tok::Colon) {
                    self.expect(&Tok::RBracket)?;
                    return Ok(Expr::MapLit(Vec::new()));
                }
                let first = self.parse_expr()?;
                if self.eat(&Tok::Colon) {
                    let first_v = self.parse_expr()?;
                    let mut pairs = vec![(first, first_v)];
                    while self.eat(&Tok::Comma) {
                        if self.peek() == Some(&Tok::RBracket) {
                            break;
                        }
                        let k = self.parse_expr()?;
                        self.expect(&Tok::Colon)?;
                        let v = self.parse_expr()?;
                        pairs.push((k, v));
                    }
                    self.expect(&Tok::RBracket)?;
                    Ok(Expr::MapLit(pairs))
                } else {
                    let mut items = vec![first];
                    while self.eat(&Tok::Comma) {
                        if self.peek() == Some(&Tok::RBracket) {
                            break;
                        }
                        items.push(self.parse_expr()?);
                    }
                    self.expect(&Tok::RBracket)?;
                    Ok(Expr::Array(items))
                }
            }
            other => Err(RsError::ParsingException(format!(
                "unexpected token in script expression: {other:?}"
            ))),
        }
    }
}

// ============================================================================
// Sandboxed VM Evaluator
// ============================================================================

enum Flow {
    Normal(Value),
    Return(Value),
    Break,
    Continue,
}

struct Vm<'a> {
    doc: &'a mut Value,
    params: &'a Map<String, Value>,
    locals: HashMap<String, Value>,
    op: ScriptOp,
    steps: usize,
}

impl<'a> Vm<'a> {
    fn tick(&mut self) -> Result<()> {
        self.steps += 1;
        if self.steps > MAX_EXEC_STEPS {
            return Err(RsError::IllegalArgument(
                "script exceeded maximum execution step limit".into(),
            ));
        }
        Ok(())
    }

    fn exec_block(&mut self, stmts: &[Stmt]) -> Result<Flow> {
        let mut last = Value::Null;
        for s in stmts {
            self.tick()?;
            match self.exec_stmt(s)? {
                Flow::Normal(v) => last = v,
                other => return Ok(other),
            }
        }
        Ok(Flow::Normal(last))
    }

    fn exec_stmt(&mut self, stmt: &Stmt) -> Result<Flow> {
        match stmt {
            Stmt::VarDecl(name, init) => {
                let v = match init {
                    Some(e) => self.eval(e)?,
                    None => Value::Null,
                };
                self.locals.insert(name.clone(), v.clone());
                Ok(Flow::Normal(v))
            }
            Stmt::If {
                cond,
                then_branch,
                else_branch,
            } => {
                let c = self.eval(cond)?;
                if val_is_truthy(&c) {
                    self.exec_block(then_branch)
                } else if let Some(eb) = else_branch {
                    self.exec_block(eb)
                } else {
                    Ok(Flow::Normal(Value::Null))
                }
            }
            Stmt::While { cond, body } => {
                while {
                    self.tick()?;
                    val_is_truthy(&self.eval(cond)?)
                } {
                    match self.exec_block(body)? {
                        Flow::Normal(_) | Flow::Continue => {}
                        Flow::Break => break,
                        Flow::Return(v) => return Ok(Flow::Return(v)),
                    }
                }
                Ok(Flow::Normal(Value::Null))
            }
            Stmt::ForEach {
                var,
                iterable,
                body,
            } => {
                let iter_val = self.eval(iterable)?;
                let items: Vec<Value> = match iter_val {
                    Value::Array(arr) => arr,
                    Value::Object(map) => map.into_iter().map(|(k, _)| Value::String(k)).collect(),
                    _ => Vec::new(),
                };
                for item in items {
                    self.tick()?;
                    self.locals.insert(var.clone(), item);
                    match self.exec_block(body)? {
                        Flow::Normal(_) | Flow::Continue => {}
                        Flow::Break => break,
                        Flow::Return(v) => return Ok(Flow::Return(v)),
                    }
                }
                Ok(Flow::Normal(Value::Null))
            }
            Stmt::ForClassic {
                init,
                cond,
                step,
                body,
            } => {
                if let Some(i) = init {
                    self.exec_stmt(i)?;
                }
                loop {
                    self.tick()?;
                    if let Some(c) = cond {
                        if !val_is_truthy(&self.eval(c)?) {
                            break;
                        }
                    }
                    match self.exec_block(body)? {
                        Flow::Normal(_) | Flow::Continue => {}
                        Flow::Break => break,
                        Flow::Return(v) => return Ok(Flow::Return(v)),
                    }
                    if let Some(st) = step {
                        self.eval(st)?;
                    }
                }
                Ok(Flow::Normal(Value::Null))
            }
            Stmt::Return(expr) => {
                let v = match expr {
                    Some(e) => self.eval(e)?,
                    None => Value::Null,
                };
                Ok(Flow::Return(v))
            }
            Stmt::Break => Ok(Flow::Break),
            Stmt::Continue => Ok(Flow::Continue),
            Stmt::Expr(e) => Ok(Flow::Normal(self.eval(e)?)),
        }
    }

    fn eval(&mut self, expr: &Expr) -> Result<Value> {
        self.tick()?;
        match expr {
            Expr::Lit(v) => Ok(v.clone()),
            Expr::Ident(name) => {
                if let Some(v) = self.locals.get(name) {
                    return Ok(v.clone());
                }
                if name == "ctx" {
                    let mut m = Map::new();
                    m.insert("_source".into(), self.doc.clone());
                    if let Some(obj) = self.doc.as_object() {
                        for (k, v) in obj {
                            m.entry(k.clone()).or_insert_with(|| v.clone());
                        }
                    }
                    return Ok(Value::Object(m));
                }
                if name == "params" {
                    return Ok(Value::Object(self.params.clone()));
                }
                if name == "doc" {
                    return Ok(self.doc.clone());
                }
                if let Some(v) = self.params.get(name) {
                    return Ok(v.clone());
                }
                if let Some(v) = get_dotted(self.doc, name) {
                    return Ok(v.clone());
                }
                Ok(Value::Null)
            }
            Expr::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for it in items {
                    out.push(self.eval(it)?);
                }
                Ok(Value::Array(out))
            }
            Expr::MapLit(pairs) => {
                let mut m = Map::new();
                for (k, v) in pairs {
                    let ks = val_to_str(&self.eval(k)?);
                    let vv = self.eval(v)?;
                    m.insert(ks, vv);
                }
                Ok(Value::Object(m))
            }
            Expr::Unary { op, expr } => {
                let v = self.eval(expr)?;
                match op {
                    UnOp::Neg => Ok(num_to_json(-val_as_f64(&v).unwrap_or(0.0))),
                    UnOp::Not => Ok(Value::Bool(!val_is_truthy(&v))),
                }
            }
            Expr::Binary { op, left, right } => {
                // Short-circuit boolean operators
                if matches!(op, BinOp::And) {
                    let l = self.eval(left)?;
                    if !val_is_truthy(&l) {
                        return Ok(Value::Bool(false));
                    }
                    let r = self.eval(right)?;
                    return Ok(Value::Bool(val_is_truthy(&r)));
                }
                if matches!(op, BinOp::Or) {
                    let l = self.eval(left)?;
                    if val_is_truthy(&l) {
                        return Ok(Value::Bool(true));
                    }
                    let r = self.eval(right)?;
                    return Ok(Value::Bool(val_is_truthy(&r)));
                }
                let l = self.eval(left)?;
                let r = self.eval(right)?;
                Ok(match op {
                    BinOp::Add => {
                        if l.is_string() || r.is_string() {
                            Value::String(format!("{}{}", val_to_str(&l), val_to_str(&r)))
                        } else {
                            num_to_json(val_as_f64(&l).unwrap_or(0.0) + val_as_f64(&r).unwrap_or(0.0))
                        }
                    }
                    BinOp::Sub => num_to_json(
                        val_as_f64(&l).unwrap_or(0.0) - val_as_f64(&r).unwrap_or(0.0),
                    ),
                    BinOp::Mul => num_to_json(
                        val_as_f64(&l).unwrap_or(0.0) * val_as_f64(&r).unwrap_or(0.0),
                    ),
                    BinOp::Div => {
                        let rv = val_as_f64(&r).unwrap_or(0.0);
                        num_to_json(if rv.abs() < 1e-12 {
                            0.0
                        } else {
                            val_as_f64(&l).unwrap_or(0.0) / rv
                        })
                    }
                    BinOp::Mod => {
                        let rv = val_as_f64(&r).unwrap_or(0.0);
                        num_to_json(if rv.abs() < 1e-12 {
                            0.0
                        } else {
                            val_as_f64(&l).unwrap_or(0.0) % rv
                        })
                    }
                    BinOp::Eq => Value::Bool(values_equal(&l, &r)),
                    BinOp::Ne => Value::Bool(!values_equal(&l, &r)),
                    BinOp::Lt => Value::Bool(compare_values(&l, &r) < 0),
                    BinOp::Le => Value::Bool(compare_values(&l, &r) <= 0),
                    BinOp::Gt => Value::Bool(compare_values(&l, &r) > 0),
                    BinOp::Ge => Value::Bool(compare_values(&l, &r) >= 0),
                    BinOp::Regex => {
                        let text = val_to_str(&l);
                        let pat = val_to_str(&r);
                        Value::Bool(
                            Regex::new(&pat)
                                .map(|re| re.is_match(&text))
                                .unwrap_or(false),
                        )
                    }
                    BinOp::And | BinOp::Or => unreachable!(),
                })
            }
            Expr::Ternary {
                cond,
                then_e,
                else_e,
            } => {
                if val_is_truthy(&self.eval(cond)?) {
                    self.eval(then_e)
                } else {
                    self.eval(else_e)
                }
            }
            Expr::Assign { target, op, value } => {
                let rhs = self.eval(value)?;
                self.assign_target(target, *op, rhs)
            }
            Expr::PostIncDec { target, delta } => {
                let cur = self.eval(target)?;
                let cur_n = val_as_f64(&cur).unwrap_or(0.0);
                self.assign_target(target, AssignOp::Set, num_to_json(cur_n + *delta))?;
                Ok(cur)
            }
            Expr::Member { object, field } => {
                // Handle `doc['x'].value` or `doc['x'].empty`
                if field == "value" {
                    return self.eval(object);
                }
                if field == "empty" {
                    let v = self.eval(object)?;
                    return Ok(Value::Bool(val_is_empty(&v)));
                }
                if field == "length" {
                    let v = self.eval(object)?;
                    return Ok(json!(val_len(&v)));
                }
                if let Expr::Ident(root) = object.as_ref() {
                    if root == "params" {
                        return Ok(self.params.get(field).cloned().unwrap_or(Value::Null));
                    }
                    if root == "ctx" && field == "op" {
                        let s = match self.op {
                            ScriptOp::Index => "index",
                            ScriptOp::Noop => "noop",
                            ScriptOp::Delete => "delete",
                        };
                        return Ok(Value::String(s.to_string()));
                    }
                    if root == "ctx" && field == "_source" {
                        return Ok(self.doc.clone());
                    }
                }
                let obj_val = self.eval(object)?;
                Ok(obj_val.get(field).cloned().unwrap_or(Value::Null))
            }
            Expr::Index { object, index } => {
                let idx_val = self.eval(index)?;
                if let Expr::Ident(root) = object.as_ref() {
                    if root == "doc" {
                        let key = val_to_str(&idx_val);
                        return Ok(get_dotted(self.doc, &key).cloned().unwrap_or(Value::Null));
                    }
                    if root == "params" {
                        let key = val_to_str(&idx_val);
                        return Ok(self.params.get(&key).cloned().unwrap_or(Value::Null));
                    }
                    if root == "ctx" {
                        let key = val_to_str(&idx_val);
                        if key == "_source" {
                            return Ok(self.doc.clone());
                        }
                        return Ok(get_dotted(self.doc, &key).cloned().unwrap_or(Value::Null));
                    }
                }
                let obj_val = self.eval(object)?;
                match obj_val {
                    Value::Array(arr) => {
                        let i = val_as_f64(&idx_val).unwrap_or(-1.0) as isize;
                        if i >= 0 && (i as usize) < arr.len() {
                            Ok(arr[i as usize].clone())
                        } else {
                            Ok(Value::Null)
                        }
                    }
                    Value::Object(map) => {
                        let key = val_to_str(&idx_val);
                        Ok(map.get(&key).cloned().unwrap_or(Value::Null))
                    }
                    _ => Ok(Value::Null),
                }
            }
            Expr::Call { callee, args } => {
                let mut eval_args = Vec::with_capacity(args.len());
                for a in args {
                    eval_args.push(self.eval(a)?);
                }
                self.eval_call(callee, eval_args)
            }
        }
    }

    fn eval_call(&mut self, callee: &Expr, args: Vec<Value>) -> Result<Value> {
        let Expr::Member { object, field } = callee else {
            return Err(RsError::ParsingException(
                "only method calls are supported in Painless scripts".into(),
            ));
        };

        // Static namespaces: Math.*, Integer.*, Long.*, Double.*, String.*
        if let Expr::Ident(ns) = object.as_ref() {
            match ns.as_str() {
                "Math" => return eval_math_method(field, &args),
                "Integer" | "Long" => {
                    if field == "parseInt" || field == "parseLong" {
                        let s = args.first().map(val_to_str).unwrap_or_default();
                        return Ok(json!(s.trim().parse::<i64>().unwrap_or(0)));
                    }
                }
                "Double" | "Float" => {
                    if field == "parseDouble" || field == "parseFloat" {
                        let s = args.first().map(val_to_str).unwrap_or_default();
                        return Ok(json!(s.trim().parse::<f64>().unwrap_or(0.0)));
                    }
                }
                "String" => {
                    if field == "valueOf" {
                        return Ok(Value::String(
                            args.first().map(val_to_str).unwrap_or_default(),
                        ));
                    }
                }
                _ => {}
            }
        }

        // Mutating calls on ctx._source / local variables: .add(v), .remove(k), .put(k, v)
        if matches!(field.as_str(), "add" | "remove" | "put") {
            if let Some(res) = self.try_mutating_method(object, field, &args)? {
                return Ok(res);
            }
        }

        // Read-only methods on evaluated receiver
        let recv = self.eval(object)?;
        match field.as_str() {
            "length" | "size" => Ok(json!(val_len(&recv))),
            "isEmpty" => Ok(Value::Bool(val_is_empty(&recv))),
            "toLowerCase" => Ok(Value::String(val_to_str(&recv).to_lowercase())),
            "toUpperCase" => Ok(Value::String(val_to_str(&recv).to_uppercase())),
            "trim" => Ok(Value::String(val_to_str(&recv).trim().to_string())),
            "contains" => {
                let needle = args.first().cloned().unwrap_or(Value::Null);
                match recv {
                    Value::String(s) => Ok(Value::Bool(s.contains(&val_to_str(&needle)))),
                    Value::Array(arr) => Ok(Value::Bool(
                        arr.iter().any(|item| values_equal(item, &needle)),
                    )),
                    _ => Ok(Value::Bool(false)),
                }
            }
            "containsKey" => {
                let k = args.first().map(val_to_str).unwrap_or_default();
                Ok(Value::Bool(
                    recv.as_object().map(|m| m.contains_key(&k)).unwrap_or(false),
                ))
            }
            "startsWith" => {
                let p = args.first().map(val_to_str).unwrap_or_default();
                Ok(Value::Bool(val_to_str(&recv).starts_with(&p)))
            }
            "endsWith" => {
                let p = args.first().map(val_to_str).unwrap_or_default();
                Ok(Value::Bool(val_to_str(&recv).ends_with(&p)))
            }
            "indexOf" => {
                let p = args.first().map(val_to_str).unwrap_or_default();
                let s = val_to_str(&recv);
                let idx = s.find(&p).map(|b| s[..b].chars().count() as i64).unwrap_or(-1);
                Ok(json!(idx))
            }
            "substring" => {
                let chars: Vec<char> = val_to_str(&recv).chars().collect();
                let start = args.first().and_then(val_as_f64).unwrap_or(0.0).max(0.0) as usize;
                let end = args
                    .get(1)
                    .and_then(val_as_f64)
                    .map(|n| (n.max(0.0) as usize).min(chars.len()))
                    .unwrap_or(chars.len());
                if start >= end || start >= chars.len() {
                    Ok(Value::String(String::new()))
                } else {
                    Ok(Value::String(chars[start..end].iter().collect()))
                }
            }
            "replace" => {
                let from = args.first().map(val_to_str).unwrap_or_default();
                let to = args.get(1).map(val_to_str).unwrap_or_default();
                Ok(Value::String(val_to_str(&recv).replace(&from, &to)))
            }
            "replaceAll" => {
                let pat = args.first().map(val_to_str).unwrap_or_default();
                let to = args.get(1).map(val_to_str).unwrap_or_default();
                let s = val_to_str(&recv);
                if let Ok(re) = Regex::new(&pat) {
                    Ok(Value::String(re.replace_all(&s, to.as_str()).to_string()))
                } else {
                    Ok(Value::String(s))
                }
            }
            "split" | "splitOnToken" => {
                let sep = args.first().map(val_to_str).unwrap_or_default();
                let s = val_to_str(&recv);
                let parts: Vec<Value> = if field == "splitOnToken" {
                    s.split(&sep).map(|p| Value::String(p.to_string())).collect()
                } else if let Ok(re) = Regex::new(&sep) {
                    re.split(&s).map(|p| Value::String(p.to_string())).collect()
                } else {
                    s.split(&sep).map(|p| Value::String(p.to_string())).collect()
                };
                Ok(Value::Array(parts))
            }
            "get" => {
                let k = args.first().cloned().unwrap_or(Value::Null);
                match recv {
                    Value::Array(arr) => {
                        let i = val_as_f64(&k).unwrap_or(-1.0) as isize;
                        Ok(if i >= 0 && (i as usize) < arr.len() {
                            arr[i as usize].clone()
                        } else {
                            Value::Null
                        })
                    }
                    Value::Object(m) => Ok(m.get(&val_to_str(&k)).cloned().unwrap_or(Value::Null)),
                    _ => Ok(Value::Null),
                }
            }
            "toString" => Ok(Value::String(val_to_str(&recv))),
            other => Err(RsError::ParsingException(format!(
                "unsupported method [{other}] in script"
            ))),
        }
    }

    fn try_mutating_method(
        &mut self,
        target: &Expr,
        method: &str,
        args: &[Value],
    ) -> Result<Option<Value>> {
        // Resolve mutable pointer into `self.doc` or `self.locals`
        if let Some(doc_path) = self.extract_doc_path(target)? {
            let slot = if doc_path.is_empty() {
                &mut *self.doc
            } else {
                get_or_create_dotted_mut(self.doc, &doc_path)
            };
            return Ok(Some(apply_mut_method(slot, method, args)));
        }
        if let Expr::Ident(var) = target {
            if let Some(slot) = self.locals.get_mut(var) {
                return Ok(Some(apply_mut_method(slot, method, args)));
            }
        }
        Ok(None)
    }

    fn assign_target(&mut self, target: &Expr, op: AssignOp, rhs: Value) -> Result<Value> {
        // Special handling: `ctx.op = 'noop' | 'delete' | 'index'`
        if let Expr::Member { object, field } = target {
            if matches!(object.as_ref(), Expr::Ident(r) if r == "ctx") && field == "op" {
                let s = val_to_str(&rhs).to_lowercase();
                self.op = match s.as_str() {
                    "noop" | "none" => ScriptOp::Noop,
                    "delete" => ScriptOp::Delete,
                    _ => ScriptOp::Index,
                };
                return Ok(Value::String(s));
            }
        }

        if let Some(doc_path) = self.extract_doc_path(target)? {
            let slot = get_or_create_dotted_mut(self.doc, &doc_path);
            let next = compute_assign(slot, op, rhs);
            *slot = next.clone();
            return Ok(next);
        }

        if let Expr::Ident(name) = target {
            let entry = self.locals.entry(name.clone()).or_insert(Value::Null);
            let next = compute_assign(entry, op, rhs);
            *entry = next.clone();
            return Ok(next);
        }

        Err(RsError::ParsingException(
            "invalid assignment target in script".into(),
        ))
    }

    /// Extracts dotted path relative to `_source` if `expr` references `ctx._source.*` or `ctx.*`.
    fn extract_doc_path(&mut self, expr: &Expr) -> Result<Option<String>> {
        let mut parts = Vec::new();
        let mut cur = expr;
        loop {
            match cur {
                Expr::Member { object, field } => {
                    parts.push(field.clone());
                    cur = object;
                }
                Expr::Index { object, index } => {
                    let k = val_to_str(&self.eval(index)?);
                    parts.push(k);
                    cur = object;
                }
                Expr::Ident(root) => {
                    if root == "ctx" {
                        parts.reverse();
                        if parts.first().map(|s| s.as_str()) == Some("_source") {
                            parts.remove(0);
                        }
                        return Ok(Some(parts.join(".")));
                    }
                    return Ok(None);
                }
                _ => return Ok(None),
            }
        }
    }
}

fn apply_mut_method(slot: &mut Value, method: &str, args: &[Value]) -> Value {
    match method {
        "add" => {
            let val = args.first().cloned().unwrap_or(Value::Null);
            match slot {
                Value::Array(arr) => arr.push(val),
                Value::Null => *slot = Value::Array(vec![val]),
                other => {
                    let prev = other.clone();
                    *other = Value::Array(vec![prev, val]);
                }
            }
            Value::Bool(true)
        }
        "remove" => {
            let key = args.first().cloned().unwrap_or(Value::Null);
            match slot {
                Value::Object(map) => map.remove(&val_to_str(&key)).unwrap_or(Value::Null),
                Value::Array(arr) => {
                    if let Some(i) = key.as_u64() {
                        if (i as usize) < arr.len() {
                            return arr.remove(i as usize);
                        }
                    } else if let Some(pos) = arr.iter().position(|x| values_equal(x, &key)) {
                        return arr.remove(pos);
                    }
                    Value::Null
                }
                _ => Value::Null,
            }
        }
        "put" => {
            let k = args.first().map(val_to_str).unwrap_or_default();
            let v = args.get(1).cloned().unwrap_or(Value::Null);
            if !slot.is_object() {
                *slot = Value::Object(Map::new());
            }
            slot.as_object_mut()
                .unwrap()
                .insert(k, v)
                .unwrap_or(Value::Null)
        }
        _ => Value::Null,
    }
}

fn compute_assign(cur: &Value, op: AssignOp, rhs: Value) -> Value {
    match op {
        AssignOp::Set => rhs,
        AssignOp::Add => {
            if cur.is_string() || rhs.is_string() {
                Value::String(format!("{}{}", val_to_str(cur), val_to_str(&rhs)))
            } else {
                num_to_json(val_as_f64(cur).unwrap_or(0.0) + val_as_f64(&rhs).unwrap_or(0.0))
            }
        }
        AssignOp::Sub => num_to_json(val_as_f64(cur).unwrap_or(0.0) - val_as_f64(&rhs).unwrap_or(0.0)),
        AssignOp::Mul => num_to_json(val_as_f64(cur).unwrap_or(0.0) * val_as_f64(&rhs).unwrap_or(0.0)),
        AssignOp::Div => {
            let rv = val_as_f64(&rhs).unwrap_or(0.0);
            num_to_json(if rv.abs() < 1e-12 {
                0.0
            } else {
                val_as_f64(cur).unwrap_or(0.0) / rv
            })
        }
        AssignOp::Mod => {
            let rv = val_as_f64(&rhs).unwrap_or(0.0);
            num_to_json(if rv.abs() < 1e-12 {
                0.0
            } else {
                val_as_f64(cur).unwrap_or(0.0) % rv
            })
        }
    }
}

fn eval_math_method(name: &str, args: &[Value]) -> Result<Value> {
    let a = args.first().and_then(val_as_f64).unwrap_or(0.0);
    let b = args.get(1).and_then(val_as_f64).unwrap_or(0.0);
    let res = match name {
        "abs" => a.abs(),
        "max" => a.max(b),
        "min" => a.min(b),
        "round" => a.round(),
        "floor" => a.floor(),
        "ceil" => a.ceil(),
        "sqrt" => a.max(0.0).sqrt(),
        "pow" => a.powf(b),
        "log" => a.max(1e-18).ln(),
        "log10" => a.max(1e-18).log10(),
        "exp" => a.exp(),
        other => {
            return Err(RsError::ParsingException(format!(
                "unsupported Math.{other} in script"
            )));
        }
    };
    Ok(num_to_json(res))
}

fn num_to_json(n: f64) -> Value {
    if !n.is_finite() {
        return json!(0);
    }
    if (n - n.round()).abs() < 1e-9 && n.abs() < (i64::MAX as f64) * 0.5 {
        json!(n.round() as i64)
    } else {
        json!(n)
    }
}

fn val_as_f64(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => s.trim().parse::<f64>().ok(),
        Value::Bool(b) => Some(if *b { 1.0 } else { 0.0 }),
        _ => None,
    }
}

fn val_to_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Number(n) => n.to_string(),
        Value::Bool(b) => b.to_string(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

fn val_is_truthy(v: &Value) -> bool {
    match v {
        Value::Bool(b) => *b,
        Value::Null => false,
        Value::Number(n) => n.as_f64().unwrap_or(0.0) != 0.0,
        Value::String(s) => !s.is_empty(),
        Value::Array(a) => !a.is_empty(),
        Value::Object(m) => !m.is_empty(),
    }
}

fn val_is_empty(v: &Value) -> bool {
    match v {
        Value::Null => true,
        Value::String(s) => s.is_empty(),
        Value::Array(a) => a.is_empty(),
        Value::Object(m) => m.is_empty(),
        _ => false,
    }
}

fn val_len(v: &Value) -> usize {
    match v {
        Value::String(s) => s.chars().count(),
        Value::Array(a) => a.len(),
        Value::Object(m) => m.len(),
        Value::Null => 0,
        _ => 1,
    }
}

fn values_equal(a: &Value, b: &Value) -> bool {
    if a == b {
        return true;
    }
    if let (Some(na), Some(nb)) = (val_as_f64(a), val_as_f64(b)) {
        if a.is_number() && b.is_number() {
            return (na - nb).abs() < 1e-9;
        }
    }
    false
}

fn compare_values(a: &Value, b: &Value) -> i32 {
    if let (Some(na), Some(nb)) = (val_as_f64(a), val_as_f64(b)) {
        if a.is_number() || b.is_number() {
            return na
                .partial_cmp(&nb)
                .map(|o| match o {
                    std::cmp::Ordering::Less => -1,
                    std::cmp::Ordering::Equal => 0,
                    std::cmp::Ordering::Greater => 1,
                })
                .unwrap_or(0);
        }
    }
    match val_to_str(a).cmp(&val_to_str(b)) {
        std::cmp::Ordering::Less => -1,
        std::cmp::Ordering::Equal => 0,
        std::cmp::Ordering::Greater => 1,
    }
}

pub fn get_dotted<'a>(val: &'a Value, path: &str) -> Option<&'a Value> {
    let mut cur = val;
    for p in path.split('.') {
        cur = cur.get(p)?;
    }
    Some(cur)
}

pub fn get_or_create_dotted_mut<'a>(val: &'a mut Value, path: &str) -> &'a mut Value {
    let mut cur = val;
    for p in path.split('.') {
        if !cur.is_object() {
            *cur = Value::Object(Map::new());
        }
        cur = cur
            .as_object_mut()
            .unwrap()
            .entry(p.to_string())
            .or_insert(Value::Null);
    }
    cur
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_painless_subset_doc_mutation_and_eval() {
        let mut doc = json!({"price": 100, "count": 2, "tags": ["rust"]});
        let script = ScriptSpec::from_es_json(&json!({
            "source": "ctx._source.count += params.inc; ctx._source.tags.add(params.tag); ctx._source.total = ctx._source.price * ctx._source.count",
            "params": { "inc": 3, "tag": "fast" }
        }))
        .unwrap();
        execute_doc_script(&mut doc, &script).unwrap();
        assert_eq!(doc["count"], 5);
        assert_eq!(doc["total"], 500);
        assert_eq!(doc["tags"], json!(["rust", "fast"]));

        let mut p = Map::new();
        p.insert("rate".into(), json!(0.85));
        let discounted = eval_numeric_expr("doc['price'].value * params.rate + 5", &doc, &p).unwrap();
        assert!((discounted - 90.0).abs() < 1e-6);
        assert!(eval_bool_expr("params.rate < 1 && doc['count'].value >= 5", &doc, &p).unwrap());
    }

    #[test]
    fn test_painless_control_flow_loops_strings_math_and_ctx_op() {
        let mut doc = json!({
            "title": "  RustSearch Engine  ",
            "items": [10, 20, 30],
            "active": true
        });
        let script = ScriptSpec::from_es_json(&json!({
            "source": r#"
                def sum = 0;
                for (def x : ctx._source.items) {
                    sum += x;
                }
                if (sum >= 50 && ctx._source.title.trim().toLowerCase().contains('rustsearch')) {
                    ctx._source.tier = 'gold';
                    ctx._source.score = Math.round(Math.sqrt(sum) * 10);
                } else {
                    ctx.op = 'noop';
                }
            "#
        }))
        .unwrap();
        let out = execute_doc_script_with_op(&mut doc, &script).unwrap();
        assert_eq!(out.op, ScriptOp::Index);
        assert_eq!(doc["tier"], "gold");
        assert_eq!(doc["score"], 77);

        let del_script = ScriptSpec::from_es_json(&json!({
            "source": "if (ctx._source.tier == 'gold') { ctx.op = 'delete'; }"
        }))
        .unwrap();
        let out2 = execute_doc_script_with_op(&mut doc, &del_script).unwrap();
        assert_eq!(out2.op, ScriptOp::Delete);
    }
}
