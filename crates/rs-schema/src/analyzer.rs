use jieba_rs::Jieba;
use std::sync::OnceLock;
use unicode_segmentation::UnicodeSegmentation;

static JIEBA: OnceLock<Jieba> = OnceLock::new();

fn jieba() -> &'static Jieba {
    JIEBA.get_or_init(Jieba::new)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Token {
    pub text: String,
    pub position: u32,
    pub start_offset: usize,
    pub end_offset: usize,
}

/// Built-in analyzer registry supporting standard ES analyzers and zero-plugin Chinese analyzers
/// (`ik_smart`, `ik_max_word`, `smartcn`, `chinese`).
#[derive(Debug, Default, Clone)]
pub struct AnalyzerRegistry;

impl AnalyzerRegistry {
    pub fn analyze(analyzer_name: &str, text: &str) -> Vec<Token> {
        match analyzer_name {
            "keyword" => analyze_keyword(text),
            "whitespace" => analyze_whitespace(text),
            "simple" => analyze_simple(text),
            "ik_smart" | "smartcn" => analyze_chinese(text, false),
            "ik_max_word" | "chinese" => analyze_chinese(text, true),
            "ngram" => analyze_ngram(text, 2, 4, false),
            "edge_ngram" => analyze_ngram(text, 1, 10, true),
            // "standard", "english", or fallback
            _ => analyze_standard(text),
        }
    }
}

fn analyze_keyword(text: &str) -> Vec<Token> {
    if text.is_empty() {
        return Vec::new();
    }
    vec![Token {
        text: text.to_string(),
        position: 0,
        start_offset: 0,
        end_offset: text.len(),
    }]
}

fn analyze_whitespace(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut pos = 0u32;
    let mut in_word = false;
    let mut start = 0usize;

    for (idx, ch) in text.char_indices() {
        if ch.is_whitespace() {
            if in_word {
                tokens.push(Token {
                    text: text[start..idx].to_string(),
                    position: pos,
                    start_offset: start,
                    end_offset: idx,
                });
                pos += 1;
                in_word = false;
            }
        } else if !in_word {
            start = idx;
            in_word = true;
        }
    }
    if in_word {
        tokens.push(Token {
            text: text[start..].to_string(),
            position: pos,
            start_offset: start,
            end_offset: text.len(),
        });
    }
    tokens
}

fn analyze_simple(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut pos = 0u32;
    let mut start = None;

    for (idx, ch) in text.char_indices() {
        if ch.is_alphabetic() {
            if start.is_none() {
                start = Some(idx);
            }
        } else if let Some(s) = start.take() {
            tokens.push(Token {
                text: text[s..idx].to_lowercase(),
                position: pos,
                start_offset: s,
                end_offset: idx,
            });
            pos += 1;
        }
    }
    if let Some(s) = start {
        tokens.push(Token {
            text: text[s..].to_lowercase(),
            position: pos,
            start_offset: s,
            end_offset: text.len(),
        });
    }
    tokens
}

/// Standard analyzer aligned with ES UAX#29: splits alphanumeric words, splits CJK by char, lowercases.
fn analyze_standard(text: &str) -> Vec<Token> {
    let mut tokens = Vec::new();
    let mut pos = 0u32;
    for (byte_offset, word) in text.split_word_bound_indices() {
        if word.chars().all(|c| !c.is_alphanumeric()) {
            continue;
        }
        tokens.push(Token {
            text: word.to_lowercase(),
            position: pos,
            start_offset: byte_offset,
            end_offset: byte_offset + word.len(),
        });
        pos += 1;
    }
    tokens
}

/// Built-in Chinese analyzer powered by jieba-rs, dropping punctuation and lowercasing ASCII tokens.
fn analyze_chinese(text: &str, search_mode: bool) -> Vec<Token> {
    let j = jieba();
    let raw_tokens = if search_mode {
        j.tokenize(text, jieba_rs::TokenizeMode::Search, false)
    } else {
        j.tokenize(text, jieba_rs::TokenizeMode::Default, false)
    };

    // Map char indices to byte offsets once for accurate highlight offsets.
    let char_to_byte: Vec<usize> = text
        .char_indices()
        .map(|(b, _)| b)
        .chain(std::iter::once(text.len()))
        .collect();

    let mut tokens = Vec::with_capacity(raw_tokens.len());
    let mut pos = 0u32;
    for t in raw_tokens {
        if t.word.chars().all(|c| !c.is_alphanumeric()) {
            continue;
        }
        let start_offset = char_to_byte.get(t.start).copied().unwrap_or(0);
        let end_offset = char_to_byte.get(t.end).copied().unwrap_or(text.len());
        tokens.push(Token {
            text: t.word.to_lowercase(),
            position: pos,
            start_offset,
            end_offset,
        });
        pos += 1;
    }
    tokens
}

fn analyze_ngram(text: &str, min_gram: usize, max_gram: usize, edge_only: bool) -> Vec<Token> {
    let base_tokens = analyze_standard(text);
    let mut out = Vec::new();
    let mut pos = 0u32;

    for tok in base_tokens {
        let chars: Vec<(usize, char)> = tok.text.char_indices().collect();
        let len = chars.len();
        if len < min_gram {
            out.push(Token {
                text: tok.text,
                position: pos,
                start_offset: tok.start_offset,
                end_offset: tok.end_offset,
            });
            pos += 1;
            continue;
        }
        let start_limit = if edge_only { 1 } else { len };
        for start_i in 0..start_limit {
            for gram_len in min_gram..=max_gram {
                let end_i = start_i + gram_len;
                if end_i > len {
                    break;
                }
                let b_start = chars[start_i].0;
                let b_end = if end_i == len {
                    tok.text.len()
                } else {
                    chars[end_i].0
                };
                out.push(Token {
                    text: tok.text[b_start..b_end].to_string(),
                    position: pos,
                    start_offset: tok.start_offset + b_start,
                    end_offset: tok.start_offset + b_end,
                });
                pos += 1;
            }
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_standard_analyzer() {
        let toks = AnalyzerRegistry::analyze("standard", "RustSearch 8.15 Engine!");
        let words: Vec<&str> = toks.iter().map(|t| t.text.as_str()).collect();
        assert_eq!(words, vec!["rustsearch", "8.15", "engine"]);
    }

    #[test]
    fn test_chinese_ik_compat_analyzer() {
        let toks = AnalyzerRegistry::analyze("ik_max_word", "高性能分布式搜索引擎RustSearch");
        let words: Vec<&str> = toks.iter().map(|t| t.text.as_str()).collect();
        assert!(words.contains(&"分布式"));
        assert!(words.contains(&"搜索引擎"));
        assert!(words.contains(&"rustsearch"));
    }
}
