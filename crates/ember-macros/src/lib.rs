//! Attribute macros for ember.
//!
//! Written without `syn` or `quote`. Parsing `async fn` is a handful of tokens,
//! and a proc-macro crate with zero dependencies compiles in a fraction of a
//! second — which matters because every user of the `macros` feature pays that
//! cost on their first build.
//!
//! # What the macros do
//!
//! `#[ember::main]` turns
//!
//! ```ignore
//! #[ember::main]
//! async fn main() -> std::io::Result<()> { /* body */ }
//! ```
//!
//! into
//!
//! ```ignore
//! fn main() -> std::io::Result<()> {
//!     let rt = ::ember::Runtime::new().expect("...");
//!     rt.block_on(__ember_main())
//! }
//! async fn __ember_main() -> std::io::Result<()> { /* body */ }
//! ```
//!
//! The async function is *renamed*, not inlined, so panics in the body report a
//! sensible function name and the generated wrapper stays trivially small.
//!
//! `#[ember::test]` applies the same transformation and additionally emits
//! `#[test]`, so `cargo test` picks it up.
//!
//! # Limitations
//!
//! * No generic parameters, no `where` clauses, no `self` receivers. Those are
//!   meaningless for an entry point, and supporting them would need a real
//!   parser.
//! * The transform is purely syntactic: it does not validate that the function
//!   is `async`. Applying it to a sync `fn` produces a confusing type error
//!   rather than a nice diagnostic.

use proc_macro::{Delimiter, Group, Ident, TokenStream, TokenTree};

/// Marks an `async fn main` as the runtime entry point.
#[proc_macro_attribute]
pub fn main(_attr: TokenStream, item: TokenStream) -> TokenStream {
    expand(item, Kind::Main)
}

/// Marks an `async fn` as a test that runs on a fresh runtime.
#[proc_macro_attribute]
pub fn test(_attr: TokenStream, item: TokenStream) -> TokenStream {
    expand(item, Kind::Test)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Kind {
    Main,
    Test,
}

/// A parsed `async fn`: enough of the signature to rebuild it.
struct AsyncFn {
    /// Visibility, attributes and `fn` keyword, with `async`/`pub` removed.
    prefix: Vec<TokenTree>,
    /// The original function name.
    name: Ident,
    /// The parameter list, e.g. `()`.
    params: Group,
    /// The return type, including the `->`. Empty for `()` returns.
    return_type: Vec<TokenTree>,
    /// The body.
    body: Group,
}

fn expand(item: TokenStream, kind: Kind) -> TokenStream {
    let parsed = match parse(item) {
        Ok(parsed) => parsed,
        Err(err) => return err,
    };
    match kind {
        Kind::Main => emit_main(&parsed),
        Kind::Test => emit_test(&parsed),
    }
}

fn parse(item: TokenStream) -> Result<AsyncFn, TokenStream> {
    let tokens: Vec<TokenTree> = item.into_iter().collect();

    let Some(body_index) = tokens.iter().position(
        |token| matches!(token, TokenTree::Group(group) if group.delimiter() == Delimiter::Brace),
    ) else {
        return Err(compile_error(
            "ember: expected a function with a body",
        ));
    };
    let TokenTree::Group(body) = tokens[body_index].clone() else {
        unreachable!("checked by position()");
    };

    let header = &tokens[..body_index];

    // Locate `fn`, then take the identifier immediately after it as the name.
    let Some(fn_index) = header.iter().position(
        |token| matches!(token, TokenTree::Ident(ident) if ident.to_string() == "fn"),
    ) else {
        return Err(compile_error(
            "ember: this attribute can only be applied to a function",
        ));
    };
    let Some(TokenTree::Ident(name)) = header.get(fn_index + 1) else {
        return Err(compile_error("ember: missing function name"));
    };

    // Everything before `fn`, minus `pub`. Attributes are preserved so
    // `#[cfg]`, `#[allow]` and friends keep working. `async` is kept: the inner
    // function must stay async.
    let prefix: Vec<TokenTree> = header[..=fn_index]
        .iter()
        .filter(|token| {
            !matches!(token, TokenTree::Ident(ident) if ident.to_string() == "pub")
        })
        .cloned()
        .collect();

    // The parameter group is the first parenthesised group after the name.
    let Some(params_index) = header[fn_index + 2..]
        .iter()
        .position(|token| matches!(token, TokenTree::Group(group) if group.delimiter() == Delimiter::Parenthesis))
        .map(|offset| offset + fn_index + 2)
    else {
        return Err(compile_error("ember: missing parameter list"));
    };
    let TokenTree::Group(params) = header[params_index].clone() else {
        unreachable!("checked by position()");
    };

    // Anything after the parameter list is the return type.
    let return_type: Vec<TokenTree> = header[params_index + 1..].to_vec();

    Ok(AsyncFn {
        prefix,
        name: name.clone(),
        params,
        return_type,
        body,
    })
}

fn emit_main(parsed: &AsyncFn) -> TokenStream {
    let inner_name = Ident::new("__ember_main", parsed.name.span());

    // The async body keeps its signature, under a private name.
    let mut inner = TokenStream::new();
    inner.extend(parsed.prefix.iter().cloned());
    inner.extend(std::iter::once(TokenTree::Ident(inner_name.clone())));
    inner.extend(std::iter::once(TokenTree::Group(parsed.params.clone())));
    inner.extend(parsed.return_type.iter().cloned());
    inner.extend(std::iter::once(TokenTree::Group(parsed.body.clone())));

    let wrapper = wrapper_tokens(parsed, &inner_name, /* test = */ false);
    let mut out = TokenStream::new();
    out.extend(inner);
    out.extend(wrapper);
    out
}

fn emit_test(parsed: &AsyncFn) -> TokenStream {
    let inner_name = Ident::new(
        &format!("__ember_{}_impl", parsed.name),
        parsed.name.span(),
    );

    let mut inner = TokenStream::new();
    inner.extend(parsed.prefix.iter().cloned());
    inner.extend(std::iter::once(TokenTree::Ident(inner_name.clone())));
    inner.extend(std::iter::once(TokenTree::Group(parsed.params.clone())));
    inner.extend(parsed.return_type.iter().cloned());
    inner.extend(std::iter::once(TokenTree::Group(parsed.body.clone())));

    let wrapper = wrapper_tokens(parsed, &inner_name, /* test = */ true);
    let mut out = TokenStream::new();
    out.extend(inner);
    out.extend(wrapper);
    out
}

/// Builds the synchronous `fn main` / `#[test] fn` wrapper.
///
/// The wrapper is assembled as a single source string and parsed once. Parsing
/// pieces separately cannot work: `proc_macro` rejects an unbalanced `"{"` with
/// a `LexError` before it reaches the parser.
fn wrapper_tokens(parsed: &AsyncFn, inner_name: &Ident, test: bool) -> TokenStream {
    // Preserve attributes that were above `fn` (e.g. `#[allow(...)]`), but drop
    // the ones that only make sense on the async body. In practice the prefix
    // here only ever contains outer attributes.
    let test_attr = if test { "#[test]\n" } else { "" };
    let name = parsed.name.to_string();
    let inner = inner_name.to_string();
    let params = parsed.params.to_string();

    // Return type: token-joined without spaces (`->std::io::Result<()>`), or
    // empty. Joining with spaces would split `->` into `-` and `>`.
    let return_type = parsed
        .return_type
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .concat();

    let source = format!(
        "{test_attr}\
         fn {name}{params} {return_type} {{\n\
             let __ember_rt = ::ember::Runtime::new()\n\
                 .expect(\"failed to start the ember runtime\");\n\
             __ember_rt.block_on({inner}())\n\
         }}\n"
    );

    match source.parse::<TokenStream>() {
        Ok(tokens) => tokens,
        Err(err) => compile_error(&format!("ember: could not generate wrapper: {err}")),
    }
}

fn compile_error(message: &str) -> TokenStream {
    format!("compile_error!({message:?});")
        .parse()
        .expect("static token stream")
}
