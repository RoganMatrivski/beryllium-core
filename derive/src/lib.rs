use proc_macro::TokenStream;
use quote::quote;
use syn::{
    GenericArgument, ImplItem, ImplItemFn, ItemImpl, PathArguments, ReturnType, Type,
    parse_macro_input,
};

/// Apply to an `impl` block. Any method whose declared return type is
/// **literally written as** `Result<T, DebugAppError>` gets its body rewritten
/// to run as `eyre::Result<T>` internally (so the body keeps using eyre's
/// ergonomic `?` against any `impl Into<eyre::Report>` error) and convert
/// to `DebugAppError` once at the end, automatically.
///
/// IMPORTANT: unlike earlier versions of this macro, the method's
/// *signature* is left completely untouched — it must already say
/// `Result<T, DebugAppError>` in source, spelled out in full. BoltFFI's
/// `#[export]`/`#[data]`/`#[error]` attributes trigger a crate-wide source
/// scan (`boltffi_bindgen::scan`) that re-parses your `.rs` files as raw
/// text to build its IR, using plain `syn`-level pattern matching (no type
/// resolution). Two consequences:
///   1. Rewriting the return type at *expansion* time (an earlier version
///      of this macro did this, turning `eyre::Result<T>` into
///      `AppResult<T>`) passes `cargo expand` but still fails BoltFFI's
///      scan, because the scan reads the pre-expansion source on disk.
///   2. The scan also doesn't resolve type aliases — `AppResult<T>` (a
///      `pub type AppResult<T> = Result<T, DebugAppError>` alias) is *also*
///      rejected, because the scanner is just looking for the literal
///      path segment `Result` with a second generic arg it recognizes.
/// So the signature must spell out `Result<T, DebugAppError>` verbatim; this
/// macro only saves you from hand-writing `.map_err` in every body.
///
/// Methods whose return type isn't literally `Result<T, DebugAppError>` are
/// left completely untouched.
///
/// Implementation note: the original body is moved verbatim into a closure
/// (sync methods) or an async block (async methods), both of which can
/// freely capture `self` and every parameter from the enclosing scope —
/// unlike a free nested `fn`, which cannot take a `self` receiver at all.
/// This means the method body needs zero rewriting.
#[proc_macro_attribute]
pub fn wrap_err_impl(_attr: TokenStream, item: TokenStream) -> TokenStream {
    let mut input = parse_macro_input!(item as ItemImpl);

    for item in input.items.iter_mut() {
        if let ImplItem::Fn(method) = item {
            rewrite_method(method);
        }
    }

    quote!(#input).into()
}

fn rewrite_method(method: &mut ImplItemFn) {
    let Some(inner_ok_ty) = extract_result_app_error_ok_type(&method.sig.output) else {
        return; // not a `Result<T, DebugAppError>` fn — leave it exactly as written
    };

    // NOTE: signature is intentionally NOT touched here. It must already
    // read `-> Result<T, DebugAppError>` in source, spelled out (not via the
    // `AppResult` alias), for BoltFFI's scanner to accept it.
    let is_async = method.sig.asyncness.is_some();

    let original_body = &method.block;

    let new_block: syn::Block = if is_async {
        syn::parse_quote! {{
            let __result: eyre::Result<#inner_ok_ty> = async #original_body.await;
            __result.map_err(|e: eyre::Report| DebugAppError { message: e.to_string() })
        }}
    } else {
        syn::parse_quote! {{
            let __result: eyre::Result<#inner_ok_ty> = (move || #original_body)();
            __result.map_err(|e: eyre::Report| DebugAppError { message: e.to_string() })
        }}
    };

    method.block = new_block;
}

/// Recognizes a return type literally written as `Result<T, DebugAppError>`
/// (two generic args, second one exactly `DebugAppError`). Returns the inner
/// `T` if matched. Deliberately does NOT accept `eyre::Result<T>`,
/// `Result<T, eyre::Report>`, or the `AppResult<T>` alias — see the
/// module doc comment on `wrap_err_impl` for why the signature must
/// spell out `Result<T, DebugAppError>` verbatim.
fn extract_result_app_error_ok_type(output: &ReturnType) -> Option<Type> {
    let ReturnType::Type(_, ty) = output else {
        return None;
    };
    let Type::Path(type_path) = ty.as_ref() else {
        return None;
    };
    let last = type_path.path.segments.last()?;
    if last.ident != "Result" {
        return None;
    }

    let PathArguments::AngleBracketed(args) = &last.arguments else {
        return None;
    };

    let mut generics = args.args.iter();
    let GenericArgument::Type(ok_ty) = generics.next()? else {
        return None;
    };

    // Must have exactly a second generic arg, and it must be `DebugAppError`.
    let Some(GenericArgument::Type(err_ty)) = generics.next() else {
        return None;
    };
    if !type_is_app_error(err_ty) {
        return None;
    }
    if generics.next().is_some() {
        return None; // more than two generics — not our shape
    }

    Some(ok_ty.clone())
}

fn type_is_app_error(ty: &Type) -> bool {
    let Type::Path(p) = ty else { return false };
    matches!(
        p.path
            .segments
            .last()
            .map(|s| s.ident.to_string())
            .as_deref(),
        Some("DebugAppError")
    )
}
