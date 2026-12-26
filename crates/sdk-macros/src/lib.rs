//! The macros of `workflow-sdk-rs`: `#[workflow]`, `#[step]`,
//! `step_entry!` and `#[derive(StepError)]`. Use them through the
//! `workflow` crate, which documents them.

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as TokenStream2};
use quote::{format_ident, quote};
use syn::parse::{Parse, ParseStream};
use syn::punctuated::Punctuated;
use syn::spanned::Spanned;
use syn::visit::Visit;
use syn::{
    Data, DeriveInput, Error, Expr, Fields, FnArg, Ident, ItemFn, Lit, Meta, Pat, Path, ReturnType,
    Token, Type,
};

/// Turns an async function into a workflow: a unit value that implements
/// `workflow::Workflow`, with a `start` method of the function's
/// arguments.
#[proc_macro_attribute]
pub fn workflow(args: TokenStream, item: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(item as ItemFn);
    if !args.is_empty() {
        return Error::new(
            TokenStream2::from(args).span(),
            "#[workflow] takes no arguments: a workflow's name comes from its module and function",
        )
        .to_compile_error()
        .into();
    }
    expand_workflow(item)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Turns an async function into a step. It stays a regular function: it
/// runs its body when called outside a workflow, and schedules the step
/// when called in workflow code. `#[step(max_retries = N)]` sets its
/// retries.
#[proc_macro_attribute]
pub fn step(args: TokenStream, item: TokenStream) -> TokenStream {
    let options = syn::parse_macro_input!(args as StepOptions);
    let item = syn::parse_macro_input!(item as ItemFn);
    expand_step(options, item)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// Names a step's registration, for `Registry::step`:
/// `step_entry!(path::to::charge_card)`.
#[proc_macro]
pub fn step_entry(input: TokenStream) -> TokenStream {
    let mut path = syn::parse_macro_input!(input as Path);
    let Some(last) = path.segments.last_mut() else {
        return Error::new(Span::call_site(), "step_entry! needs a step's path")
            .into_compile_error()
            .into();
    };
    last.ident = entry_ident(&last.ident);
    quote!(&#path).into()
}

/// Implements `From<workflow::Error>` for an enum with a variant that holds
/// a `workflow::Error`, so steps can return it.
#[proc_macro_derive(StepError)]
pub fn derive_step_error(input: TokenStream) -> TokenStream {
    let input = syn::parse_macro_input!(input as DeriveInput);
    expand_step_error(input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

fn expand_workflow(item: ItemFn) -> syn::Result<TokenStream2> {
    let signature = &item.sig;
    check_signature(signature, "#[workflow]")?;
    let vis = &item.vis;
    let name = &signature.ident;
    reject_nondeterminism(&item)?;
    let attrs = &item.attrs;
    let (arg_names, arg_types) = arguments(signature)?;
    let output = return_type(&signature.output);
    let is_result = returns_result(&signature.output);
    let output_type = if is_result {
        quote!(<#output as ::workflow::__private::Outcome>::Ok)
    } else {
        quote!(#output)
    };
    let args_type = match arg_types.len() {
        0 => quote!(()),
        1 => {
            let only = &arg_types[0];
            quote!(#only)
        }
        _ => quote!((#(#arg_types,)*)),
    };
    let encode = match arg_types.len() {
        0 => quote!(::std::result::Result::Ok(
            ::workflow::__private::Arguments::new().finish()
        )),
        1 => quote!(::std::result::Result::Ok(
            ::workflow::__private::Arguments::new().arg(args)?.finish()
        )),
        count => {
            let indexes = (0..count).map(syn::Index::from);
            quote!(::std::result::Result::Ok(
                ::workflow::__private::Arguments::new()#(.arg(&args.#indexes)?)*.finish()
            ))
        }
    };
    let body_ident = format_ident!("__workflow_body_{}", name);
    let run_ident = format_ident!("__workflow_run_{}", name);
    let entry = entry_ident(name);
    let block = &item.block;
    let settle = if is_result {
        quote! {{
            #[allow(unused_imports)]
            use ::workflow::__private::encode::*;
            match returned {
                ::std::result::Result::Ok(value) => ::workflow::__private::workflow_ok(&value),
                ::std::result::Result::Err(error) => ::std::result::Result::Err(
                    ::workflow::__private::workflow_err((&&&&Encode(&error)).encode_error()),
                ),
            }
        }}
    } else {
        quote!(::workflow::__private::workflow_ok(&returned))
    };
    let (function, entry_ref) = if cfg!(feature = "client") {
        (quote!(), quote!(::std::option::Option::None))
    } else {
        (
            workflow_function(
                name,
                &body_ident,
                &run_ident,
                &entry,
                &arg_names,
                &arg_types,
                &output,
                block,
                &settle,
            ),
            quote!(::std::option::Option::Some(&#entry)),
        )
    };
    let doc = format!(
        "Starts a run of the workflow `{name}` on the default World, which `workflow::set_world` or the first `workflow::Runtime` sets. Await the returned `workflow::Start`, or set its options first."
    );
    Ok(quote! {
        #(#attrs)*
        #[allow(non_camel_case_types)]
        #[derive(Clone, Copy, Debug, Default)]
        #vis struct #name;

        impl ::workflow::Workflow for #name {
            type Args = #args_type;
            type Output = #output_type;
            const NAME: &'static str = ::std::concat!("workflow//", ::std::module_path!(), "//", ::std::stringify!(#name));

            #[allow(unused_variables)]
            fn encode_args(args: &Self::Args) -> ::std::result::Result<::std::string::String, ::workflow::__private::DevalueError> {
                #encode
            }

            fn entry(self) -> ::std::option::Option<&'static ::workflow::__private::WorkflowEntry> {
                #entry_ref
            }
        }

        impl #name {
            #[doc = #doc]
            #vis fn start(self, #(#arg_names: #arg_types),*) -> ::workflow::Start<Self> {
                ::workflow::start(self, (#(#arg_names),*))
            }
        }

        #function
    })
}

/// The body, function and registration of a workflow, which client builds
/// leave out.
#[allow(clippy::too_many_arguments)]
fn workflow_function(
    name: &Ident,
    body_ident: &Ident,
    run_ident: &Ident,
    entry: &Ident,
    arg_names: &[Ident],
    arg_types: &[Type],
    output: &TokenStream2,
    block: &syn::Block,
    settle: &TokenStream2,
) -> TokenStream2 {
    quote! {
        #[allow(non_snake_case)]
        #[doc(hidden)]
        async fn #body_ident(#(#arg_names: #arg_types),*) -> #output #block

        #[allow(non_snake_case)]
        #[doc(hidden)]
        fn #run_ident(input: ::std::string::String) -> ::workflow::__private::WorkflowFuture {
            ::std::boxed::Box::pin(async move {
                #[allow(unused_variables)]
                let (#(#arg_names,)*): (#(#arg_types,)*) = match ::workflow::__private::from_str(&input) {
                    ::std::result::Result::Ok(args) => args,
                    ::std::result::Result::Err(error) => {
                        return ::std::result::Result::Err(::workflow::__private::workflow_arguments_error(error));
                    }
                };
                let returned = #body_ident(#(#arg_names),*).await;
                #settle
            })
        }

        #[allow(non_upper_case_globals)]
        #[doc(hidden)]
        #[::workflow::__private::linkme::distributed_slice(::workflow::__private::WORKFLOWS)]
        #[linkme(crate = ::workflow::__private::linkme)]
        static #entry: ::workflow::__private::WorkflowEntry = ::workflow::__private::WorkflowEntry {
            name: <#name as ::workflow::Workflow>::NAME,
            run: #run_ident,
        };
    }
}

fn expand_step(options: StepOptions, item: ItemFn) -> syn::Result<TokenStream2> {
    let signature = &item.sig;
    check_signature(signature, "#[step]")?;
    let vis = &item.vis;
    let name = &signature.ident;
    let attrs = &item.attrs;
    let (arg_names, arg_types) = arguments(signature)?;
    let output = return_type(&signature.output);
    let is_result = returns_result(&signature.output);
    let body_ident = format_ident!("__workflow_step_body_{}", name);
    let run_ident = format_ident!("__workflow_step_run_{}", name);
    let entry = entry_ident(name);
    let block = &item.block;
    let max_retries = match options.max_retries {
        Some(retries) => quote!(::std::option::Option::Some(#retries)),
        None => quote!(::std::option::Option::None),
    };
    let schedule = if is_result {
        quote!(::workflow::__private::schedule_result::<#output>)
    } else {
        quote!(::workflow::__private::schedule_value::<#output>)
    };
    let settle = if is_result {
        quote! {{
            #[allow(unused_imports)]
            use ::workflow::__private::encode::*;
            match returned {
                ::std::result::Result::Ok(value) => ::workflow::__private::step_ok(&value),
                ::std::result::Result::Err(error) => {
                    ::workflow::__private::StepReturn::Err((&&&&Encode(&error)).encode_error())
                }
            }
        }}
    } else {
        quote!(::workflow::__private::step_ok(&returned))
    };
    Ok(quote! {
        #(#attrs)*
        #vis fn #name(#(#arg_names: #arg_types),*) -> impl ::std::future::Future<Output = #output> {
            if ::workflow::__private::in_workflow() {
                let arguments = (|| -> ::std::result::Result<::std::string::String, ::workflow::__private::DevalueError> {
                    ::std::result::Result::Ok(
                        ::workflow::__private::Arguments::new()#(.arg(&#arg_names)?)*.finish_step()
                    )
                })();
                return ::workflow::__private::StepCall::Scheduled(#schedule(#entry.name, arguments));
            }
            ::workflow::__private::StepCall::Body(::std::boxed::Box::pin(#body_ident(#(#arg_names),*)))
        }

        #[allow(non_snake_case)]
        #[doc(hidden)]
        async fn #body_ident(#(#arg_names: #arg_types),*) -> #output #block

        #[allow(non_snake_case)]
        #[doc(hidden)]
        fn #run_ident(input: ::std::string::String) -> ::workflow::__private::BoxFuture<'static, ::workflow::__private::StepReturn> {
            ::std::boxed::Box::pin(async move {
                #[allow(unused_variables)]
                let (#(#arg_names,)*): (#(#arg_types,)*) = match ::workflow::__private::from_str(&input) {
                    ::std::result::Result::Ok(args) => args,
                    ::std::result::Result::Err(error) => {
                        return ::workflow::__private::step_arguments_error(error);
                    }
                };
                let returned = #body_ident(#(#arg_names),*).await;
                #settle
            })
        }

        #[allow(non_upper_case_globals)]
        #[doc(hidden)]
        #[::workflow::__private::linkme::distributed_slice(::workflow::__private::STEPS)]
        #[linkme(crate = ::workflow::__private::linkme)]
        #vis static #entry: ::workflow::__private::StepEntry = ::workflow::__private::StepEntry {
            name: ::std::concat!("step//", ::std::module_path!(), "//", ::std::stringify!(#name)),
            max_retries: #max_retries,
            run: #run_ident,
        };
    })
}

fn expand_step_error(input: DeriveInput) -> syn::Result<TokenStream2> {
    let Data::Enum(data) = &input.data else {
        return Err(Error::new(
            input.ident.span(),
            "#[derive(StepError)] needs an enum with a variant that holds a workflow::Error",
        ));
    };
    let holders: Vec<_> = data
        .variants
        .iter()
        .filter(|variant| match &variant.fields {
            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                is_workflow_error(&fields.unnamed[0].ty)
            }
            _ => false,
        })
        .collect();
    let [variant] = holders.as_slice() else {
        return Err(Error::new(
            input.ident.span(),
            "#[derive(StepError)] needs exactly one variant that holds a workflow::Error, such as `Failed(workflow::Error)`",
        ));
    };
    let name = &input.ident;
    let variant = &variant.ident;
    let (impl_generics, type_generics, where_clause) = input.generics.split_for_impl();
    Ok(quote! {
        impl #impl_generics ::std::convert::From<::workflow::Error> for #name #type_generics #where_clause {
            fn from(error: ::workflow::Error) -> Self {
                #name::#variant(error)
            }
        }

        impl #impl_generics ::workflow::__private::encode::HoldsError for #name #type_generics #where_clause {
            fn held_error(&self) -> ::std::option::Option<&::workflow::Error> {
                match self {
                    #name::#variant(error) => ::std::option::Option::Some(error),
                    #[allow(unreachable_patterns)]
                    _ => ::std::option::Option::None,
                }
            }
        }
    })
}

/// Options of `#[step]`.
struct StepOptions {
    max_retries: Option<u32>,
}

impl Parse for StepOptions {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let mut options = StepOptions { max_retries: None };
        for meta in Punctuated::<Meta, Token![,]>::parse_terminated(input)? {
            match &meta {
                Meta::NameValue(pair) if pair.path.is_ident("max_retries") => {
                    let Expr::Lit(literal) = &pair.value else {
                        return Err(Error::new(
                            pair.value.span(),
                            "max_retries takes an integer",
                        ));
                    };
                    let Lit::Int(retries) = &literal.lit else {
                        return Err(Error::new(literal.span(), "max_retries takes an integer"));
                    };
                    options.max_retries = Some(retries.base10_parse()?);
                }
                other => {
                    return Err(Error::new(other.span(), "#[step] takes `max_retries = N`"));
                }
            }
        }
        Ok(options)
    }
}

fn check_signature(signature: &syn::Signature, macro_name: &str) -> syn::Result<()> {
    if signature.asyncness.is_none() {
        return Err(Error::new(
            signature.fn_token.span(),
            format!("{macro_name} needs an async fn"),
        ));
    }
    if !signature.generics.params.is_empty() || signature.generics.where_clause.is_some() {
        return Err(Error::new(
            signature.generics.span(),
            format!(
                "{macro_name} functions cannot be generic: their arguments are decoded by type"
            ),
        ));
    }
    if signature.variadic.is_some() {
        return Err(Error::new(
            signature.span(),
            format!("{macro_name} functions cannot be variadic"),
        ));
    }
    Ok(())
}

fn arguments(signature: &syn::Signature) -> syn::Result<(Vec<Ident>, Vec<Type>)> {
    let mut names = Vec::new();
    let mut types = Vec::new();
    for input in &signature.inputs {
        let FnArg::Typed(typed) = input else {
            return Err(Error::new(input.span(), "workflows and steps take no self"));
        };
        let Pat::Ident(ident) = typed.pat.as_ref() else {
            return Err(Error::new(
                typed.pat.span(),
                "name each argument: workflows and steps take no patterns",
            ));
        };
        if let Type::Reference(reference) = typed.ty.as_ref() {
            return Err(Error::new(
                reference.span(),
                "workflow and step arguments are serialized, so they must be owned types",
            ));
        }
        names.push(ident.ident.clone());
        types.push(typed.ty.as_ref().clone());
    }
    Ok((names, types))
}

fn return_type(output: &ReturnType) -> TokenStream2 {
    match output {
        ReturnType::Default => quote!(()),
        ReturnType::Type(_, ty) => quote!(#ty),
    }
}

/// Reports whether a function returns a `Result`, under any path or alias
/// named `Result`.
fn returns_result(output: &ReturnType) -> bool {
    match output {
        ReturnType::Type(_, ty) => match ty.as_ref() {
            Type::Path(path) => path
                .path
                .segments
                .last()
                .is_some_and(|segment| segment.ident == "Result"),
            _ => false,
        },
        ReturnType::Default => false,
    }
}

fn is_workflow_error(ty: &Type) -> bool {
    let Type::Path(path) = ty else { return false };
    let segments: Vec<String> = path
        .path
        .segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect();
    matches!(
        segments
            .iter()
            .map(String::as_str)
            .collect::<Vec<_>>()
            .as_slice(),
        ["workflow", "Error"] | ["Error"]
    )
}

fn entry_ident(name: &Ident) -> Ident {
    format_ident!("__workflow_step_{}", name)
}

/// Rejects what makes workflow code nondeterministic: `tokio::spawn`, which
/// runs code outside the replay, and `select!`, which picks at random.
fn reject_nondeterminism(item: &ItemFn) -> syn::Result<()> {
    struct Finder(Option<Error>);

    impl<'ast> Visit<'ast> for Finder {
        fn visit_expr_call(&mut self, call: &'ast syn::ExprCall) {
            if let Expr::Path(path) = call.func.as_ref() {
                let segments: Vec<String> = path
                    .path
                    .segments
                    .iter()
                    .map(|segment| segment.ident.to_string())
                    .collect();
                if segments.len() >= 2 && segments.ends_with(&["spawn".into()]) {
                    let module = &segments[segments.len() - 2];
                    if module == "tokio" || module == "task" {
                        self.0.get_or_insert(Error::new(
                            path.span(),
                            "workflow code cannot spawn tasks: they run outside the replay; use workflow::future::join or select",
                        ));
                    }
                }
            }
            syn::visit::visit_expr_call(self, call);
        }

        fn visit_macro(&mut self, mac: &'ast syn::Macro) {
            if mac
                .path
                .segments
                .last()
                .is_some_and(|segment| segment.ident == "select")
            {
                self.0.get_or_insert(Error::new(
                    mac.path.span(),
                    "select! picks a ready future at random, which a replay cannot repeat; use workflow::future::select",
                ));
            }
            syn::visit::visit_macro(self, mac);
        }
    }

    let mut finder = Finder(None);
    finder.visit_block(&item.block);
    finder.0.map_or(Ok(()), Err)
}
