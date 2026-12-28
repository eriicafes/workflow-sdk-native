//! The macros of `workflow-sdk-rs`: `#[workflow]`, `#[step]`,
//! `step_entry!`, `#[derive(StepError)]`, and `join!`, `try_join!` and
//! `select!`. Use them through the `workflow` crate, which documents them.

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
/// `workflow::Workflow`, with `start` and `start_on` methods of the
/// function's arguments.
#[proc_macro_attribute]
pub fn workflow(args: TokenStream, item: TokenStream) -> TokenStream {
    let item = syn::parse_macro_input!(item as ItemFn);
    if !args.is_empty() {
        return Error::new(
            TokenStream2::from(args).span(),
            "#[workflow] takes no arguments",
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

/// Waits for every future and evaluates to their outputs as a tuple, as
/// futures' `join!` does, for futures of different types. It polls the
/// pending futures in argument order on every poll, so workflow code
/// reaches the same commands in the same order on every replay. It awaits,
/// so it is used in async code:
///
/// ```ignore
/// let (charge, stock) = workflow::join!(charge_card(order.clone()), reserve(order));
/// ```
#[proc_macro]
pub fn join(input: TokenStream) -> TokenStream {
    let futures = syn::parse_macro_input!(input as Futures);
    expand_join(&futures.0, false).into()
}

/// Waits for every future of a `Result` and evaluates to `Ok` of their
/// values as a tuple, or to the first error to arrive, dropping the futures
/// still pending, as futures' `try_join!` does. The futures share one error
/// type. Among futures that fail at the same poll, the first in argument
/// order wins.
///
/// ```ignore
/// let (charge, stock) = workflow::try_join!(charge_card(order.clone()), reserve(order))?;
/// ```
#[proc_macro]
pub fn try_join(input: TokenStream) -> TokenStream {
    let futures = syn::parse_macro_input!(input as Futures);
    expand_join(&futures.0, true).into()
}

/// Waits for the first of several futures, of any types, and evaluates the
/// handler of its branch with its output bound to the branch's pattern, as
/// `tokio::select!` with `biased;` does. Each branch is
/// `pattern = future => handler` or
/// `pattern = future, if precondition => handler`, separated by commas,
/// and an `else => handler` branch may follow.
///
/// It polls the futures in argument order and picks the first that is
/// ready, so every replay picks the same one, whereas Tokio's and futures'
/// `select!` pick at random. `#[workflow]` refuses them, and the SDK's
/// `clippy.toml` refuses Tokio's with `biased;` too. A leading `biased;` is
/// accepted and changes nothing. The losers are dropped
/// before the handler runs: a step a loser awaits keeps running, and a
/// losing sleep stays a recorded wait (see `workflow::future`). Pass a
/// future by `&mut` to await it again after it loses.
///
/// As in Tokio's, a branch is disabled, and its future never polled, when
/// its precondition is false, and once its future's output doesn't match
/// its pattern; the others keep racing. When every branch is disabled, the
/// `else` branch runs, and without one the macro panics.
///
/// ```ignore
/// let decision = workflow::select! {
///     Ok(payload) = hook.next(), if !expired => Some(payload),
///     () = workflow::sleep(Duration::from_secs(86_400)) => None,
///     else => None,
/// };
/// ```
#[proc_macro]
pub fn select(input: TokenStream) -> TokenStream {
    let branches = syn::parse_macro_input!(input as Branches);
    expand_select(&branches)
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
        "Starts a run of the workflow `{name}`, as `workflow::start` does: in workflow code a child run, in step code a run in the step's World, and elsewhere a run in the World `workflow::set_world` set. Await the returned `workflow::Start` for the run's handle."
    );
    let doc_on = format!(
        "Starts a run of the workflow `{name}` in `world`, as `workflow::start_on` does. Await the returned `workflow::Start` for the run's handle."
    );
    let world = if arg_names.iter().any(|arg| arg == "world") {
        format_ident!("__workflow_world")
    } else {
        format_ident!("world")
    };
    let registered_name = registered_name("workflow", name);
    Ok(quote! {
        #(#attrs)*
        #[allow(non_camel_case_types)]
        #[derive(Clone, Copy, Debug, Default)]
        #vis struct #name;

        impl ::workflow::Workflow for #name {
            type Args = #args_type;
            type Output = #output_type;
            const NAME: &'static str = #registered_name;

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

            #[doc = #doc_on]
            #vis fn start_on(self, #world: &(impl ::workflow::worlds::World + ::std::clone::Clone), #(#arg_names: #arg_types),*) -> ::workflow::Start<Self> {
                ::workflow::start_on(#world, self, (#(#arg_names),*))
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
        // The calls and macros a workflow crate's clippy.toml lists, as the
        // SDK's `clippy/clippy.toml` does, are refused in the body only.
        #[deny(clippy::disallowed_methods, clippy::disallowed_types, clippy::disallowed_macros)]
        async fn #body_ident(#(#arg_names: #arg_types),*) -> #output {
            // A bare `join!`, `select!` or `try_join!` in the body is the
            // SDK's, whatever the module imports.
            #[allow(unused_imports)]
            use ::workflow::{join, select, try_join};
            #block
        }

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
    let registered_name = registered_name("step", name);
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
            name: #registered_name,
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
            "#[derive(StepError)] needs exactly one variant that holds a workflow::Error",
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

/// The futures of `join!` and `try_join!`, separated by commas.
struct Futures(Vec<Expr>);

impl Parse for Futures {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        let futures = Punctuated::<Expr, Token![,]>::parse_terminated(input)?;
        Ok(Futures(futures.into_iter().collect()))
    }
}

/// One branch of `select!`: `pattern = future => handler`, or
/// `pattern = future, if precondition => handler`.
struct Branch {
    pattern: Pat,
    future: Expr,
    condition: Option<Expr>,
    handler: Expr,
}

/// The branches of `select!`, and its `else` branch.
struct Branches {
    branches: Vec<Branch>,
    otherwise: Option<Expr>,
}

impl Parse for Branches {
    fn parse(input: ParseStream) -> syn::Result<Self> {
        // `biased;` is accepted for tokio::select!'s sake: the SDK's always
        // is.
        if input.peek(Ident) && input.peek2(Token![;]) {
            let ident: Ident = input.fork().parse()?;
            if ident == "biased" {
                input.parse::<Ident>()?;
                input.parse::<Token![;]>()?;
            }
        }
        let mut branches = Vec::new();
        let mut otherwise = None;
        while !input.is_empty() {
            let handler;
            if input.peek(Token![else]) {
                let token = input.parse::<Token![else]>()?;
                input.parse::<Token![=>]>()?;
                if otherwise.is_some() {
                    return Err(Error::new(token.span, "select! takes one else branch"));
                }
                handler = parse_handler(input)?;
                otherwise = Some(handler.clone());
            } else {
                let pattern = Pat::parse_multi_with_leading_vert(input)?;
                input.parse::<Token![=]>()?;
                let future = input.call(Expr::parse_without_eager_brace)?;
                let condition = if input.peek(Token![,]) && input.peek2(Token![if]) {
                    input.parse::<Token![,]>()?;
                    input.parse::<Token![if]>()?;
                    Some(input.call(Expr::parse_without_eager_brace)?)
                } else {
                    None
                };
                input.parse::<Token![=>]>()?;
                handler = parse_handler(input)?;
                branches.push(Branch {
                    pattern,
                    future,
                    condition,
                    handler: handler.clone(),
                });
            }
            if input.is_empty() {
                break;
            }
            if matches!(handler, Expr::Block(_)) {
                let _ = input.parse::<Option<Token![,]>>()?;
            } else {
                input.parse::<Token![,]>()?;
            }
        }
        Ok(Branches {
            branches,
            otherwise,
        })
    }
}

/// The name a function is registered under,
/// `<kind>//<module path>//<function>`. The module path's `::` become `/`,
/// since the Workflow SDK starts only workflows whose names have no colon.
fn registered_name(kind: &str, name: &Ident) -> TokenStream2 {
    quote! {{
        const PATH: &str = ::std::concat!(#kind, "//", ::std::module_path!(), "//", ::std::stringify!(#name));
        const NAME: [u8; ::workflow::__private::name_len(PATH)] = ::workflow::__private::name_bytes(PATH);
        ::workflow::__private::name_str(&NAME)
    }}
}

/// Parses a branch's handler. One that starts with a block ends with it, as
/// `tokio::select!`'s do, so a branch whose pattern is `()` may follow it
/// without a comma.
fn parse_handler(input: ParseStream) -> syn::Result<Expr> {
    if input.peek(syn::token::Brace) {
        return Ok(Expr::Block(input.parse::<syn::ExprBlock>()?));
    }
    input.parse()
}

/// Expands `join!`, or `try_join!` with `fallible`: pins each future and
/// polls the pending ones in argument order on every poll.
fn expand_join(futures: &[Expr], fallible: bool) -> TokenStream2 {
    let names: Vec<Ident> = (0..futures.len())
        .map(|index| format_ident!("__workflow_future_{}", index))
        .collect();
    let outputs: Vec<Ident> = (0..futures.len())
        .map(|index| format_ident!("__workflow_output_{}", index))
        .collect();
    let polls = names.iter().zip(&outputs).map(|(name, output)| {
        let settle = if fallible {
            quote! {
                match value {
                    ::std::result::Result::Ok(value) => #output = ::std::option::Option::Some(value),
                    ::std::result::Result::Err(error) => {
                        return ::std::task::Poll::Ready(::std::result::Result::Err(error));
                    }
                }
            }
        } else {
            quote!(#output = ::std::option::Option::Some(value);)
        };
        quote! {
            if #output.is_none() {
                match ::std::future::Future::poll(#name.as_mut(), cx) {
                    ::std::task::Poll::Ready(value) => { #settle }
                    ::std::task::Poll::Pending => ready = false,
                }
            }
        }
    });
    let taken = quote!((#(#outputs.take().expect("a joined future's output is taken once"),)*));
    let done = if fallible {
        quote!(::std::result::Result::Ok(#taken))
    } else {
        taken
    };
    quote! {{
        #(
            let mut #names = ::std::pin::pin!(::std::future::IntoFuture::into_future(#futures));
            let mut #outputs = ::std::option::Option::None;
        )*
        ::std::future::poll_fn(|cx| {
            let mut ready = true;
            #(#polls)*
            if ready {
                ::std::task::Poll::Ready(#done)
            } else {
                ::std::task::Poll::Pending
            }
        })
        .await
    }}
}

/// Expands `select!` as `tokio::select!` with `biased;` runs: evaluates
/// the preconditions and futures, then polls the enabled futures in
/// argument order. A future whose output doesn't match its branch's
/// pattern disables the branch. The first output that matches is taken,
/// every future is dropped, and the winner's handler runs; once every
/// branch is disabled, the `else` branch runs, or the macro panics without
/// one.
fn expand_select(select: &Branches) -> syn::Result<TokenStream2> {
    let branches = &select.branches;
    if branches.is_empty() && select.otherwise.is_none() {
        return Err(Error::new(
            Span::call_site(),
            "select! needs at least one `pattern = future => handler` branch",
        ));
    }
    let count = branches.len();
    let names: Vec<Ident> = (0..count)
        .map(|index| format_ident!("__workflow_future_{}", index))
        .collect();
    let variants: Vec<Ident> = (0..count)
        .map(|index| format_ident!("Branch{}", index))
        .collect();
    let types: Vec<Ident> = (0..count)
        .map(|index| format_ident!("T{}", index))
        .collect();
    let futures = branches.iter().map(|branch| &branch.future);
    let conditions = branches.iter().map(|branch| match &branch.condition {
        Some(condition) => quote!(#condition),
        None => quote!(true),
    });
    let polls = branches
        .iter()
        .zip(&names)
        .zip(&variants)
        .enumerate()
        .map(|(index, ((branch, name), variant))| {
            let matcher = clean_pattern(branch.pattern.clone());
            quote! {
                if __workflow_enabled[#index] {
                    if let ::std::task::Poll::Ready(__workflow_output) = ::std::future::Future::poll(#name.as_mut(), cx) {
                        #[allow(unused_variables, unreachable_patterns)]
                        match &__workflow_output {
                            #matcher => {}
                            _ => __workflow_enabled[#index] = false,
                        }
                        if __workflow_enabled[#index] {
                            return ::std::task::Poll::Ready(__WorkflowSelected::#variant(__workflow_output));
                        }
                    }
                }
            }
        });
    let arms = branches.iter().zip(&variants).map(|(branch, variant)| {
        let pattern = &branch.pattern;
        let handler = &branch.handler;
        quote!(__WorkflowSelected::#variant(#pattern) => #handler,)
    });
    let otherwise = match &select.otherwise {
        Some(handler) => quote!(#handler),
        None => quote!(::std::panic!(
            "all branches of select! are disabled and there is no else branch"
        )),
    };
    Ok(quote! {{
        #[allow(non_camel_case_types)]
        enum __WorkflowSelected<#(#types),*> {
            #(#variants(#types),)*
            Disabled,
        }
        let __workflow_selected = {
            let mut __workflow_enabled: [bool; #count] = [#(#conditions),*];
            #(
                let mut #names = ::std::pin::pin!(::std::future::IntoFuture::into_future(#futures));
            )*
            ::std::future::poll_fn(|cx| {
                #(#polls)*
                if __workflow_enabled.iter().any(|enabled| *enabled) {
                    ::std::task::Poll::Pending
                } else {
                    ::std::task::Poll::Ready(__WorkflowSelected::Disabled)
                }
            })
            .await
        };
        #[allow(unreachable_patterns)]
        match __workflow_selected {
            #(#arms)*
            __WorkflowSelected::Disabled => #otherwise,
            _ => ::std::unreachable!("select! matched the branch's pattern before taking it"),
        }
    }})
}

/// A branch's pattern as it is matched against a reference to the output,
/// to test whether it matches without moving the output: without `mut`
/// and `ref`, as `tokio::select!` cleans its patterns.
fn clean_pattern(pattern: Pat) -> Pat {
    match pattern {
        Pat::Ident(mut ident) => {
            ident.by_ref = None;
            ident.mutability = None;
            if let Some((at, sub)) = ident.subpat.take() {
                ident.subpat = Some((at, Box::new(clean_pattern(*sub))));
            }
            Pat::Ident(ident)
        }
        Pat::Or(mut or) => {
            or.cases = or.cases.into_iter().map(clean_pattern).collect();
            Pat::Or(or)
        }
        Pat::Paren(mut paren) => {
            paren.pat = Box::new(clean_pattern(*paren.pat));
            Pat::Paren(paren)
        }
        Pat::Reference(mut reference) => {
            reference.mutability = None;
            reference.pat = Box::new(clean_pattern(*reference.pat));
            Pat::Reference(reference)
        }
        Pat::Slice(mut slice) => {
            slice.elems = slice.elems.into_iter().map(clean_pattern).collect();
            Pat::Slice(slice)
        }
        Pat::Struct(mut structure) => {
            for field in &mut structure.fields {
                let pat = std::mem::replace(&mut *field.pat, Pat::Verbatim(TokenStream2::new()));
                *field.pat = clean_pattern(pat);
            }
            Pat::Struct(structure)
        }
        Pat::Tuple(mut tuple) => {
            tuple.elems = tuple.elems.into_iter().map(clean_pattern).collect();
            Pat::Tuple(tuple)
        }
        Pat::TupleStruct(mut tuple) => {
            tuple.elems = tuple.elems.into_iter().map(clean_pattern).collect();
            Pat::TupleStruct(tuple)
        }
        Pat::Type(mut typed) => {
            typed.pat = Box::new(clean_pattern(*typed.pat));
            Pat::Type(typed)
        }
        other => other,
    }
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
            format!("{macro_name} functions cannot be generic"),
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
            return Err(Error::new(
                input.span(),
                "workflows and steps cannot take self",
            ));
        };
        let Pat::Ident(ident) = typed.pat.as_ref() else {
            return Err(Error::new(
                typed.pat.span(),
                "workflow and step arguments cannot be patterns",
            ));
        };
        if let Type::Reference(reference) = typed.ty.as_ref() {
            return Err(Error::new(
                reference.span(),
                "workflow and step arguments must be owned types",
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

/// Rejects what workflow code may not do, as far as the body shows it:
/// spawning tasks or threads, reading the system clock or randomness,
/// Tokio's timers, blocking sleeps, file, network and process I/O, HTTP
/// clients, resuming hooks, Tokio's and futures' `select!`, which pick
/// at random (a `tokio::select!` with `biased;` is accepted), and Tokio's
/// `join!` and `try_join!`, which poll in a rotating order. Each error
/// names what workflow code cannot do. The check reads paths
/// as written, so it also catches a refused path the body imports under
/// another name; a name imported outside the body, or a call in a helper,
/// is for clippy's `disallowed-methods` and `disallowed-macros`, which
/// `#[workflow]` denies on the body.
fn reject_nondeterminism(item: &ItemFn) -> syn::Result<()> {
    let mut finder = Finder(None);
    finder.visit_block(&item.block);
    finder.0.map_or(Ok(()), Err)
}

/// Collects the refused uses of a workflow body.
struct Finder(Option<Error>);

impl Finder {
    fn refuse(&mut self, span: Span, message: String) {
        let error = Error::new(span, message);
        match &mut self.0 {
            Some(errors) => errors.combine(error),
            None => self.0 = Some(error),
        }
    }

    /// Refuses `segments`, a path as written, when workflow code may not
    /// use it.
    fn check_path(&mut self, segments: &[String], span: Span) {
        if let Some(message) = refused_path(segments) {
            self.refuse(span, message);
        }
    }

    /// Visits the expressions of a macro's arguments where they parse as
    /// expressions, as those of `format!`, `vec!` and `join!` do.
    fn visit_macro_tokens(&mut self, mac: &syn::Macro) {
        let is_select = mac
            .path
            .segments
            .last()
            .is_some_and(|segment| segment.ident == "select");
        if is_select && let Ok(branches) = mac.parse_body::<Branches>() {
            for branch in &branches.branches {
                self.visit_pat(&branch.pattern);
                if let Some(condition) = &branch.condition {
                    self.visit_expr(condition);
                }
                self.visit_expr(&branch.future);
                self.visit_expr(&branch.handler);
            }
            if let Some(otherwise) = &branches.otherwise {
                self.visit_expr(otherwise);
            }
            return;
        }
        let parser = Punctuated::<Expr, Token![,]>::parse_terminated;
        if let Ok(exprs) = mac.parse_body_with(parser) {
            for expr in &exprs {
                self.visit_expr(expr);
            }
        }
    }
}

impl<'ast> Visit<'ast> for Finder {
    fn visit_path(&mut self, path: &'ast Path) {
        self.check_path(&path_segments(path), path.span());
        syn::visit::visit_path(self, path);
    }

    fn visit_expr_method_call(&mut self, call: &'ast syn::ExprMethodCall) {
        let method = call.method.to_string();
        let args = call.args.len();
        let message = match method.as_str() {
            "spawn" | "spawn_blocking" | "spawn_local" => Some(SPAWN.to_owned()),
            "resume_hook" | "resume_webhook" => Some(RESUME.to_owned()),
            // TypedHook::resume(token, payload) and
            // TypedHook::resume_on(world, token, payload).
            "resume" if args == 2 => Some(RESUME.to_owned()),
            "resume_on" if args == 3 => Some(RESUME.to_owned()),
            _ => None,
        };
        if let Some(message) = message {
            self.refuse(call.method.span(), message);
        }
        syn::visit::visit_expr_method_call(self, call);
    }

    fn visit_item_use(&mut self, item: &'ast syn::ItemUse) {
        let mut prefix = Vec::new();
        self.visit_use_tree_paths(&item.tree, &mut prefix);
    }

    fn visit_macro(&mut self, mac: &'ast syn::Macro) {
        let segments = path_segments(&mac.path);
        let random_select = segments.last().is_some_and(|last| last == "select")
            && segments
                .first()
                .is_some_and(|first| RANDOM_SELECT_CRATES.contains(&first.as_str()))
            && !is_biased(mac);
        if random_select {
            self.refuse(mac.path.span(), RANDOM_SELECT.to_owned());
        } else if let Some(message) = tokio_join(&segments) {
            self.refuse(mac.path.span(), message);
        }
        self.visit_macro_tokens(mac);
        syn::visit::visit_macro(self, mac);
    }
}

impl Finder {
    /// Checks each path a `use` in the body imports.
    fn visit_use_tree_paths(&mut self, tree: &syn::UseTree, prefix: &mut Vec<String>) {
        match tree {
            syn::UseTree::Path(path) => {
                prefix.push(path.ident.to_string());
                self.visit_use_tree_paths(&path.tree, prefix);
                prefix.pop();
            }
            syn::UseTree::Name(name) => self.check_use(prefix, &name.ident),
            syn::UseTree::Rename(rename) => self.check_use(prefix, &rename.ident),
            syn::UseTree::Glob(glob) => {
                if let Some(message) = refused_module(prefix) {
                    self.refuse(glob.star_token.span(), message);
                }
            }
            syn::UseTree::Group(group) => {
                for tree in &group.items {
                    self.visit_use_tree_paths(tree, prefix);
                }
            }
        }
    }

    fn check_use(&mut self, prefix: &[String], ident: &Ident) {
        let mut segments = prefix.to_vec();
        segments.push(ident.to_string());
        let selects = segments.last().is_some_and(|last| last == "select")
            && segments
                .first()
                .is_some_and(|first| RANDOM_SELECT_CRATES.contains(&first.as_str()));
        if selects {
            self.refuse(ident.span(), RANDOM_SELECT.to_owned());
            return;
        }
        if let Some(message) = tokio_join(&segments) {
            self.refuse(ident.span(), message);
            return;
        }
        // A bare name is checked where it is used; an imported one is
        // checked by the path it imports.
        if segments.len() > 1 {
            self.check_path(&segments, ident.span());
        }
    }
}

const SPAWN: &str = "workflow code cannot spawn tasks, threads or processes";
const RESUME: &str = "workflow code cannot resume hooks";
const RANDOM_SELECT: &str = "workflow code cannot use a select! that picks at random";
const CLOCK: &str = "workflow code cannot read the system clock";
const RANDOM: &str = "workflow code cannot draw its own randomness";
const TIMER: &str = "workflow code cannot use Tokio's timers or block its thread";
const IO: &str = "workflow code cannot do file, network or process I/O";
const HTTP: &str = "workflow code cannot make HTTP requests";

/// The error of Tokio's `join!` or `try_join!`, written as a path from
/// `tokio`, which poll their futures in a rotating order.
fn tokio_join(segments: &[String]) -> Option<String> {
    if segments.len() < 2 || segments[0] != "tokio" {
        return None;
    }
    match segments.last()?.as_str() {
        "join" => Some("workflow code cannot use tokio::join!".to_owned()),
        "try_join" => Some("workflow code cannot use tokio::try_join!".to_owned()),
        _ => None,
    }
}

/// The crates whose `select!` picks a ready future at random.
const RANDOM_SELECT_CRATES: &[&str] = &["tokio", "futures", "futures_util", "futures_lite"];

/// The error of a path workflow code may not use, as written: a full
/// path, a path through an imported module, or a bare name.
fn refused_path(segments: &[String]) -> Option<String> {
    let names: Vec<&str> = segments.iter().map(String::as_str).collect();
    let last = *names.last()?;
    if names.first() == Some(&"workflow") {
        return matches!(last, "resume_hook" | "resume_webhook").then(|| RESUME.to_owned());
    }
    let parent = names.len().checked_sub(2).map(|index| names[index]);
    let message = match (parent, last) {
        (_, "spawn_blocking" | "spawn_local") => SPAWN,
        (None | Some("tokio" | "task" | "thread" | "runtime" | "rt"), "spawn") => SPAWN,
        (Some("thread"), "scope") => SPAWN,
        (Some("SystemTime" | "Instant" | "Utc" | "Local"), "now") => CLOCK,
        (Some("OffsetDateTime"), "now_utc" | "now_local") => CLOCK,
        (None, "thread_rng") => RANDOM,
        (Some("Uuid"), "new_v4" | "now_v7" | "new_v7" | "now_v1" | "now_v6") => RANDOM,
        (
            Some("time"),
            "sleep" | "sleep_until" | "interval" | "interval_at" | "timeout" | "timeout_at",
        ) => TIMER,
        (Some("thread"), "sleep" | "park" | "park_timeout") => TIMER,
        (Some("File"), "open" | "create" | "create_new" | "options") => IO,
        (Some("TcpStream" | "TcpListener" | "UdpSocket" | "UnixStream" | "UnixListener"), _) => IO,
        (_, "resume_hook" | "resume_webhook") => RESUME,
        _ => return refused_module(&segments[..segments.len() - 1]),
    };
    Some(message.to_owned())
}

/// The error of a module workflow code may not use anything of.
fn refused_module(segments: &[String]) -> Option<String> {
    let names: Vec<&str> = segments.iter().map(String::as_str).collect();
    let first = *names.first()?;
    let message = match first {
        "rand" | "fastrand" | "getrandom" | "oorandom" => RANDOM,
        "reqwest" | "ureq" | "hyper" | "surf" | "isahc" => HTTP,
        "fs" | "process" => IO,
        "std" | "tokio" | "async_std" | "smol" => match names.get(1) {
            Some(&("fs" | "process")) => IO,
            _ => return None,
        },
        _ => return None,
    };
    Some(message.to_owned())
}

/// Reports whether a `select!` starts with `biased;`, which polls its
/// branches in order instead of at random.
fn is_biased(mac: &syn::Macro) -> bool {
    let mut tokens = mac.tokens.clone().into_iter();
    matches!(
        (tokens.next(), tokens.next()),
        (Some(proc_macro2::TokenTree::Ident(ident)), Some(proc_macro2::TokenTree::Punct(punct)))
            if ident == "biased" && punct.as_char() == ';'
    )
}

fn path_segments(path: &Path) -> Vec<String> {
    path.segments
        .iter()
        .map(|segment| segment.ident.to_string())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(body: TokenStream2) -> Result<(), String> {
        let item: ItemFn = syn::parse2(quote!(async fn run() { #body })).unwrap();
        reject_nondeterminism(&item).map_err(|error| error.to_string())
    }

    #[test]
    fn refuses_what_workflow_code_may_not_use() {
        let refused = [
            (quote!(tokio::spawn(async {});), "spawn"),
            (quote!(std::thread::spawn(|| ());), "spawn"),
            (quote!(spawn(async {});), "spawn"),
            (quote!(tokio::task::spawn_blocking(|| ());), "spawn"),
            (quote!(spawn_local(async {});), "spawn"),
            (quote!(handle.spawn(async {});), "spawn"),
            (
                quote!(let now = std::time::SystemTime::now();),
                "system clock",
            ),
            (quote!(let now = Instant::now();), "system clock"),
            (quote!(let value: u32 = rand::random();), "randomness"),
            (quote!(let rng = thread_rng();), "randomness"),
            (quote!(let id = uuid::Uuid::new_v4();), "randomness"),
            (quote!(tokio::time::sleep(duration).await;), "timers"),
            (quote!(time::timeout(duration, step()).await;), "timers"),
            (quote!(std::thread::sleep(duration);), "timers"),
            (quote!(let text = std::fs::read_to_string(path);), "I/O"),
            (quote!(let file = File::open(path);), "I/O"),
            (quote!(let body = reqwest::get(url).await;), "HTTP"),
            (
                quote!(client.resume_hook(&token, &payload).await;),
                "resume hooks",
            ),
            (
                quote!(APPROVAL.resume(&token, &payload).await;),
                "resume hooks",
            ),
            (
                quote!(APPROVAL.resume_on(&world, &token, &payload).await;),
                "resume hooks",
            ),
            (
                quote!(workflow::resume_hook(&token, &payload).await;),
                "resume hooks",
            ),
            (
                quote!(tokio::select! { a = one => a, b = two => b };),
                "at random",
            ),
            (quote!(futures::select! { a = one => a };), "at random"),
            (quote!(tokio::join!(one, two);), "tokio::join!"),
            (quote!(tokio::try_join!(one, two);), "tokio::try_join!"),
            (quote!(::tokio::join!(one, two);), "tokio::join!"),
            (
                quote!(
                    use tokio::join;
                ),
                "tokio::join!",
            ),
            (
                quote!(
                    use tokio::try_join as both;
                ),
                "tokio::try_join!",
            ),
            (
                quote!(
                    use tokio::spawn as go;
                ),
                "spawn",
            ),
            (
                quote!(
                    use tokio::select;
                ),
                "at random",
            ),
            (
                quote!(
                    use tokio::time::{self, sleep};
                ),
                "timers",
            ),
            (
                quote!(
                    use rand::*;
                ),
                "randomness",
            ),
            (quote!(println!("{:?}", tokio::spawn(async {}));), "spawn"),
            (
                quote!(workflow::join!(step(), tokio::time::sleep(duration));),
                "timers",
            ),
            (
                quote!(workflow::select! { () = tokio::time::sleep(duration) => () };),
                "timers",
            ),
            (
                quote!(select! { () = one, if rand::random() => (), else => () };),
                "randomness",
            ),
            (
                quote!(select! { () = one => (), else => tokio::spawn(work) };),
                "spawn",
            ),
        ];
        for (body, expected) in refused {
            let error = check(body.clone()).expect_err(&body.to_string());
            assert!(error.contains(expected), "{body}: {error}");
        }
    }

    #[test]
    fn accepts_workflow_operations() {
        let accepted = [
            quote!(workflow::sleep(Duration::from_secs(1)).await;),
            quote!(let now = workflow::now();),
            quote!(workflow::select! { a = one => a, b = two => b };),
            quote!(select! { a = one => a };),
            quote!(select! { biased; Some(a) = one, if ready => a, else => 0 };),
            quote!(tokio::select! { biased; a = one => a, b = two => b };),
            quote!(futures::select_biased! { a = one => a };),
            quote!(join!(one, two);),
            quote!(workflow::try_join!(one, two);),
            quote!(futures::join!(one, two);),
            quote!(let address = std::net::Ipv4Addr::new(127, 0, 0, 1);),
            quote!(generator.resume(value);),
            quote!(let signal = workflow::AbortSignal::timeout(duration);),
            quote!(
                use std::collections::HashMap;
            ),
        ];
        for body in accepted {
            check(body.clone()).unwrap_or_else(|error| panic!("{body}: {error}"));
        }
    }

    #[test]
    fn ends_a_block_handler_with_its_block() {
        let branches: Branches = syn::parse2(quote! {
            _ = one => {}
            () = two => { three() }
            else => {}
        })
        .unwrap();
        assert_eq!(branches.branches.len(), 2);
        assert!(branches.otherwise.is_some());
    }

    #[test]
    fn reports_every_refused_use() {
        let item: ItemFn = syn::parse2(quote! {
            async fn run() {
                tokio::spawn(async {});
                let now = std::time::SystemTime::now();
            }
        })
        .unwrap();
        let errors = reject_nondeterminism(&item).unwrap_err();
        assert_eq!(errors.into_iter().count(), 2);
    }
}
