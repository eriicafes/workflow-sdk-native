//! Derives the protocol's `cbor::Decode`.

use proc_macro2::{Span, TokenStream};
use quote::{format_ident, quote};
use syn::punctuated::Punctuated;
use syn::{Attribute, Data, DeriveInput, Error, Field, Fields, Lit, Meta, Result, Token, Type};

/// Derives `cbor::Decode` for a type of the protocol from the attributes of
/// its serde derive, which reads the same input. A map's entries are read by
/// one loop all types share, so a type adds only a table of its fields' names
/// and a call for each field.
///
/// `#[decode(content_alias = "name")]` on an enum names another key its
/// variants' content may be under.
#[proc_macro_derive(Decode, attributes(serde, decode))]
pub fn decode(input: proc_macro::TokenStream) -> proc_macro::TokenStream {
    expand(syn::parse_macro_input!(input as DeriveInput))
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// The serde attributes the derive reads, of a container, variant or field.
#[derive(Default)]
struct Attrs {
    rename: Option<String>,
    rename_all: Option<String>,
    rename_all_fields: Option<String>,
    tag: Option<String>,
    content: Option<String>,
    /// `default`, with the path of `default = "path"`.
    default: Option<Option<syn::Path>>,
    deserialize_with: Option<syn::Path>,
    /// Another name of the content.
    content_alias: Option<String>,
    flatten: bool,
}

fn attrs(attributes: &[Attribute]) -> Result<Attrs> {
    let mut attrs = Attrs::default();
    for attribute in attributes {
        if attribute.path().is_ident("decode") {
            attribute.parse_nested_meta(|meta| {
                if meta.path.is_ident("content_alias") {
                    attrs.content_alias = Some(meta.value()?.parse::<syn::LitStr>()?.value());
                } else {
                    return Err(meta.error("not an attribute of Decode"));
                }
                Ok(())
            })?;
            continue;
        }
        if !attribute.path().is_ident("serde") {
            continue;
        }
        let metas = attribute.parse_args_with(Punctuated::<Meta, Token![,]>::parse_terminated)?;
        for meta in metas {
            let name = meta.path().require_ident()?.to_string();
            let value = match &meta {
                Meta::NameValue(pair) => match ungrouped(&pair.value) {
                    syn::Expr::Lit(syn::ExprLit {
                        lit: Lit::Str(text),
                        ..
                    }) => Some(text),
                    other => return Err(Error::new_spanned(other, "expected a string")),
                },
                _ => None,
            };
            let text = value.map(syn::LitStr::value);
            match name.as_str() {
                "rename" => attrs.rename = text,
                "rename_all" | "rename_all_fields"
                    if !matches!(
                        text.as_deref(),
                        Some("camelCase" | "lowercase" | "snake_case")
                    ) =>
                {
                    return Err(Error::new_spanned(meta, "not supported by Decode"));
                }
                "rename_all" => attrs.rename_all = text,
                "rename_all_fields" => attrs.rename_all_fields = text,
                "flatten" => attrs.flatten = true,
                "tag" => attrs.tag = text,
                "content" => attrs.content = text,
                "default" => {
                    attrs.default = Some(value.map(syn::LitStr::parse).transpose()?);
                }
                "deserialize_with" => {
                    attrs.deserialize_with = value.map(syn::LitStr::parse).transpose()?;
                }
                // The types these modules write as serde can't are read as
                // `Decode` reads the field's type.
                "with" | "transparent" | "skip_serializing_if" => {}
                _ => return Err(Error::new_spanned(meta, "not supported by Decode")),
            }
        }
    }
    Ok(attrs)
}

/// The expression in the groups a `macro_rules!` macro puts its literals in.
fn ungrouped(expr: &syn::Expr) -> &syn::Expr {
    match expr {
        syn::Expr::Group(group) => ungrouped(&group.expr),
        expr => expr,
    }
}

/// Reports whether the type is one of the common ones with a `Default`. A
/// required field of another is kept as an `Option` until the map is read.
fn has_default(ty: &Type) -> bool {
    const TYPES: &[&str] = &[
        "bool",
        "u8",
        "u16",
        "u32",
        "u64",
        "i64",
        "f64",
        "String",
        "Vec",
        "BTreeMap",
        "Option",
        "Timestamp",
        "Millis",
        "Payload",
        "EncodedValue",
        "RunId",
        "StepId",
        "HookId",
        "WaitId",
        "EventId",
        "CorrelationId",
    ];
    matches!(ty, Type::Path(path) if path.path.segments.last()
        .is_some_and(|last| TYPES.iter().any(|name| last.ident == name)))
}

fn expand(input: DeriveInput) -> Result<TokenStream> {
    let container = attrs(&input.attrs)?;
    let name = &input.ident;
    let params: Vec<_> = input
        .generics
        .type_params()
        .map(|param| &param.ident)
        .collect();
    let (impl_generics, type_generics, _) = input.generics.split_for_impl();
    let mut items = TokenStream::new();
    let body = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                quote!(crate::cbor::Decode::decode(reader).map(Self))
            }
            Fields::Named(fields) => {
                let map = Map::new(fields.named.iter(), container.rename_all.as_deref())?;
                if map.fields.iter().any(|field| field.slot) {
                    map.read(&quote!(#name))
                } else {
                    let (fields, body) = map.read_in_place(&quote! {
                        impl #impl_generics crate::cbor::ReadFields for #name #type_generics
                        where #(#params: crate::cbor::Decode),*
                    });
                    items = fields;
                    body
                }
            }
            _ => return Err(Error::new(Span::call_site(), "not supported by Decode")),
        },
        Data::Enum(data) => read_enum(name, data, &container)?,
        Data::Union(_) => return Err(Error::new(Span::call_site(), "not supported by Decode")),
    };
    Ok(quote! {
        const _: () = {
            #items
            impl #impl_generics crate::cbor::Decode for #name #type_generics
            where #(#params: crate::cbor::Decode),*
            {
                fn decode(
                    reader: &mut crate::cbor::Reader<'_>,
                ) -> Result<Self, crate::cbor::Error> {
                    #body
                }
            }
        };
    })
}

/// Reads an enum of names alone from its name, one with a tag from a map,
/// and any other from a map of its variant's name to its content.
fn read_enum(name: &syn::Ident, data: &syn::DataEnum, container: &Attrs) -> Result<TokenStream> {
    let mut names = Vec::new();
    let mut arms = Vec::new();
    let tagged = container.tag.is_some();
    // Of an enum without a tag, one with content is not of names alone.
    let mixed = (data.variants.iter()).any(|variant| !matches!(variant.fields, Fields::Unit));
    for (index, variant) in data.variants.iter().enumerate() {
        let attrs = attrs(&variant.attrs)?;
        names.push(attrs.rename.unwrap_or_else(|| {
            rename_variant(&variant.ident.to_string(), container.rename_all.as_deref())
        }));
        let ident = &variant.ident;
        let rename = attrs
            .rename_all
            .as_deref()
            .or(container.rename_all_fields.as_deref());
        arms.push(match &variant.fields {
            Fields::Unit if container.content.is_some() || (mixed && !tagged) => quote! {
                #index => {
                    if present {
                        reader.skip()?;
                    }
                    Self::#ident
                }
            },
            Fields::Unit if tagged => quote!(#index => {
                reader.skip()?;
                Self::#ident
            }),
            Fields::Unit => quote!(#index => Self::#ident),
            Fields::Unnamed(fields) if fields.unnamed.len() == 1 => {
                if container.content.is_some() {
                    quote!(#index => Self::#ident(crate::cbor::decode_content(reader, present)?))
                } else if !tagged {
                    quote!(#index => {
                        crate::cbor::needs_content(present)?;
                        Self::#ident(crate::cbor::Decode::decode(reader)?)
                    })
                } else {
                    quote!(#index => Self::#ident(crate::cbor::Decode::decode(reader)?))
                }
            }
            Fields::Named(fields) if tagged => {
                let read = Map::new(fields.named.iter(), rename)?.read(&quote!(#name::#ident));
                let content = container.content.is_some().then(|| {
                    quote! {
                        let mut empty = crate::cbor::Reader::empty();
                        let reader = if present { &mut *reader } else { &mut empty };
                    }
                });
                quote!(#index => {
                    fn variant(
                        reader: &mut crate::cbor::Reader<'_>,
                    ) -> Result<#name, crate::cbor::Error> {
                        #read
                    }
                    #content
                    variant(reader)?
                })
            }
            _ => return Err(Error::new_spanned(variant, "not supported by Decode")),
        });
    }
    let table = quote!(const NAMES: &[&str] = &[#(#names),*];);
    let arms = quote!(#(#arms,)* _ => unreachable!("a variant is one of the names"));
    let alias = container.content_alias.iter();
    Ok(match (&container.tag, &container.content) {
        (Some(tag), Some(content)) => quote! {
            #table
            let (index, present, rest) = reader.content(&[#tag, #content #(, #alias)*], NAMES)?;
            let value = match index { #arms };
            reader.finish(rest)?;
            Ok(value)
        },
        (Some(tag), None) => quote! {
            #table
            Ok(match reader.tag(#tag, NAMES)? { #arms })
        },
        (None, _) if !mixed => quote! {
            #table
            Ok(match reader.name(NAMES)? { #arms })
        },
        (None, _) => quote! {
            #table
            let (index, present, rest) = reader.variant(NAMES)?;
            let value = match index { #arms };
            reader.finish(rest)?;
            Ok(value)
        },
    })
}

/// The fields a map is read into.
struct Map<'a> {
    fields: Vec<MapField<'a>>,
    /// Those read from the same map, of their own.
    flattened: Vec<&'a syn::Ident>,
}

struct MapField<'a> {
    ident: &'a syn::Ident,
    ty: &'a Type,
    name: String,
    required: bool,
    default: TokenStream,
    slot: bool,
    with: Option<syn::Path>,
}

impl<'a> Map<'a> {
    fn new(fields: impl Iterator<Item = &'a Field>, rename: Option<&str>) -> Result<Self> {
        let mut read = Vec::new();
        let mut flattened = Vec::new();
        for field in fields {
            let attrs = attrs(&field.attrs)?;
            let ident = field.ident.as_ref().expect("the field is named");
            if attrs.flatten {
                flattened.push(ident);
                continue;
            }
            let optional = matches!(&field.ty, Type::Path(path)
                    if path.path.segments.last().is_some_and(|last| last.ident == "Option"));
            let required =
                attrs.default.is_none() && (!optional || attrs.deserialize_with.is_some());
            read.push(MapField {
                ident,
                ty: &field.ty,
                name: attrs
                    .rename
                    .unwrap_or_else(|| rename_field(&ident.to_string(), rename)),
                required,
                default: match attrs.default {
                    Some(Some(path)) => quote!(#path()),
                    _ => quote!(::core::default::Default::default()),
                },
                slot: required && !has_default(&field.ty),
                with: attrs.deserialize_with,
            });
        }
        if let Some(field) = read.get(64) {
            return Err(Error::new_spanned(field.ident, "more than 64 fields"));
        }
        Ok(Map {
            fields: read,
            flattened,
        })
    }

    fn table(&self) -> TokenStream {
        let names = self.fields.iter().map(|field| &field.name);
        let required = self
            .fields
            .iter()
            .enumerate()
            .filter(|(_, field)| field.required)
            .fold(0u64, |bits, (index, _)| bits | 1 << index);
        quote!(&crate::cbor::Shape { names: &[#(#names),*], required: #required })
    }

    fn arms(&self) -> TokenStream {
        let arms = self.fields.iter().enumerate().map(|(index, field)| {
            let ident = field.ident;
            match (&field.with, field.slot) {
                (Some(with), false) => quote!(#index => self.#ident = #with(reader)?),
                (Some(with), true) => quote!(#index => self.#ident = Some(#with(reader)?)),
                (None, false) => {
                    quote!(#index => return crate::cbor::decode_into(&mut self.#ident, reader))
                }
                (None, true) => {
                    quote!(#index => return crate::cbor::decode_some(&mut self.#ident, reader))
                }
            }
        });
        quote!(#(#arms,)* _ => {})
    }

    fn read_in_place(&self, imp: &TokenStream) -> (TokenStream, TokenStream) {
        let (table, arms) = (self.table(), self.arms());
        let init = self.fields.iter().map(|field| {
            let (ident, default) = (field.ident, &field.default);
            quote!(#ident: #default)
        });
        let items = quote! {
            #imp {
                #[allow(unused_variables)]
                fn read(
                    &mut self,
                    index: usize,
                    reader: &mut crate::cbor::Reader<'_>,
                ) -> Result<(), crate::cbor::Error> {
                    match index { #arms }
                    Ok(())
                }
            }
        };
        let flattened = &self.flattened;
        let body = quote! {
            #(let #flattened = reader.flattened()?;)*
            let mut value = Self { #(#flattened,)* #(#init),* };
            crate::cbor::read_map(reader, #table, &mut value)?;
            Ok(value)
        };
        (items, body)
    }

    /// Reads the fields on their own, then builds `constructor` of them.
    fn read(&self, constructor: &TokenStream) -> TokenStream {
        let (table, arms) = (self.table(), self.arms());
        let idents: Vec<_> = self.fields.iter().map(|field| field.ident).collect();
        let types = self.fields.iter().map(|field| {
            let ty = field.ty;
            if field.slot {
                quote!(Option<#ty>)
            } else {
                quote!(#ty)
            }
        });
        let init = self.fields.iter().map(|field| {
            if field.slot {
                quote!(None)
            } else {
                field.default.clone()
            }
        });
        let build = self.fields.iter().map(|field| {
            let ident = field.ident;
            if field.slot {
                quote!(#ident: read.#ident.expect("a required field was read"))
            } else {
                quote!(#ident: read.#ident)
            }
        });
        let read = format_ident!("Read");
        quote! {
            struct #read { #(#idents: #types),* }
            impl crate::cbor::ReadFields for #read {
                #[allow(unused_variables)]
                fn read(
                    &mut self,
                    index: usize,
                    reader: &mut crate::cbor::Reader<'_>,
                ) -> Result<(), crate::cbor::Error> {
                    match index { #arms }
                    Ok(())
                }
            }
            let mut read = #read { #(#idents: #init),* };
            crate::cbor::read_map(reader, #table, &mut read)?;
            Ok(#constructor { #(#build),* })
        }
    }
}

/// Names a field, in snake case, as serde does.
fn rename_field(name: &str, rule: Option<&str>) -> String {
    let name = name.trim_start_matches("r#");
    match rule {
        Some("camelCase") => {
            let mut upper = false;
            let mut renamed = String::new();
            for c in name.chars() {
                match c {
                    '_' => upper = true,
                    _ if upper => {
                        renamed.push(c.to_ascii_uppercase());
                        upper = false;
                    }
                    _ => renamed.push(c),
                }
            }
            renamed
        }
        _ => name.to_owned(),
    }
}

/// Names a variant, in Pascal case, as serde does.
fn rename_variant(name: &str, rule: Option<&str>) -> String {
    match rule {
        Some("camelCase") => name[..1].to_ascii_lowercase() + &name[1..],
        Some("lowercase") => name.to_ascii_lowercase(),
        Some("snake_case") => {
            let mut renamed = String::new();
            for (at, c) in name.char_indices() {
                if at > 0 && c.is_ascii_uppercase() {
                    renamed.push('_');
                }
                renamed.push(c.to_ascii_lowercase());
            }
            renamed
        }
        _ => name.to_owned(),
    }
}
