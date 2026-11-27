//! `#[derive(Encode, Decode)]` for dimeDB: the encodings a program's state,
//! commands, changes and replies are stored and hashed in.
//!
//! The format is plain, and follows the source:
//!
//! - a struct is its fields, in the order they are declared;
//! - an enum is the tag of its variant, one byte, then that variant's fields.
//!
//! Every variant names its tag, `#[dimedb(tag = 3)]`, so that reordering the
//! variants changes nothing. Reordering, adding, removing or retyping fields,
//! or changing a tag, does change the format: raise `Program::VERSION` when
//! that happens to anything that is stored.
//!
//! The generated code names `::dimedb`, which must be a dependency.

use proc_macro::TokenStream;
use proc_macro2::{Span, TokenStream as Tokens};
use quote::{format_ident, quote};
use syn::{
    Attribute, Data, DeriveInput, Error, Fields, GenericParam, Generics, Ident, LitInt, Result,
    parse_macro_input, parse_quote,
};

#[proc_macro_derive(Encode, attributes(dimedb))]
pub fn derive_encode(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    encode(&input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

#[proc_macro_derive(Decode, attributes(dimedb))]
pub fn derive_decode(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    decode(&input)
        .unwrap_or_else(Error::into_compile_error)
        .into()
}

/// One variant of an enum, or the whole of a struct.
struct Shape<'a> {
    /// `Self::Name` for a variant, `Self` for a struct.
    path: Tokens,
    fields: &'a Fields,
    /// For a variant.
    tag: Option<u8>,
}

/// The shapes a type can take, in the order declared.
fn shapes(input: &DeriveInput) -> Result<Vec<Shape<'_>>> {
    match &input.data {
        Data::Struct(data) => {
            refuse_tag(&input.attrs, "a struct has no tag: only enum variants do")?;
            for field in &data.fields {
                refuse_tag(&field.attrs, "a field has no tag: only enum variants do")?;
            }
            Ok(vec![Shape {
                path: quote!(Self),
                fields: &data.fields,
                tag: None,
            }])
        }
        Data::Enum(data) => {
            refuse_tag(&input.attrs, "put a tag on each variant, not on the enum")?;
            let mut shapes: Vec<Shape<'_>> = Vec::new();
            let mut used: Vec<(u8, &Ident)> = Vec::new();
            for variant in &data.variants {
                for field in &variant.fields {
                    refuse_tag(&field.attrs, "a field has no tag: only enum variants do")?;
                }
                let tag = tag(&variant.attrs)?.ok_or_else(|| {
                    Error::new_spanned(
                        &variant.ident,
                        "every variant needs a tag, such as #[dimedb(tag = 1)], \
                         so that its encoding does not depend on where it is declared",
                    )
                })?;
                if let Some((_, other)) = used.iter().find(|(t, _)| *t == tag) {
                    return Err(Error::new_spanned(
                        &variant.ident,
                        format!("tag {tag} is already used by {other}"),
                    ));
                }
                let ident = &variant.ident;
                used.push((tag, ident));
                shapes.push(Shape {
                    path: quote!(Self::#ident),
                    fields: &variant.fields,
                    tag: Some(tag),
                });
            }
            Ok(shapes)
        }
        Data::Union(data) => Err(Error::new_spanned(
            data.union_token,
            "a union cannot be encoded: nothing says which field it holds",
        )),
    }
}

/// The tag in `#[dimedb(tag = N)]`, if there is one.
fn tag(attrs: &[Attribute]) -> Result<Option<u8>> {
    let mut found = None;
    for attr in attrs.iter().filter(|a| a.path().is_ident("dimedb")) {
        attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident("tag") {
                return Err(meta.error("the only setting is `tag`"));
            }
            if found.is_some() {
                return Err(meta.error("a variant has one tag"));
            }
            let lit: LitInt = meta.value()?.parse()?;
            let tag = lit
                .base10_parse::<u8>()
                .map_err(|_| Error::new_spanned(&lit, "a tag is a number from 0 to 255"))?;
            found = Some(tag);
            Ok(())
        })?;
    }
    Ok(found)
}

/// Refuses `#[dimedb(..)]` where it means nothing.
fn refuse_tag(attrs: &[Attribute], why: &str) -> Result<()> {
    match attrs.iter().find(|a| a.path().is_ident("dimedb")) {
        Some(attr) => Err(Error::new_spanned(attr, why)),
        None => Ok(()),
    }
}

/// Names to bind a shape's fields to, which cannot clash with the generated
/// code's own, and the pattern that binds them.
fn bindings(shape: &Shape<'_>) -> (Vec<Ident>, Tokens) {
    let names: Vec<Ident> = (0..shape.fields.len())
        .map(|i| format_ident!("__dimedb_{}", i))
        .collect();
    let path = &shape.path;
    let pattern = match shape.fields {
        Fields::Named(fields) => {
            let idents = fields.named.iter().map(|f| f.ident.as_ref());
            quote!(#path { #(#idents: #names),* })
        }
        Fields::Unnamed(_) => quote!(#path ( #(#names),* )),
        Fields::Unit => quote!(#path),
    };
    (names, pattern)
}

/// `generics` with `bound` on every type parameter.
fn bounded(generics: &Generics, bound: Tokens) -> Generics {
    let mut generics = generics.clone();
    for param in &mut generics.params {
        if let GenericParam::Type(param) = param {
            param.bounds.push(parse_quote!(#bound));
        }
    }
    generics
}

fn encode(input: &DeriveInput) -> Result<Tokens> {
    let shapes = shapes(input)?;
    let arms = shapes.iter().map(|shape| {
        let (names, pattern) = bindings(shape);
        let tag = shape
            .tag
            .map(|tag| quote!(::dimedb::wire::Encode::encode(&#tag, __dimedb_out);));
        quote! {
            #pattern => {
                #tag
                #(::dimedb::wire::Encode::encode(#names, __dimedb_out);)*
            }
        }
    });
    let name = &input.ident;
    let generics = bounded(&input.generics, quote!(::dimedb::wire::Encode));
    let (impl_generics, type_generics, where_clause) = generics.split_for_impl();
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics ::dimedb::wire::Encode for #name #type_generics #where_clause {
            fn encode(&self, __dimedb_out: &mut ::std::vec::Vec<u8>) {
                match self {
                    #(#arms)*
                }
            }
        }
    })
}

fn decode(input: &DeriveInput) -> Result<Tokens> {
    let shapes = shapes(input)?;
    // Each field is read in the order declared, one statement at a time.
    let build = |shape: &Shape<'_>| {
        let (names, pattern) = bindings(shape);
        quote! {{
            #(let #names = ::dimedb::wire::Decode::decode(__dimedb_input)?;)*
            ::std::option::Option::Some(#pattern)
        }}
    };
    let body = match &input.data {
        Data::Struct(_) => build(&shapes[0]),
        _ => {
            let arms = shapes.iter().map(|shape| {
                let tag = shape.tag.expect("a variant has a tag");
                let build = build(shape);
                quote!(#tag => #build,)
            });
            let tag = Ident::new("__dimedb_tag", Span::call_site());
            quote! {
                let #tag: u8 = ::dimedb::wire::Decode::decode(__dimedb_input)?;
                match #tag {
                    #(#arms)*
                    _ => ::std::option::Option::None,
                }
            }
        }
    };
    let name = &input.ident;
    let generics = bounded(&input.generics, quote!(::dimedb::wire::Decode));
    let (impl_generics, type_generics, where_clause) = generics.split_for_impl();
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics ::dimedb::wire::Decode for #name #type_generics #where_clause {
            fn decode(
                __dimedb_input: &mut ::dimedb::wire::Reader<'_>,
            ) -> ::std::option::Option<Self> {
                #body
            }
        }
    })
}
