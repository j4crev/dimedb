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
//! `#[derive(Tables)]` makes a struct of tables a program's state: see
//! `dimedb::table`.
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

#[proc_macro_derive(Tables, attributes(dimedb))]
pub fn derive_tables(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    tables(&input)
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
    let layout_hash = {
        let mut sorted: Vec<&Shape<'_>> = shapes.iter().collect();
        sorted.sort_by_key(|s| s.tag);
        let kind = match &input.data {
            Data::Struct(_) => "struct",
            _ => "enum",
        };
        let steps = sorted.iter().map(|shape| {
            let tag_mix = shape.tag.map(|t| {
                let t64 = u64::from(t);
                quote!(h = ::dimedb::wire::layout_hash_u64(h, #t64);)
            });
            let field_mix = shape.fields.iter().enumerate().map(|(i, f)| {
                let ty = &f.ty;
                let fname = f
                    .ident
                    .as_ref()
                    .map(|id| id.to_string())
                    .unwrap_or_else(|| i.to_string());
                quote! {
                    h = ::dimedb::wire::layout_hash_bytes(h, #fname.as_bytes());
                    h = ::dimedb::wire::layout_hash_u64(h, <#ty as ::dimedb::wire::Encode>::LAYOUT_HASH);
                }
            });
            let count = shape.fields.len() as u64;
            quote! {
                #tag_mix
                h = ::dimedb::wire::layout_hash_u64(h, #count);
                #(#field_mix)*
            }
        });
        quote! {{
            let mut h = ::dimedb::wire::layout_hash_init(#kind);
            #(#steps)*
            h
        }}
    };
    let name = &input.ident;
    let generics = bounded(&input.generics, quote!(::dimedb::wire::Encode));
    let (impl_generics, type_generics, where_clause) = generics.split_for_impl();
    Ok(quote! {
        #[automatically_derived]
        impl #impl_generics ::dimedb::wire::Encode for #name #type_generics #where_clause {
            const LAYOUT_HASH: u64 = #layout_hash;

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

/// The one setting in `#[dimedb(..)]` attributes, which must be `name`, and
/// what follows its `=`, parsed as `T`.
fn setting<T: syn::parse::Parse>(attrs: &[Attribute], name: &str) -> Result<Option<T>> {
    let mut found = None;
    for attr in attrs.iter().filter(|a| a.path().is_ident("dimedb")) {
        attr.parse_nested_meta(|meta| {
            if !meta.path.is_ident(name) {
                return Err(meta.error(format!("the only setting here is `{name}`")));
            }
            if found.is_some() {
                return Err(meta.error(format!("`{name}` is given once")));
            }
            found = Some(meta.value()?.parse()?);
            Ok(())
        })?;
    }
    Ok(found)
}

/// `seat_count` as `SeatCount`.
fn camel(ident: &Ident) -> Ident {
    let name = ident.to_string();
    let name = name.trim_start_matches("r#");
    let mut out = String::new();
    for word in name.split('_').filter(|w| !w.is_empty()) {
        let mut chars = word.chars();
        if let Some(first) = chars.next() {
            out.extend(first.to_uppercase());
            out.push_str(chars.as_str());
        }
    }
    Ident::new(&out, ident.span())
}

/// A table of the state: its field, its tag, its type and its variant of the
/// writes.
struct TableField<'a> {
    field: &'a Ident,
    tag: u8,
    ty: &'a syn::Type,
    variant: Ident,
}

fn tables(input: &DeriveInput) -> Result<Tokens> {
    let name = &input.ident;
    let fields = match &input.data {
        Data::Struct(data) => match &data.fields {
            Fields::Named(fields) => &fields.named,
            other => {
                return Err(Error::new_spanned(
                    other,
                    "a state's tables need names: use a struct with named fields",
                ));
            }
        },
        _ => {
            return Err(Error::new_spanned(
                name,
                "a state is a struct whose fields are tables",
            ));
        }
    };
    if !input.generics.params.is_empty() {
        return Err(Error::new_spanned(
            &input.generics,
            "a state of tables cannot be generic",
        ));
    }
    let writes: Ident = setting(&input.attrs, "writes")?.ok_or_else(|| {
        Error::new_spanned(
            name,
            "name the type of a write to the state, such as #[dimedb(writes = Write)]",
        )
    })?;

    let mut tables: Vec<TableField<'_>> = Vec::new();
    for field in fields {
        let ident = field.ident.as_ref().expect("named fields have names");
        let lit: LitInt = setting(&field.attrs, "table")?.ok_or_else(|| {
            Error::new_spanned(
                ident,
                "every field is a table with a tag, such as #[dimedb(table = 1)], \
                 so that its rows do not depend on where it is declared",
            )
        })?;
        let tag = lit
            .base10_parse::<u8>()
            .map_err(|_| Error::new_spanned(&lit, "a tag is a number from 0 to 255"))?;
        if let Some(other) = tables.iter().find(|t| t.tag == tag) {
            return Err(Error::new_spanned(
                ident,
                format!("table {tag} is already `{}`", other.field),
            ));
        }
        tables.push(TableField {
            field: ident,
            tag,
            ty: &field.ty,
            variant: camel(ident),
        });
    }
    if tables.len() > 255 {
        return Err(Error::new_spanned(name, "a state has at most 255 tables"));
    }

    let vis = &input.vis;
    let count = tables.len() as u8;
    let variants = tables.iter().map(|t| {
        let (variant, ty, field, tag) = (&t.variant, t.ty, t.field, t.tag);
        let doc = format!("A write to `{field}`, table {tag}.");
        quote! {
            #[doc = #doc]
            #variant(<#ty as ::dimedb::table::Rows>::Row)
        }
    });
    let encode_arms = tables.iter().map(|t| {
        let (variant, tag) = (&t.variant, t.tag);
        quote! {
            Self::#variant(row) => {
                ::dimedb::wire::Encode::encode(&#tag, out);
                ::dimedb::wire::Encode::encode(row, out);
            }
        }
    });
    let decode_arms = tables.iter().map(|t| {
        let (variant, tag) = (&t.variant, t.tag);
        quote!(#tag => ::std::option::Option::Some(
            Self::#variant(::dimedb::wire::Decode::decode(input)?)
        ),)
    });
    let encode_tables = tables.iter().map(|t| {
        let (field, tag) = (t.field, t.tag);
        quote! {
            ::dimedb::wire::Encode::encode(&#tag, out);
            ::dimedb::wire::Encode::encode(&self.#field, out);
        }
    });
    let decode_tables = tables.iter().map(|t| {
        let (field, tag) = (t.field, t.tag);
        quote!(#tag => state.#field = ::dimedb::wire::Decode::decode(input)?,)
    });
    let apply_arms = tables.iter().map(|t| {
        let (variant, field, ty) = (&t.variant, t.field, t.ty);
        quote!(#writes::#variant(row) => <#ty as ::dimedb::table::Rows>::apply(&mut self.#field, row),)
    });
    let delta_arms = tables.iter().map(|t| {
        let (variant, field, ty) = (&t.variant, t.field, t.ty);
        quote!(#writes::#variant(row) => <#ty as ::dimedb::table::Rows>::row_delta(&self.#field, row),)
    });
    let tag_arms = tables.iter().map(|t| {
        let (variant, tag) = (&t.variant, t.tag);
        quote!(#writes::#variant(_) => #tag,)
    });
    let order_arms = tables.iter().map(|t| {
        let (variant, ty) = (&t.variant, t.ty);
        quote!((#writes::#variant(a), #writes::#variant(b)) =>
            <#ty as ::dimedb::table::Rows>::order(a, b),)
    });
    let doc = format!("A write to one row of one table of [`{name}`].");
    let mut tags: Vec<u8> = tables.iter().map(|t| t.tag).collect();
    tags.sort_unstable();
    let mut sorted_tables: Vec<&TableField<'_>> = tables.iter().collect();
    sorted_tables.sort_by_key(|t| t.tag);
    let table_layouts = sorted_tables.iter().map(|t| {
        let (tag, ty) = (t.tag, t.ty);
        quote!((#tag, <#ty as ::dimedb::wire::Encode>::LAYOUT_HASH))
    });
    let state_layout_hash = {
        let steps = sorted_tables.iter().map(|t| {
            let tag = u64::from(t.tag);
            let ty = t.ty;
            quote! {
                h = ::dimedb::wire::layout_hash_u64(h, #tag);
                h = ::dimedb::wire::layout_hash_u64(h, <#ty as ::dimedb::wire::Encode>::LAYOUT_HASH);
            }
        });
        quote! {{
            let mut h = ::dimedb::wire::layout_hash_init("Tables");
            #(#steps)*
            h
        }}
    };
    let count_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::row_count(&self.#field),)
    });
    let last_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::last_key(&self.#field),)
    });
    let copy_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::copy_rows(&self.#field, after, max, out),)
    });
    let copy_stream_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::copy_rows_streaming(&self.#field, after, max_rows, chunk_rows, buf, emit),)
    });
    let load_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::load_rows(&mut self.#field, count, input),)
    });
    let load_bulk_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::load_rows_bulk(&mut self.#field, count, input),)
    });
    let finish_bulk_stmts = tables.iter().map(|t| {
        let (field, ty) = (t.field, t.ty);
        quote!(<#ty as ::dimedb::table::Rows>::finish_bulk_load(&mut self.#field);)
    });
    let cmp_arms = tables.iter().map(|t| {
        let (ty, tag) = (t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::key_cmp(a, b),)
    });
    let get_enc_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::get_encoded(&self.#field, key, out),)
    });
    let find_enc_arms = tables.iter().map(|t| {
        let (field, ty, tag) = (t.field, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::find_encoded(&self.#field, index_key, out),)
    });
    let dec_put_arms = tables.iter().map(|t| {
        let (variant, ty, tag) = (&t.variant, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::decode_put(key, val).map(#writes::#variant),)
    });
    let dec_del_arms = tables.iter().map(|t| {
        let (variant, ty, tag) = (&t.variant, t.ty, t.tag);
        quote!(#tag => <#ty as ::dimedb::table::Rows>::decode_delete(key).map(#writes::#variant),)
    });
    let fork_fields = tables.iter().map(|t| {
        let (field, ty) = (t.field, t.ty);
        quote!(#field: <#ty as ::dimedb::table::Rows>::fork_overlay(&self.#field),)
    });
    let overlay_write_stmts = tables.iter().map(|t| {
        let (field, variant, ty) = (t.field, &t.variant, t.ty);
        quote!(
            for __row in <#ty as ::dimedb::table::Rows>::overlay_writes(&self.#field) {
                __out.push(#writes::#variant(__row));
            }
        )
    });

    Ok(quote! {
        #[doc = #doc]
        #[derive(Debug, Clone, PartialEq, Eq)]
        #vis enum #writes {
            #(#variants,)*
        }

        /// The table's tag, then the row.
        #[automatically_derived]
        impl ::dimedb::wire::Encode for #writes {
            fn encode(&self, out: &mut ::std::vec::Vec<u8>) {
                match self {
                    #(#encode_arms)*
                }
            }
        }

        #[automatically_derived]
        impl ::dimedb::wire::Decode for #writes {
            fn decode(input: &mut ::dimedb::wire::Reader<'_>) -> ::std::option::Option<Self> {
                let tag: u8 = ::dimedb::wire::Decode::decode(input)?;
                match tag {
                    #(#decode_arms)*
                    _ => ::std::option::Option::None,
                }
            }
        }

        /// How many tables, then each with its tag.
        #[automatically_derived]
        impl ::dimedb::wire::Encode for #name {
            const LAYOUT_HASH: u64 = #state_layout_hash;

            fn encode(&self, out: &mut ::std::vec::Vec<u8>) {
                ::dimedb::wire::Encode::encode(&#count, out);
                #(#encode_tables)*
            }
        }

        /// A table missing from what was stored, as one added since, is empty.
        /// One that is not known, or comes twice, is refused.
        #[automatically_derived]
        impl ::dimedb::wire::Decode for #name {
            fn decode(input: &mut ::dimedb::wire::Reader<'_>) -> ::std::option::Option<Self> {
                let mut state = <Self as ::std::default::Default>::default();
                let mut seen = [false; 256];
                let count: u8 = ::dimedb::wire::Decode::decode(input)?;
                for _ in 0..count {
                    let tag: u8 = ::dimedb::wire::Decode::decode(input)?;
                    if ::std::mem::replace(&mut seen[usize::from(tag)], true) {
                        return ::std::option::Option::None;
                    }
                    match tag {
                        #(#decode_tables)*
                        _ => return ::std::option::Option::None,
                    }
                }
                ::std::option::Option::Some(state)
            }
        }

        #[automatically_derived]
        impl ::dimedb::table::Tables for #name {
            type Write = #writes;

            fn apply(&mut self, write: &#writes) {
                match write {
                    #(#apply_arms)*
                }
            }

            fn order(a: &#writes, b: &#writes) -> ::std::cmp::Ordering {
                fn table(write: &#writes) -> u8 {
                    match write {
                        #(#tag_arms)*
                    }
                }
                // With one table, the last arm is never reached.
                #[allow(unreachable_patterns)]
                match (a, b) {
                    #(#order_arms)*
                    _ => table(a).cmp(&table(b)),
                }
            }

            const TAGS: &'static [u8] = &[#(#tags),*];

            const TABLE_LAYOUTS: &'static [(u8, u64)] = &[#(#table_layouts),*];

            fn rows_in(&self, table: u8) -> usize {
                match table {
                    #(#count_arms)*
                    _ => 0,
                }
            }

            fn row_delta(&self, write: &#writes) -> i64 {
                match write {
                    #(#delta_arms)*
                }
            }

            fn last_key(&self, table: u8) -> ::std::option::Option<::std::vec::Vec<u8>> {
                match table {
                    #(#last_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn copy_rows(
                &self,
                table: u8,
                after: ::std::option::Option<&[u8]>,
                max: usize,
                out: &mut ::std::vec::Vec<u8>,
            ) -> ::std::option::Option<::dimedb::table::Chunk> {
                match table {
                    #(#copy_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn copy_rows_streaming(
                &self,
                table: u8,
                after: ::std::option::Option<&[u8]>,
                max_rows: u64,
                chunk_rows: usize,
                buf: &mut ::std::vec::Vec<u8>,
                emit: &mut dyn ::std::ops::FnMut(usize, &[u8]) -> ::std::io::Result<()>,
            ) -> ::std::io::Result<::std::option::Option<(u64, ::std::option::Option<::std::vec::Vec<u8>>, bool)>> {
                match table {
                    #(#copy_stream_arms)*
                    _ => ::std::io::Result::Ok(::std::option::Option::None),
                }
            }

            fn load_rows(
                &mut self,
                table: u8,
                count: u64,
                input: &mut ::dimedb::wire::Reader<'_>,
            ) -> ::std::option::Option<()> {
                match table {
                    #(#load_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn load_rows_bulk(
                &mut self,
                table: u8,
                count: u64,
                input: &mut ::dimedb::wire::Reader<'_>,
            ) -> ::std::option::Option<()> {
                match table {
                    #(#load_bulk_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn finish_bulk_load(&mut self) {
                #(#finish_bulk_stmts)*
            }

            fn key_cmp(
                table: u8,
                a: &[u8],
                b: &[u8],
            ) -> ::std::option::Option<::std::cmp::Ordering> {
                match table {
                    #(#cmp_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn get_encoded(
                &self,
                table: u8,
                key: &[u8],
                out: &mut ::std::vec::Vec<u8>,
            ) -> ::std::option::Option<bool> {
                match table {
                    #(#get_enc_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn find_encoded(
                &self,
                table: u8,
                index_key: &[u8],
                out: &mut ::std::vec::Vec<u8>,
            ) -> ::std::option::Option<u32> {
                match table {
                    #(#find_enc_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn decode_put(
                table: u8,
                key: &[u8],
                val: &[u8],
            ) -> ::std::option::Option<#writes> {
                match table {
                    #(#dec_put_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn decode_delete(
                table: u8,
                key: &[u8],
            ) -> ::std::option::Option<#writes> {
                match table {
                    #(#dec_del_arms)*
                    _ => ::std::option::Option::None,
                }
            }

            fn fork_overlay(&self) -> Self {
                Self {
                    #(#fork_fields)*
                }
            }

            fn overlay_writes(&self) -> ::std::vec::Vec<#writes> {
                let mut __out = ::std::vec::Vec::new();
                #(#overlay_write_stmts)*
                __out
            }
        }
    })
}
