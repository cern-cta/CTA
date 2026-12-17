// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

#![forbid(unsafe_code)]

//! Procedural macros of `cta-model`.
//!
//! Use them through `cta-model`, which re-exports them (`cta_model::Keyed`): the generated code refers to
//! `::cta_model` paths, so they only work in a crate depending on it (or in `cta-model` itself, which declares
//! `extern crate self as cta_model`).

mod keyed;
mod py_model;

use proc_macro::TokenStream;
use syn::{DeriveInput, parse_macro_input};

/// Derive `Keyed` from the fields listed by `#[key(...)]`, in that order.
///
/// The key can contain a single field, a tuple of them otherwise. Each field is borrowed according to its
/// type: a `String` as a `&str`, an `Option<String>` as an `Option<&str>`, and any other type is copied (so it must
/// be `Copy`, as the enums of `cta-model` are).
///
/// ```
/// use cta_model::Keyed;
///
/// #[derive(Keyed)]
/// #[key(user_name, disk_instance_name, copy_number)]
/// struct Rule {
///     user_name: String,
///     disk_instance_name: String,
///     copy_number: u32,
///     comment: String,
/// }
///
/// let rule = Rule {
///     user_name: "alice".into(),
///     disk_instance_name: "eosdev".into(),
///     copy_number: 1,
///     comment: String::new(),
/// };
/// assert_eq!(rule.key(), ("alice", "eosdev", 1));
/// ```
#[proc_macro_derive(Keyed, attributes(key))]
pub fn derive_keyed(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    keyed::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}

/// Generate the Python class of a model, with the `python` feature of `cta-model`.
///
/// `#[derive(PyModel)]` on `struct Tape` generates `PyTape`, the class named `Tape` in Python, and the conversions from
/// and to it (`cta_model::python::PyField`). Without the feature, it generates nothing. It only works within
/// `cta-model`, whose `python` module has the traits and functions the generated code uses.
///
/// On an enum without fields, it implements `cta_model::python::PyEnum`, which makes an `enum.Enum`. The enum must
/// convert to and from the names of its variants (`strum::IntoStaticStr` and `strum::EnumString`).
///
/// The `#[model(...)]` attributes of a struct describe what the Rust definition does not tell:
///
/// * `#[model(frozen)]`: the instances are immutable;
/// * `#[model(property(usage_ratio: f64, unit = Percentage))]`: a method without arguments computing a value;
/// * `#[model(unit = Byte)]`, on a field: the unit of the value, one of the classes of `cta.sdk.units`.
#[proc_macro_derive(PyModel, attributes(key, model))]
pub fn derive_py_model(input: TokenStream) -> TokenStream {
    let input = parse_macro_input!(input as DeriveInput);
    py_model::expand(&input)
        .unwrap_or_else(syn::Error::into_compile_error)
        .into()
}
