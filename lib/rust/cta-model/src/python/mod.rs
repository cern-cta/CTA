// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! The Python classes of the models (feature `python`).
//!
//! `#[derive(PyModel)]` generates them next to the Rust types: `PyTape` for [`Tape`](crate::tape::Tape).
//!
//! They behave as dataclasses: same constructor, equality, representation and immutability (or not), and the
//! `__dataclass_fields__` that `dataclasses.fields`, `asdict` and `replace` need. In addition, `__model_properties__`
//! has the types of the computed properties, which a native property does not tell.

#![allow(
    clippy::missing_errors_doc,
    reason = "the errors are the Python exceptions"
)]

use pyo3::{
    PyTypeInfo,
    exceptions::PyTypeError,
    prelude::*,
    types::{PyDict, PyList, PyTuple, PyType},
};

mod field;

pub use field::{PyEnum, PyField};
pub(crate) use field::{enum_class, parse_literal};

/// The description of a field or of a property
pub(crate) struct FieldInfo<'py> {
    pub(crate) name: &'static str,
    /// The Python type
    pub(crate) hint: Bound<'py, PyAny>,
    /// The class of `cta.sdk.units` telling the unit
    pub(crate) unit: Option<&'static str>,
    /// Whether the field is part of the key of the resource
    pub(crate) is_key: bool,
    /// The default value of the argument of the constructor, if it is optional
    pub(crate) default: Option<Py<PyAny>>,
}

impl<'py> FieldInfo<'py> {
    /// The type annotation: `Final[Annotated[hint, unit]]`
    fn annotation(self) -> PyResult<Bound<'py, PyAny>> {
        let py = self.hint.py();
        let mut annotation = self.hint;
        if let Some(unit) = self.unit {
            let unit = py.import("cta.sdk.units")?.getattr(unit)?;
            annotation = py
                .import("typing")?
                .getattr("Annotated")?
                .get_item((annotation, unit))?;
        }
        if self.is_key {
            annotation = py
                .import("typing")?
                .getattr("Final")?
                .get_item(annotation)?;
        }
        Ok(annotation)
    }
}

/// The `__dataclass_fields__` of a model, taken from an equivalent dataclass.
pub(crate) fn dataclass_fields<'py>(
    py: Python<'py>,
    class_name: &str,
    fields: Vec<FieldInfo<'py>>,
) -> PyResult<Bound<'py, PyAny>> {
    let fields = fields
        .into_iter()
        .map(|field| {
            let default = dataclass_default(py, field.default.as_ref())?;
            Ok((field.name, field.annotation()?, default))
        })
        .collect::<PyResult<Vec<_>>>()?;
    py.import("dataclasses")?
        .getattr("make_dataclass")?
        .call1((class_name, fields))?
        .getattr("__dataclass_fields__")
}

/// The `dataclasses.field` with the default value of a field. The lists and dictionaries, which are empty, are created by
/// their class, as a dataclass does not accept them as default values.
fn dataclass_default<'py>(
    py: Python<'py>,
    default: Option<&Py<PyAny>>,
) -> PyResult<Bound<'py, PyAny>> {
    let kwargs = PyDict::new(py);
    if let Some(default) = default {
        let default = default.bind(py);
        if default.is_instance_of::<PyList>() || default.is_instance_of::<PyDict>() {
            kwargs.set_item("default_factory", default.get_type())?;
        } else {
            kwargs.set_item("default", default)?;
        }
    }
    py.import("dataclasses")?
        .getattr("field")?
        .call((), Some(&kwargs))
}

/// The `__dataclass_params__` of a model, which `dataclass` reads from the parents of a class.
pub(crate) fn dataclass_params(py: Python<'_>, frozen: bool) -> PyResult<Bound<'_, PyAny>> {
    let kwargs = PyDict::new(py);
    kwargs.set_item("frozen", frozen)?;
    py.import("dataclasses")?
        .getattr("make_dataclass")?
        .call(("Model", PyTuple::empty(py)), Some(&kwargs))?
        .getattr("__dataclass_params__")
}

/// Fails if the model `T` is given more arguments than its fields, unless `class` is a class inheriting from it.
pub(crate) fn check_others<T: PyTypeInfo>(
    class: &Bound<'_, PyType>,
    class_name: &str,
    others: &Bound<'_, PyTuple>,
    named_others: Option<&Bound<'_, PyDict>>,
) -> PyResult<()> {
    if !class.is(class.py().get_type::<T>()) {
        return Ok(());
    }
    if let Some((name, _)) = named_others.and_then(|others| others.iter().next()) {
        return Err(PyTypeError::new_err(format!(
            "{class_name}() got an unexpected keyword argument '{name}'"
        )));
    }
    if !others.is_empty() {
        return Err(PyTypeError::new_err(format!(
            "{class_name}() takes fewer positional arguments ({} too many)",
            others.len()
        )));
    }
    Ok(())
}

/// The type annotations of the properties of a model, by name.
pub(crate) fn hints<'py>(
    py: Python<'py>,
    properties: Vec<FieldInfo<'py>>,
) -> PyResult<Bound<'py, PyDict>> {
    let hints = PyDict::new(py);
    for property in properties {
        hints.set_item(property.name, property.annotation()?)?;
    }
    Ok(hints)
}

/// The value of the field `name`, checked to be of the type `T`.
pub(crate) fn field<T: PyField>(name: &str, value: &Bound<'_, PyAny>) -> PyResult<T::Stored> {
    T::from_py(value).map_err(|error| {
        let py = value.py();
        if !error.is_instance_of::<PyTypeError>(py) {
            return error;
        }
        let type_name = value
            .get_type()
            .name()
            .map_or_else(|_| "?".to_owned(), |name| name.to_string());
        let error_with_field =
            PyTypeError::new_err(format!("invalid type for the field `{name}`: {type_name}"));
        error_with_field.set_cause(py, Some(error));
        error_with_field
    })
}

/// The value of the optional field `name`: the default one of the type `T` if it is not given.
pub(crate) fn field_or_default<T: PyField + Default>(
    py: Python<'_>,
    name: &str,
    value: Option<&Bound<'_, PyAny>>,
) -> PyResult<T::Stored> {
    value.map_or_else(|| T::default().store(py), |value| field::<T>(name, value))
}

/// The names of the fields, including the inherited ones.
fn names<'py>(model: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyTuple>> {
    Ok(model
        .get_type()
        .getattr("__match_args__")?
        .cast_into::<PyTuple>()?)
}

/// The values of the fields.
fn values<'py>(model: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyTuple>> {
    let values = names(model)?
        .iter()
        .map(|name| model.getattr(name.cast::<pyo3::types::PyString>()?))
        .collect::<PyResult<Vec<_>>>()?;
    PyTuple::new(model.py(), values)
}

/// `Tape(vid='V00001', ...)`
pub(crate) fn repr(model: &Bound<'_, PyAny>) -> PyResult<String> {
    let fields = names(model)?
        .iter()
        .zip(values(model)?)
        .map(|(name, value)| Ok(format!("{name}={}", value.repr()?)))
        .collect::<PyResult<Vec<_>>>()?;
    let class = model.get_type().qualname()?;
    Ok(format!("{class}({})", fields.join(", ")))
}

/// Whether two instances of the same class have equal fields.
pub(crate) fn eq<'py>(
    model: &Bound<'py, PyAny>,
    other: &Bound<'py, PyAny>,
) -> PyResult<Bound<'py, PyAny>> {
    let py = model.py();
    if !model.get_type().is(other.get_type()) {
        return Ok(py.NotImplemented().into_bound(py));
    }
    values(model)?.rich_compare(values(other)?, pyo3::basic::CompareOp::Eq)
}

pub(crate) fn hash(model: &Bound<'_, PyAny>) -> PyResult<isize> {
    values(model)?.hash()
}

/// Copies and pickles an instance as a call to its class.
pub(crate) fn reduce<'py>(model: &Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    Ok((model.get_type(), values(model)?)
        .into_pyobject(model.py())?
        .into_any())
}

/// A copy of the instance with some fields changed.
pub(crate) fn replace<'py>(
    model: &Bound<'py, PyAny>,
    changes: Option<&Bound<'py, PyDict>>,
) -> PyResult<Bound<'py, PyAny>> {
    let fields = PyDict::new(model.py());
    for (name, value) in names(model)?.iter().zip(values(model)?) {
        fields.set_item(name, value)?;
    }
    if let Some(changes) = changes {
        fields.update(changes.as_mapping())?;
    }
    model.get_type().call((), Some(&fields))
}

/// The values identifying a resource: a field which is a model contributes its own key.
fn key_values<'py>(model: &Bound<'py, PyAny>, fields: &[&str]) -> PyResult<Vec<Bound<'py, PyAny>>> {
    let mut values = Vec::new();
    for field in fields {
        let value = model.getattr(*field)?;
        if !value.hasattr("__dataclass_fields__")? {
            values.push(value);
            continue;
        }
        let key = value.call_method0("key")?;
        match key.cast::<PyTuple>() {
            Ok(key) => values.extend(key),
            Err(_) => values.push(key),
        }
    }
    Ok(values)
}

/// The key of a resource: a single value, or a tuple.
pub(crate) fn key<'py>(model: &Bound<'py, PyAny>, fields: &[&str]) -> PyResult<Bound<'py, PyAny>> {
    let mut values = key_values(model, fields)?;
    if values.len() == 1 {
        return Ok(values.remove(0));
    }
    Ok(PyTuple::new(model.py(), values)?.into_any())
}

/// `Tape(V00001)`
pub(crate) fn display(model: &Bound<'_, PyAny>, key: &[&str]) -> PyResult<String> {
    let values = key_values(model, key)?
        .iter()
        .map(|value| Ok(value.str()?.to_string()))
        .collect::<PyResult<Vec<_>>>()?;
    let class = model.get_type().qualname()?;
    Ok(format!("{class}({})", values.join(", ")))
}

/// `list[item]`
fn list_of<'py>(item: Bound<'py, PyAny>) -> PyResult<Bound<'py, PyAny>> {
    item.py().get_type::<PyList>().get_item(item)
}

/// The Python object of a value.
pub fn into_py<T: PyField>(py: Python<'_>, value: T) -> PyResult<Py<PyAny>> {
    T::to_py(&value.store(py)?, py)
}
