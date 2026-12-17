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
    exceptions::PyTypeError,
    prelude::*,
    types::{PyDict, PyList, PyTuple},
};

mod field;

pub(crate) use field::enum_class;
pub use field::{PyEnum, PyField};

/// The description of a field or of a property
pub(crate) struct FieldInfo<'py> {
    pub(crate) name: &'static str,
    /// The Python type
    pub(crate) hint: Bound<'py, PyAny>,
    /// The class of `cta.sdk.units` telling the unit
    pub(crate) unit: Option<&'static str>,
    /// Whether the field is part of the key of the resource
    pub(crate) is_key: bool,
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
        .map(|field| Ok((field.name, field.annotation()?)))
        .collect::<PyResult<Vec<_>>>()?;
    py.import("dataclasses")?
        .getattr("make_dataclass")?
        .call1((class_name, fields))?
        .getattr("__dataclass_fields__")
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

/// The key of a resource: the value of its only key field, or a tuple.
pub(crate) fn key<'py>(model: &Bound<'py, PyAny>, fields: &[&str]) -> PyResult<Bound<'py, PyAny>> {
    if let [field] = fields {
        return model.getattr(*field);
    }
    let values = fields
        .iter()
        .map(|field| model.getattr(*field))
        .collect::<PyResult<Vec<_>>>()?;
    Ok(PyTuple::new(model.py(), values)?.into_any())
}

/// `Tape(V00001)`
pub(crate) fn display(model: &Bound<'_, PyAny>, key: &[&str]) -> PyResult<String> {
    let values = key
        .iter()
        .map(|field| Ok(model.getattr(*field)?.str()?.to_string()))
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
