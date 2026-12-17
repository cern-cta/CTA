// SPDX-FileCopyrightText: 2026 CERN
// SPDX-License-Identifier: GPL-3.0-or-later

//! [`PyField`]: the Python counterparts of the types of the fields.

use std::{collections::BTreeMap, str::FromStr, time::Duration};

use jiff::Timestamp;
use pyo3::{
    exceptions::{PyTypeError, PyValueError},
    prelude::*,
    types::{PyBool, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple},
};
use strum::VariantNames;

use super::list_of;
use crate::{
    file::HexBytes,
    scheduler::{GroupBy, OrderBy},
};

/// The type of a field of a model, as seen from Python.
pub trait PyField: Sized + 'static {
    /// What the Python instance holds.
    ///
    /// The values Python can change in place (lists, nested models) are references to the Python object.
    type Stored: Send + Sync;

    /// The Python type, for the type annotations.
    fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>>;

    /// What the Python instance holds for this value.
    fn store(self, py: Python<'_>) -> PyResult<Self::Stored>;

    /// The value assigned by Python code, which fails with a `TypeError` if it is of another type.
    fn from_py(value: &Bound<'_, PyAny>) -> PyResult<Self::Stored>;

    /// The Python object of what the instance holds.
    fn to_py(stored: &Self::Stored, py: Python<'_>) -> PyResult<Py<PyAny>>;

    /// The Rust value of a Python object.
    fn load(value: &Bound<'_, PyAny>) -> PyResult<Self>;
}

/// The immutable types, which are stored as they are
macro_rules! plain_field {
    ($($type:ty => $hint:expr, $load:expr;)*) => {
        $(
            impl PyField for $type {
                type Stored = Self;

                fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
                    let hint: fn(Python<'_>) -> PyResult<Bound<'_, PyAny>> = $hint;
                    hint(py)
                }

                fn store(self, _: Python<'_>) -> PyResult<Self> {
                    Ok(self)
                }

                fn from_py(value: &Bound<'_, PyAny>) -> PyResult<Self> {
                    value.extract()
                }

                fn to_py(stored: &Self, py: Python<'_>) -> PyResult<Py<PyAny>> {
                    Ok(stored.clone().into_pyobject(py)?.to_owned().into_any().unbind())
                }

                fn load(value: &Bound<'_, PyAny>) -> PyResult<Self> {
                    let load: fn(&Bound<'_, PyAny>) -> PyResult<Self> = $load;
                    load(value)
                }
            }
        )*
    };
}

plain_field! {
    String => |py| Ok(py.get_type::<PyString>().into_any()), |value| value.extract();
    bool => |py| Ok(py.get_type::<PyBool>().into_any()), |value| value.extract();
    u32 => |py| Ok(py.get_type::<PyInt>().into_any()), |value| value.extract();
    u64 => |py| Ok(py.get_type::<PyInt>().into_any()), |value| value.extract();
    usize => |py| Ok(py.get_type::<PyInt>().into_any()), |value| value.extract();
    f64 => |py| Ok(py.get_type::<PyFloat>().into_any()), |value| value.extract();
    Timestamp => |py| py.import("datetime")?.getattr("datetime"), load_timestamp;
    Duration => |py| py.import("datetime")?.getattr("timedelta"), load_duration;
}

/// The arguments of the data access objects can also be a number of seconds since the epoch, or a local time.
fn load_timestamp(value: &Bound<'_, PyAny>) -> PyResult<Timestamp> {
    if value.is_instance_of::<PyInt>() {
        return Timestamp::from_second(value.extract()?)
            .map_err(|error| PyValueError::new_err(error.to_string()));
    }
    if value
        .getattr_opt("tzinfo")?
        .is_some_and(|zone| zone.is_none())
    {
        return value.call_method0("astimezone")?.extract();
    }
    value.extract()
}

/// The arguments of the data access objects can also be a number of seconds.
fn load_duration(value: &Bound<'_, PyAny>) -> PyResult<Duration> {
    if value.is_instance_of::<PyInt>() {
        return Ok(Duration::from_secs(value.extract()?));
    }
    value.extract()
}

impl PyField for HexBytes {
    type Stored = String;

    fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        String::hint(py)
    }

    fn store(self, _: Python<'_>) -> PyResult<String> {
        Ok(self.to_string())
    }

    fn from_py(value: &Bound<'_, PyAny>) -> PyResult<String> {
        Ok(Self::load(value)?.to_string())
    }

    fn to_py(stored: &String, py: Python<'_>) -> PyResult<Py<PyAny>> {
        String::to_py(stored, py)
    }

    fn load(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        let text: String = value.extract()?;
        text.parse()
            .map_err(|_| PyValueError::new_err(format!("not a hexadecimal value: {text:?}")))
    }
}

impl PyField for BTreeMap<String, String> {
    type Stored = Py<PyDict>;

    fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        let string = py.get_type::<PyString>();
        py.get_type::<PyDict>().get_item((&string, &string))
    }

    fn store(self, py: Python<'_>) -> PyResult<Self::Stored> {
        Ok(self.into_pyobject(py)?.unbind())
    }

    fn from_py(value: &Bound<'_, PyAny>) -> PyResult<Self::Stored> {
        Self::load(value)?;
        Ok(value.cast::<PyDict>()?.clone().unbind())
    }

    fn to_py(stored: &Self::Stored, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(stored.clone_ref(py).into_any())
    }

    fn load(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        value.extract()
    }
}

impl<T: PyField> PyField for Option<T> {
    type Stored = Option<T::Stored>;

    fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        T::hint(py)?.bitor(py.None())
    }

    fn store(self, py: Python<'_>) -> PyResult<Self::Stored> {
        self.map(|value| value.store(py)).transpose()
    }

    fn from_py(value: &Bound<'_, PyAny>) -> PyResult<Self::Stored> {
        (!value.is_none()).then(|| T::from_py(value)).transpose()
    }

    fn to_py(stored: &Self::Stored, py: Python<'_>) -> PyResult<Py<PyAny>> {
        stored
            .as_ref()
            .map_or_else(|| Ok(py.None()), |value| T::to_py(value, py))
    }

    fn load(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        (!value.is_none()).then(|| T::load(value)).transpose()
    }
}

impl<T: PyField> PyField for Vec<T> {
    type Stored = Py<PyList>;

    fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        list_of(T::hint(py)?)
    }

    fn store(self, py: Python<'_>) -> PyResult<Self::Stored> {
        let items = self
            .into_iter()
            .map(|item| T::to_py(&item.store(py)?, py))
            .collect::<PyResult<Vec<_>>>()?;
        Ok(PyList::new(py, items)?.unbind())
    }

    fn from_py(value: &Bound<'_, PyAny>) -> PyResult<Self::Stored> {
        let list = value.cast::<PyList>()?;
        for item in list {
            T::from_py(&item)?;
        }
        Ok(list.clone().unbind())
    }

    fn to_py(stored: &Self::Stored, py: Python<'_>) -> PyResult<Py<PyAny>> {
        Ok(stored.clone_ref(py).into_any())
    }

    fn load(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        // any iterable, for the arguments of the data access objects
        value.try_iter()?.map(|item| T::load(&item?)).collect()
    }
}

/// The value of an enum which is a `typing.Literal` in Python.
pub(crate) fn parse_literal<T: FromStr + VariantNames>(text: &str) -> PyResult<T> {
    text.parse().map_err(|_| {
        PyValueError::new_err(format!(
            "invalid value {text:?}: expected one of {}",
            T::VARIANTS.join(", ")
        ))
    })
}

/// The enums which are a `typing.Literal` in Python: the names of fields, given as strings
macro_rules! literal_field {
    ($($type:ty),*) => {
        $(
            impl PyField for $type {
                type Stored = Self;

                fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
                    py.import("typing")?
                        .getattr("Literal")?
                        .get_item(PyTuple::new(py, Self::VARIANTS)?)
                }

                fn store(self, _: Python<'_>) -> PyResult<Self> {
                    Ok(self)
                }

                fn from_py(value: &Bound<'_, PyAny>) -> PyResult<Self> {
                    parse_literal(&value.extract::<String>()?)
                }

                fn to_py(stored: &Self, py: Python<'_>) -> PyResult<Py<PyAny>> {
                    let name: &'static str = (*stored).into();
                    Ok(PyString::new(py, name).into_any().unbind())
                }

                fn load(value: &Bound<'_, PyAny>) -> PyResult<Self> {
                    Self::from_py(value)
                }
            }
        )*
    };
}

literal_field!(GroupBy, OrderBy);

/// An enum, which is an `enum.Enum` in Python.
///
/// A `#[pyclass]` cannot be one: it is an ordinary class, which cannot be iterated over or looked up by name.
/// This one is created by calling `enum.Enum`, with the names the Rust enum converts to as both the names and the
/// values.
pub trait PyEnum: Copy + FromStr + Into<&'static str> + Send + Sync + 'static {
    /// The name of the Python class
    const NAME: &'static str;
    /// The documentation of the Python class
    const DOC: &'static str;
    /// The variants with their documentation
    const VARIANTS: &'static [(Self, &'static str)];

    /// The Python class, created once.
    fn class(py: Python<'_>) -> PyResult<&Bound<'_, PyAny>>;
}

/// Creates the Python class of an enum.
pub(crate) fn enum_class<T: PyEnum>(py: Python<'_>) -> PyResult<Py<PyAny>> {
    let mut members = Vec::new();
    let mut doc = format!("{}\n\nAttributes:", T::DOC);
    for &(variant, variant_doc) in T::VARIANTS {
        let name: &'static str = variant.into();
        members.push((name, name));
        doc.push_str(&format!(
            "\n    {name}: {}",
            variant_doc.replace('\n', "\n        ")
        ));
    }
    let kwargs = PyDict::new(py);
    kwargs.set_item("module", "cta.sdk.models")?;
    let class = py
        .import("enum")?
        .getattr("Enum")?
        .call((T::NAME, members), Some(&kwargs))?;
    class.setattr("__doc__", doc)?;
    Ok(class.unbind())
}

impl<T: PyEnum> PyField for T {
    type Stored = Self;

    fn hint(py: Python<'_>) -> PyResult<Bound<'_, PyAny>> {
        T::class(py).cloned()
    }

    fn store(self, _: Python<'_>) -> PyResult<Self> {
        Ok(self)
    }

    fn from_py(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        if !value.is_instance(T::class(value.py())?)? {
            return Err(PyTypeError::new_err(format!("expected a {}", T::NAME)));
        }
        let name: String = value.getattr("name")?.extract()?;
        name.parse()
            .map_err(|_| PyTypeError::new_err(format!("unknown {}: {name}", T::NAME)))
    }

    fn to_py(stored: &Self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let name: &'static str = (*stored).into();
        Ok(T::class(py)?.getattr(name)?.unbind())
    }

    fn load(value: &Bound<'_, PyAny>) -> PyResult<Self> {
        Self::from_py(value)
    }
}
