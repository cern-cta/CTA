# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Utilities for working with models and their types.

A model is a dataclass, or any class describing its fields the way dataclasses do (`__dataclass_fields__`), such as the
native classes of `cta-sdk`.

This module provides utilities for dynamically loading data into models,
flattening nested models into dictionaries, and analyzing model type hierarchies.

Functions:
    load_data: Recursively load dictionary data into a model.
    flatten_model: Convert a model to a flattened dict with dot-notation keys.
    flatten_model_type: Analyze a model type and extract all field types with paths.

Protocols:
    ModelProtocol: Protocol for type hinting models.
"""

from collections.abc import Iterator
from dataclasses import Field, fields, is_dataclass
from functools import lru_cache
from typing import Any, ClassVar, Protocol, cast, get_args, get_origin, get_type_hints

from cta.common.typing import normalize_types


class ModelProtocol(Protocol):
    """
    A protocol for type hinting models.

    This protocol is used to indicate that a function expects an instance of a
    model. It ensures that the object has the `__dataclass_fields__`
    attribute, which is present on all models.
    """

    __dataclass_fields__: ClassVar[dict[str, Field[Any]]]


def _iter_model_properties(obj_type: type) -> Iterator[tuple[str, Any]]:
    """Yield (name, type annotation) for all properties on a model type, own + inherited.

    A subclass property overrides a same-named property from a parent.

    The getter of a native property has no annotations: the native classes give them in `__model_properties__`.
    """
    seen: dict[str, Any] = {}
    for klass in obj_type.__mro__:
        for name, member in vars(klass).items():
            if name not in seen and isinstance(member, property):
                assert member.fget is not None
                seen[name] = get_type_hints(member.fget, include_extras=True).get("return")
        for name, hint in vars(klass).get("__model_properties__", {}).items():
            seen.setdefault(name, hint)
    yield from seen.items()


def copy_model(obj: ModelProtocol) -> dict[str, Any]:
    return {f.name: getattr(obj, f.name) for f in fields(obj)}


def load_data[D: ModelProtocol](dataclass_instance: D, data: dict[str, Any]) -> D:
    """
    Recursively loads data from a dictionary into a model.

    This function modifies the `dataclass_instance` in place, populating its
    fields from the provided `data` dictionary.
    Notes:
        - If a field in the dataclass is itself a dataclass, `load_data` is
        called recursively for that nested object.
        - Keys in the `data` dictionary that do not correspond to any field in the
        dataclass are ignored, and a warning is logged.

    Args:
        dataclass_instance: The model to load data into. It will be
                            modified in place.
        data: The dictionary containing the data to load.

    Returns:
        The same model, now populated with data.
    """
    for f in fields(dataclass_instance):
        if f.name not in data:
            continue

        if is_dataclass(f.type):
            load_data(getattr(dataclass_instance, f.name), data[f.name])

        elif (
            get_origin(f.type) is list
            and (args := get_args(f.type))
            and isinstance(dc_type := args[0], type)
            and is_dataclass(dc_type)
        ):
            setattr(dataclass_instance, f.name, [dc_type(**dc_map) for dc_map in data[f.name]])
        else:
            setattr(dataclass_instance, f.name, data[f.name])

    return dataclass_instance


def flatten_model(
    obj: ModelProtocol,
    max_depth: int | None = None,
    *,
    extra_flatten_fields: tuple[str, ...] = (),
    include_properties: bool = False,
    _prefix: str = "",
) -> dict[str, Any]:
    """
    Recursively flattens a model into a dictionary with dot-separated keys.

    Each field of the dataclass becomes a key in the resulting dictionary. Nested dataclasses
    are flattened recursively, with their keys prefixed by the parent field names, separated by dots.

    Args:
        obj (ModelProtocol): The model to flatten. Must be a dataclass at the top level.
        max_depth (Optional[int]): Maximum depth to recurse into nested models. If None, all levels are flattened.
        _prefix (str): Internal use only. Used to prefix nested keys during recursion.

    Returns:
        dict[str, Any]: A dictionary where keys are field paths in dot notation, and values are
        the corresponding field values. Nested dataclass fields are represented as flattened keys.

    Notes:
        - Non-dataclass values (including lists, dicts, or primitives) are included as-is.
        - This function does not handle model types dynamically—only instances.
        - The function preserves the full nesting structure in the keys using dot notation.
        - `max_depth=0` will return an empty dictionary.
    """
    result = {}

    parent_depth = _prefix.count(".") + bool(_prefix)
    if (
        max_depth is not None
        and parent_depth >= max_depth
        and not any(f.startswith(_prefix) for f in extra_flatten_fields)
    ):
        return {}

    if not is_dataclass(obj) and parent_depth == 0:
        raise TypeError(f"{obj} should be a model")

    if not is_dataclass(obj):
        return {_prefix: obj}

    for field in fields(obj):
        value = getattr(obj, field.name)
        key = f"{_prefix}.{field.name}" if _prefix else field.name

        if (
            max_depth is not None
            and parent_depth >= max_depth
            and not any(f.startswith(key) for f in extra_flatten_fields)
        ):
            continue

        if is_dataclass(value):
            result.update(
                flatten_model(
                    cast(ModelProtocol, value),
                    max_depth=(max_depth if not any(f == key for f in extra_flatten_fields) else None),
                    extra_flatten_fields=extra_flatten_fields,
                    include_properties=include_properties,
                    _prefix=key,
                )
            )
        else:
            result[key] = value

    if include_properties:
        for name, _ in _iter_model_properties(type(obj)):
            key = f"{_prefix}.{name}" if _prefix else name

            if (
                max_depth is not None
                and parent_depth >= max_depth
                and not any(f.startswith(key) for f in extra_flatten_fields)
            ):
                continue

            value = getattr(obj, name)

            if is_dataclass(value):
                result.update(
                    flatten_model(
                        cast(ModelProtocol, value),
                        max_depth=(max_depth if not any(f == key for f in extra_flatten_fields) else None),
                        extra_flatten_fields=extra_flatten_fields,
                        include_properties=include_properties,
                        _prefix=key,
                    )
                )
            else:
                result[key] = value

    return result


@lru_cache
def flatten_model_type(
    obj_type: type,
    max_depth: int | None = None,
    *,
    extra_flatten_fields: tuple[str, ...] = (),
    include_properties: bool = False,
    _prefix: str = "",
) -> list[tuple[str, frozenset[type]]]:
    """
    Recursively flatten a dataclass class into a list of (dot-path, types) tuples.

    Privilege model types over other types.

    Notes:
        - If a field type includes one or more model types, recurse into them
        and ignore other type possibilities at this level.
        - If no model types exist, return the normalized set of types for this field.

    Args:
        obj_type: The model type to flatten.
        max_depth: Maximum recursion depth. None = no limit.
        extra_flatten_fields: By pass the max depth limit to add specified field (separate nested structures by '.')
        _prefix: Internal; used to build nested keys.

    Returns:
        List of tuples (key_path: str, types: frozenset[type]).
    """
    parent_depth = _prefix.count(".") + bool(_prefix)

    if (
        max_depth is not None
        and parent_depth >= max_depth
        and not any(f.startswith(_prefix) for f in extra_flatten_fields)
    ):
        return []

    keys: list[tuple[str, frozenset[type]]] = []

    for field in fields(obj_type):
        key = f"{_prefix}.{field.name}" if _prefix else field.name

        if (
            max_depth is not None
            and parent_depth >= max_depth
            and not any(f.startswith(key) for f in extra_flatten_fields)
        ):
            continue

        field_types = normalize_types(field.type)

        # Check for model types
        model_types = {t for t in field_types if is_dataclass(t)}

        if model_types:
            # If any model type exists, recurse and ignore non-model types
            for dc_type in model_types:
                keys.extend(
                    flatten_model_type(
                        dc_type,
                        max_depth=(max_depth if not any(f == key for f in extra_flatten_fields) else None),
                        extra_flatten_fields=extra_flatten_fields,
                        include_properties=include_properties,
                        _prefix=key,
                    )
                )
        else:
            # No model types, include all normalized possibilities
            keys.append((key, field_types))

    if include_properties:
        for name, hint in _iter_model_properties(obj_type):
            key = f"{_prefix}.{name}" if _prefix else name

            if (
                max_depth is not None
                and parent_depth >= max_depth
                and not any(f.startswith(key) for f in extra_flatten_fields)
            ):
                continue

            prop_types = normalize_types(hint)
            model_types = {t for t in prop_types if is_dataclass(t)}

            if model_types:
                for dc_type in model_types:
                    keys.extend(
                        flatten_model_type(
                            dc_type,
                            max_depth=(max_depth if not any(f == key for f in extra_flatten_fields) else None),
                            extra_flatten_fields=extra_flatten_fields,
                            include_properties=include_properties,
                            _prefix=key,
                        )
                    )
            else:
                keys.append((key, prop_types))

    return keys
