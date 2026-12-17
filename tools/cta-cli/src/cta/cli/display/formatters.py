# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Formatters for converting models to display formats.

This module handles conversion of models to JSON and Rich table
formats, with support for nested models, custom formatters, and unit-aware
field formatting.
"""

import json
from dataclasses import Field, asdict, fields, is_dataclass
from typing import (
    Any,
    ClassVar,
    Protocol,
    TypeVar,
    cast,
)

from cta.cli.display.encoders import CtaSdkJsonEncoder, encode_table_field, encode_table_header
from cta.common.models import flatten_model, flatten_model_type
from cta.sdk.units import FreeText
from rich.table import Table
from rich.text import Text


class ModelProtocol(Protocol):
    """Protocol for models.

    Attributes:
        __dataclass_fields__: Dictionary of dataclass field definitions.
    """

    __dataclass_fields__: ClassVar[dict[str, Field[Any]]]


D = TypeVar("D", bound=ModelProtocol)


def model_to_rich_table(
    obj: ModelProtocol, title: str | None = None, max_depth: int = 5, _current_depth: int = 0
) -> Table | Text:
    """Convert a model to a Rich table for display.

    Creates a formatted table showing all fields and values of a model,
    including nested models in sub-tables. Limits recursion depth to
    prevent infinite loops with circular references.

    Args:
        obj: Model to convert.
        title: Optional title for the table (defaults to class name).
        max_depth: Maximum nesting depth before stopping recursion.
        _current_depth: Current recursion depth (internal use only).

    Returns:
        Rich table, or a Text placeholder when the recursion limit is reached.

    Raises:
        ValueError: If obj is not a model.
    """
    if not is_dataclass(obj):
        raise ValueError("Object must be a model")

    if _current_depth >= max_depth:
        return Text(f"[yellow]Max depth ({max_depth}) reached[/yellow]")

    table = Table(
        title=title or f"{type(obj).__name__}", show_header=True, header_style="bold magenta", border_style="blue"
    )

    table.add_column("Field", style="cyan", no_wrap=True)
    table.add_column("Value", style="green")

    for field in fields(obj):
        field_name = field.name
        field_value = getattr(obj, field_name)

        if is_dataclass(field_value):
            nested_table = model_to_rich_table(
                cast(ModelProtocol, field_value),
                title=f"{field_name}",
                max_depth=max_depth,
                _current_depth=_current_depth + 1,
            )
            table.add_row(field_name, nested_table)

        elif isinstance(field_value, list) and field_value and is_dataclass(field_value[0]):
            list_table = Table(title=f"{field_name} (List)", show_header=False, border_style="dim blue", padding=(0, 1))
            list_table.add_column("Items")

            for i, item in enumerate(field_value):
                item_table = model_to_rich_table(
                    item, title=f"[{i}]", max_depth=max_depth, _current_depth=_current_depth + 1
                )
                list_table.add_row(item_table)

            table.add_row(field_name, list_table)

        else:
            table.add_row(field_name, str(field_value))

    return table


TableEntry = list[Text]
TableHeaders = list[Text]
TableColumnsParameters = list[dict[str, Any]]


class ModelBaseFormatter[D: ModelProtocol]:
    """Base formatter class for converting models to various formats.

    This class provides default formatting implementations and a registration
    mechanism for custom formatters per model type. Subclasses can override
    methods to provide specialized formatting.

    Type Parameters:
        D: model type being formatted.
    """

    def __init_subclass__(cls, model_type: type[D], **kwargs: object) -> None:
        """Register subclass as formatter for specified model type.

        Args:
            model_type: The model type this formatter handles.
            **kwargs: Additional keyword arguments passed to parent.
        """
        ModelFormatterProvider.register(model_type, cls)

    def __init__(self, model_type: type[D], *exclude_fields: str):
        """Initialize formatter for a model type.

        Args:
            model_type: The model type to format.
        """
        self.model_type = model_type
        self.exclude_fields = exclude_fields

    def to_json(self, obj: D) -> str:
        """Convert model to JSON string.

        Args:
            obj: Model to convert.

        Returns:
            JSON string representation.
        """
        return json.dumps(self._json_object(obj), cls=CtaSdkJsonEncoder)

    def _json_object(self, obj: D) -> dict[str, Any]:
        """Get the content of the JSON output: the fields of the object, without its properties."""
        return asdict(obj)

    def to_table(self, obj: D) -> Table:
        """Convert model to Rich table.

        Args:
            obj: Model to convert.

        Returns:
            Rich Table for display.
        """
        table = model_to_rich_table(obj)
        assert isinstance(table, Table)  # The default depth always produces a root table.
        return table

    def _default_raw_columns_names(self) -> list[str]:
        return [
            name
            for name, _ in flatten_model_type(
                self.model_type,
                max_depth=1,
                extra_flatten_fields=("metadata.comment",),  # always try to include this field by default
                include_properties=True,
            )
        ]

    def _raw_columns_names(self) -> list[str]:
        """Get raw column names (ordered) for the model.

        Returns:
            List of str (depth level are separated by a `.`).
        """
        return [name for name in self._default_raw_columns_names() if name not in self.exclude_fields]

    def _raw_columns_types(self) -> list[frozenset[type]]:
        """Get raw column types (ordered) for the model.

        Returns:
            List of frozenset[type] (Union of every possible type).
        """
        columns = flatten_model_type(
            self.model_type,
            max_depth=None,  # import everything to allow to make it work with override of _raw_columns_names method
            include_properties=True,
        )

        # we keep the same order (.raw_columns_names as the source of truth)
        # like this we can override _raw_columns_names method, the _raw_columns_types will reflect the changes
        return [
            col_types
            for col_name in self._raw_columns_names()
            if (col_types := next((ct for cn, ct in columns if cn == col_name), None)) is not None
        ]

    def _raw_table_entry(self, obj: D) -> list[Any]:
        """Get raw field value (ordered) for the model.

        Returns:
            List of objects.
        """
        flat_obj = flatten_model(
            obj,
            max_depth=None,
            include_properties=True,
        )

        # raw columns name as source of truth for selection and ordering
        return [flat_obj.get(col_name, None) for col_name in self._raw_columns_names()]

    def table_headers(self, sample: D | None = None) -> TableHeaders:
        """Get Rich-formatted column definitions for table display.

        Args:
            sample: An object of the table, for the formatters whose headers depend on the values.

        Returns:
            List of tuples (column_name, formatting_options_dict).
        """
        labels = self._column_labels()
        return [
            encode_table_header(labels.get(col_name, col_name), *col_types)
            for col_name, col_types in zip(self._raw_columns_names(), self._raw_columns_types(), strict=False)
        ]

    def _column_labels(self) -> dict[str, str]:
        """Get the names to show for some columns instead of their field path.

        Returns:
            Dict of column name (field path) to label. Columns missing from it are shown by their path.
        """
        return {}

    def table_columns_parameters(self, chunk: list[D] | None = None) -> TableColumnsParameters:
        """Get Rich-formatted column definitions for table display.

        Returns:
            List of tuples (column_name, formatting_options_dict).
        """
        table_entries = [self.table_entry(o) for o in chunk] if chunk else []
        columns_parameters: list[dict[str, Any]] = []
        default_parameters = {"overflow": "fold", "justify": "right"}

        for column_index, (header, col_types) in enumerate(
            zip(self.table_headers(chunk[0] if chunk else None), self._raw_columns_types(), strict=False)
        ):
            override_parameters: dict[str, Any] = {}
            override_parameters |= {"justify": "left"} if any(ct is FreeText for ct in col_types) else {}
            override_parameters |= (
                {"width": max(*(len(entry[column_index]) for entry in table_entries), len(header))}
                if table_entries
                else {}
            )
            columns_parameters.append(default_parameters | override_parameters)

        return columns_parameters

    def table_entry(self, obj: D) -> TableEntry:
        """Generate formatted field values for a table row.

        Args:
            obj: Model to extract values from.

        Returns:
            Formatted string representation of each field value.
        """
        return [
            encode_table_field(value, *col_types)
            for value, col_types in zip(self._raw_table_entry(obj), self._raw_columns_types(), strict=False)
        ]


class ModelFormatterProvider:
    """Registry and factory for dataclass formatters.

    Manages registration of custom formatters for specific model types
    and caches formatter instances for performance.
    """

    # The cache holds different model types; register/get preserve each caller's model type.
    _registry: ClassVar[dict[type[ModelProtocol], type[ModelBaseFormatter[Any]]]] = {}
    _formatters_cache: ClassVar[dict[type[ModelProtocol], ModelBaseFormatter[Any]]] = {}

    @classmethod
    def register(cls, model_type: type[D], custom_formatter: type[ModelBaseFormatter[D]]) -> None:
        """Register a custom formatter for a model type.

        Args:
            model_type: The model type to register a formatter for.
            custom_formatter: The formatter class for this type.
        """
        cls._registry.setdefault(model_type, custom_formatter)

    @classmethod
    def get(cls, model_type: type[D], *exclude_fields: str) -> ModelBaseFormatter[D]:
        """Get or create a formatter instance for a model type.

        Returns cached formatter if available, otherwise creates new instance
        and caches it.

        Info:
            It works with inheritance of models in the sense of:
            If a custom formatter is not register for a child but for its mother,
            the mother custom formatter will be used for the child. The first match is taken.

        Args:
            model_type: The model type to get formatter for.

        Returns:
            Formatter instance for the model type.
        """
        # Maybe we can parametrize latter the mro inheritance of custom formatters (enable or not)

        if model_type in cls._formatters_cache:
            return cls._formatters_cache[model_type]

        for dt in model_type.mro():
            if (formatter_cls := cls._registry.get(dt)) is not None:
                return cls._formatters_cache.setdefault(model_type, formatter_cls(model_type, *exclude_fields))

        return cls._formatters_cache.setdefault(model_type, ModelBaseFormatter(model_type, *exclude_fields))
