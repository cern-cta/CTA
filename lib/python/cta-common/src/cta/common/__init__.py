# SPDX-FileCopyrightText: 2023-2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""
CTA Operations Utilities Package.

This package provides utility modules for the CERN Tape Archive (CTA) operations
tools. It includes functionality for configuration management, logging, dataclass
operations, and type normalization.

Modules:
    config: Configuration loading and management with validation support.
    logging: Enhanced logging utilities with rotating file handlers and compression.
    models: Utilities for working with models: dataclasses, and the native classes of cta-sdk.
    typing: Type annotation normalization and manipulation.
"""

from cta.common.config import NOT_SET, CtaConfigLoader, DataclassWithValidation
from cta.common.logging import LoggingConfiguration, configure_logging
from cta.common.models import copy_model, flatten_model, flatten_model_type, load_data

__all__ = [
    "NOT_SET",
    "CtaConfigLoader",
    "DataclassWithValidation",
    "LoggingConfiguration",
    "configure_logging",
    "copy_model",
    "flatten_model",
    "flatten_model_type",
    "load_data",
]
