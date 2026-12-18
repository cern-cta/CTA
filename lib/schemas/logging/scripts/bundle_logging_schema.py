# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Combine the shared and service-specific logging schemas into one file.

CTA services copy only this file to /run/cta, so the script embeds the referenced
schemas and rewrites their references to point within the file.
"""

import json
import sys
from pathlib import Path
from typing import Any


def bundle(entry: Path) -> dict[str, Any]:
    definitions: dict[str, Any] = {}

    def load(path: Path, prefix: str) -> dict[str, Any]:
        def resolve(obj: dict[str, Any]) -> dict[str, Any]:
            if "$ref" not in obj:
                return obj
            filename, _, pointer = obj["$ref"].partition("#")
            target = prefix
            if filename:
                if Path(filename).name != filename or not filename.endswith(".schema.json"):
                    raise ValueError(f"Expected a local schema filename in {path}: {filename}")
                name = filename.removesuffix(".schema.json")
                target = f"#/$defs/{name}"
                if name not in definitions:
                    definitions[name] = load(path.with_name(filename), target)
            obj["$ref"] = target + pointer
            return obj

        return json.loads(path.read_text(encoding="utf-8"), object_hook=resolve)

    schema = load(entry, "#")
    schema["$defs"] = definitions
    return schema


if __name__ == "__main__":
    print(json.dumps(bundle(Path(sys.argv[1])), indent=2))
