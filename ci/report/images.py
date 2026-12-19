# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Measure the single-platform manifests pushed by Buildah and enforce production limits."""

import base64
import json
import os
import re
from contextlib import closing
from http.client import HTTPSConnection
from pathlib import Path
from typing import Any
from urllib.parse import urlencode, urlsplit

from scripts.build.cta_version import build_variant

MIB = 1024**2
BUDGETS = Path(__file__).with_name("budgets.json")
METRICS = Path("image-metrics")
RESULT = Path("images.json")


def registry_json(host: str, path: str, authorization: str) -> dict[str, Any]:
    with closing(HTTPSConnection(host, timeout=30)) as connection:
        connection.request(
            "GET",
            path,
            headers={
                "Authorization": authorization,
                "Accept": (
                    "application/vnd.oci.image.manifest.v1+json, "
                    "application/vnd.docker.distribution.manifest.v2+json, application/json"
                ),
            },
        )
        response = connection.getresponse()
        if response.status != 200:
            raise RuntimeError(f"GET {host}{path} failed with HTTP {response.status}")
        return json.load(response)


def manifest(repository: str, digest: str) -> dict[str, Any]:
    """Request pull access for one repository and read the pushed digest without pulling any layers."""
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise ValueError(f"Invalid push digest for {repository}")
    credentials = f"{os.environ['DOCKER_PIPELINE_LOGIN_USERNAME']}:{os.environ['DOCKER_PIPELINE_LOGIN_PASSWORD']}"
    auth = base64.b64encode(credentials.encode()).decode()
    query = urlencode({"service": "container_registry", "scope": f"repository:{repository}:pull"})
    token = registry_json(urlsplit(os.environ["CI_SERVER_URL"]).netloc, f"/jwt/auth?{query}", f"Basic {auth}")["token"]
    return registry_json(os.environ["DOCKER_IMAGE_REGISTRY"], f"/v2/{repository}/manifests/{digest}", f"Bearer {token}")


def layer_bytes(data: dict[str, Any]) -> int:
    sizes = [layer["size"] for layer in data["layers"]]
    if not sizes or any(type(size) is not int or size <= 0 for size in sizes):
        raise ValueError("Expected a single-platform manifest with positive layer sizes")
    return sum(sizes)


def main() -> int:
    budgets = json.loads(BUDGETS.read_text())
    if not budgets or any(type(limit) is not int or limit <= 0 for limit in budgets.values()):
        raise ValueError(f"{BUDGETS} must contain positive integer limits in MiB")

    images = {}
    failed = False
    for path in sorted(METRICS.glob("*.digest")):
        name = path.stem
        limit = budgets.get(name)
        if limit is None:
            print(f"Missing budget for {name} in {BUDGETS}")
            failed = True
            continue
        repository = f"{os.environ['DOCKER_PIPELINE_REGISTRY_PREFIX']}/{name}"
        size = layer_bytes(manifest(repository, path.read_text().strip()))
        local = path.with_suffix(".size").read_text().strip()
        images[name] = {"bytes": size, "local": local, "budget_mib": limit}
        print(f"{name}: {size / MIB:.2f} MiB in registry, {local} locally")
        if size > limit * MIB:
            print(f"{name} exceeds its {limit} MiB budget in {BUDGETS}")
            failed = True

    if missing := budgets.keys() - images.keys():
        print(f"Missing production measurements: {', '.join(sorted(missing))}")
        failed = True
    build = {
        "platform": os.environ["PLATFORM"],
        "backend": build_variant(os.environ["SCHEDULER_TYPE"], os.environ["ENABLE_ORACLE_SUPPORT"]) or "objectstore",
    }
    result = {"build": build, "commit": os.environ["CI_COMMIT_SHORT_SHA"], "images": images}
    RESULT.write_text(json.dumps(result, indent=2))
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
