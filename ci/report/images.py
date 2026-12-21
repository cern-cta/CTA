# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check whether CTA production images exceed their size limits.

Compare compressed image sizes with the configured limits and write
the measurements even if an image exceeds its limit.
"""

import argparse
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
PLATFORMS = {"el9": "EL9", "el10": "EL10", "debian13": "Debian13"}


def read_json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text())
    except ValueError as error:
        raise ValueError(f"{path}: {error}") from error
    if not isinstance(data, dict):
        raise TypeError(f"{path}: expected a JSON object")
    return data


def read_budgets(path: Path) -> dict[str, int]:
    budgets = read_json(path)
    if not budgets or any(type(limit) is not int or limit <= 0 for limit in budgets.values()):
        raise ValueError(f"{path} must contain positive integer limits in MiB")
    return budgets


def gitlab_url(value: str) -> str:
    url = urlsplit(value)
    if url.scheme != "https" or not url.hostname:
        raise argparse.ArgumentTypeError("expected an HTTPS URL with a hostname")
    return value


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


def manifest(repository: str, digest: str, gitlab_url: str, registry: str) -> dict[str, Any]:
    """Request pull access for one repository and read the pushed digest without pulling any layers."""
    if not re.fullmatch(r"sha256:[0-9a-f]{64}", digest):
        raise ValueError(f"Invalid push digest for {repository}")
    credentials = f"{os.environ['SOURCE_REGISTRY_USERNAME']}:{os.environ['SOURCE_REGISTRY_PASSWORD']}"
    auth = base64.b64encode(credentials.encode()).decode()
    query = urlencode({"service": "container_registry", "scope": f"repository:{repository}:pull"})
    token = registry_json(urlsplit(gitlab_url).netloc, f"/jwt/auth?{query}", f"Basic {auth}")["token"]
    return registry_json(registry, f"/v2/{repository}/manifests/{digest}", f"Bearer {token}")


def layer_bytes(data: dict[str, Any]) -> int:
    sizes = [layer["size"] for layer in data["layers"]]
    if not sizes or any(type(size) is not int or size <= 0 for size in sizes):
        raise ValueError("Expected a single-platform manifest with positive layer sizes")
    return sum(sizes)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description=__doc__,
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="Set SOURCE_REGISTRY_USERNAME and SOURCE_REGISTRY_PASSWORD for registry read access.",
    )
    parser.add_argument(
        "--gitlab-url",
        type=gitlab_url,
        required=True,
        metavar="URL",
        help="GitLab HTTPS URL for registry authentication",
    )
    parser.add_argument("--commit-short-sha", required=True, metavar="SHA", help="Short commit SHA for the report")
    parser.add_argument("--platform", required=True, choices=PLATFORMS, help="Target platform")
    parser.add_argument("--scheduler-type", required=True, choices=["objectstore", "pgsched"], help="Scheduler backend")
    parser.add_argument("--catalogue-type", required=True, choices=["oracle", "postgres"], help="Catalogue backend")
    parser.add_argument("--registry", required=True, metavar="HOST", help="Registry hostname, e.g. registry.cern.ch")
    parser.add_argument(
        "--registry-prefix", required=True, metavar="PATH", help="Repository path before the image name"
    )
    parser.add_argument(
        "--metrics-dir", type=Path, required=True, metavar="DIR", help="Directory containing .digest and .size files"
    )
    parser.add_argument(
        "--budgets", type=Path, required=True, metavar="FILE", help="JSON file with size limits in MiB by image name"
    )
    parser.add_argument(
        "--output", type=Path, required=True, metavar="FILE", help="Write image measurements to this JSON file"
    )
    args = parser.parse_args(argv)
    if not args.registry or "/" in args.registry:
        parser.error("--registry expects a hostname, e.g. registry.cern.ch")
    for name in ("SOURCE_REGISTRY_USERNAME", "SOURCE_REGISTRY_PASSWORD"):
        if not os.environ.get(name):
            parser.error(f"Set {name} to read the registry")

    try:
        budgets = read_budgets(args.budgets)
    except (OSError, TypeError, ValueError) as error:
        parser.error(f"--budgets: {error}")

    images = {}
    failed = False
    for path in sorted(args.metrics_dir.glob("*.digest")):
        name = path.stem
        limit = budgets.get(name)
        if limit is None:
            print(f"Missing budget for {name} in {args.budgets}")
            failed = True
            continue
        repository = f"{args.registry_prefix}/{name}"
        try:
            digest = path.read_text().strip()
            local = path.with_suffix(".size").read_text().strip()
            size = layer_bytes(manifest(repository, digest, args.gitlab_url, args.registry))
        except (OSError, ValueError) as error:
            parser.error(f"{name}: {error}")
        images[name] = {"bytes": size, "local": local, "budget_mib": limit}
        print(f"{name}: {size / MIB:.2f} MiB in registry, {local} locally")
        if size > limit * MIB:
            print(f"{name} exceeds its {limit} MiB budget in {args.budgets}")
            failed = True

    if missing := budgets.keys() - images.keys():
        print(f"Missing production measurements: {', '.join(sorted(missing))}")
        failed = True
    build = {
        "platform": args.platform,
        "backend": build_variant(args.scheduler_type, args.catalogue_type) or "objectstore",
    }
    result = {"build": build, "commit": args.commit_short_sha, "images": images}
    try:
        args.output.write_text(json.dumps(result, indent=2))
    except OSError as error:
        parser.error(f"--output: {error}")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
