#!/usr/bin/env python3

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check rendered CTA selectors, configuration syntax and mount references."""

import argparse
import tomllib
from pathlib import Path
from typing import Any

import yaml
from yaml.resolver import BaseResolver


class UniqueKeyLoader(yaml.SafeLoader):
    """Reject duplicate fields that a normal YAML load would silently overwrite."""


def construct_unique_mapping(loader: UniqueKeyLoader, node: yaml.MappingNode) -> dict[Any, Any]:
    loader.flatten_mapping(node)
    keys = set()
    for key_node, _ in node.value:
        key = loader.construct_object(key_node)
        if key in keys:
            raise ValueError(f"Duplicate YAML field {key!r} at {key_node.start_mark}")
        keys.add(key)
    return loader.construct_mapping(node)


UniqueKeyLoader.add_constructor(BaseResolver.DEFAULT_MAPPING_TAG, construct_unique_mapping)


def check_configmap_mounts(workload: dict[str, Any], configmaps: dict[str, Any], path: Path) -> None:
    name = workload["metadata"]["name"]
    pod = workload["spec"]["template"]["spec"]
    volumes = {volume["name"]: volume for volume in pod.get("volumes", [])}
    for volume in volumes.values():
        reference = volume.get("configMap", {}).get("name")
        # krb5-conf is provided by the separate infrastructure chart.
        if reference and volume["name"] != "krb5-conf" and reference not in configmaps:
            raise ValueError(f"{path}: {name} references missing ConfigMap {reference}")

    for container in pod["containers"]:
        for mount in container.get("volumeMounts", []):
            reference = volumes[mount["name"]].get("configMap", {}).get("name")
            if reference in configmaps and "subPath" in mount and mount["subPath"] not in configmaps[reference]:
                raise ValueError(f"{path}: {name} mounts missing key {mount['subPath']} from {reference}")


def check_manifests(path: Path) -> list[dict[str, Any]]:
    objects: list[Any] = [obj for obj in yaml.load_all(path.read_text(), Loader=UniqueKeyLoader) if obj]
    identities = [(obj["kind"], obj["metadata"]["name"]) for obj in objects]
    if len(set(identities)) != len(identities):
        raise ValueError(f"{path}: duplicate resource names")

    workloads = [obj for obj in objects if obj["kind"] in ("Deployment", "StatefulSet")]
    services = {obj["metadata"]["name"]: obj for obj in objects if obj["kind"] == "Service"}
    configmaps = {obj["metadata"]["name"]: obj["data"] for obj in objects if obj["kind"] == "ConfigMap"}
    for configmap in configmaps.values():
        for key, content in configmap.items():
            if key.endswith(".toml"):
                tomllib.loads(content or "")

    for workload in workloads:
        name = workload["metadata"]["name"]
        pod = workload["spec"]["template"]
        labels = pod["metadata"]["labels"]
        selector = workload["spec"]["selector"]["matchLabels"]
        if not selector.items() <= labels.items():
            raise ValueError(f"{path}: {name} does not select its own pods")
        matches = [
            other for other in workloads if selector.items() <= other["spec"]["template"]["metadata"]["labels"].items()
        ]
        if len(matches) != 1:
            raise ValueError(f"{path}: {name} selects pods from multiple workloads")

        check_configmap_mounts(workload, configmaps, path)

        # Kubernetes rejects this combination even when the manifest passes schema validation.
        for container in pod["spec"]["containers"] + pod["spec"].get("initContainers", []):
            security = container.get("securityContext", {})
            if security.get("privileged") and security.get("allowPrivilegeEscalation") is False:
                raise ValueError(
                    f"{path}: {name}/{container['name']} cannot combine "
                    "privileged: true with allowPrivilegeEscalation: false"
                )

    for name, service in services.items():
        selector = service["spec"]["selector"]
        if not any(
            selector.items() <= workload["spec"]["template"]["metadata"]["labels"].items() for workload in workloads
        ):
            raise ValueError(f"{path}: Service {name} does not select any workloads")

    return objects


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("manifests", type=Path, nargs="+")
    for path in parser.parse_args().manifests:
        check_manifests(path)
        print(f"CTA manifest checks passed: {path}")


if __name__ == "__main__":
    main()
