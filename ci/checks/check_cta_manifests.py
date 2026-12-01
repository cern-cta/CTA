#!/usr/bin/env python3

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Check references and tape-drive configuration in rendered CTA service manifests."""

import argparse
from pathlib import Path
from typing import Any

import yaml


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


UniqueKeyLoader.add_constructor(yaml.resolver.BaseResolver.DEFAULT_MAPPING_TAG, construct_unique_mapping)


def check_taped_config(
    workload: dict[str, Any], configmaps: dict[str, Any], services: dict[str, Any], path: Path
) -> str:
    name = workload["metadata"]["name"]
    pod = workload["spec"]["template"]
    volumes = {volume["name"]: volume for volume in pod["spec"]["volumes"]}
    if workload["spec"]["serviceName"] not in services:
        raise ValueError(f"{path}: {name} has no governing Service")
    container = next(c for c in pod["spec"]["containers"] if c["name"] == "cta-taped")
    mount = next(m for m in container["volumeMounts"] if m["mountPath"] == "/etc/cta/cta-taped.toml")
    reference = volumes[mount["name"]]["configMap"]["name"]
    config = configmaps[reference][mount["subPath"]]
    env = {entry["name"]: entry.get("value") for entry in container["env"]}
    for variable in ("DRIVE_NAME", "DRIVE_DEVICE", "DRIVE_CONTROL_PATH", "LOGICAL_LIBRARY_NAME"):
        if not env.get(variable) or f"${{{variable}}}" not in config:
            raise ValueError(f"{path}: {name} must supply {variable} to the shared taped configuration")
    return reference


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

        telemetry = next(m for m in container["volumeMounts"] if m["mountPath"] == "/etc/cta/cta-otel.yaml")
        reference = volumes[telemetry["name"]]["configMap"]["name"]
        if set(configmaps[reference]) != {"cta-otel.yaml"}:
            raise ValueError(f"{path}: {name} must mount a separate telemetry ConfigMap")


def check_manifests(path: Path) -> list[dict[str, Any]]:
    objects = [obj for obj in yaml.load_all(path.read_text(), Loader=UniqueKeyLoader) if obj]
    identities = [(obj["kind"], obj["metadata"]["name"]) for obj in objects]
    if len(set(identities)) != len(identities):
        raise ValueError(f"{path}: duplicate resource names")

    workloads = [obj for obj in objects if obj["kind"] in ("Deployment", "StatefulSet")]
    services = {obj["metadata"]["name"]: obj for obj in objects if obj["kind"] == "Service"}
    configmaps = {obj["metadata"]["name"]: obj["data"] for obj in objects if obj["kind"] == "ConfigMap"}
    taped_configs = set()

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

        if labels["app.kubernetes.io/component"] != "taped":
            continue
        taped_configs.add(check_taped_config(workload, configmaps, services, path))

    if len(taped_configs) > 1:
        raise ValueError(f"{path}: taped workloads do not share one configuration")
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
