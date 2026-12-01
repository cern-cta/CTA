#!/usr/bin/env python3

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Exercise component switches and value overrides against the real CTA chart."""

import argparse
import shutil
import subprocess
from pathlib import Path
from typing import Any

import yaml
from check_cta_manifests import check_manifests

COMPONENTS = {
    "adminApi": "api-admin",
    "workflowApi": "api-workflow",
    "taped": "taped",
    "maintd": "maintd",
    "rmcd": "rmcd",
}
DRIVE = {"name": "test-drive", "device": "/dev/nst0", "controlPath": "/dev/sg0", "logicalLibraryName": "test-library"}


def render(chart: Path, output: Path, name: str, values: dict[str, Any], error: str = "") -> list[dict[str, Any]]:
    values_file = output / f"{name}-values.yaml"
    values_file.write_text(yaml.safe_dump(values))
    helm = shutil.which("helm")
    if helm is None:
        raise RuntimeError("Helm must be installed to check CTA values")
    # Chart and values paths are passed as arguments, never through a shell.
    result = subprocess.run(  # noqa: S603
        [helm, "template", "check", str(chart), "-f", str(values_file)],
        capture_output=True,
        text=True,
        check=False,
    )
    if error:
        assert result.returncode != 0
        assert error in result.stderr, result.stderr
        return []
    assert result.returncode == 0, result.stderr
    manifest = output / f"{name}.yaml"
    manifest.write_text(result.stdout)
    return check_manifests(manifest)


def check_switches(chart: Path, output: Path) -> None:
    # Each switch must remove every owned object without disabling another component.
    for component, label in COMPONENTS.items():
        values: dict[str, Any] = {"taped": {"drives": [DRIVE], "config": {"rmcd": {"host": "external-rmcd"}}}}
        values.setdefault(component, {})["enabled"] = False
        objects = render(chart, output, f"cta-disabled-{component}", values)
        labels = {obj["metadata"]["labels"]["app.kubernetes.io/component"] for obj in objects}
        assert labels == set(COMPONENTS.values()) - {label}, labels
    assert not render(chart, output, "cta-all-disabled", {key: {"enabled": False} for key in COMPONENTS})


def check_overrides(chart: Path, output: Path) -> None:
    resources = {"requests": {"cpu": "100m"}, "limits": {"memory": "1Gi"}}
    values: dict[str, Any] = {key: {"resources": resources} for key in COMPONENTS}
    values.update(
        image={"tag": "shared", "pullSecrets": ["shared-secret"]},
        securityContext={"privileged": True, "allowPrivilegeEscalation": True},
        podSecurityContext={"supplementalGroups": [22]},
    )
    values["taped"].update(
        drives=[DRIVE],
        image={"tag": "local", "pullSecrets": []},
        securityContext={"privileged": False, "allowPrivilegeEscalation": False, "capabilities": {"add": []}},
        podSecurityContext={"supplementalGroups": []},
    )
    values["adminApi"]["config"] = {"grpc": {"port": 12000}}
    values["rmcd"]["config"] = {"rmcServer": {"port": 6014}}
    objects = render(chart, output, "cta-overrides", values)
    for obj in objects:
        if obj["kind"] in ("Deployment", "StatefulSet"):
            pod = obj["spec"]["template"]["spec"]
            container = pod["containers"][0]
            assert container["resources"] == resources
            if obj["metadata"]["labels"]["app.kubernetes.io/component"] == "taped":
                assert container["image"].endswith(":local")
                assert pod["imagePullSecrets"] == []
                assert pod["securityContext"]["supplementalGroups"] == []
                assert container["securityContext"] == values["taped"]["securityContext"]
            else:
                assert container["image"].endswith(":shared")
        elif obj["kind"] == "Service" and obj["metadata"]["labels"]["app.kubernetes.io/component"] == "api-admin":
            assert obj["spec"]["ports"][0]["port"] == 12000
        elif obj["kind"] == "ConfigMap" and "cta-taped.toml" in obj["data"]:
            assert "port = 6014" in obj["data"]["cta-taped.toml"]

    render(
        chart,
        output,
        "cta-conflicting-pod-spec",
        {"adminApi": {"pod": {"extraSpec": {"securityContext": {}}}}},
        error="pod.extraSpec.securityContext",
    )
    render(
        chart,
        output,
        "cta-missing-rmcd-host",
        {"rmcd": {"enabled": False}, "taped": {"drives": [DRIVE]}},
        error="taped.config.rmcd.host is required",
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chart", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    check_switches(args.chart, args.output)
    check_overrides(args.chart, args.output)
    print("CTA component switches and overrides passed")


if __name__ == "__main__":
    main()
