#!/usr/bin/env python3

# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

"""Exercise component switches and value overrides against the real CTA chart."""

import argparse
import shutil
import subprocess
import tomllib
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
    values.setdefault("image", {}).setdefault("tag", "chart-check")
    values_file = output / f"{name}-values.yaml"
    with values_file.open("w") as stream:
        yaml.safe_dump(values, stream)
    helm = shutil.which("helm")
    if helm is None:
        raise RuntimeError("Helm must be installed to check CTA values")
    result = subprocess.run(  # noqa: S603
        [helm, "template", "check", str(chart), "--namespace", "chart-check", "-f", str(values_file)],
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
    values: dict[str, Any] = {key: {} for key in COMPONENTS}
    values.update(
        image={"tag": "shared", "pullSecrets": ["shared-secret"]},
        securityContext={"privileged": True, "allowPrivilegeEscalation": True},
        podSecurityContext={"supplementalGroups": [22]},
    )
    values["taped"].update(
        drives=[DRIVE],
        image={"tag": "local", "pullSecrets": []},
        podSecurityContext={"supplementalGroups": []},
        config={"transfers": {"bufferSizeBytes": 5000000}},
    )
    for component in ("taped", "rmcd"):
        values[component]["securityContext"] = {
            "privileged": False,
            "allowPrivilegeEscalation": False,
            "capabilities": {"add": []},
        }
    objects = render(chart, output, "cta-overrides", values)
    for obj in objects:
        if obj["kind"] == "ConfigMap" and "cta-taped.toml" in obj["data"]:
            # Helm can render large YAML integers in scientific notation, which TOML parses as floats.
            config = tomllib.loads(obj["data"]["cta-taped.toml"])
            assert isinstance(config["transfers"]["buffer_size_bytes"], int)
        if obj["kind"] in ("Deployment", "StatefulSet"):
            pod = obj["spec"]["template"]["spec"]
            container = pod["containers"][0]
            component = obj["metadata"]["labels"]["app.kubernetes.io/component"]
            if component in ("taped", "rmcd"):
                assert container["securityContext"] == values[component]["securityContext"]
            if component == "taped":
                assert container["image"].endswith(":local")
                assert pod["imagePullSecrets"] == []
                assert pod["securityContext"]["supplementalGroups"] == []
            else:
                assert container["image"].endswith(":shared")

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


def configuration_checksums(objects: list[dict[str, Any]]) -> dict[str, dict[str, str]]:
    return {
        obj["metadata"]["name"]: obj["spec"]["template"]["metadata"]["annotations"]
        for obj in objects
        if obj["kind"] in ("Deployment", "StatefulSet")
    }


def check_configuration_updates(chart: Path, output: Path) -> None:
    values: dict[str, Any] = {"taped": {"drives": [DRIVE]}}
    baseline = configuration_checksums(render(chart, output, "cta-config-baseline", values))

    # Every component must restart for its application and templated telemetry configuration.
    for key, overrides in (
        ("config", {"config": {"logging": {"level": "WARNING"}}}),
        ("otel", {"telemetryConfig": "service: {{ .Release.Name }}\n"}),
    ):
        values = {component: dict(overrides) for component in COMPONENTS}
        values["taped"]["drives"] = [DRIVE]
        changed = configuration_checksums(render(chart, output, f"cta-config-{key}", values))
        for name, checksums in baseline.items():
            differences = {field for field in checksums if checksums[field] != changed[name][field]}
            assert differences == {f"checksum/{key}"}, (name, differences)

    # A routine-specific edit must not restart other routines or services.
    values = {
        "taped": {"drives": [DRIVE]},
        "maintd": {"routines": {"diskReportArchive": {"config": {"sleepIntervalSecs": 42}}}},
    }
    changed = configuration_checksums(render(chart, output, "cta-config-routine", values))
    assert {name for name in baseline if baseline[name] != changed[name]} == {"check-maintd-diskreportarchive"}


def check_logging(chart: Path, output: Path) -> None:
    for destination in ("stdout", "file", "both"):
        # Cover PVC, ignored PVC and ephemeral storage without a separate storage matrix.
        values: dict[str, Any] = {
            component: {"logging": {"existingClaim": "logs" if destination != "both" else ""}}
            for component in COMPONENTS
        }
        values["logging"] = {"destination": destination}
        values["taped"]["drives"] = [DRIVE]
        for obj in render(chart, output, f"cta-logging-{destination}", values):
            if obj["kind"] not in ("Deployment", "StatefulSet"):
                continue
            pod = obj["spec"]["template"]["spec"]
            container = pod["containers"][0]
            volumes = {volume["name"]: volume for volume in pod["volumes"]}
            mounts = {mount["name"]: mount for mount in container["volumeMounts"]}
            file_args = [arg for arg in container["args"] if arg.startswith("--log-file=")]
            if destination == "stdout":
                assert not file_args
                assert "logs" not in volumes
                assert "logs" not in mounts
            else:
                assert file_args == [f"--log-file={mounts['logs']['mountPath']}/{container['name']}.log"]
                if destination == "file":
                    assert volumes["logs"]["persistentVolumeClaim"]["claimName"] == "logs"
                    assert mounts["logs"]["subPathExpr"] == "$(POD_NAME)"
                    env = next(e for e in container["env"] if e["name"] == "POD_NAME")
                    assert env["valueFrom"]["fieldRef"]["fieldPath"] == "metadata.name"
                else:
                    assert "emptyDir" in volumes["logs"]


def check_credentials(chart: Path, output: Path) -> None:
    # Paths must agree across Secrets, mounts, service configuration and health probes.
    tls = {
        "serverKey": {"secretName": "api-tls", "subPath": "tls.key"},
        "serverCert": {"secretName": "api-tls", "subPath": "tls.crt"},
        "caCert": {"secretName": "api-ca", "subPath": "bundle.pem"},
    }
    paths = {"serverKey": "/credentials/server.key", "serverCert": "/credentials/server.crt", "caCert": "/trust/ca.pem"}
    values: dict[str, Any] = {key: {"tls": dict(tls), "config": {"tls": paths}} for key in ("adminApi", "workflowApi")}
    values["adminApi"].update(
        jwks={"secretName": "api-jwks", "subPath": "keys.json"},
        kerberos={"keytab": {"secretName": "api-keytab", "subPath": "service.keytab"}},
    )
    values["adminApi"]["config"]["auth"] = {
        "methods": ["jwt", "kerberos"],
        "kerberos": {"keytab": "/credentials/service.keytab", "servicePrincipal": "cta/custom@EXAMPLE.TEST"},
    }
    values["workflowApi"]["config"]["auth"] = {"method": "mtls"}
    for key, suffix in (("probeClientCert", "crt"), ("probeClientKey", "key")):
        values["workflowApi"]["tls"][key] = {
            "secretName": "probe-tls",
            "subPath": f"tls.{suffix}",
            "mountPath": f"/probe/client.{suffix}",
        }
    objects = render(chart, output, "cta-credentials", values)
    configs = {
        name: tomllib.loads(content)
        for obj in objects
        if obj["kind"] == "ConfigMap"
        for name, content in obj["data"].items()
        if name.endswith(".toml")
    }
    for obj in objects:
        if obj["kind"] != "Deployment" or obj["metadata"]["labels"]["app.kubernetes.io/component"] not in (
            "api-admin",
            "api-workflow",
        ):
            continue
        pod = obj["spec"]["template"]["spec"]
        container = pod["containers"][0]
        volumes = {volume["name"]: volume for volume in pod["volumes"]}
        mounts = {mount["mountPath"]: mount for mount in container["volumeMounts"]}
        config = configs[f"{container['name']}.toml"]
        for key, field in (
            ("serverKey", "server_key_path"),
            ("serverCert", "server_cert_path"),
            ("caCert", "chain_cert_path"),
        ):
            path = config["grpc"]["tls"][field]
            assert path == paths[key]
            mount = mounts[path]
            assert mount["readOnly"]
            assert mount["subPath"] == tls[key]["subPath"]
            assert volumes[mount["name"]]["secret"]["secretName"] == tls[key]["secretName"]
        command = container["readinessProbe"]["exec"]["command"]
        assert f"-tls-ca-cert={paths['caCert']}" in command
        if "kerberos" in config["auth"]:
            mount = mounts[config["auth"]["kerberos"]["keytab_path"]]
            assert mount["subPath"] == "service.keytab"
            assert volumes[mount["name"]]["secret"]["secretName"] == "api-keytab"
            assert config["auth"]["kerberos"]["service_principal"] == "cta/custom@EXAMPLE.TEST"
            mount = mounts[config["auth"]["jwt"]["jwks_uri"].removeprefix("file://")]
            assert mount["subPath"] == "keys.json"
            assert volumes[mount["name"]]["secret"]["secretName"] == "api-jwks"
        else:
            for key, flag in (("probeClientCert", "cert"), ("probeClientKey", "key")):
                credential = values["workflowApi"]["tls"][key]
                mount = mounts[credential["mountPath"]]
                assert mount["subPath"] == credential["subPath"]
                assert volumes[mount["name"]]["secret"]["secretName"] == credential["secretName"]
                assert f"-tls-client-{flag}={mount['mountPath']}" in command


def check_lifecycle(chart: Path, output: Path) -> None:
    # Explicit false and zero must survive Helm value merging.
    values: dict[str, Any] = {
        component: {
            "pod": {"extraSpec": {"terminationGracePeriodSeconds": 0}},
            "probes": {
                "startup": {"enabled": False},
                "readiness": {"periodSeconds": 7, "successThreshold": 2},
                "liveness": {"enabled": False},
            },
        }
        for component in COMPONENTS
    }
    values["taped"]["drives"] = [DRIVE]
    objects = render(chart, output, "cta-lifecycle-overrides", values)
    for obj in objects:
        if obj["kind"] not in ("Deployment", "StatefulSet"):
            continue
        pod = obj["spec"]["template"]["spec"]
        container = pod["containers"][0]
        assert pod["terminationGracePeriodSeconds"] == 0
        assert "startupProbe" not in container
        assert "livenessProbe" not in container
        probe = container["readinessProbe"]
        assert probe["periodSeconds"] == 7
        assert probe["successThreshold"] == 2


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("chart", type=Path)
    parser.add_argument("output", type=Path)
    args = parser.parse_args()
    args.output.mkdir(parents=True, exist_ok=True)
    check_switches(args.chart, args.output)
    check_overrides(args.chart, args.output)
    check_configuration_updates(args.chart, args.output)
    check_logging(args.chart, args.output)
    check_credentials(args.chart, args.output)
    check_lifecycle(args.chart, args.output)
    print("CTA chart regression checks passed")


if __name__ == "__main__":
    main()
