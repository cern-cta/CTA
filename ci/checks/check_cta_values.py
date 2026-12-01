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
        podSecurityContext={"supplementalGroups": []},
    )
    for component in ("taped", "rmcd"):
        values[component]["securityContext"] = {
            "privileged": False,
            "allowPrivilegeEscalation": False,
            "capabilities": {"add": []},
        }
    values["adminApi"]["config"] = {"grpc": {"port": 12000}}
    values["rmcd"]["config"] = {"rmcServer": {"port": 6014}}
    objects = render(chart, output, "cta-overrides", values)
    for obj in objects:
        if obj["kind"] in ("Deployment", "StatefulSet"):
            pod = obj["spec"]["template"]["spec"]
            container = pod["containers"][0]
            assert container["resources"] == resources
            component = obj["metadata"]["labels"]["app.kubernetes.io/component"]
            if component in ("taped", "rmcd"):
                assert container["securityContext"] == values[component]["securityContext"]
            if component == "taped":
                assert container["image"].endswith(":local")
                assert pod["imagePullSecrets"] == []
                assert pod["securityContext"]["supplementalGroups"] == []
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
            assert set(checksums) == {"checksum/config", "checksum/otel"}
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
        values: dict[str, Any] = {"logging": {"destination": destination}, "taped": {"drives": [DRIVE]}}
        # Former per-service format overrides must not change the chart's JSON output.
        for component in COMPONENTS:
            values.setdefault(component, {})["config"] = {"logging": {"format": "kv"}}
        objects = render(chart, output, f"cta-logging-{destination}", values)
        for obj in objects:
            if obj["kind"] == "ConfigMap":
                for filename, content in obj["data"].items():
                    assert not filename.endswith(".sh")
                    if filename.startswith("cta-") and filename.endswith(".toml"):
                        assert 'format = "json"' in content
            elif obj["kind"] in ("Deployment", "StatefulSet"):
                pod = obj["spec"]["template"]["spec"]
                container = pod["containers"][0]
                service = container["name"]
                command = container["command"]
                args = container["args"]
                assert ("logs" in {v["name"] for v in pod["volumes"]}) == (destination != "stdout")
                mounts = {mount["mountPath"] for mount in container["volumeMounts"]}
                assert "/scripts" not in mounts
                assert ("/var/log/cta" in mounts) == (destination != "stdout")
                assert "--config-strict" in args
                assert f"--config=/etc/cta/{service}.toml" in args
                assert "--runtime-dir=/run/cta" in args
                assert (f"--log-file=/var/log/cta/{service}.log" in args) == (destination != "stdout")
                if destination == "both":
                    assert command == ["/bin/bash", "-ec"]
                    assert args[1:3] == [service, f"/usr/bin/{service}"]
                else:
                    assert command == [f"/usr/bin/{service}"]

    render(chart, output, "cta-invalid-logging", {"logging": {"destination": "invalid"}}, error="logging.destination")


def check_kerberos(chart: Path, output: Path) -> None:
    # The service consumes external credentials; changing its mount must not introduce provisioning.
    values = {
        "adminApi": {
            "config": {
                "auth": {
                    "methods": ["jwt", "kerberos"],
                    "kerberos": {"keytab": "/etc/cta/custom.keytab", "servicePrincipal": "cta/custom@EXAMPLE.TEST"},
                }
            },
            "kerberos": {"keytab": {"secretName": "external-service-keytab", "subPath": "service.keytab"}},
        }
    }
    objects = render(chart, output, "cta-kerberos-secret", values)
    deployment = next(
        obj for obj in objects if obj["kind"] == "Deployment" and obj["metadata"]["name"] == "check-api-admin"
    )
    pod = deployment["spec"]["template"]["spec"]
    assert "initContainers" not in pod
    volume = next(v for v in pod["volumes"] if v["name"] == "kerberos-keytab")
    assert volume["secret"] == {"secretName": "external-service-keytab", "defaultMode": 0o400}
    mount = next(m for m in pod["containers"][0]["volumeMounts"] if m["name"] == "kerberos-keytab")
    assert mount == {
        "name": "kerberos-keytab",
        "mountPath": "/etc/cta/custom.keytab",
        "subPath": "service.keytab",
        "readOnly": True,
    }
    configmap = next(obj for obj in objects if obj["kind"] == "ConfigMap" and "cta-admin-api.toml" in obj["data"])
    assert 'service_principal = "cta/custom@EXAMPLE.TEST"' in configmap["data"]["cta-admin-api.toml"]


def check_lifecycle(chart: Path, output: Path) -> None:
    # Exercise both explicit CI settings and the fallback used when those settings are absent.
    for fallback in (False, True):
        values: dict[str, Any] = {"taped": {"drives": [DRIVE]}}
        if fallback:
            for component in COMPONENTS:
                values.setdefault(component, {}).update(probes=None, pod=None)
        objects = render(chart, output, f"cta-lifecycle-{'fallback' if fallback else 'ci'}", values)
        for obj in objects:
            if obj["kind"] not in ("Deployment", "StatefulSet"):
                continue
            component = obj["metadata"]["labels"]["app.kubernetes.io/component"]
            pod = obj["spec"]["template"]["spec"]
            assert pod["terminationGracePeriodSeconds"] == (7200 if fallback and component == "taped" else 60)
            timings = (
                {"startup": (10, 30), "readiness": (5, 3), "liveness": (10, 3)}
                if fallback
                else {"startup": (1, 120), "readiness": (2, 2), "liveness": (5, 3)}
            )
            for kind, (period, failures) in timings.items():
                probe = pod["containers"][0][f"{kind}Probe"]
                assert probe["initialDelaySeconds"] == 0
                assert probe["periodSeconds"] == period
                assert probe["timeoutSeconds"] == (3 if fallback else 2)
                assert probe["successThreshold"] == 1
                assert probe["failureThreshold"] == failures
                if component in ("api-admin", "api-workflow"):
                    command = probe["exec"]["command"]
                    assert command[0] == "/usr/local/bin/grpc-health-probe"
                    assert "-tls" in command
                    assert f"-tls-server-name={obj['metadata']['name']}" in command
                    assert f"-connect-timeout={probe['timeoutSeconds']}s" in command
                    assert f"-rpc-timeout={probe['timeoutSeconds']}s" in command
                else:
                    assert probe["httpGet"] == {
                        "path": "/health/live" if kind == "liveness" else "/health/ready",
                        "port": 8080,
                    }

    # Partial overrides preserve other fields, false disables a probe, and zero permits immediate shutdown.
    values = {
        component: {
            "pod": {"extraSpec": {"terminationGracePeriodSeconds": 0, "nodeSelector": {"example": "node"}}},
            "probes": {
                "startup": {"enabled": False},
                "readiness": {"periodSeconds": 7, "successThreshold": 2},
                "liveness": {"enabled": False},
            },
        }
        for component in COMPONENTS
    }
    values["taped"]["drives"] = [DRIVE]
    values["workflowApi"]["config"] = {"grpc": {"port": 12000}, "auth": {"method": "mtls"}}
    objects = render(chart, output, "cta-lifecycle-overrides", values)
    for obj in objects:
        if obj["kind"] not in ("Deployment", "StatefulSet"):
            continue
        pod = obj["spec"]["template"]["spec"]
        container = pod["containers"][0]
        assert pod["terminationGracePeriodSeconds"] == 0
        assert pod["nodeSelector"] == {"example": "node"}
        assert "startupProbe" not in container
        assert "livenessProbe" not in container
        probe = container["readinessProbe"]
        assert probe["periodSeconds"] == 7
        assert probe["successThreshold"] == 2
        assert probe["initialDelaySeconds"] == 0
        assert probe["timeoutSeconds"] == 2
        assert probe["failureThreshold"] == 2
        if obj["metadata"]["labels"]["app.kubernetes.io/component"] == "api-workflow":
            command = probe["exec"]["command"]
            assert "-addr=localhost:12000" in command
            assert "-tls-client-cert=/etc/grpc-certs/client/ctaeos-self-signed.crt.pem" in command
            assert "-tls-client-key=/etc/grpc-certs/client/ctaeos-self-signed.key.pem" in command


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
    check_kerberos(args.chart, args.output)
    check_lifecycle(args.chart, args.output)
    print("CTA component switches, overrides, configuration updates, logging, Kerberos and lifecycle settings passed")


if __name__ == "__main__":
    main()
