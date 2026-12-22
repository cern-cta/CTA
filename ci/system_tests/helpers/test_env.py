# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later

import subprocess
from collections.abc import Sequence
from pathlib import Path

from kubernetes import client, config
from kubernetes.client import ApiException, V1Pod

from .connections.k8s_connection import K8sConnection
from .connections.remote_connection import RemoteConnection
from .connections.ssh_connection import SSHConnection
from .hosts.cta_admin_api_host import CtaAdminApiHost
from .hosts.cta_maintd_host import CtaMaintdHost
from .hosts.cta_rmcd_host import CtaRmcdHost
from .hosts.cta_taped_host import CtaTapedHost
from .hosts.cta_tools_backend_host import CtaToolsBackendHost
from .hosts.cta_tools_cli_host import CtaToolsCliHost
from .hosts.cta_workflow_api_host import CtaWorkflowApiHost
from .hosts.disk.dcache_client_host import DCacheClientHost
from .hosts.disk.dcache_host import DCacheHost
from .hosts.disk.disk_client_host import DiskClientHost
from .hosts.disk.disk_instance_host import DiskInstanceHost
from .hosts.disk.eos_client_host import EosClientHost
from .hosts.disk.eos_mgm_host import EosMgmHost
from .hosts.scheduler_postgres_host import SchedulerPostgresHost


class TestEnv:
    # Prevent pytest from collecting this class as a test case
    __test__ = False

    def __init__(
        self,
        cta_tools_cli_conns: Sequence[RemoteConnection] = [],
        cta_admin_api_conns: Sequence[RemoteConnection] = [],
        cta_workflow_api_conns: Sequence[RemoteConnection] = [],
        cta_rmcd_conns: Sequence[RemoteConnection] = [],
        cta_taped_conns: Sequence[RemoteConnection] = [],
        cta_maintd_conns: Sequence[RemoteConnection] = [],
        eos_client_conns: Sequence[RemoteConnection] = [],
        eos_mgm_conns: Sequence[RemoteConnection] = [],
        dcache_client_conns: Sequence[RemoteConnection] = [],
        dcache_conns: Sequence[RemoteConnection] = [],
        scheduler_postgres_conns: Sequence[RemoteConnection] = [],
        cta_tools_backend_conns: Sequence[RemoteConnection] = (),
    ) -> None:
        self.cta_tools_backend: Sequence[CtaToolsBackendHost] = [
            CtaToolsBackendHost(conn) for conn in cta_tools_backend_conns
        ]
        self.cta_tools_cli: Sequence[CtaToolsCliHost] = [CtaToolsCliHost(conn) for conn in cta_tools_cli_conns]
        self.cta_admin_api: Sequence[CtaAdminApiHost] = [CtaAdminApiHost(conn) for conn in cta_admin_api_conns]
        self.cta_workflow_api: Sequence[CtaWorkflowApiHost] = [
            CtaWorkflowApiHost(conn) for conn in cta_workflow_api_conns
        ]
        self.cta_rmcd: Sequence[CtaRmcdHost] = [CtaRmcdHost(conn) for conn in cta_rmcd_conns]
        self.cta_maintd: Sequence[CtaMaintdHost] = [CtaMaintdHost(conn) for conn in cta_maintd_conns]
        self.cta_taped: Sequence[CtaTapedHost] = [CtaTapedHost(conn) for conn in cta_taped_conns]
        self.eos_mgm: Sequence[EosMgmHost] = [EosMgmHost(conn) for conn in eos_mgm_conns]
        self.eos_client: Sequence[EosClientHost] = [EosClientHost(conn) for conn in eos_client_conns]
        self.scheduler_postgres: Sequence[SchedulerPostgresHost] = [
            SchedulerPostgresHost(conn) for conn in scheduler_postgres_conns
        ]
        self.dcache: Sequence[DCacheHost] = [DCacheHost(conn) for conn in dcache_conns]
        self.dcache_client: Sequence[DCacheClientHost] = [DCacheClientHost(conn) for conn in dcache_client_conns]
        # These should all fall under DiskInstanceHost and DiskClientHost
        self.disk_instance: Sequence[DiskInstanceHost] = [*self.eos_mgm, *self.dcache]
        self.disk_client: Sequence[DiskClientHost] = [*self.eos_client, *self.dcache_client]

    # Mostly a convenience function that is arguably not very clean, but that is for later
    @staticmethod
    def exec_local(
        command: str,
        capture_output: bool = False,
        throw_on_failure: bool = True,
    ) -> subprocess.CompletedProcess[bytes]:
        command_args = ["bash", "-c", command]
        result = subprocess.run(command_args, capture_output=capture_output, check=False)
        if throw_on_failure and result.returncode != 0:
            raise RuntimeError(
                f"local exec of {command_args} failed with exit code {result.returncode}: {result.stderr}"
            )
        return result

    @staticmethod
    def get_k8s_connections_by_selector(
        namespace: str,
        selector: str,
        container_value: str,
    ) -> list[K8sConnection]:
        """Return a list of K8sConnection objects."""
        core = client.CoreV1Api()

        pods = core.list_namespaced_pod(
            namespace=namespace,
            label_selector=selector,
        )
        pod_items: list[V1Pod] = pods.items

        def pod_name(pod: V1Pod) -> str:
            if pod.metadata is None:
                return ""
            return pod.metadata.name or ""

        pod_items.sort(key=pod_name)

        connections: list[K8sConnection] = []
        for ordinal, pod in enumerate(pod_items):
            if pod.spec is None:
                continue
            for c in pod.spec.containers or []:
                cname = c.name or ""
                if container_value in cname or not container_value:
                    connections.append(K8sConnection(namespace, selector, cname, ordinal))

        print(f"K8s {selector}: {len(connections)}")

        return connections

    @staticmethod
    def from_namespace(namespace: str) -> TestEnv:
        config.load_kube_config()
        core = client.CoreV1Api()
        try:
            core.read_namespace(name=namespace)
        except ApiException as e:
            raise RuntimeError(f"Failed to query namespace {namespace}: {e}") from e
        return TestEnv(
            cta_tools_backend_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/name=cta-tools,app.kubernetes.io/component=backend", "backend"
            ),
            cta_tools_cli_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/name=cta-tools,app.kubernetes.io/component=cli", "cli"
            ),
            cta_admin_api_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/component=api-admin", "cta-admin-api"
            ),
            cta_workflow_api_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/component=api-workflow", "cta-workflow-api"
            ),
            cta_rmcd_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/component=rmcd", "cta-rmcd"
            ),
            cta_maintd_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/component=maintd", "cta-maintd"
            ),
            cta_taped_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/component=taped", "cta-taped"
            ),
            eos_client_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/component=eos-client", "client"
            ),
            eos_mgm_conns=TestEnv.get_k8s_connections_by_selector(namespace, "app.kubernetes.io/name=mgm", "mgm"),
            dcache_client_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/component=dcache-client", "client"
            ),
            dcache_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/name=dcache", "dcache-door"
            ),
            scheduler_postgres_conns=TestEnv.get_k8s_connections_by_selector(
                namespace, "app.kubernetes.io/name=ci-scheduler-db", "postgres"
            ),
        )

    @staticmethod
    def from_config(path: Path) -> TestEnv:
        """Create a test environment from a YAML connection configuration.

        The file contains connection details for each host. For example:

        cta_tools_backend:
          - k8s:
              namespace: dev
              selector: app.kubernetes.io/name=cta-tools,app.kubernetes.io/component=backend
              container: backend
        eos_client:
          - k8s:
              namespace: dev
              selector: app.kubernetes.io/component=eos-client
              container: client
        cta_taped:
          - ssh:
              user: root
              host: tpsrv420
        """
        try:
            import yaml
        except ImportError as error:
            raise RuntimeError("Install pyyaml to use TestEnv.from_config()") from error
        with path.open() as f:
            connection_config: dict[str, list[dict[str, dict[str, str]]]] = yaml.safe_load(f)

        # Older connection files named the CLI host cta_cli.
        if "cta_tools_cli" not in connection_config and "cta_cli" in connection_config:
            connection_config["cta_tools_cli"] = connection_config["cta_cli"]

        def create_connections(
            config_data: dict[str, list[dict[str, dict[str, str]]]],
            host: str,
        ) -> list[RemoteConnection]:
            """Create a list of RemoteConnection objects for a given host."""
            if host not in config_data:
                raise ValueError(f"Invalid connection configuration: missing host {host}")

            connections: list[RemoteConnection] = []
            for connection in config_data[host]:  # Iterate over the list of connection configurations
                if "k8s" in connection:
                    k8s = connection["k8s"]
                    connections.extend(
                        TestEnv.get_k8s_connections_by_selector(k8s["namespace"], k8s["selector"], k8s["container"]),
                    )
                elif "ssh" in connection:
                    ssh = connection["ssh"]
                    connections.append(SSHConnection(user=ssh["user"], host=ssh["host"]))
                else:
                    raise ValueError("Invalid connection configuration: must specify either 'k8s' or 'ssh'")

            return connections

        return TestEnv(
            cta_tools_backend_conns=(
                create_connections(connection_config, "cta_tools_backend")
                if "cta_tools_backend" in connection_config
                else []
            ),
            cta_tools_cli_conns=create_connections(connection_config, "cta_tools_cli"),
            cta_admin_api_conns=create_connections(connection_config, "cta_admin_api"),
            cta_workflow_api_conns=create_connections(connection_config, "cta_workflow_api"),
            cta_rmcd_conns=create_connections(connection_config, "cta_rmcd"),
            cta_taped_conns=create_connections(connection_config, "cta_taped"),
            eos_client_conns=create_connections(connection_config, "eos_client"),
            eos_mgm_conns=create_connections(connection_config, "eos_mgm"),
            dcache_client_conns=(
                create_connections(connection_config, "dcache_client") if "dcache_client" in connection_config else []
            ),
            dcache_conns=create_connections(connection_config, "dcache") if "dcache" in connection_config else [],
            scheduler_postgres_conns=(
                create_connections(connection_config, "scheduler_postgres")
                if "scheduler_postgres" in connection_config
                else []
            ),
        )
