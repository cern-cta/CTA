# SPDX-FileCopyrightText: 2026 CERN
# SPDX-License-Identifier: GPL-3.0-or-later


import json
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any, cast

import fastjsonschema
import pytest

from system_tests.helpers.hosts import CtaMaintdHost
from system_tests.helpers.test_env import TestEnv


def test_log_schema_correctness(env: TestEnv, tmp_path: Path, cta_maintd: CtaMaintdHost) -> None:
    # Collect the schema and logs from every CTA service that participates in this deployment
    hosts = [*env.cta_admin_api, *env.cta_workflow_api, *env.cta_taped, *env.cta_maintd, *env.cta_rmcd]
    logging_schema_path = tmp_path / "cta-logging.schema.json"
    logging_paths = [(host, tmp_path / f"{host.name}-{host.log_file_path.name}") for host in hosts]

    # Copying from Kubernetes has significant fixed overhead, so fetch all inputs concurrently
    with ThreadPoolExecutor(max_workers=len(logging_paths) + 1) as pool:
        copies = [
            pool.submit(
                cta_maintd.copy_from,
                Path("/run/cta/cta-logging.schema.json"),
                logging_schema_path,
            )
        ]
        copies.extend(pool.submit(host.copy_from, host.log_file_path, path) for host, path in logging_paths)
        for copy in copies:
            copy.result()

    schema = json.loads(logging_schema_path.read_text(encoding="utf-8"))
    definitions = schema["$defs"]
    # The required program field selects exactly one service. Compile that branch once for all its pods.
    assert "program" in definitions["common"]["required"]
    validators: dict[str, Callable[[dict[str, Any]], Any]] = {}
    for branch in schema.pop("oneOf"):
        program = branch["$ref"].removeprefix("#/$defs/")
        assert definitions[program]["properties"]["program"] == {"const": program}
        assert program not in validators
        validators[program] = cast(Callable[[dict[str, Any]], Any], fastjsonschema.compile(schema | branch))

    defined_events = set(definitions["common"]["$defs"]["sharedEvent"]["enum"])
    observed_events: set[str] = set()
    total_records = 0

    for host, path in logging_paths:
        program = host.log_file_path.stem
        validate = validators[program]
        events = definitions[program].get("$defs", {}).get("serviceEvent")
        if events:
            defined_events.update(events["enum"])

        count = 0
        with path.open(encoding="utf-8") as log:
            for number, line in enumerate(log, start=1):
                if not line.strip():
                    continue
                try:
                    record = json.loads(line)
                except json.JSONDecodeError as error:
                    pytest.fail(f"{path.name}:{number}:{error.colno}: invalid JSON: {error.msg}")
                try:
                    validate(record)
                except fastjsonschema.JsonSchemaException as error:
                    pytest.fail(f"{path.name}:{number}: {error}")
                if "event_name" in record:
                    observed_events.add(record["event_name"])
                count += 1
        assert count, f"No JSON records found in {path.name}"
        total_records += count

    print(f"Validated {total_records} records across {len(logging_paths)} logs.")
    # The client workload does not stop services or deliberately trigger failed probes.
    optional_events = {"program_stopping", "program_stopped", "liveness_probe_failed"}
    missing_events = defined_events - optional_events - observed_events
    assert not missing_events, f"Missing log events: {sorted(missing_events)}"
