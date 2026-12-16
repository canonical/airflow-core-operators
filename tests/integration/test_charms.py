# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.
#
# The integration tests use the Jubilant library. See https://documentation.ubuntu.com/jubilant/
# To learn more about testing, see https://documentation.ubuntu.com/ops/latest/explanation/testing/

"""Integration tests validating core charm behavior."""

import hashlib
import json
import re
import pytest
import jubilant
import shlex
import yaml
from tenacity import Retrying, stop_after_attempt, wait_fixed

from tests.integration.conftest import (
    get_pebble_service_status,
    pebble_service_is_running,
)
from tests.integration.helpers.airflow_helpers import read_airflow_config
import tests.integration.helpers.constants as constants


def test_core_charms_blocked_without_coordinator_relation(
    juju: jubilant.Juju,
    core_charms: dict,
):
    """Freshly deployed core charms should block with 'Missing airflow-coordinator relation'."""
    for component, app in constants.CORE_CHARMS.items():
        juju.deploy(
            core_charms[app], resources=constants.CORE_CHARMS_RESOURCES[component]
        )

    juju.wait(
        lambda status: all(
            status.apps[app].is_blocked
            and status.apps[app].app_status.message
            == "Missing airflow-coordinator relation"
            for app in constants.CORE_APPS
        ),
        error=lambda status: jubilant.any_error(status, *constants.CORE_APPS),
        timeout=35 * 60,
    )


@pytest.mark.parametrize("component, app", list(constants.CORE_CHARMS.items()))
def test_pebble_services_and_config_exist(
    juju: jubilant.Juju,
    deployed_stack,
    component: str,
    app: str,
):
    """Pebble services should be active and config should be present."""

    for attempt in Retrying(
        stop=stop_after_attempt(6), wait=wait_fixed(30), reraise=True
    ):
        with attempt:
            output = juju.ssh(
                f"{app}/0",
                f"test -f {shlex.quote(constants.AIRFLOW_CONFIG_PATH)} && echo OK || echo MISSING",
                container=constants.CONTAINER_NAMES[component],
                ssh_key=constants.JUJU_TEST_SSH_KEY,
            )
            assert "OK" in output, (
                f"{app}: expected {constants.AIRFLOW_CONFIG_PATH} to exist"
            )

            ownership = juju.ssh(
                f"{app}/0",
                f"stat -c '%U:%G' {shlex.quote(constants.AIRFLOW_CONFIG_PATH)}",
                container=constants.CONTAINER_NAMES[component],
                ssh_key=constants.JUJU_TEST_SSH_KEY,
            ).strip()
            assert (
                ownership == f"{constants.WORKLOAD_USER}:{constants.WORKLOAD_GROUP}"
            ), (
                f"{app}: expected {constants.AIRFLOW_CONFIG_PATH} to be owned by "
                f"{constants.WORKLOAD_USER}:{constants.WORKLOAD_GROUP}, got {ownership}"
            )

            service_name = constants.PEBBLE_SERVICE_NAMES[component]
            assert pebble_service_is_running(
                juju, f"{app}/0", component, service_name
            ), f"{app}: pebble service '{service_name}' not active."

            rock_service_status = get_pebble_service_status(
                juju, component, f"{app}/0", constants.ROCK_PEBBLE_SERVICE_NAME
            )
            assert (
                rock_service_status["startup"] == "disabled"
                and rock_service_status["current"] == "inactive"
            ), (
                f"{app}: expected rock pebble service '{constants.ROCK_PEBBLE_SERVICE_NAME}' "
                f"to be disabled and inactive, got {rock_service_status}"
            )


def test_airflow_cluster_health_via_api_endpoint(
    juju: jubilant.Juju,
):
    """Airflow API health endpoint should report all core components healthy."""

    service_host = (
        f"{constants.CORE_CHARMS['api-server']}-endpoints."
        f"{juju.model}.svc.cluster.local:8080"
    )

    check_cmd = (
        "curl -s http://localhost:8080/api/v2/monitor/health; echo '---'; "
        f"curl -s http://{service_host}/api/v2/monitor/health || true"
    )
    out = juju.ssh(
        f"{constants.CORE_CHARMS['api-server']}/0",
        "bash -lc " + shlex.quote(check_cmd),
        ssh_key=constants.JUJU_TEST_SSH_KEY,
    )

    parts = out.split("---", 1)
    if len(parts) != 2:
        raise AssertionError(f"Unexpected API health output:\n{out}")

    assert all(v["status"] == "healthy" for v in json.loads(parts[0]).values()), (
        f"API unhealthy from localhost:\n{parts[0]}"
    )

    assert all(v["status"] == "healthy" for v in json.loads(parts[1]).values()), (
        f"API unhealthy in cluster:\n{parts[1]}"
    )


@pytest.mark.parametrize("component, app", list(constants.CORE_CHARMS.items()))
def test_airflow_config_cli_values(
    juju: jubilant.Juju,
    component: str,
    app: str,
):
    """Airflow CLI should return expected config values."""

    cfg = read_airflow_config(juju, f"{app}/0", constants.CONTAINER_NAMES[component])

    assert cfg.get("core", "executor") == "LocalExecutor"
    assert cfg.get("api", "port") == "8080"


def test_charm_statuses_on_missing_relation(
    juju: jubilant.Juju,
):
    """Scheduler and coordinator should block if their relation is removed."""
    juju.remove_relation(
        f"{constants.COORDINATOR_APP}:{constants.COORD_REL}",
        f"{constants.CORE_CHARMS['scheduler']}:{constants.COORD_REL}",
    )

    juju.wait(jubilant.all_agents_idle, timeout=10 * 60)

    status = juju.status()
    coord_app = status.apps[constants.COORDINATOR_APP]
    sched_app = status.apps[constants.CORE_CHARMS["scheduler"]]

    assert coord_app.is_blocked, (
        f"Expected coordinator blocked, got {coord_app.app_status.current}"
    )
    assert sched_app.is_blocked, (
        f"Expected scheduler blocked, got {sched_app.app_status.current}"
    )

    assert all(
        status.apps[app].is_waiting
        for component, app in constants.CORE_CHARMS.items()
        if component in {"api-server", "triggerer", "dag-processor"}
    ), "Expected api-server, triggerer, and dag-processor to be waiting"

    juju.integrate(
        f"{constants.COORDINATOR_APP}:{constants.COORD_REL}",
        f"{constants.CORE_CHARMS['scheduler']}:{constants.COORD_REL}",
    )

    juju.wait(jubilant.all_agents_idle, timeout=5 * 60, successes=3, delay=20)


def test_core_charms_wait_when_database_unavailable(
    juju: jubilant.Juju,
):
    """Core charms should go waiting if Postgres is scaled down or removed."""

    juju.remove_relation(
        f"{constants.PGBOUNCER_APP}:database",
        f"{constants.COORDINATOR_APP}:postgres",
    )

    juju.wait(jubilant.all_agents_idle, timeout=10 * 60)

    juju.wait(
        ready=lambda st: all(
            st.apps[app].is_waiting for _, app in constants.CORE_CHARMS.items()
        ),
        timeout=15 * 60,
    )

    for component, app in constants.CORE_CHARMS.items():
        app_status = juju.status().apps[app]
        assert app_status.is_waiting, (
            f"Expected {app} waiting, got {app_status.app_status.current}"
        )
        expected_state = "active" if component == "api-server" else "backoff"

        service_name = constants.PEBBLE_SERVICE_NAMES[component]

        for attempt in Retrying(
            stop=stop_after_attempt(6), wait=wait_fixed(30), reraise=True
        ):
            with attempt:
                if expected_state == "active":
                    assert pebble_service_is_running(
                        juju, f"{app}/0", component, service_name
                    ), (
                        f"{app}: pebble service '{service_name}' not active while waiting."
                    )
                else:
                    current = get_pebble_service_status(
                        juju, component, f"{app}/0", service_name
                    )["current"]
                    assert current == "backoff", (
                        f"{app}: pebble service '{service_name}' not in backoff while waiting."
                    )
    juju.integrate(
        f"{constants.PGBOUNCER_APP}:database",
        f"{constants.COORDINATOR_APP}:postgres",
    )
    juju.wait(jubilant.all_agents_idle, timeout=5 * 60, successes=3, delay=30)


def _accepted_otlp_counter(
    juju: jubilant.Juju, collector_unit: str, metric_name: str
) -> float:
    """Return the HTTP OTLP accepted counter value from the collector's telemetry endpoint."""
    line_re = re.compile(
        rf"^{re.escape(metric_name)}(?:\{{([^}}]*)\}})?\s+([0-9.eE+-]+)$",
        re.MULTILINE,
    )
    metrics_out = juju.ssh(
        collector_unit,
        "curl -s http://localhost:8888/metrics",
        ssh_key=constants.JUJU_TEST_SSH_KEY,
    )
    return next(
        (
            float(m.group(2))
            for m in line_re.finditer(metrics_out)
            if 'receiver="otlp' in (m.group(1) or "")
            and 'transport="http"' in (m.group(1) or "")
        ),
        0.0,
    )


def _emit_airflow_logs(juju: jubilant.Juju, component: str = "api-server") -> None:
    """Trigger stdout log lines from a core workload without restarting any service."""
    http_log_triggers = {
        "api-server": "http://localhost:8080/api/v2/monitor/health",
        "scheduler": "http://localhost:8793/health",
        "triggerer": "http://localhost:8794/health",
    }
    if url := http_log_triggers.get(component):
        juju.ssh(
            f"{constants.CORE_CHARMS[component]}/0",
            f"curl -s {url} > /dev/null || true",
            ssh_key=constants.JUJU_TEST_SSH_KEY,
        )


def _assert_all_charms_forward_logs(juju: jubilant.Juju, collector_unit: str) -> None:
    """Verify that emitting logs from each core charm increments the collector's log counter."""
    for component in constants.CORE_CHARMS:
        baseline = _accepted_otlp_counter(
            juju, collector_unit, "otelcol_receiver_accepted_log_records"
        )
        for attempt in Retrying(
            stop=stop_after_attempt(12), wait=wait_fixed(5), reraise=True
        ):
            with attempt:
                _emit_airflow_logs(juju, component)
                assert (
                    _accepted_otlp_counter(
                        juju, collector_unit, "otelcol_receiver_accepted_log_records"
                    )
                    > baseline
                )


def test_send_otlp_propagates_otel_config_to_core_charms(
    juju: jubilant.Juju,
):
    """Verify full OTel config and Pebble log-target lifecycle across connect, disconnect, reconnect, and rotation."""
    # Step 1: Core charms deployed without send-otlp have no log-targets defined.
    for component, app in constants.CORE_CHARMS.items():
        plan = yaml.safe_load(
            juju.ssh(
                f"{app}/0",
                "pebble plan",
                container=constants.CONTAINER_NAMES[component],
                ssh_key=constants.JUJU_TEST_SSH_KEY,
            )
        )
        assert not plan.get("log-targets")

    for collector_app in ("otelcol", "otelcol-rotated"):
        juju.deploy(
            "opentelemetry-collector-k8s",
            app=collector_app,
            channel="0.130/stable",
            trust=True,
        )

    try:
        # Step 2: Connect send-otlp and verify config, plan, and logs/metrics reach otelcol without restarting pods.
        juju.integrate(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol:receive-otlp",
        )

        core_apps = [constants.COORDINATOR_APP, *constants.CORE_APPS]
        juju.wait(
            lambda status: (
                jubilant.all_active(status, *core_apps)
                and jubilant.all_agents_idle(status, *core_apps)
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
            successes=3,
            delay=5,
        )

        for component, app in constants.CORE_CHARMS.items():
            service_name = constants.PEBBLE_SERVICE_NAMES[component]
            target_name = f"{service_name}-logs"
            for attempt in Retrying(
                stop=stop_after_attempt(12), wait=wait_fixed(10), reraise=True
            ):
                with attempt:
                    cfg = read_airflow_config(
                        juju, f"{app}/0", constants.CONTAINER_NAMES[component]
                    )
                    for section in ("metrics", "traces"):
                        assert cfg.has_section(section)
                        assert cfg.get(section, "otel_on") == "True"
                        assert cfg.get(section, "otel_host").startswith("otelcol.")
                        assert cfg.get(section, "otel_port") == "4318"
                        assert cfg.get(section, "otel_service") == app
                        assert cfg.get(section, "otel_ssl_active") == "False"

                    plan = yaml.safe_load(
                        juju.ssh(
                            f"{app}/0",
                            "pebble plan",
                            container=constants.CONTAINER_NAMES[component],
                            ssh_key=constants.JUJU_TEST_SSH_KEY,
                        )
                    )
                    log_targets = plan.get("log-targets", {})
                    assert target_name in log_targets
                    target = log_targets[target_name]
                    assert target["type"] == "opentelemetry"
                    assert target["location"].startswith("http://otelcol.")
                    assert target["services"] == [service_name]
                    assert target["labels"]["juju_model"] == juju.model
                    assert target["labels"]["juju_application"] == app
                    assert target["labels"]["juju_charm"] == app
                    assert target["labels"]["juju_unit"] == f"{app}/0"
                    assert target["labels"].get("juju_model_uuid")
                    assert target["labels"]["loki.resource.labels"] == (
                        "juju_application, juju_charm, juju_model, juju_model_uuid, juju_unit"
                    )
                    service_env = plan["services"][service_name].get("environment", {})
                    expected_instance_id = f"{juju.model}_{target['labels']['juju_model_uuid']}_{app}_{app}/0"
                    assert service_env.get("OTEL_RESOURCE_ATTRIBUTES") == (
                        f"juju_application={app},"
                        f"juju_charm={app},"
                        f"juju_model={juju.model},"
                        f"juju_model_uuid={target['labels']['juju_model_uuid']},"
                        f"juju_unit={app}/0,"
                        f"service.instance.id={expected_instance_id}"
                    )

        _assert_all_charms_forward_logs(juju, "otelcol/0")

        for attempt in Retrying(
            stop=stop_after_attempt(12), wait=wait_fixed(10), reraise=True
        ):
            with attempt:
                assert (
                    _accepted_otlp_counter(
                        juju, "otelcol/0", "otelcol_receiver_accepted_metric_points"
                    )
                    > 0
                )

        # Step 3: Disconnect send-otlp and verify forwarding stops (services: []).
        juju.remove_relation(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol:receive-otlp",
        )

        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                )
                and jubilant.all_agents_idle(status, *core_apps)
                and "send-otlp" not in status.apps[constants.COORDINATOR_APP].relations
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
        )

        for component, app in constants.CORE_CHARMS.items():
            service_name = constants.PEBBLE_SERVICE_NAMES[component]
            target_name = f"{service_name}-logs"
            for attempt in Retrying(
                stop=stop_after_attempt(12), wait=wait_fixed(10), reraise=True
            ):
                with attempt:
                    cfg = read_airflow_config(
                        juju, f"{app}/0", constants.CONTAINER_NAMES[component]
                    )
                    assert not cfg.has_section("metrics")
                    assert not cfg.has_section("traces")

                    plan = yaml.safe_load(
                        juju.ssh(
                            f"{app}/0",
                            "pebble plan",
                            container=constants.CONTAINER_NAMES[component],
                            ssh_key=constants.JUJU_TEST_SSH_KEY,
                        )
                    )
                    log_targets = plan.get("log-targets", {})
                    assert target_name in log_targets
                    assert log_targets[target_name].get("services") == []
                    service_env = plan["services"][service_name].get("environment", {})
                    assert "OTEL_RESOURCE_ATTRIBUTES" not in service_env

        baseline_disconnected = _accepted_otlp_counter(
            juju, "otelcol/0", "otelcol_receiver_accepted_log_records"
        )
        for component in constants.CORE_CHARMS:
            _emit_airflow_logs(juju, component)
        assert (
            _accepted_otlp_counter(
                juju, "otelcol/0", "otelcol_receiver_accepted_log_records"
            )
            == baseline_disconnected
        )

        # Step 4: Reconnect to the same collector and verify forwarding resumes.
        juju.integrate(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol:receive-otlp",
        )

        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                )
                and jubilant.all_blocked(status, "otelcol")
                and jubilant.all_agents_idle(status)
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
            successes=3,
            delay=5,
        )

        _assert_all_charms_forward_logs(juju, "otelcol/0")

        # Step 5: Rotate to a different collector endpoint and verify old target is disabled and new target receives logs.
        juju.remove_relation(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol:receive-otlp",
        )
        juju.wait(
            lambda status: (
                "send-otlp" not in status.apps[constants.COORDINATOR_APP].relations
                and jubilant.all_agents_idle(status)
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
        )

        juju.integrate(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol-rotated:receive-otlp",
        )
        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                )
                and jubilant.all_blocked(status, "otelcol-rotated")
                and jubilant.all_agents_idle(status)
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
            successes=3,
            delay=5,
        )

        rotated_endpoint = f"http://otelcol-rotated.{juju.model}.svc.cluster.local:4318"
        rotated_suffix = hashlib.sha256(rotated_endpoint.encode()).hexdigest()[:8]

        for component, app in constants.CORE_CHARMS.items():
            service_name = constants.PEBBLE_SERVICE_NAMES[component]
            base_target_name = f"{service_name}-logs"
            rotated_target_name = f"{base_target_name}-{rotated_suffix}"
            for attempt in Retrying(
                stop=stop_after_attempt(12), wait=wait_fixed(10), reraise=True
            ):
                with attempt:
                    plan = yaml.safe_load(
                        juju.ssh(
                            f"{app}/0",
                            "pebble plan",
                            container=constants.CONTAINER_NAMES[component],
                            ssh_key=constants.JUJU_TEST_SSH_KEY,
                        )
                    )
                    log_targets = plan.get("log-targets", {})
                    assert log_targets[base_target_name].get("services") == []
                    assert rotated_target_name in log_targets
                    assert (
                        log_targets[rotated_target_name]["location"] == rotated_endpoint
                    )
                    assert log_targets[rotated_target_name]["services"] == [
                        service_name
                    ]

        _assert_all_charms_forward_logs(juju, "otelcol-rotated/0")

        # Step 6: Rotate back to original collector (A -> B -> A) and verify base target resumes forwarding.
        juju.remove_relation(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol-rotated:receive-otlp",
        )
        juju.wait(
            lambda status: (
                "send-otlp" not in status.apps[constants.COORDINATOR_APP].relations
                and jubilant.all_agents_idle(status)
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
        )

        juju.integrate(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol:receive-otlp",
        )
        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                )
                and jubilant.all_blocked(status, "otelcol")
                and jubilant.all_agents_idle(status)
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
            successes=3,
            delay=5,
        )

        for component, app in constants.CORE_CHARMS.items():
            service_name = constants.PEBBLE_SERVICE_NAMES[component]
            base_target_name = f"{service_name}-logs"
            rotated_target_name = f"{base_target_name}-{rotated_suffix}"
            for attempt in Retrying(
                stop=stop_after_attempt(12), wait=wait_fixed(10), reraise=True
            ):
                with attempt:
                    plan = yaml.safe_load(
                        juju.ssh(
                            f"{app}/0",
                            "pebble plan",
                            container=constants.CONTAINER_NAMES[component],
                            ssh_key=constants.JUJU_TEST_SSH_KEY,
                        )
                    )
                    log_targets = plan.get("log-targets", {})
                    assert log_targets[base_target_name]["services"] == [service_name]
                    assert log_targets[rotated_target_name].get("services") == []

        _assert_all_charms_forward_logs(juju, "otelcol/0")

        # Clean up relation before removing collector apps.
        juju.remove_relation(
            f"{constants.COORDINATOR_APP}:send-otlp",
            "otelcol:receive-otlp",
        )
        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                )
                and jubilant.all_agents_idle(status)
                and "send-otlp" not in status.apps[constants.COORDINATOR_APP].relations
            ),
            error=jubilant.any_error,
            timeout=10 * 60,
        )
    finally:
        for collector_app in ("otelcol", "otelcol-rotated"):
            juju.remove_application(collector_app, force=True)
        juju.wait(
            lambda status: (
                "otelcol" not in status.apps and "otelcol-rotated" not in status.apps
            ),
            timeout=5 * 60,
        )


def _query_loki_streams(
    juju: jubilant.Juju,
    logql: str,
    start_ns: int,
    loki_unit: str = "loki/0",
) -> list[dict]:
    """Query Loki's query_range API from inside the Loki unit."""
    import urllib.parse

    encoded_query = urllib.parse.quote(logql, safe="")
    url = f"http://localhost:3100/loki/api/v1/query_range?query={encoded_query}&start={start_ns}&limit=500"
    raw = juju.ssh(loki_unit, f"curl -s '{url}'", ssh_key=constants.JUJU_TEST_SSH_KEY)
    payload = json.loads(raw)
    assert payload.get("status") == "success", f"Unexpected Loki response: {raw}"
    return payload.get("data", {}).get("result", [])


def _wait_for_loki_ready(juju: jubilant.Juju, loki_unit: str = "loki/0") -> None:
    """Wait until Loki's ingester ring is ready to accept pushes (HTTP 200)."""
    import time

    for _ in range(24):
        try:
            status_code = juju.ssh(
                loki_unit,
                "curl -s -o /dev/null -w '%{http_code}' http://localhost:3100/ready",
                ssh_key=constants.JUJU_TEST_SSH_KEY,
            ).strip()
        except jubilant.CLIError:
            status_code = ""
        if status_code == "200":
            return
        time.sleep(5)
    raise AssertionError("Loki did not become ready to ingest logs")


def test_charm_logging_propagates_and_forwards_to_loki(
    juju: jubilant.Juju, deployed_stack
):
    """Verify coordinator propagates loki_endpoints to all 4 core charms and stops on removal."""
    import time

    juju.deploy("loki-k8s", app="loki", channel="3.7/stable", trust=True)
    juju.deploy(
        "opentelemetry-collector-k8s", app="otelcol", channel="0.130/stable", trust=True
    )

    try:
        juju.wait(
            lambda status: (
                jubilant.all_active(status, "otelcol", "loki")
                and jubilant.all_agents_idle(status, "otelcol", "loki")
            ),
            delay=5,
            successes=2,
            timeout=10 * 60,
        )
        juju.integrate("otelcol:send-loki-logs", "loki:logging")
        juju.integrate(
            f"{constants.COORDINATOR_APP}:logging", "otelcol:receive-loki-logs"
        )
        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                    "otelcol",
                    "loki",
                )
                and jubilant.all_agents_idle(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                    "otelcol",
                )
                and "logging" in status.apps[constants.COORDINATOR_APP].relations
                and "send-loki-logs" in status.apps["otelcol"].relations
            ),
            error=jubilant.any_error,
            delay=5,
            successes=2,
            timeout=10 * 60,
        )

        # Wait until Loki's ingester ring is ready to accept pushes (HTTP 200).
        _wait_for_loki_ready(juju)

        # Trigger a config change on the coordinator so all 4 core charms run a reconcile hook
        # and restart their services (emitting OWASP sys_restart events).
        reconcile_ns = time.time_ns()
        juju.config(constants.COORDINATOR_APP, {"core_parallelism": "64"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(
                status, constants.COORDINATOR_APP, *constants.CORE_APPS
            ),
            error=jubilant.any_error,
            delay=2,
            successes=2,
            timeout=10 * 60,
        )

        # Verify every core charm delivered charm logs (with juju_* + job='charm-logs') and
        # OWASP JSON events to Loki.
        expected_apps = set(constants.CORE_APPS)
        seen_apps: set[str] = set()
        owasp_apps: set[str] = set()
        logql = f'{{juju_model="{juju.model}", job="charm-logs"}}'
        for attempt in Retrying(
            stop=stop_after_attempt(18), wait=wait_fixed(5), reraise=True
        ):
            with attempt:
                streams = _query_loki_streams(juju, logql, reconcile_ns)
                for stream in streams:
                    labels = stream.get("stream", {})
                    app = labels.get("juju_application")
                    if app in expected_apps and stream.get("values"):
                        assert labels.get("juju_model") == juju.model
                        assert labels.get("juju_model_uuid")
                        assert labels.get("juju_charm")
                        assert labels.get("juju_unit") == f"{app}/0"
                        assert labels.get("job") == "charm-logs"
                        seen_apps.add(app)
                        for _, line in stream.get("values", []):
                            if "owasp_event" in line:
                                parsed = json.loads(line[line.index("{") :])
                                assert "owasp_event" in parsed
                                owasp_apps.add(app)
                assert seen_apps == expected_apps, (
                    f"Missing core charm logs in Loki: {expected_apps - seen_apps}"
                )
                assert owasp_apps == expected_apps, (
                    f"Missing core charm OWASP JSON events in Loki: {expected_apps - owasp_apps}"
                )

        # Remove logging relation, trigger a subsequent hook, and verify forwarding stops.
        juju.remove_relation(
            f"{constants.COORDINATOR_APP}:logging", "otelcol:receive-loki-logs"
        )
        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status, constants.COORDINATOR_APP, *constants.CORE_APPS
                )
                and jubilant.all_agents_idle(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                    "otelcol",
                )
                and "logging" not in status.apps[constants.COORDINATOR_APP].relations
            ),
            error=jubilant.any_error,
            delay=5,
            successes=2,
            timeout=10 * 60,
        )

        after_remove_ns = time.time_ns()
        juju.config(constants.COORDINATOR_APP, {"core_parallelism": "32"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(
                status, constants.COORDINATOR_APP, *constants.CORE_APPS
            ),
            error=jubilant.any_error,
            delay=2,
            successes=2,
            timeout=10 * 60,
        )
        time.sleep(15)
        core_selector = (
            f'{{juju_model="{juju.model}", job="charm-logs", '
            'juju_application=~"airflow-(api-server|scheduler|dag-processor|triggerer)-k8s"}'
        )
        assert _query_loki_streams(juju, core_selector, after_remove_ns) == []

        # Re-add logging relation and verify core charm logs resume flowing to Loki.
        readd_ns = time.time_ns()
        juju.integrate(
            f"{constants.COORDINATOR_APP}:logging", "otelcol:receive-loki-logs"
        )
        juju.wait(
            lambda status: (
                jubilant.all_active(
                    status, constants.COORDINATOR_APP, *constants.CORE_APPS
                )
                and jubilant.all_agents_idle(
                    status,
                    constants.COORDINATOR_APP,
                    *constants.CORE_APPS,
                    "otelcol",
                )
                and "logging" in status.apps[constants.COORDINATOR_APP].relations
            ),
            error=jubilant.any_error,
            delay=5,
            successes=2,
            timeout=10 * 60,
        )
        juju.config(constants.COORDINATOR_APP, {"core_parallelism": "64"})
        juju.wait(
            lambda status: jubilant.all_agents_idle(
                status, constants.COORDINATOR_APP, *constants.CORE_APPS
            ),
            error=jubilant.any_error,
            delay=2,
            successes=2,
            timeout=10 * 60,
        )
        readd_seen: set[str] = set()
        for attempt in Retrying(
            stop=stop_after_attempt(18), wait=wait_fixed(5), reraise=True
        ):
            with attempt:
                streams = _query_loki_streams(juju, core_selector, readd_ns)
                for stream in streams:
                    app = stream.get("stream", {}).get("juju_application")
                    if app in expected_apps and stream.get("values"):
                        readd_seen.add(app)
                assert readd_seen == expected_apps, (
                    f"Missing core charm logs after re-integration: {expected_apps - readd_seen}"
                )
    finally:
        for app in ("otelcol", "loki"):
            juju.remove_application(app, force=True)
        juju.wait(
            lambda status: "otelcol" not in status.apps and "loki" not in status.apps,
            timeout=5 * 60,
        )
