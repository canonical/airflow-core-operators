# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

import dataclasses
import hashlib
import json
import logging
import unittest.mock

import ops
import pytest
from charms.airflow_coordinator_k8s.v0.airflow_coordinator import AirflowCoordinatorCoreRequires

import constants


def test_pebble_connection_failure_scenario(context, state, container, api_server_relation):
    """When the container cannot connect to Pebble."""
    container = dataclasses.replace(container, can_connect=False)
    state_in = dataclasses.replace(state, relations=[api_server_relation], containers=[container])

    state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.MaintenanceStatus("Cannot connect to workload container")


def test_missing_relation_status_scenario(context, state, container):
    state_in = dataclasses.replace(state, relations=[])

    with (
        unittest.mock.patch("ops.model.Container.stop", autospec=True) as stop_mock,
        unittest.mock.patch("ops.model.Container.exists", autospec=True, return_value=False),
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    stop_mock.assert_not_called()
    assert state_out.unit_status == ops.BlockedStatus("Missing airflow-coordinator relation")

    out_container = state_out.get_container(constants.CONTAINER_NAME)
    assert "api-server-base" not in out_container.layers


def test_missing_relation_with_cleanup_config_exists_scenario(
    context, state, container_with_layer
):
    """Missing relation; stop succeeds when service exists in plan; config exists.

    Expect: service is stopped, config is removed, and unit is Blocked due to the
    missing airflow-coordinator relation.
    """
    state_in = dataclasses.replace(state, relations=[], containers=[container_with_layer])

    with (
        unittest.mock.patch(
            "ops.model.Container.stop", autospec=True, return_value=None
        ) as stop_mock,
        unittest.mock.patch("ops.model.Container.exists", autospec=True, return_value=True),
        unittest.mock.patch("ops.model.Container.remove_path", autospec=True) as remove_mock,
    ):
        state_out = context.run(context.on.pebble_ready(container_with_layer), state_in)

    stop_mock.assert_called_once()
    remove_mock.assert_called_once()

    assert remove_mock.call_args.kwargs.get("recursive") is False

    assert state_out.unit_status == ops.BlockedStatus("Missing airflow-coordinator relation")


def test_stop_service_pebble_api_error_scenario(context, state, container_with_layer):
    """When relation is missing and stopping the service raises Pebble APIError.

    Charm goes Blocked with "Failed to stop pebble service"
    """
    state_in = dataclasses.replace(state, relations=[], containers=[container_with_layer])

    with (
        unittest.mock.patch(
            "ops.model.Container.stop",
            autospec=True,
            side_effect=ops.pebble.APIError(
                body={}, code=500, status="Internal Server Error", message="stop failed"
            ),
        ),
    ):
        state_out = context.run(context.on.pebble_ready(container_with_layer), state_in)

    assert state_out.unit_status == ops.BlockedStatus("Failed to stop pebble service")


def test_waiting_when_cannot_write_airflow_config(context, state, container, api_server_relation):
    """When coordinator hasn't provided config yet (can_write_airflow_config=False).

    Charm goes Waiting.
    """
    state_in = dataclasses.replace(state, relations=[api_server_relation])

    with unittest.mock.patch.object(
        AirflowCoordinatorCoreRequires,
        "can_write_airflow_config",
        new_callable=unittest.mock.PropertyMock,
        return_value=False,
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.WaitingStatus("Waiting for relation data from coordinator")

    out_container = state_out.get_container(constants.CONTAINER_NAME)
    assert "api-server-base" not in out_container.layers


def test_failed_airflow_config_write_pebble_error_scenario(
    context, state, container, api_server_relation
):
    """When writing config fails with a Pebble error.

    Charm goes Blocked.
    """
    state_in = dataclasses.replace(state, relations=[api_server_relation])

    with (
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "write_airflow_config",
            side_effect=ops.pebble.ConnectionError("Write failed"),
        ),
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.BlockedStatus("Failed to write config file: Pebble Error")


def test_failed_airflow_config_write_generic_exception_scenario(
    context, state, container, api_server_relation
):
    """When writing config fails with a non-Pebble exception.

    Charm goes Blocked.
    """
    state_in = dataclasses.replace(state, relations=[api_server_relation])

    with (
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "write_airflow_config",
            side_effect=RuntimeError("Unexpected error"),
        ),
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.BlockedStatus(
        "Failed to write config file to workload container"
    )


def test_replan_failure_scenario(context, state, container, api_server_relation):
    """When Pebble replan fails, charm goes Blocked."""
    state_in = dataclasses.replace(state, relations=[api_server_relation])

    fake_change = unittest.mock.Mock()
    fake_change.id = "1"
    fake_change.kind = "replan"
    fake_change.summary = "replan failed"
    fake_change.tasks = []

    with (
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "write_airflow_config",
            return_value=None,
        ),
        unittest.mock.patch(
            "ops.model.Container.replan",
            side_effect=ops.pebble.ChangeError(err="x", change=fake_change),
        ),
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.BlockedStatus("Failed to replan Pebble services")


def test_active_status_flow_scenario(context, state, container, api_server_relation):
    """When relation exists.

    config is writable
    replan works
    charm goes Active
    charm defines the service.
    """
    state_in = dataclasses.replace(state, relations=[api_server_relation])

    with (
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=False,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "write_airflow_config",
            return_value=None,
        ),
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.ActiveStatus()

    out_container = state_out.get_container(constants.CONTAINER_NAME)
    layer = out_container.layers["api-server-base"]
    assert "airflow" in layer.services
    assert layer.services["airflow"].command == "true"
    assert layer.services["airflow"].startup == "disabled"
    assert layer.services["airflow"].override == "replace"
    assert "airflow-api-server" in layer.services
    assert layer.services["airflow-api-server"].command == "airflow api-server"
    assert layer.services["airflow-api-server"].startup == "enabled"
    assert layer.services["airflow-api-server"].override == "replace"
    assert layer.services["airflow-api-server"].user == "ubuntu"
    assert layer.services["airflow-api-server"].group == "ubuntu"
    assert not layer.services["airflow-api-server"].environment
    assert not layer.log_targets


def test_restart_when_existing_config_changes(
    context, state, running_container, api_server_relation, caplog
):
    """Restart an already running service, and log it, when its config changes."""
    state_in = dataclasses.replace(
        state, relations=[api_server_relation], containers=[running_container]
    )

    with (
        caplog.at_level(logging.WARNING, logger="security_logging"),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "write_airflow_config",
            return_value=None,
        ),
        unittest.mock.patch("ops.model.Container.restart", autospec=True) as restart_mock,
    ):
        state_out = context.run(context.on.pebble_ready(running_container), state_in)

    assert state_out.unit_status == ops.ActiveStatus()
    restart_mock.assert_called_once()
    _assert_single_security_event(
        caplog, "sys_restart:juju-charm", trigger="configuration_changed"
    )


def test_no_restart_when_config_unchanged(context, state, container, api_server_relation):
    """Do not restart when airflow config content is unchanged."""
    state_in = dataclasses.replace(state, relations=[api_server_relation])

    with (
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=False,
        ),
        unittest.mock.patch("ops.model.Container.restart", autospec=True) as restart_mock,
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.ActiveStatus()
    restart_mock.assert_not_called()


@pytest.mark.parametrize(
    ("before", "after", "expected_reconcile"),
    [
        pytest.param(None, "new chain", True, id="added"),
        pytest.param("old chain", "new chain", True, id="rotated"),
        pytest.param("old chain", None, True, id="removed"),
        pytest.param("old chain", "old chain", False, id="unchanged"),
    ],
)
def test_tls_ca_chain_only_change_reconciles(
    context, state, container, tmp_path, before, after, expected_reconcile
):
    """Isolated CA changes reconcile and write the latest chain without a config change."""
    secret = ops.testing.Secret({"sensitive-data": json.dumps({"secret": "s3cret"})})
    ca_path = f"{constants.AIRFLOW_HOME}/test-ca.pem"
    container = dataclasses.replace(
        container,
        mounts={
            "airflow-home": ops.testing.Mount(location=constants.AIRFLOW_HOME, source=tmp_path)
        },
    )
    relation_data = {
        "config-template": "[core]\nfernet_key = {{ secret }}\n",
        "secret-sensitive-data": secret.id,
    }
    relation = ops.testing.Relation(
        "airflow-coordinator",
        remote_app_data=(
            relation_data
            if before is None
            else {**relation_data, "tls-ca-chains": json.dumps({ca_path: before})}
        ),
    )
    initial_state = dataclasses.replace(
        state, relations=[relation], secrets=[secret], containers=[container]
    )
    state_out = context.run(context.on.relation_changed(relation), initial_state)
    updated_relation = dataclasses.replace(
        state_out.get_relation(relation.id),
        remote_app_data=(
            relation_data
            if after is None
            else {**relation_data, "tls-ca-chains": json.dumps({ca_path: after})}
        ),
    )
    pending_status = ops.MaintenanceStatus("Awaiting CA reconciliation")
    updated_state = dataclasses.replace(
        state_out, relations=[updated_relation], unit_status=pending_status
    )

    state_out = context.run(context.on.relation_changed(updated_relation), updated_state)

    assert state_out.unit_status == (ops.ActiveStatus() if expected_reconcile else pending_status)
    if after is not None:
        assert (tmp_path / "test-ca.pem").read_text() == after


def test_otel_config_rendered_and_otlp_endpoint_exposed(context, state, container):
    """Verify OTel config renders component app name and exposes otlp_endpoint."""
    secret = ops.testing.Secret(
        {"sensitive-data": json.dumps({"secret": "s3cret"})},
    )
    config_template = (
        "[core]\nfernet_key = {{ secret }}\n\n"
        "[metrics]\notel_on = True\notel_host = 1.2.3.4\notel_port = 4318\n"
        "otel_service = {{ otel_service }}\notel_ssl_active = False\n\n"
        "[traces]\notel_on = True\notel_host = 1.2.3.4\notel_port = 4318\n"
        "otel_service = {{ otel_service }}\notel_ssl_active = False\n"
    )
    relation = ops.testing.Relation(
        "airflow-coordinator",
        remote_app_data={
            "config-template": config_template,
            "secret-sensitive-data": secret.id,
            "otlp-endpoint": "http://1.2.3.4:4318",
        },
    )
    state_in = dataclasses.replace(
        state,
        relations=[relation],
        secrets=[secret],
    )

    with (
        unittest.mock.patch("ops.model.Container.replan", autospec=True),
        unittest.mock.patch("ops.model.Container.restart", autospec=True),
        context(context.on.pebble_ready(container), state_in) as manager,
    ):
        state_out = manager.run()
        assert manager.charm._config_requires.otlp_endpoint == "http://1.2.3.4:4318"
        app_name = manager.charm.app.name
        charm_name = manager.charm.meta.name
        unit_name = manager.charm.unit.name

    assert state_out.unit_status == ops.ActiveStatus()
    out_container = state_out.get_container(constants.CONTAINER_NAME)
    fs = out_container.get_filesystem(context)
    written_cfg = (fs / constants.AIRFLOW_CONFIG_PATH.lstrip("/")).read_text()
    assert f"otel_service = {app_name}" in written_cfg

    layer = out_container.layers["api-server-base"]
    expected_instance_id = f"{state_out.model.name}_{state_out.model.uuid}_{app_name}_{unit_name}"
    assert layer.services["airflow-api-server"].environment == {
        "OTEL_RESOURCE_ATTRIBUTES": (
            f"juju_application={app_name},"
            f"juju_charm={charm_name},"
            f"juju_model={state_out.model.name},"
            f"juju_model_uuid={state_out.model.uuid},"
            f"juju_unit={unit_name},"
            f"service.instance.id={expected_instance_id}"
        )
    }
    target_name = "airflow-api-server-logs"
    assert target_name in layer.log_targets
    target = layer.log_targets[target_name]
    assert target.type == "opentelemetry"
    assert target.location == "http://1.2.3.4:4318"
    assert target.override == "replace"
    assert target.services == ["airflow-api-server"]
    assert target.labels == {
        "juju_model": state_out.model.name,
        "juju_model_uuid": state_out.model.uuid,
        "juju_application": app_name,
        "juju_charm": charm_name,
        "juju_unit": unit_name,
        "loki.resource.labels": (
            "juju_application, juju_charm, juju_model, juju_model_uuid, juju_unit"
        ),
    }


def test_log_target_disabled_and_rotated_on_endpoint_changes(context, state, container):
    """Verify Pebble log-targets disable old targets and create new ones on rotation."""
    secret = ops.testing.Secret(
        {"sensitive-data": json.dumps({"secret": "s3cret"})},
    )
    config_template = "[core]\nfernet_key = {{ secret }}\n"
    base_target = "airflow-api-server-logs"
    existing_layer = ops.pebble.Layer(
        {
            "log-targets": {
                base_target: {
                    "override": "replace",
                    "type": "opentelemetry",
                    "location": "http://1.2.3.4:4318",
                    "services": ["airflow-api-server"],
                },
                "other-custom-target": {
                    "override": "replace",
                    "type": "loki",
                    "location": "http://loki:3100/loki/api/v1/push",
                    "services": ["airflow-api-server"],
                },
            }
        }
    )
    container_with_target = dataclasses.replace(container, layers={"other-layer": existing_layer})

    # 1. Endpoint unset: existing target is disabled with services: []
    relation_unset = ops.testing.Relation(
        "airflow-coordinator",
        remote_app_data={
            "config-template": config_template,
            "secret-sensitive-data": secret.id,
        },
    )
    state_unset = dataclasses.replace(
        state,
        relations=[relation_unset],
        secrets=[secret],
        containers=[container_with_target],
    )

    with (
        unittest.mock.patch("ops.model.Container.replan", autospec=True),
        unittest.mock.patch("ops.model.Container.restart", autospec=True),
    ):
        state_out = context.run(context.on.pebble_ready(container_with_target), state_unset)

    assert state_out.unit_status == ops.ActiveStatus()
    layer = state_out.get_container(constants.CONTAINER_NAME).layers["api-server-base"]
    assert not layer.services["airflow-api-server"].environment
    assert base_target in layer.log_targets
    assert "other-custom-target" not in layer.log_targets
    target = layer.log_targets[base_target]
    assert target.override == "replace"
    assert target.type == "opentelemetry"
    assert target.location == "http://1.2.3.4:4318"
    assert target.services == []
    assert not target.labels

    # 2. Endpoint rotated: old target remains disabled, new hashed target is active
    new_endpoint = "http://5.6.7.8:4318"
    relation_rotated = ops.testing.Relation(
        "airflow-coordinator",
        remote_app_data={
            "config-template": config_template,
            "secret-sensitive-data": secret.id,
            "otlp-endpoint": new_endpoint,
        },
    )
    state_rotated = dataclasses.replace(
        state_out,
        relations=[relation_rotated],
        secrets=[secret],
    )

    with (
        unittest.mock.patch("ops.model.Container.replan", autospec=True),
        unittest.mock.patch("ops.model.Container.restart", autospec=True),
    ):
        state_out_rotated = context.run(
            context.on.pebble_ready(container_with_target), state_rotated
        )

    assert state_out_rotated.unit_status == ops.ActiveStatus()
    rotated_layer = state_out_rotated.get_container(constants.CONTAINER_NAME).layers[
        "api-server-base"
    ]
    assert rotated_layer.log_targets[base_target].services == []
    suffix = hashlib.sha256(new_endpoint.encode()).hexdigest()[:8]
    rotated_target_name = f"{base_target}-{suffix}"
    assert rotated_target_name in rotated_layer.log_targets
    rotated_target = rotated_layer.log_targets[rotated_target_name]
    assert rotated_target.location == new_endpoint
    assert rotated_target.services == ["airflow-api-server"]

    # 3. Rotate back to original endpoint (A -> B -> A): base target is re-enabled, B disabled
    container_after_b = dataclasses.replace(
        container,
        layers={"other-layer": existing_layer, "api-server-base": rotated_layer},
    )
    relation_back_to_a = ops.testing.Relation(
        "airflow-coordinator",
        remote_app_data={
            "config-template": config_template,
            "secret-sensitive-data": secret.id,
            "otlp-endpoint": "http://1.2.3.4:4318",
        },
    )
    state_back_to_a = dataclasses.replace(
        state_out_rotated,
        relations=[relation_back_to_a],
        secrets=[secret],
        containers=[container_after_b],
    )

    with (
        unittest.mock.patch("ops.model.Container.replan", autospec=True),
        unittest.mock.patch("ops.model.Container.restart", autospec=True),
    ):
        state_out_a_again = context.run(
            context.on.pebble_ready(container_after_b), state_back_to_a
        )

    assert state_out_a_again.unit_status == ops.ActiveStatus()
    layer_a_again = state_out_a_again.get_container(constants.CONTAINER_NAME).layers[
        "api-server-base"
    ]
    assert layer_a_again.log_targets[base_target].location == "http://1.2.3.4:4318"
    assert layer_a_again.log_targets[base_target].services == ["airflow-api-server"]
    assert layer_a_again.log_targets[rotated_target_name].services == []


def _security_events(caplog):
    return [
        json.loads(record.getMessage())["owasp_event"]
        for record in caplog.records
        if record.name == "security_logging"
    ]


def _assert_single_security_event(caplog, event_name, **data):
    events = _security_events(caplog)
    assert [event["event"] for event in events] == [event_name]
    assert events[0]["appid"] == constants.APP_ID
    assert events[0]["target"] == constants.SERVICE_NAME
    for key, value in data.items():
        assert events[0]["data"][key] == value


def _coordinator_relation_with_config():
    """Coordinator relation with enough data for the charm to render a real config."""
    secret = ops.testing.Secret({"sensitive-data": json.dumps({"secret": "s3cret"})})
    relation = ops.testing.Relation(
        "airflow-coordinator",
        remote_app_data={
            "config-template": "[core]\nfernet_key = {{ secret }}\n",
            "secret-sensitive-data": secret.id,
        },
    )
    return relation, secret


def test_first_deploy_logs_startup_not_restart(context, state, container, caplog):
    """On a fresh deploy the config file is new and the service has never run.

    Replan starts the service, so this is a startup, not a charm restart.
    """
    relation, secret = _coordinator_relation_with_config()
    state_in = dataclasses.replace(state, relations=[relation], secrets=[secret])

    with (
        caplog.at_level(logging.WARNING, logger="security_logging"),
        unittest.mock.patch("ops.model.Container.restart", autospec=True) as restart_mock,
    ):
        state_out = context.run(context.on.pebble_ready(container), state_in)

    assert state_out.unit_status == ops.ActiveStatus()
    restart_mock.assert_not_called()
    _assert_single_security_event(caplog, "sys_startup:pebble", trigger="pebble_replan")


def test_unchanged_config_while_running_logs_nothing(
    context, state, running_container, api_server_relation, caplog
):
    state_in = dataclasses.replace(
        state, relations=[api_server_relation], containers=[running_container]
    )

    with (
        caplog.at_level(logging.WARNING, logger="security_logging"),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=False,
        ),
    ):
        state_out = context.run(context.on.pebble_ready(running_container), state_in)

    assert state_out.unit_status == ops.ActiveStatus()
    assert not _security_events(caplog)


def test_missing_relation_while_running_logs_shutdown(context, state, running_container, caplog):
    state_in = dataclasses.replace(state, relations=[], containers=[running_container])

    with caplog.at_level(logging.WARNING, logger="security_logging"):
        state_out = context.run(context.on.pebble_ready(running_container), state_in)

    assert state_out.unit_status == ops.BlockedStatus("Missing airflow-coordinator relation")
    out_container = state_out.get_container(constants.CONTAINER_NAME)
    assert out_container.service_statuses[constants.SERVICE_NAME] == (
        ops.pebble.ServiceStatus.INACTIVE
    )
    _assert_single_security_event(
        caplog, "sys_shutdown:juju-charm", trigger="required_relation_missing"
    )


def test_missing_relation_while_stopped_logs_nothing(context, state, running_container, caplog):
    stopped_container = dataclasses.replace(
        running_container,
        service_statuses={constants.SERVICE_NAME: ops.pebble.ServiceStatus.INACTIVE},
    )
    state_in = dataclasses.replace(state, relations=[], containers=[stopped_container])

    with caplog.at_level(logging.WARNING, logger="security_logging"):
        state_out = context.run(context.on.pebble_ready(stopped_container), state_in)

    assert state_out.unit_status == ops.BlockedStatus("Missing airflow-coordinator relation")
    assert not _security_events(caplog)


def test_stop_failure_logs_no_shutdown(context, state, running_container, caplog):
    state_in = dataclasses.replace(state, relations=[], containers=[running_container])

    with (
        caplog.at_level(logging.WARNING, logger="security_logging"),
        unittest.mock.patch(
            "ops.model.Container.stop",
            autospec=True,
            side_effect=ops.pebble.APIError(
                body={}, code=500, status="Internal Server Error", message="stop failed"
            ),
        ),
    ):
        state_out = context.run(context.on.pebble_ready(running_container), state_in)

    assert isinstance(state_out.unit_status, ops.BlockedStatus)
    assert not _security_events(caplog)


def test_replan_failure_with_service_in_error_logs_crash(
    context, state, running_container, api_server_relation, caplog
):
    crashed_container = dataclasses.replace(
        running_container,
        service_statuses={constants.SERVICE_NAME: ops.pebble.ServiceStatus.ERROR},
    )
    state_in = dataclasses.replace(
        state, relations=[api_server_relation], containers=[crashed_container]
    )
    fake_change = unittest.mock.Mock()
    fake_change.id = "1"
    fake_change.kind = "replan"
    fake_change.summary = "replan failed"
    fake_change.tasks = []

    with (
        caplog.at_level(logging.WARNING, logger="security_logging"),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "can_write_airflow_config",
            new_callable=unittest.mock.PropertyMock,
            return_value=True,
        ),
        unittest.mock.patch.object(
            AirflowCoordinatorCoreRequires,
            "airflow_config_needs_update",
            return_value=False,
        ),
        unittest.mock.patch(
            "ops.model.Container.replan",
            side_effect=ops.pebble.ChangeError(err="x", change=fake_change),
        ),
    ):
        state_out = context.run(context.on.pebble_ready(crashed_container), state_in)

    assert state_out.unit_status == ops.BlockedStatus("Failed to replan Pebble services")
    _assert_single_security_event(caplog, "sys_crash:PebbleServiceError", status="error")


def test_charm_logging_attaches_loki_handler_and_forwards_owasp_events(context, state, container):
    """Coordinator-propagated loki-endpoints attaches LokiHandler and forwards OWASP events."""
    import logging

    import cosl.loki_logger

    charm_name = "airflow-api-server-k8s"
    endpoint_url = "http://otel-collector-0.otel-collector-endpoints:3500/loki/api/v1/push"
    secret = ops.testing.Secret({"sensitive-data": json.dumps({"secret": "s3cret"})})
    relation = ops.testing.Relation(
        "airflow-coordinator",
        remote_app_data={
            "config-template": "[core]\nfernet_key = {{ secret }}\n",
            "secret-sensitive-data": secret.id,
            "loki-endpoints": json.dumps([endpoint_url]),
        },
    )
    state_in = dataclasses.replace(state, relations=[relation], secrets=[secret])

    root_logger = logging.getLogger()
    before_handlers = list(root_logger.handlers)
    try:
        with unittest.mock.patch.object(cosl.loki_logger.LokiHandler, "emit") as mock_emit:
            state_out = context.run(context.on.pebble_ready(container), state_in)
            loki_handlers = [
                h
                for h in root_logger.handlers
                if getattr(h, "_airflow_charm_logging_handler", False)
            ]
            assert len(loki_handlers) == 1
            labels = loki_handlers[0].emitter.labels
            assert labels["model"] == state.model.name
            assert labels["model_uuid"] == state.model.uuid
            assert labels["application"] == charm_name
            assert labels["charm_name"] == charm_name
            assert labels["unit"] == f"{charm_name}/0"

            startup_records = [
                call.args[0]
                for call in mock_emit.call_args_list
                if "sys_startup" in str(call.args[0].getMessage())
            ]
            assert len(startup_records) == 1
            startup_labels = loki_handlers[0].emitter.build_labels(startup_records[0])
            assert startup_labels["juju_model"] == state.model.name
            assert startup_labels["juju_model_uuid"] == state.model.uuid
            assert startup_labels["juju_application"] == charm_name
            assert startup_labels["juju_charm"] == charm_name
            assert startup_labels["juju_unit"] == f"{charm_name}/0"
            assert startup_labels["job"] == "charm-logs"

            # Filter preserves custom record.labels while preventing juju_*/job spoofing.
            with context(context.on.update_status(), state_out):
                mock_emit.reset_mock()
                logging.getLogger("test.preserve").info(
                    "preserve-labels-check",
                    extra={
                        "labels": {
                            "custom_label": "kept",
                            "juju_application": "spoofed",
                            "job": "spoofed",
                        }
                    },
                )
                preserved = [
                    call.args[0]
                    for call in mock_emit.call_args_list
                    if call.args[0].getMessage() == "preserve-labels-check"
                ]
                assert len(preserved) == 1
                airflow_handlers = [
                    h
                    for h in root_logger.handlers
                    if getattr(h, "_airflow_charm_logging_handler", False)
                ]
                assert len(airflow_handlers) == 1
                built_labels = airflow_handlers[0].emitter.build_labels(preserved[0])
                assert built_labels["juju_application"] == charm_name
                assert built_labels["job"] == "charm-logs"
                assert built_labels["custom_label"] == "kept"

        assert state_out.unit_status == ops.ActiveStatus()

        # Relation broken clears loki_endpoints and self-cleans Airflow-owned LokiHandler.
        unrelated_loki = cosl.loki_logger.LokiHandler(url="http://unrelated:3100/loki/api/v1/push")
        root_logger.addHandler(unrelated_loki)
        try:
            rel_after = state_out.get_relation(relation.id)
            with context(context.on.relation_broken(rel_after), state_out) as mgr:
                assert mgr.charm._loki_push_api_endpoints == []
            assert [
                h
                for h in root_logger.handlers
                if getattr(h, "_airflow_charm_logging_handler", False)
            ] == []
            assert unrelated_loki in root_logger.handlers
        finally:
            root_logger.removeHandler(unrelated_loki)
            unrelated_loki.close()
    finally:
        root_logger.handlers[:] = before_handlers
