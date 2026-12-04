# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Scenario tests for trusting CAs received over the receive-ca-cert relation."""

import dataclasses
import json
import unittest.mock

import ops
import ops.testing
import pytest
from charms.airflow_coordinator_k8s.v0.airflow_coordinator import AirflowCoordinatorCoreRequires

import constants

CERTIFI_COMMAND = ["python3", "-c", "import certifi; print(certifi.where())"]
PUBLIC_ROOTS = "-----PUBLIC ROOTS-----\n"
CA_1 = "-----CA 1-----"
CA_2 = "-----CA 2-----"
CA_ENV = {
    "REQUESTS_CA_BUNDLE": constants.CA_BUNDLE_PATH,
    "SSL_CERT_FILE": constants.CA_BUNDLE_PATH,
}


def _ca_relation(*certificates: str) -> ops.testing.Relation:
    return ops.testing.Relation(
        constants.CERTIFICATE_TRANSFER_RELATION_ENDPOINT,
        remote_app_data={"certificates": json.dumps(list(certificates)), "version": "1"},
    )


@pytest.fixture
def workload_fs(tmp_path):
    """Host directories backing certifi's bundle and AIRFLOW_HOME in the container."""
    certifi_dir = tmp_path / "certifi"
    airflow_home = tmp_path / "airflow"
    certifi_dir.mkdir()
    airflow_home.mkdir()
    (certifi_dir / "cacert.pem").write_text(PUBLIC_ROOTS)
    return certifi_dir, airflow_home


def _container(base: ops.testing.Container, workload_fs, environment=None, exec_code=0):
    """Wire certifi lookup and filesystem mounts into the container, optionally with CA env."""
    certifi_dir, airflow_home = workload_fs
    layers = base.layers
    if environment:
        services = base.layers["api-server-base"].to_dict()["services"]
        services[constants.SERVICE_NAME]["environment"] = environment
        layers = {"api-server-base": ops.pebble.Layer({"services": services})}
    return dataclasses.replace(
        base,
        layers=layers,
        execs={
            ops.testing.Exec(
                CERTIFI_COMMAND, return_code=exec_code, stdout="/certifi/cacert.pem\n"
            )
        },
        mounts={
            "certifi": ops.testing.Mount(location="/certifi", source=certifi_dir),
            "airflow-home": ops.testing.Mount(
                location=constants.AIRFLOW_HOME, source=airflow_home
            ),
        },
    )


def _run(context, state, container, relations, event):
    state_in = dataclasses.replace(state, relations=relations, containers=[container])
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
        state_out = context.run(event, state_in)
    layer = state_out.get_container(constants.CONTAINER_NAME).layers.get("api-server-base")
    environment = layer.services[constants.SERVICE_NAME].environment if layer else None
    return state_out, environment, restart_mock


def test_ca_bundle_written_when_ca_received(
    context, state, container, api_server_relation, workload_fs
):
    """Received CAs are appended to certifi's roots and exposed via env vars."""
    ca_relation = _ca_relation(CA_2, CA_1)
    container = _container(container, workload_fs)

    state_out, environment, _ = _run(
        context,
        state,
        container,
        [api_server_relation, ca_relation],
        context.on.relation_changed(ca_relation),
    )

    assert state_out.unit_status == ops.ActiveStatus()
    assert environment == CA_ENV
    bundle = workload_fs[1] / "ca-bundle.pem"
    assert bundle.read_text() == f"{PUBLIC_ROOTS}{CA_1}\n{CA_2}\n"


def test_no_restart_when_ca_unchanged(
    context, state, running_container, api_server_relation, workload_fs
):
    """An identical CA set does not rewrite the bundle or restart the service."""
    ca_relation = _ca_relation(CA_1)
    (workload_fs[1] / "ca-bundle.pem").write_text(f"{PUBLIC_ROOTS}{CA_1}\n")
    container = _container(running_container, workload_fs, environment=CA_ENV)

    state_out, environment, restart_mock = _run(
        context,
        state,
        container,
        [api_server_relation, ca_relation],
        context.on.relation_changed(ca_relation),
    )

    assert state_out.unit_status == ops.ActiveStatus()
    assert environment == CA_ENV
    restart_mock.assert_not_called()


def test_restart_when_ca_rotates(
    context, state, running_container, api_server_relation, workload_fs
):
    """A changed CA set rewrites the bundle and restarts the running service once."""
    ca_relation = _ca_relation(CA_2)
    (workload_fs[1] / "ca-bundle.pem").write_text(f"{PUBLIC_ROOTS}{CA_1}\n")
    container = _container(running_container, workload_fs, environment=CA_ENV)

    state_out, _, restart_mock = _run(
        context,
        state,
        container,
        [api_server_relation, ca_relation],
        context.on.relation_changed(ca_relation),
    )

    assert state_out.unit_status == ops.ActiveStatus()
    assert (workload_fs[1] / "ca-bundle.pem").read_text() == f"{PUBLIC_ROOTS}{CA_2}\n"
    restart_mock.assert_called_once()


def test_ca_env_removed_when_relation_broken(
    context, state, running_container, api_server_relation, workload_fs
):
    """Removing the relation drops the CA env vars so the service stops trusting the CA."""
    ca_relation = _ca_relation(CA_1)
    container = _container(running_container, workload_fs, environment=CA_ENV)

    with unittest.mock.patch.object(
        ops.model.Container, "replan", autospec=True, side_effect=ops.model.Container.replan
    ) as replan_mock:
        state_out, environment, _ = _run(
            context,
            state,
            container,
            [api_server_relation, ca_relation],
            context.on.relation_broken(ca_relation),
        )

    assert state_out.unit_status == ops.ActiveStatus()
    assert not environment
    replan_mock.assert_called_once()


def test_blocked_when_ca_bundle_write_fails(
    context, state, container, api_server_relation, workload_fs
):
    """A Pebble failure while building the bundle blocks the charm."""
    ca_relation = _ca_relation(CA_1)
    container = _container(container, workload_fs, exec_code=1)

    state_out, _, _ = _run(
        context,
        state,
        container,
        [api_server_relation, ca_relation],
        context.on.relation_changed(ca_relation),
    )

    assert state_out.unit_status == ops.BlockedStatus("Failed to write CA bundle")
