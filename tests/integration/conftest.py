# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.
#
# The integration tests use the Jubilant library. See https://documentation.ubuntu.com/jubilant/
# To learn more about testing, see https://documentation.ubuntu.com/ops/latest/explanation/testing/

"""Pytest fixtures for integration tests."""

from pathlib import Path
import logging
import os
import sys
import time

import cryptography.fernet
import jubilant
import pytest

import tests.integration.helpers.constants as constants


logger = logging.getLogger(__name__)


@pytest.fixture(scope="module")
def juju(request: pytest.FixtureRequest):
    """Create a temporary Juju model for running tests."""
    if "JUJU_MODEL" in os.environ:
        juju = jubilant.Juju(wait_timeout=20 * 60)
        juju.add_model(
            os.environ["JUJU_MODEL"],
            config={"update-status-hook-interval": "10s"},
        )
        if ssh_key := os.environ.get("JUJU_TEST_SSH_PUBLIC_KEY"):
            juju.add_ssh_key(ssh_key)
        yield juju

        if request.session.testsfailed:
            time.sleep(0.5)
            log = juju.debug_log(limit=1000)
            print(log, end="", file=sys.stderr)
        return

    with jubilant.temp_model(config={"update-status-hook-interval": "10s"}) as juju:
        juju.wait_timeout = 20 * 60
        if ssh_key := os.environ.get("JUJU_TEST_SSH_PUBLIC_KEY"):
            juju.add_ssh_key(ssh_key)
        yield juju

        if request.session.testsfailed:
            time.sleep(0.5)
            log = juju.debug_log(limit=1000)
            print(log, end="", file=sys.stderr)


@pytest.fixture(scope="module")
def core_charms():
    """Return paths to already-packed core charms."""
    charm_paths = {}
    for dir_name, app in constants.CORE_CHARMS.items():
        charm_dir_path = constants.REPO_ROOT / "charms" / dir_name
        charm_paths[app] = next(charm_dir_path.glob("*.charm"))
    return charm_paths


@pytest.fixture(scope="module")
def deployed_stack(juju: jubilant.Juju, core_charms: dict):
    """Deploy the full Airflow stack with PgBouncer in front of PostgreSQL."""

    juju.deploy(
        constants.POSTGRES_APP,
        channel=constants.POSTGRES_CHANNEL,
        force=constants.POSTGRES_FORCE_DEPLOY,
        trust=True,
        config={"profile": "testing"},
    )

    juju.deploy(constants.PGBOUNCER_APP, trust=True)

    juju.integrate(
        f"{constants.PGBOUNCER_APP}:backend-database",
        f"{constants.POSTGRES_APP}:database",
    )

    if coord_charm_path := os.environ.get("COORDINATOR_CHARM_PATH"):
        coord_resources = {}
        if coord_image := os.environ.get("COORDINATOR_IMAGE"):
            coord_resources["airflow-coordinator-image"] = coord_image
        juju.deploy(
            coord_charm_path,
            app=constants.COORDINATOR_APP,
            resources=coord_resources or None,
        )
    else:
        juju.deploy(
            constants.COORDINATOR_APP,
            app=constants.COORDINATOR_APP,
            channel=constants.COORDINATOR_CHANNEL,
        )

    existing_apps = set(juju.status().apps)
    for component, app in constants.CORE_CHARMS.items():
        if app not in existing_apps:
            juju.deploy(
                core_charms[app], resources=constants.CORE_CHARMS_RESOURCES[component]
            )

    juju.integrate(
        f"{constants.COORDINATOR_APP}:postgres", f"{constants.PGBOUNCER_APP}:database"
    )

    juju.integrate(
        f"{constants.COORDINATOR_APP}:airflow-api-server",
        f"{constants.CORE_CHARMS['api-server']}:airflow-api-server",
    )

    for _, app in constants.CORE_CHARMS.items():
        juju.integrate(
            f"{constants.COORDINATOR_APP}:{constants.COORD_REL}",
            f"{app}:{constants.COORD_REL}",
        )

    # Create a fernet key and secret with it
    fernet_key = cryptography.fernet.Fernet.generate_key().decode()

    fernet_key_secret_uri = juju.add_secret(
        name="fernet-key-secret",
        content={
            constants.FERNET_KEY: fernet_key,
        },
    )

    # Grant secret and configure
    juju.grant_secret(fernet_key_secret_uri, constants.COORDINATOR_APP)

    juju.config(
        constants.COORDINATOR_APP,
        {
            constants.FERNET_KEY_SECRET_CONFIG: fernet_key_secret_uri,
        },
    )

    # The coordinator's 2.8GB OCI image takes ~20min to pull on a cold CI runner.
    juju.wait(jubilant.all_active, timeout=35 * 60, successes=2, delay=20)


@pytest.fixture(scope="module")
def traefik_ingress_stack(juju: jubilant.Juju, deployed_stack):
    """Deploy Traefik and integrate it with the API server."""
    juju.deploy(
        constants.TRAEFIK_APP,
        app=constants.TRAEFIK_APP,
        channel=constants.TRAEFIK_CHANNEL,
        trust=True,
    )
    juju.wait(jubilant.all_active, timeout=10 * 60, successes=2, delay=20)

    juju.integrate(
        f"{constants.CORE_CHARMS['api-server']}:ingress",
        f"{constants.TRAEFIK_APP}:ingress",
    )
    juju.wait(jubilant.all_agents_idle, timeout=5 * 60, successes=2, delay=10)


@pytest.fixture(scope="module")
def traefik_https_ingress_stack(juju: jubilant.Juju, traefik_ingress_stack):
    """Deploy Traefik and integrate it with the API server."""
    juju.deploy(
        constants.SELF_SIGNED_CERT_APP,
        app=constants.SELF_SIGNED_CERT_APP,
        channel=constants.SELF_SIGNED_CERT_CHANNEL,
        trust=True,
    )
    juju.wait(jubilant.all_active, timeout=10 * 60, successes=2, delay=20)

    juju.integrate(
        f"{constants.TRAEFIK_APP}:certificates",
        f"{constants.SELF_SIGNED_CERT_APP}:certificates",
    )
    juju.wait(jubilant.all_agents_idle, timeout=5 * 60, successes=2, delay=10)


@pytest.fixture(autouse=True)
def invariant_checker(juju: jubilant.Juju):
    """Fail fast when core app invariants are broken before or after tests."""
    all_apps_deployed = all(app in juju.status().apps for app in constants.ALL_APPS)

    expected_relations_present = all(
        juju.status().apps.get(application)
        and len(juju.status().apps[application].relations.get(relation_endpoint, []))
        for application, relation_endpoint in constants.EXPECTED_RELATIONS
    )

    if not all_apps_deployed or not expected_relations_present:
        logger.info(
            "Skipping invariant pre-check as model (apps + ready) not present yet"
        )
    else:
        assert jubilant.all_active(juju.status())

    yield

    all_apps_deployed = all(app in juju.status().apps for app in constants.ALL_APPS)

    expected_relations_present = all(
        juju.status().apps.get(application)
        and len(juju.status().apps[application].relations.get(relation_endpoint, []))
        for application, relation_endpoint in constants.EXPECTED_RELATIONS
    )

    if not all_apps_deployed or not expected_relations_present:
        logger.info(
            "Skipping invariant post-check as model (apps + ready) not present yet"
        )
    else:
        assert jubilant.all_active(juju.status())


def pebble_service_is_running(
    juju: jubilant.Juju,
    unit: str,
    component: str,
    service_name: str,
) -> bool:
    """Return True if a Pebble service is active in a unit container."""
    pebble_service_status = get_pebble_service_status(
        juju, component, unit, service_name
    )
    return (
        pebble_service_status["startup"] == "enabled"
        and pebble_service_status["current"] == "active"
    )


def get_pebble_service_status(
    juju: jubilant.Juju,
    component: str,
    unit: str,
    service_name: str,
) -> dict[str, str]:
    """Return Pebble service status fields for a unit container."""
    container = constants.CONTAINER_NAMES[component]
    services_text = juju.ssh(
        unit,
        "pebble services || true",
        container=container,
        ssh_key=constants.JUJU_TEST_SSH_KEY,
    )
    lines = [line for line in services_text.splitlines() if line.strip()]
    for line in lines[1:]:
        parts = line.split()
        if len(parts) >= 3 and parts[0] == service_name:
            return {"startup": parts[1], "current": parts[2]}
    raise ValueError(
        f"Service '{service_name}' not found in Pebble services output for {unit}.\n"
        f"Output:\n{services_text}"
    )


def push_text_file(
    juju: jubilant.Juju,
    unit: str,
    container: str,
    destination_path: str,
    local_path: str,
) -> None:
    """Push text content to a file inside a unit container."""
    local_path = Path(local_path)

    if not local_path.exists():
        raise FileNotFoundError(local_path)

    # Ensure destination directory exists
    destination_directory = Path(destination_path).parent
    juju.ssh(
        unit,
        f"mkdir -p {destination_directory}",
        container=container,
        ssh_key=constants.JUJU_TEST_SSH_KEY,
    )

    # Copy the file
    juju.scp(
        str(local_path),
        f"{unit}:{destination_path}",
        container=container,
        ssh_key=constants.JUJU_TEST_SSH_KEY,
    )
