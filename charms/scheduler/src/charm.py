#!/usr/bin/env python3
# Copyright 2026 Canonical Ltd.
# See LICENSE file for licensing details.

"""Charm of the Airflow scheduler workload."""

import hashlib
import logging

import charms.loki_k8s.v0.charm_logging as charm_logging
import cosl
import cosl.loki_logger
import ops
from charms.airflow_coordinator_k8s.v0.airflow_coordinator import (
    AirflowCoordinatorCoreRequires,
)
from ops.pebble import LayerDict

import constants
from security_logging import PebbleServiceSecurityLogger

logger = logging.getLogger(__name__)

# otelcol's attributes/send-loki-logs only promotes juju_* and job to Loki stream labels;
# upstream charm_logging emits unprefixed keys, which otelcol strips without this filter.
_JUJU_TOPOLOGY_LABEL_MAP = {
    "model": "juju_model",
    "model_uuid": "juju_model_uuid",
    "application": "juju_application",
    "unit": "juju_unit",
    "charm_name": "juju_charm",
}
_AIRFLOW_LOKI_HANDLER_ATTR = "_airflow_charm_logging_handler"


class _JujuTopologyLogFilter(logging.Filter):
    """Attach Juju topology labels and ``job='charm-logs'`` to log records."""

    def __init__(self, labels: dict[str, str]) -> None:
        super().__init__()
        self._labels = labels

    def filter(self, record: logging.LogRecord) -> bool:
        """Merge Juju topology labels and ``job='charm-logs'`` into ``record.labels``."""
        existing = getattr(record, "labels", {})
        merged = dict(existing) if isinstance(existing, dict) else {}
        merged.update(self._labels)
        merged["job"] = "charm-logs"
        record.labels = merged
        return True


def _with_juju_topology_log_filter(charm_cls: type[ops.CharmBase]) -> type[ops.CharmBase]:
    """Manage Airflow-owned ``LokiHandler`` lifecycle and attach ``_JujuTopologyLogFilter``."""
    original_init = charm_cls.__init__

    def wrapped_init(self: ops.CharmBase, framework: ops.Framework, *args, **kwargs) -> None:
        root_logger = logging.getLogger()
        for existing in list(root_logger.handlers):
            if getattr(existing, _AIRFLOW_LOKI_HANDLER_ATTR, False):
                root_logger.removeHandler(existing)
                existing.close()

        before_ids = {id(h) for h in root_logger.handlers}
        original_init(self, framework, *args, **kwargs)
        if not getattr(self, "_loki_push_api_endpoints", None):
            return
        topology_labels = dict(
            cosl.JujuTopology.from_charm(self).as_dict(remapped_keys=_JUJU_TOPOLOGY_LABEL_MAP)
        )
        log_filter = _JujuTopologyLogFilter(topology_labels)
        for handler in root_logger.handlers:
            if id(handler) not in before_ids and isinstance(handler, cosl.loki_logger.LokiHandler):
                setattr(handler, _AIRFLOW_LOKI_HANDLER_ATTR, True)
                handler.addFilter(log_filter)

    charm_cls.__init__ = wrapped_init
    return charm_cls


# TODO: abstract this to a diff module so all charms in this repo can use it
class ExitWithStatusError(Exception):
    """Base class of exceptions for when a method has an opinion on the unit status."""

    def __init__(self, msg: str, status_type):
        super().__init__(str(msg))
        self.msg = str(msg)
        self.status_type = status_type

    @property
    def status(self):
        """Returns an instance of self.status_type with a message."""
        return self.status_type(self.msg)


@_with_juju_topology_log_filter
@charm_logging.log_charm(logging_endpoints="_loki_push_api_endpoints")
class AirflowSchedulerCharm(ops.CharmBase):
    """Charm of the Airflow scheduler workload."""

    def __init__(self, framework: ops.Framework):
        super().__init__(framework)

        framework.observe(self.on[constants.CONTAINER_NAME].pebble_ready, self._reconcile)

        self._container = self.unit.get_container(constants.CONTAINER_NAME)
        self._security_events = PebbleServiceSecurityLogger(
            container=self._container,
            appid=constants.APP_ID,
            service_name=constants.SERVICE_NAME,
        )

        # Create config requires object for handling Airflow configurations
        self._config_requires = AirflowCoordinatorCoreRequires(
            charm=self,
            relation_name=constants.AIRFLOW_COORDINATOR_RELATION_NAME,
            component=constants.AIRFLOW_COMPONENT,
            workload_container=self._container,
            callback=self._reconcile,
        )

    @property
    def _loki_push_api_endpoints(self) -> list[str]:
        """Return the Loki push API endpoint URLs from the coordinator relation."""
        return self._config_requires.loki_endpoints

    def _log_targets_config(self) -> dict[str, ops.pebble.LogTargetDict]:
        """Build the Pebble log-targets configuration for the current OTLP endpoint."""
        otlp_endpoint = self._config_requires.otlp_endpoint
        base_target_name = f"{constants.SERVICE_NAME}-logs"
        existing_targets = self._container.get_plan().log_targets
        log_targets: dict[str, ops.pebble.LogTargetDict] = {}

        active_target_name: str | None = None
        if otlp_endpoint:
            base_existing = existing_targets.get(base_target_name)
            if base_existing is None or base_existing.location == otlp_endpoint:
                active_target_name = base_target_name
            else:
                suffix = hashlib.sha256(otlp_endpoint.encode()).hexdigest()[:8]
                active_target_name = f"{base_target_name}-{suffix}"

        for name, existing in existing_targets.items():
            if name != active_target_name and (
                name == base_target_name or name.startswith(f"{base_target_name}-")
            ):
                log_targets[name] = {
                    "override": "replace",
                    "type": existing.type,
                    "location": existing.location,
                    "services": [],
                }

        if otlp_endpoint and active_target_name:
            log_targets[active_target_name] = {
                "override": "replace",
                "type": "opentelemetry",
                "location": otlp_endpoint,
                "services": [constants.SERVICE_NAME],
                "labels": {
                    "juju_model": self.model.name,
                    "juju_model_uuid": self.model.uuid,
                    "juju_application": self.app.name,
                    "juju_charm": self.meta.name,
                    "juju_unit": self.unit.name,
                    "loki.resource.labels": (
                        "juju_application, juju_charm, juju_model, juju_model_uuid, juju_unit"
                    ),
                },
            }

        return log_targets

    def _otel_resource_attributes(self) -> str:
        """Build the OTEL_RESOURCE_ATTRIBUTES value with Juju topology and instance ID."""
        instance_id = f"{self.model.name}_{self.model.uuid}_{self.app.name}_{self.unit.name}"
        return (
            f"juju_application={self.app.name},"
            f"juju_charm={self.meta.name},"
            f"juju_model={self.model.name},"
            f"juju_model_uuid={self.model.uuid},"
            f"juju_unit={self.unit.name},"
            f"service.instance.id={instance_id}"
        )

    @property
    def _airflow_scheduler_layer(self) -> LayerDict:
        """Return the service Pebble layer."""
        service: ops.pebble.ServiceDict = {
            "override": "replace",
            "summary": "The airflow scheduler service.",
            "command": "airflow scheduler",
            "startup": "enabled",
            "user": constants.WORKLOAD_USER,
            "group": constants.WORKLOAD_GROUP,
        }
        if self._config_requires.otlp_endpoint:
            service["environment"] = {"OTEL_RESOURCE_ATTRIBUTES": self._otel_resource_attributes()}
        layer: LayerDict = {
            "services": {
                constants.ROCK_SERVICE_NAME: {
                    "override": "replace",
                    "command": "true",
                    "startup": "disabled",
                },
                constants.SERVICE_NAME: service,
            },
        }
        if log_targets := self._log_targets_config():
            layer["log-targets"] = log_targets
        return layer

    def _stop_service(self) -> None:
        """Stop the scheduler service (idempotent)."""
        try:
            was_running = self._security_events.is_running()
            if constants.SERVICE_NAME in self._container.get_plan().services:
                logger.info(f"Stopping service {constants.SERVICE_NAME}")
                self._container.stop(constants.SERVICE_NAME)
        except ops.pebble.APIError as e:
            raise ExitWithStatusError(
                "Failed to stop service: Pebble API error",
                ops.BlockedStatus,
            ) from e
        logger.info("Stopped %s service", constants.SERVICE_NAME)
        self._security_events.log_shutdown_if_running(was_running, "required_relation_missing")

    def _cleanup_airflow_home_contents(self) -> None:
        """Cleanup the contents of the Airflow home directory."""
        # Remove config file
        config_path = constants.AIRFLOW_CONFIG_PATH
        if self._container.exists(config_path):
            logger.info("Cleaning up contents of Airflow home...")
            self._container.remove_path(config_path, recursive=False)

    def _check_container_can_connect(self) -> None:
        """Verify connection to the container; otherwise raise."""
        if not self._container.can_connect():
            raise ExitWithStatusError(
                "Cannot connect to workload container", ops.MaintenanceStatus
            )

    def _check_required_relation_and_act(self) -> None:
        """Verify the coordinator relation exists, otherwise raise.

        If the relation does not exist, the charm will attempt to
        stop the service (if started) and remove the Airflow configuration
        file from the Airflow home directory (if present).

        Raises:
            ExitWithStatusError: If the relation with the airflow coordinator
                charm is not present.
        """
        relation = self.model.get_relation(constants.AIRFLOW_COORDINATOR_RELATION_NAME)
        if not relation:
            # Always attempt to stop the service and remove the airflow home
            # if the relation is not present
            self._stop_service()
            self._cleanup_airflow_home_contents()
            raise ExitWithStatusError("Missing airflow-coordinator relation", ops.BlockedStatus)

    def _write_airflow_config(self, config_path: str) -> None:
        """Write the airflow configuration file inside the workload container given a path.

        This method checks if the configuration can be written; otherwise raises.

        Raises:
            ExitWithStatusError: if the configuration cannot be written or if
                the operation failed due to issues with the write operation.
        """
        # Check if we can write the config
        # If not, the coordinator hasn't provided config yet (temporary condition)
        if not self._config_requires.can_write_airflow_config:
            raise ExitWithStatusError(
                "Waiting for relation data from coordinator", ops.WaitingStatus
            )

        try:
            self._config_requires.write_airflow_config(
                config_path=config_path,
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )
        except (ops.pebble.ConnectionError, ops.pebble.Error) as e:
            # TODO: is BlockedStatus the best status here? I don't think there's
            # too much a human operator can actually do to resolve the issue.
            raise ExitWithStatusError(
                "Failed to write config: Pebble connection error", ops.BlockedStatus
            ) from e
        except Exception as e:
            raise ExitWithStatusError(
                "Failed to write config to workload container", ops.BlockedStatus
            ) from e

    def _remove_stale_kubernetes_executor_pod_spec(
        self, filepath: str = constants.AIRFLOW_POD_TEMPLATE_FILE_PATH
    ) -> None:
        """Remove the pod spec if it no longer exists in the relation databag.

        Args:
            filepath: Path inside the workload container where the pod spec is assumed to live.
              Defaults to: AIRFLOW_HOME/pod_templates/worker_pod_template.yaml.
        """
        # This means that the pod spec exists in the databag and
        # there are no issues writing it to the workload container
        if self._config_requires.can_write_kubernetes_executor_pod_spec:
            return

        if self._container.exists(filepath):
            logger.info("Removing Kubernetes Executor pod spec.")
            self._container.remove_path(filepath, recursive=False)

    def _write_kubernetes_executor_pod_spec(
        self, filepath: str = constants.AIRFLOW_POD_TEMPLATE_FILE_PATH
    ) -> None:
        """Write the K8s executor pod spec to the workload container if available.

        This is a no-op when the KubernetesExecutor is not configured (i.e. when
        no pod spec has been shared by the coordinator).

        Args:
            filepath: Path inside the workload container where the pod spec will
                be written. Defaults to AIRFLOW_HOME/pod_templates/worker_pod_template.yaml.

        Raises:
            ExitWithStatusError: if the write operation fails.
        """
        # This means that either the podspec does not exist or there are issues
        # trying to write the file in the workload container
        # FIXME: if the AirflowCoordinatorCoreRequires object had a way to access
        # the value of the k8s executor pod spec, we could improve this check to
        # correctly identify the reason why we cannot write the file.
        if not self._config_requires.can_write_kubernetes_executor_pod_spec:
            logger.info("The Kubernetes Executor pod spec file was not written.")
            return

        try:
            self._config_requires.write_kubernetes_executor_pod_spec(
                filepath=filepath,
                user=constants.WORKLOAD_USER,
                group=constants.WORKLOAD_GROUP,
            )
        except (ops.pebble.ConnectionError, ops.pebble.Error) as e:
            raise ExitWithStatusError(
                "Failed to write pod spec: Pebble connection error", ops.BlockedStatus
            ) from e
        except Exception as e:
            logger.exception("Failed to write pod spec to workload container")
            raise ExitWithStatusError(
                f"Failed to write pod spec to workload container: {e}", ops.BlockedStatus
            ) from e

    def _add_layer_and_replan(self, restart_service: bool = False) -> None:
        """Add the Pebble layer and replan.

        The service will start automatically since startup is enabled.
        It is only restarted if it was already running, since a service that
        replan just started has already picked up the new configuration.

        Raises:
            ExitWithStatusError: If the service cannot be replanned.
        """
        was_running = self._security_events.is_running()
        self._container.add_layer("scheduler-base", self._airflow_scheduler_layer, combine=True)

        try:
            self._container.replan()
            if restart_service and was_running:
                self._container.restart(constants.SERVICE_NAME)
                self._security_events.log_restart("configuration_changed")
            else:
                self._security_events.log_startup_if_transitioned(was_running)
        except ops.pebble.ChangeError as e:
            self._security_events.log_crash_if_error()
            logger.exception("Pebble replan failed for scheduler service: %s", e)
            raise ExitWithStatusError(
                "Failed to replan Pebble services",
                ops.BlockedStatus,
            ) from e
        except ops.pebble.APIError as e:
            self._security_events.log_crash_if_error()
            logger.exception("Pebble restart failed for scheduler service: %s", e)
            raise ExitWithStatusError(
                "Failed to replan Pebble services",
                ops.BlockedStatus,
            ) from e

    def _reconcile(self, _) -> None:
        """Reconcile the state of the charm for any event by running all operations."""
        try:
            self._check_container_can_connect()
            self._check_required_relation_and_act()
            self._write_kubernetes_executor_pod_spec()

            if not self._config_requires.can_write_airflow_config:
                raise ExitWithStatusError("Waiting for relation data", ops.WaitingStatus)

            airflow_config_updated = self._config_requires.airflow_config_needs_update(
                config_path=constants.AIRFLOW_CONFIG_PATH,
            )
            if airflow_config_updated:
                self._write_airflow_config(config_path=constants.AIRFLOW_CONFIG_PATH)

            if self._config_requires.can_write_tls_ca_chain:
                self._config_requires.write_tls_ca_chains(
                    constants.WORKLOAD_USER, constants.WORKLOAD_GROUP
                )

            self._add_layer_and_replan(restart_service=airflow_config_updated)
            self._remove_stale_kubernetes_executor_pod_spec()
        except ExitWithStatusError as e:
            self.unit.status = e.status
            return

        self.unit.status = ops.ActiveStatus()


if __name__ == "__main__":  # pragma: nocover
    ops.main(AirflowSchedulerCharm)
