"""Shared constants for the Airflow API Server charm."""

ROCK_SERVICE_NAME = "airflow"
SERVICE_NAME = "airflow-api-server"
CONTAINER_NAME = "airflow-api-server"
AIRFLOW_COMPONENT = "api-server"
APP_ID = "airflow.api-server"

AIRFLOW_COORDINATOR_RELATION_ENDPOINT = "airflow-coordinator"
AIRFLOW_API_SERVER_RELATION_ENDPOINT = "airflow-api-server"
TRAEFIK_INGRESS_RELATION_ENDPOINT = "ingress"
CERTIFICATE_TRANSFER_RELATION_ENDPOINT = "receive-ca-cert"
AIRFLOW_HOME = "/opt/airflow"
AIRFLOW_CONFIG_PATH = f"{AIRFLOW_HOME}/airflow.cfg"
WEBSERVER_CONFIG_PATH = f"{AIRFLOW_HOME}/webserver_config.py"
CA_BUNDLE_PATH = f"{AIRFLOW_HOME}/ca-bundle.pem"
WORKLOAD_USER = "ubuntu"
WORKLOAD_GROUP = "ubuntu"

FAILED_TO_CHECK_WEBSERVER_CONFIG_UPDATE_MESSAGE = (
    "Failed to check webserver_config.py needs update."
)
FAILED_TO_RENDER_WEBSERVER_CONFIG_MESSAGE = (
    "Cannot render webserver_config.py from coordinator data"
)
FAILED_TO_WRITE_WEBSERVER_CONFIG_MESSAGE = (
    "Failed to write webserver_config.py to workload container"
)
FAILED_TO_CHECK_WEBSERVER_CONFIG_EXISTS_MESSAGE = (
    "Failed to check if webserver_config.py exists in workload container"
)
FAILED_TO_REMOVE_WEBSERVER_CONFIG_MESSAGE = (
    "Failed to remove webserver_config.py in workload container"
)
