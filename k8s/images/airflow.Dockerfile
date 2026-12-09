# Airflow image for Kubernetes: the Compose image (infra/airflow/Dockerfile) with the code
# baked in. On Compose the DAGs, jobs and dbt project are bind mounts; a task pod has no such
# mount, so each pod runs exactly the code of its image tag. Built by k8s/up.sh from the
# repository root (airflow.Dockerfile.dockerignore keeps the build context to these folders).
ARG BASE_IMAGE=lakehouse-platform/airflow:3.3.2
FROM ${BASE_IMAGE}

# Owned by root and read-only for the airflow user, like the :ro mounts in Compose.
COPY airflow/dags /opt/airflow/dags
COPY jobs /opt/platform/jobs
COPY dbt /opt/platform/dbt
COPY contracts /opt/platform/contracts
ENV PYTHONPATH=/opt/platform
