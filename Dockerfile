FROM apache/airflow:2.7.0-python3.11

USER root

# Install git and other system dependencies
RUN apt-get update && apt-get install -y \
    git \
    openssh-client \
    && rm -rf /var/lib/apt/lists/*

USER airflow

# Copy requirements and install Python dependencies
COPY requirements.txt /requirements.txt
RUN pip install --no-cache-dir -r /requirements.txt

# Install additional packages for our DAG
RUN pip install --no-cache-dir \
    GitPython==3.1.40 \
    PyYAML==6.0.1 \
    requests==2.31.0

# Copy DAGs and plugins
COPY dags/ /opt/airflow/dags/
COPY plugins/ /opt/airflow/plugins/

# Create directories for our dual repository management
USER root
RUN mkdir -p /opt/airflow/cloned_repos /opt/airflow/repos /opt/airflow/.ssh
RUN chown -R airflow:root /opt/airflow/cloned_repos /opt/airflow/repos /opt/airflow/.ssh
RUN chmod 700 /opt/airflow/.ssh

USER airflow