# ==============================================================================
# Enterprise Solar Fleet Data Platform — AWS Glue 4.0 Cloud Container
# Base Image: Official AWS Glue 4.0 Runtime (Spark 3.3.0, Python 3.10)
# ==============================================================================
FROM public.ecr.aws/glue/aws-glue-libs:glue_libs_4.0.0_image_01@sha256:96328b13eb3f1d1328bbc790714e0ece2360400ac791c5c5c65cd49e9e178712

LABEL maintainer="Enterprise Solar Fleet Platform Team"
LABEL description="Glue 4.0 PySpark Cloud Validation & Test Execution Container"
LABEL version="1.2.0"

USER glue_user

# Set workspace directory owned by glue_user
WORKDIR /home/glue_user/workspace

# Copy non-conflicting application dependencies and persisted lockfile
COPY --chown=glue_user docker/requirements-glue.txt docker/requirements-glue.lock.txt /home/glue_user/workspace/

# Install locked dependencies into isolated app_venv without overwriting Spark/Py4J or AWS base packages
RUN python3 -m venv /home/glue_user/app_venv && \
    /home/glue_user/app_venv/bin/python -m pip install --no-cache-dir --upgrade pip==26.3 && \
    (/home/glue_user/app_venv/bin/python -m pip uninstall -y setuptools || true) && \
    /home/glue_user/app_venv/bin/python -m pip install --no-cache-dir --no-deps -r /home/glue_user/workspace/requirements-glue.lock.txt

# Copy platform source tree (excluding credentials, datasets, and local artifacts)
COPY --chown=glue_user glue/ /home/glue_user/workspace/glue/
COPY --chown=glue_user ingestion/ /home/glue_user/workspace/ingestion/
COPY --chown=glue_user schemas/ /home/glue_user/workspace/schemas/
COPY --chown=glue_user configs/ /home/glue_user/workspace/configs/
COPY --chown=glue_user tests/ /home/glue_user/workspace/tests/
COPY --chown=glue_user sql/ /home/glue_user/workspace/sql/
COPY --chown=glue_user orchestration/ /home/glue_user/workspace/orchestration/
COPY --chown=glue_user infra/ /home/glue_user/workspace/infra/
COPY --chown=glue_user scripts/ /home/glue_user/workspace/scripts/
COPY --chown=glue_user docker/ /home/glue_user/workspace/docker/
COPY --chown=glue_user .github/workflows/ /home/glue_user/workspace/.github/workflows/
COPY --chown=glue_user .gitignore .dockerignore docker-compose.yml Dockerfile.glue buildspec.yml requirements.txt requirements.lock.txt requirements-lambda.txt requirements-lambda.lock.txt pytest.ini /home/glue_user/workspace/

# Ensure non-group-writable permissions on workspace
RUN chmod -R 755 /home/glue_user/workspace

# Set standard Glue 4.0 environment variables + isolated app_venv precedence
ENV PYTHONPATH="/home/glue_user/workspace:/home/glue_user/aws-glue-libs/PyGlue.zip:/home/glue_user/spark/python/lib/py4j-0.10.9.5-src.zip:/home/glue_user/spark/python"
ENV SPARK_CONF_DIR="/home/glue_user/spark/conf"
ENV AWS_DEFAULT_REGION="us-east-1"
ENV VIRTUAL_ENV="/home/glue_user/app_venv"
ENV PATH="/home/glue_user/app_venv/bin:/home/glue_user/.local/bin:${PATH}"
ENV PYSPARK_PYTHON="/home/glue_user/app_venv/bin/python3"
ENV PYSPARK_DRIVER_PYTHON="/home/glue_user/app_venv/bin/python3"

# Clear base image entrypoint to allow direct execution of pytest/python commands
ENTRYPOINT []
CMD ["/home/glue_user/app_venv/bin/python3", "-m", "pytest", "tests/unit", "-v", "--tb=short"]
