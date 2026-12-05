# The driver and Python runtime are deliberately pinned independently of main.
FROM golang:1.27.4-bookworm@sha256:4fa7c968ba93f1635670522dbb01a2c78150443e1385746924566079f36570ea AS driver
ARG REDIS_ADBC_REF=798356411409e1f24398e996dff80b35e9d03c87
ARG REDIS_ADBC_VERSION=v0.0.34
WORKDIR /driver
RUN git init && git remote add origin https://github.com/redis/redis-adbc-driver.git \
    && git fetch --depth 1 origin ${REDIS_ADBC_REF} && git checkout --detach FETCH_HEAD
WORKDIR /driver/go
RUN make build VERSION=${REDIS_ADBC_VERSION}

FROM python:3.14.10-slim-bookworm@sha256:3fe1a0b6c2d6b2ebb572906cdabeca75aeb558c0c17db5ffefbcf8094871c32b AS runtime
ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    AIRBYTE_ENTRYPOINT="python -m source_redis_adbc"
WORKDIR /app
COPY --from=driver /driver/LICENSE /usr/share/licenses/redis-adbc-driver/LICENSE
COPY requirements.lock ./
RUN pip install --no-cache-dir -r requirements.lock
COPY pyproject.toml README.md LICENSE setup.py ./
COPY source_redis_adbc ./source_redis_adbc
COPY destination_redis_adbc ./destination_redis_adbc
COPY --from=driver /driver/go/build/libadbc_driver_redis.so ./source_redis_adbc/
COPY --from=driver /driver/LICENSE ./source_redis_adbc/native-LICENSE
RUN pip install --no-cache-dir --no-build-isolation --no-deps . && useradd --uid 10001 --create-home connector
USER connector
LABEL io.airbyte.name=ghcr.io/redislabs-solution-architects/source-redis-adbc io.airbyte.version=0.0.34
ENTRYPOINT ["python", "-m", "source_redis_adbc"]

FROM runtime AS test
USER root
RUN pip install --no-cache-dir 'pytest==9.2.0'
COPY tests ./tests
COPY scripts/integration_config.py ./scripts/integration_config.py
ENV PYTEST_ADDOPTS="-o cache_dir=/tmp/pytest-cache"
USER connector
ENTRYPOINT ["python", "-m", "pytest"]

FROM runtime AS production

FROM runtime AS destination
ENV AIRBYTE_ENTRYPOINT="python -m destination_redis_adbc"
LABEL io.airbyte.name=ghcr.io/redislabs-solution-architects/destination-redis-adbc io.airbyte.version=0.0.34
ENTRYPOINT ["python", "-m", "destination_redis_adbc"]

FROM production AS default-source
