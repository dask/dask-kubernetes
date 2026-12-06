# This images needs to be built from the top level of the project
# $ docker build -t ghcr.io/dask/dask-kubernetes-operator:latest -f dask_kubernetes/operator/deployment/Dockerfile .

FROM python:3.12 AS builder

# Copy source
COPY . /src/dask_kubernetes
WORKDIR /src/dask_kubernetes

# Build dask-kubernetes distribution
RUN pip install --no-cache-dir hatch && hatch build

FROM python:3.12-slim

# Copy wheel
COPY --from=builder /src/dask_kubernetes/dist /src/dask_kubernetes/dist
WORKDIR /src/dask_kubernetes

# Install from wheel and clean build artifacts
RUN pip install --no-cache-dir /src/dask_kubernetes/dist/dask_kubernetes*.whl \
    && rm -rf /src/dask_kubernetes/dist

# Add non-root user
RUN useradd -s /bin/bash dask

# Run container as non-root
USER 1000

# Start operator
ENTRYPOINT ["/usr/local/bin/kopf", "run", "-m", "dask_kubernetes.operator.controller"]
CMD ["--liveness=http://0.0.0.0:8080/healthz", "--verbose", "--all-namespaces"]
