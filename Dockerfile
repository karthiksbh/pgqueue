# The worker image for the Kubernetes lab (k8s/); ./pgqueue-k8s builds it.
#   docker build -t pgqueue:dev .

# Build stage: uv installs the locked dependencies into /opt/venv.
FROM python:3.13-slim AS build
COPY --from=ghcr.io/astral-sh/uv:0.13.6 /uv /bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv
WORKDIR /app
# Dependencies first, so code changes don't reinstall them.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --extra binary --no-install-project
COPY README.md manage.py ./
COPY pgqueue pgqueue
COPY example example
RUN uv sync --frozen --no-dev --extra binary

# Runtime stage: the venv and the code, without uv or build caches.
FROM python:3.13-slim
ENV PATH=/opt/venv/bin:$PATH PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1
WORKDIR /app
COPY --from=build /opt/venv /opt/venv
COPY --from=build /app /app

# The worker runs as PID 1: it handles SIGTERM itself and starts no child
# processes, so there are no zombies to reap and no init process is needed.
USER 10001
CMD ["python", "manage.py", "pgqueue_worker"]
