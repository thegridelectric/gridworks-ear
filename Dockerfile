# syntax=docker/dockerfile:1
#
# The ear as one image. CI publishes it as
# ghcr.io/thegridelectric/gear:<YYYYMMDD>__<short sha> (image.yml); a local
# build takes the same tag with a __dirty suffix (README "The image").
#
# The image holds the gear package with its locked dependencies and runs
# `ear listen`. Every setting is an EAR_ environment variable
# (service/template.env lists them) and the store credential is
# AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY; no .env and no credentials
# file is baked in.
#
# The ear's only state is its retry cache (puts that failed, drained when
# the store is back) and its logs. Both live under /data, the XDG data
# and state homes of the container: mount a volume there so a failed put
# survives a restart.
#
#     docker run --env-file ear.env -v ear-data:/data <image>

FROM python:3.12-slim-bookworm AS build
COPY --from=ghcr.io/astral-sh/uv:0.12.23 /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PYTHON_DOWNLOADS=never
WORKDIR /app
COPY pyproject.toml uv.lock README.md ./
COPY src/ src/
RUN uv sync --locked --no-dev --no-editable && rm -rf /root/.cache/uv

FROM python:3.12-slim-bookworm
WORKDIR /app
COPY --from=build /app/.venv /app/.venv
RUN groupadd --gid 1000 ear \
    && useradd --uid 1000 --gid 1000 --create-home ear \
    && mkdir -p /data && chown ear:ear /data
USER ear
ENV PATH="/app/.venv/bin:$PATH" \
    XDG_DATA_HOME=/data/share \
    XDG_STATE_HOME=/data/state
VOLUME ["/data"]
ENTRYPOINT ["ear"]
CMD ["listen"]
