FROM python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254 AS dependencies
WORKDIR /build
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential pkg-config libcairo2-dev libgirepository1.0-dev \
    && rm -rf /var/lib/apt/lists/*
RUN python -m venv /opt/venv && /opt/venv/bin/python -m pip install --no-cache-dir \
    'pip==25.1.1' 'setuptools==69.5.1' 'wheel==0.43.0' 'packaging==24.2'
ENV PATH="/opt/venv/bin:${PATH}"
# Resolve the runtime graph from the same version and archive pins as the bot.
# PyGObject's build needs pycairo headers already installed in this environment.
COPY pyproject.toml poetry.lock deploy/requirements.py ./
RUN python requirements.py \
    && python -m pip install --no-cache-dir --require-hashes --no-build-isolation -r cairo.txt \
    && python -m pip install --no-cache-dir --require-hashes --no-build-isolation -r runtime.txt \
    && python -m pip check

FROM python:3.11-slim-bookworm@sha256:239247b4474bd06f64928957080b8b3f0e6b889288c1d1c9cbe77ad489628254
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends \
    ca-certificates ffmpeg fontconfig fonts-dejavu-core fonts-noto-cjk \
    gir1.2-pango-1.0 libcairo2 libgirepository-1.0-1 libpangocairo-1.0-0 \
    && rm -rf /var/lib/apt/lists/* \
    && groupadd --gid 1000 tle && useradd --uid 1000 --gid 1000 --no-create-home tle \
    && install -d -m 700 -o tle -g tle data logs extra/pillboard_exports
ENV PATH="/opt/venv/bin:${PATH}" PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1 \
    MPLBACKEND=Agg MPLCONFIGDIR=/tmp/matplotlib XDG_CACHE_HOME=/tmp/cache \
    TLE_RELEASE_FILE=/app/release.json
COPY --from=dependencies /opt/venv /opt/venv
COPY extra/fonts.conf extra/fonts-color.conf extra/
COPY deploy/smoke.py deploy/
COPY tle/ tle/
COPY release.json ./
# Extraction and metadata generation may run under the supervisor's umask 077.
# Keep the application root-owned while allowing the bot to read its code.
RUN chmod -R a+rX tle deploy extra/*.conf release.json
ARG TLE_REVISION
LABEL org.opencontainers.image.revision="${TLE_REVISION}"
USER 1000:1000
CMD ["python", "-m", "tle"]
