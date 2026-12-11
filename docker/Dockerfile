# datasight web server for hosted, multi-user deployments.
# See docs/use/how-to/host-on-aws.md.
#
# Build from a wheel in dist/ (uv build):
#   docker build -f docker/Dockerfile --build-arg VERSION=0.12.0 -t datasight .

FROM python:3.13-slim

ARG VERSION
RUN test -n "$VERSION" || (echo "VERSION build arg is required" >&2 && exit 1)

LABEL org.opencontainers.image.title="datasight" \
      org.opencontainers.image.description="datasight web server" \
      org.opencontainers.image.source="https://github.com/dsgrid/datasight" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="BSD-3-Clause"

# The wheel comes from the release job, so the image matches the PyPI release.
COPY dist/datasight-${VERSION}-py3-none-any.whl /tmp/
RUN pip install --no-cache-dir "/tmp/datasight-${VERSION}-py3-none-any.whl[hosted]" \
 && rm /tmp/datasight-*.whl

# Hosted mode locks DuckDB's configuration, after which no extension can be
# installed, so they are installed into the image.
ENV DUCKDB_EXTENSION_DIRECTORY=/opt/duckdb/extensions
RUN python -c "import duckdb; c = duckdb.connect(config={'extension_directory': '/opt/duckdb/extensions'}); [c.install_extension(e) for e in ('httpfs', 'aws', 'spatial')]"

RUN useradd --create-home --uid 1000 datasight
USER datasight
WORKDIR /home/datasight

ENV DATASIGHT_VERSION=${VERSION} \
    DATASIGHT_HOSTED=1

EXPOSE 8084
# One process: the turn limits are kept in memory.
CMD ["datasight", "run", "--host", "0.0.0.0", "--port", "8084"]
