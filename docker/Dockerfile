# AWS Lambda image for `datasight ask`. See docs/lambda.md.
#
# Build from a wheel in dist/ (uv build):
#   docker build -f docker/Dockerfile --build-arg VERSION=0.12.0 -t datasight-lambda .

# AWS's Python base image includes the Lambda runtime client and boto3.
FROM public.ecr.aws/lambda/python:3.13

ARG VERSION
RUN test -n "$VERSION" || (echo "VERSION build arg is required" >&2 && exit 1)

LABEL org.opencontainers.image.title="datasight" \
      org.opencontainers.image.description="datasight ask as an AWS Lambda function" \
      org.opencontainers.image.source="https://github.com/dsgrid/datasight" \
      org.opencontainers.image.version="${VERSION}" \
      org.opencontainers.image.licenses="BSD-3-Clause"

# The wheel comes from the release job, so the image matches the PyPI release.
COPY dist/datasight-${VERSION}-py3-none-any.whl /tmp/
RUN pip install --no-cache-dir /tmp/datasight-${VERSION}-py3-none-any.whl \
 && rm /tmp/datasight-*.whl

# Lambda's filesystem is read-only except /tmp, so DuckDB extensions are
# installed into the image rather than downloaded on first use.
ENV DUCKDB_EXTENSION_DIRECTORY=/opt/duckdb/extensions
RUN python -c "import duckdb; c = duckdb.connect(config={'extension_directory': '/opt/duckdb/extensions'}); [c.install_extension(e) for e in ('httpfs', 'aws', 'spatial')]"

# HOME=/tmp: anything that writes under ~ lands somewhere writable.
ENV DATASIGHT_VERSION=${VERSION} \
    HOME=/tmp

COPY docker/lambda_handler.py ${LAMBDA_TASK_ROOT}/
CMD ["lambda_handler.handler"]
