ARG PYTHON_VERSION=3.11
# Google Cloud SDK pinned for stability, look for breaking changes when upgrading https://docs.cloud.google.com/sdk/docs/release-notes
ARG GOOGLE_CLOUD_SDK_VERSION=552.0.0

# --platform=linux/amd64 added to prevent pulling ARM images when run on Apple Silicon
FROM --platform=linux/amd64 python:${PYTHON_VERSION}-slim-bookworm AS base
WORKDIR /app

# build typed-ast in separate stage because it requires gcc and libc-dev
FROM base AS python-deps
RUN apt-get update -qqy && apt-get install -qqy gcc libc-dev
COPY requirements.txt requirements-private.txt* ./
# use --no-deps to work around https://github.com/pypa/pip/issues/9644
RUN pip install --no-deps -r requirements.txt && \
    if [ -f requirements-private.txt ]; then pip install --no-deps -r requirements-private.txt; fi

FROM google/cloud-sdk:${GOOGLE_CLOUD_SDK_VERSION}-alpine AS google-cloud-sdk

# GitHub CLI apt repo (https://github.com/cli/cli/blob/trunk/docs/install_linux.md)
FROM base AS gh-apt-repo
RUN apt-get update -qqy && apt-get install -qqy curl \
  && mkdir -p -m 755 /etc/apt/keyrings \
  && curl -fsSL -o /etc/apt/keyrings/githubcli-archive-keyring.gpg https://cli.github.com/packages/githubcli-archive-keyring.gpg \
  && chmod go+r /etc/apt/keyrings/githubcli-archive-keyring.gpg \
  && echo "deb [arch=$(dpkg --print-architecture) signed-by=/etc/apt/keyrings/githubcli-archive-keyring.gpg] https://cli.github.com/packages stable main" \
    > /etc/apt/sources.list.d/github-cli.list

FROM base
COPY --from=gh-apt-repo /etc/apt/keyrings/githubcli-archive-keyring.gpg /etc/apt/keyrings/
COPY --from=gh-apt-repo /etc/apt/sources.list.d/github-cli.list /etc/apt/sources.list.d/
# add bash for entrypoint; libatomic1 is required by the node binary bundled with playwright;
# gh is for open-deletion-prs, unpinned so it gets fixes
RUN mkdir -p /usr/share/man/man1 && apt-get update -qqy && apt-get install -qqy bash git jq libatomic1 gh
COPY --from=google-cloud-sdk /google-cloud-sdk /google-cloud-sdk
ENV PATH=/google-cloud-sdk/bin:$PATH
COPY --from=python-deps /usr/local /usr/local
COPY .bigqueryrc /root/
COPY . .
RUN pip install . \
  && python -m playwright install --with-deps firefox  # some jobs require a browser to be installed
ENTRYPOINT ["/app/script/entrypoint"]
