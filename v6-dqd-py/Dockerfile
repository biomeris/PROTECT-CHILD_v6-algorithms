# vantage6's OHDSI algorithm base, pinned to the same digest as the cohort
# builder: Python 3.13, vantage6-algorithm-tools 5, R 4.2, Java 17, SqlRender,
# DatabaseConnector and python-ohdsi, which ships the PostgreSQL JDBC jar.
FROM ghcr.io/vantage6/infrastructure/algorithm-ohdsi-base:5.0@sha256:fe179b32294aa37638d25c06d99c392ec8c09fcb3967a6800220d165d4b6ec76

# The PROTECT-CHILD DataQualityDashboard: DQD 2.8.6 with the custom rules, which
# can run on a cohort (ADR 0002). Pinned to a commit, so that every hospital
# runs the same checks. A GitHub token as the build secret gh_token is optional
# (the Makefile passes one when gh is logged in); BuildKit keeps it out of the image.
ARG DQD_REPO=rubensancor/PC_DataQualityDashboard
ARG DQD_COMMIT=8b8e4c5c4e7651ae1f1a10907e6662b34e21510a
RUN --mount=type=secret,id=gh_token \
    Rscript -e 'install.packages("plyr", repos = "https://cloud.r-project.org")' \
 && token="$(cat /run/secrets/gh_token 2>/dev/null || true)" \
 && curl -fsSL ${token:+-H "Authorization: Bearer $token"} \
      "https://api.github.com/repos/${DQD_REPO}/tarball/${DQD_COMMIT}" -o /tmp/dqd.tar.gz \
 && R CMD INSTALL /tmp/dqd.tar.gz \
 && rm /tmp/dqd.tar.gz

COPY . /app
RUN pip install "/app[r]"

# Fail the build, not a node, when the R side cannot load.
RUN python -c "from pc_dqd.dqd import RDqd; RDqd(); print('DQD import OK')"

ENV PKG_NAME=pc_dqd

# Leave with os._exit(0), skipping the R and JVM teardown: on vantage6 nodes the
# process now and then dies at exit with a SIGSEGV in libR.so after the output
# is written, and the node then drops that output. On error wrap_algorithm
# calls sys.exit(1), which still exits non-zero.
CMD ["python", "-c", "import os, sys; from vantage6.algorithm.tools.wrap import wrap_algorithm; wrap_algorithm(); sys.stdout.flush(); sys.stderr.flush(); os._exit(0)"]
