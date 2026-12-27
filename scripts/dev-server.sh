#!/usr/bin/env bash
# Local Temporal dev server with the search attributes this demo uses.
# UI: http://localhost:8233
set -euo pipefail
TEMPORAL="${TEMPORAL_CLI:-temporal}"
exec "$TEMPORAL" server start-dev \
  --db-filename "${TEMPORAL_DB:-.temporal-dev.db}" \
  --search-attribute EnvId=Keyword \
  --search-attribute Team=Keyword \
  --search-attribute ProvisionStage=Keyword \
  --log-level warn
