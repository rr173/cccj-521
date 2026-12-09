#!/bin/sh
set -e
case "$ROLE" in
  worker)   exec python -m app.worker ;;
  producer) exec python -m app.producer ;;
  api)      exec python -m app.api ;;
  *) echo "unknown ROLE=$ROLE" >&2; exit 2 ;;
esac
