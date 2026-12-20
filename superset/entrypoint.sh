#!/bin/bash
# entrypoint.sh - prepares Superset (first start) and then runs the web server
set -e

if [ -z "${SUPERSET_SECRET_KEY:-}" ]; then
  secret_file=/app/superset_home/.local_secret_key
  if [ ! -s "$secret_file" ]; then
    umask 077
    python -c "import secrets; print(secrets.token_urlsafe(48))" > "$secret_file.tmp"
    mv "$secret_file.tmp" "$secret_file"
  fi
  export SUPERSET_SECRET_KEY
  SUPERSET_SECRET_KEY=$(cat "$secret_file")
fi

superset db upgrade            # create Superset's own small SQLite database
superset fab create-admin \
  --username "$SUPERSET_ADMIN_USER" --firstname Admin --lastname User \
  --email admin@example.com --password "$SUPERSET_ADMIN_PASSWORD" || true   # ok if it already exists
superset init                  # create roles and permissions

# Start the web server directly with gunicorn (does not depend on helper scripts of the image)
exec gunicorn --bind 0.0.0.0:8088 --workers 2 --worker-class gthread --threads 4 \
  --timeout 120 --limit-request-line 0 --limit-request-field_size 0 \
  "superset.app:create_app()"