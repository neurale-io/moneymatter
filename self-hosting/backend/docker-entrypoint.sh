#!/bin/sh
set -e

echo "Starting entrypoint script"

# Guard against the .env.example placeholder values being left
# unchanged. A self-hoster who copies the example file and forgets to fill
# in secrets would otherwise get a stack that boots with a known dummy key.
for var in APPLICATION_JWT_SECRET APP_SESSION_ID_SECRET BETTER_AUTH_SECRET APPLICATION_DB_PASSWORD; do
    eval "value=\"\$$var\""
    case "$value" in
        __REPLACE_ME__*)
            echo "ERROR: $var is still set to the placeholder '__REPLACE_ME__'."
            echo "Generate a real value (openssl rand -base64 32) and update your .env file."
            exit 1
            ;;
    esac
done

# Wait for Postgres to accept connections before migrating. On a scale-to-zero
# host the database may be asleep: the first connect wakes it but is refused
# while it boots, and a failed migrate would crash the container. Only
# reachability is retried here; the migration itself still runs exactly once.
echo "Waiting for Postgres at ${APPLICATION_DB_HOST}:${APPLICATION_DB_PORT:-5432}..."
if ! node -e '
const net = require("net");
const host = process.env.APPLICATION_DB_HOST;
const port = Number(process.env.APPLICATION_DB_PORT || 5432);
const deadline = Date.now() + 60000;
const attempt = () => {
  const socket = net.connect({ host, port });
  socket.once("connect", () => { socket.end(); process.exit(0); });
  socket.once("error", () => {
    socket.destroy();
    if (Date.now() > deadline) process.exit(1);
    setTimeout(attempt, 1000);
  });
};
attempt();
'; then
    echo "Postgres not reachable after 60s. Exiting..."
    exit 1
fi

# Run migrations
echo "Running migrations..."
if npm run migrate; then
    echo "Migrations completed successfully"
else
    echo "Migration failed. Exiting..."
    exit 1
fi

# If we get here, migrations were successful
echo "Starting the application..."
exec "$@"
