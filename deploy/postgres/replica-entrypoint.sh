#!/bin/bash
# Copies the primary on the first start, then follows it as a read-only replica.
set -e
volume=/var/lib/postgresql/data
export PGDATA=$volume/pgdata
if [ ! -d "$PGDATA" ]; then
	chown postgres:postgres "$volume"
	# into another folder first, so a copy that was cut off is never mistaken for a database
	until rm -rf "$volume/new" && PGPASSWORD=$REPLICATION_PASSWORD gosu postgres \
		pg_basebackup -h "$PRIMARY_HOST" -U replicator -D "$volume/new" -R -X stream -c fast; do
		echo "can't copy the primary yet, trying again (for an old database, run: make replica-init)"
		sleep 3
	done
	mv "$volume/new" "$PGDATA"
fi
# sees standby.signal, which pg_basebackup -R wrote, and follows the primary
exec docker-entrypoint.sh postgres
