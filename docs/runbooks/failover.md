# Runbook: the Postgres primary is down

`postgres` is the primary, `postgres-replica` a read-only copy that is usually less than a second behind.
Until step 4 is done, the API can't log anybody in or change jobs, and no runs start. Nothing scheduled is lost:
each job's `missed_policy` decides what happens to the runs that were missed.

In the drill of 2026-12-30 steps 1 to 4 took 87 seconds, and no run was lost.

Changes from the last moment before the crash may be missing on the replica.

## 1. Make sure the primary is really down

```bash
docker compose ps -a postgres postgres-replica
docker compose exec postgres pg_isready -h 127.0.0.1 -U epochly
docker compose logs --tail 20 postgres
```

If it only restarted, wait a minute: the services reconnect by themselves. Stop here.

## 2. Keep the old primary off

If it came back later and something wrote to it, there would be two different databases.

```bash
docker compose stop postgres
```

From now until the end of "Going back", **don't run `make up` or a plain `docker compose up`**: both would start it again.

## 3. Promote the replica

```bash
docker compose exec postgres-replica psql -U epochly -d epochly -c 'select pg_promote();'
docker compose exec postgres-replica psql -U epochly -d epochly -c 'select pg_is_in_recovery();'
```

The second command must answer `f`: it accepts changes now.

## 4. Point the services at it

Add this line to `.env`:

```
DB_HOST=postgres-replica
```

Then restart only our own services. `--no-deps` keeps the old primary off.

```bash
docker compose up -d --no-deps api1 api2 api3 scheduler worker target
```

## 5. Check

```bash
curl -s http://localhost:8080/readyz
docker compose logs --since 1m scheduler worker | grep ERROR
docker compose exec postgres-replica psql -U epochly -d epochly \
  -c "select status, count(*), max(created_at) from runs where created_at > now() - interval '5 minutes' group by 1;"
```

`readyz` says `ok`, there are no new errors, and new runs keep appearing. The emergency is over, but there is no
second copy of the data now, so do the rest soon.

## Going back to a primary and a replica

This needs a few minutes without the API (2 in the drill of 2026-12-30), so pick a quiet moment.

1. Stop everything that writes, and save a backup outside Docker and outside this
   folder, because it contains secrets. Check that the file isn't empty.

   ```bash
   docker compose stop api1 api2 api3 scheduler worker target
   docker compose exec -T postgres-replica pg_dump -U epochly -Fc epochly > ~/epochly-backup.dump
   ls -lh ~/epochly-backup.dump
   ```

2. Replace the old primary's data with a copy of the current database. **This deletes the old primary's data**,
   including changes that never reached the replica.

   ```bash
   docker compose run --rm --no-deps -T --entrypoint bash postgres -c '
     find "$PGDATA" -mindepth 1 -delete &&
     PGPASSWORD=$REPLICATION_PASSWORD gosu postgres pg_basebackup -h postgres-replica -U replicator -D "$PGDATA" -X stream -c fast'
   docker compose up -d --wait postgres
   docker compose exec postgres psql -U epochly -d epochly -c 'select pg_is_in_recovery(), (select count(*) from jobs) as jobs;'
   ```

   It must answer `f` and the right number of jobs.

3. Make the other one a replica again. Its data is deleted and copied from the new primary.

   ```bash
   docker compose rm -sf postgres-replica
   docker volume rm "$(docker volume ls -q -f label=com.docker.compose.project="$(docker compose config --format json | jq -r .name)" -f name=replicadata)"
   ```

4. Remove the `DB_HOST` line from `.env` and start everything.

   ```bash
   make up
   docker compose exec postgres psql -U epochly -d epochly -c 'select client_addr, state, replay_lag from pg_stat_replication;'
   ```

   One line with `streaming` means the replica follows again.

## If the replica doesn't follow

- `no pg_hba.conf entry` or `role "replicator" does not exist`: run `make replica-init`.
- `requested WAL segment ... has already been removed`: the replica was off for too long. Do step 3 above, then `make up`.

## A replica is not a backup

A wrong `DELETE` reaches the replica within a second. Make backups too, as in step 1 of "Going back".
