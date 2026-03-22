-- 03-debezium-publication.sql
-- Pre-create logical replication publication for Debezium
-- Runs as superuser (postgres) during docker-entrypoint-initdb.d processing
-- Required because debezium user is not superuser and cannot auto-create publications
\connect streamcinema

CREATE PUBLICATION debezium_publication FOR TABLE users, subscriptions, payments;
