-- An empty database as the platform makes it (infra/compose/tools/provision.py), for the sample service of the npm tests.
SET client_min_messages = warning;
DROP DATABASE IF EXISTS sample_db WITH (FORCE);
DROP ROLE IF EXISTS sample_migrate, sample_app;
CREATE ROLE sample_migrate LOGIN PASSWORD :'password';
CREATE ROLE sample_app LOGIN PASSWORD :'password';
CREATE DATABASE sample_db OWNER sample_migrate;
\connect sample_db
SET ROLE sample_migrate;
-- Every accepted write, in order.
CREATE TABLE item (seq bigint GENERATED ALWAYS AS IDENTITY, key text NOT NULL, version int NOT NULL CHECK (version < 1000));
GRANT SELECT, INSERT ON item TO sample_app;
