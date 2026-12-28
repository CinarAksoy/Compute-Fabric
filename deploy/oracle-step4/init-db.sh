#!/bin/sh
set -eu
password=$(cat /run/secrets/app-password)
psql -v ON_ERROR_STOP=1 --username postgres --dbname postgres --set=app_password="$password" <<'SQL'
CREATE ROLE fabric LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE PASSWORD :'app_password';
CREATE DATABASE fabric OWNER fabric;
REVOKE CONNECT ON DATABASE fabric FROM PUBLIC;
SQL
