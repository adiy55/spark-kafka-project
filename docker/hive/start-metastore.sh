#!/usr/bin/env bash
set -euo pipefail

export HIVE_CONF_DIR=/opt/hive/conf
export HADOOP_CONF_DIR=/opt/hive/conf
export HADOOP_CLASSPATH="/opt/hive/lib/*:${HADOOP_CLASSPATH:-}"

# Initialize a new PostgreSQL database; retain its schema across restarts.
# A broken existing schema still causes startup to fail rather than being reset.
if ! /opt/hive/bin/schematool -dbType postgres -info; then
    /opt/hive/bin/schematool -dbType postgres -initSchema
fi
/opt/hive/bin/schematool -dbType postgres -validate
exec /opt/hive/bin/hive --service metastore -p 9083
