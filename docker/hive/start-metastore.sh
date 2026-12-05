#!/usr/bin/env bash
set -euo pipefail

export HIVE_CONF_DIR=/opt/hive/conf
export HADOOP_CONF_DIR=/opt/hive/conf
export HADOOP_CLASSPATH="/opt/hive/lib/*:${HADOOP_CLASSPATH:-}"

# Initialize a fresh database or upgrade existing metadata without deleting it.
# Back up the database before the first start with a newer Hive version.
/opt/hive/bin/schematool -dbType postgres -initOrUpgradeSchema
/opt/hive/bin/schematool -dbType postgres -validate
exec /opt/hive/bin/start-metastore -p 9083
