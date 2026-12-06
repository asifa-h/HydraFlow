#!/bin/sh
set -eu
mc alias set hydra http://minio:9000 hydra-admin "$ADMIN_PASSWORD" >/dev/null
mc mb --ignore-existing hydra/hydraflow
mc admin policy create hydra hydra-bucket /hydraflow/bucket-policy.json
mc admin user add hydra hydra-store "$STORE_SECRET" >/dev/null
mc admin policy attach hydra hydra-bucket --user hydra-store
