#!/bin/sh

set -eu

rabbitmqadmin \
    --host rabbitmq \
    --username "$(cat /run/secrets/rabbitmq_user)" \
    --password "$(cat /run/secrets/rabbitmq_password)" \
    definitions import --file /definitions.json