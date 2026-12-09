#!/bin/sh
set -eu

# Run where rabbitmqctl is available, with operator access to the broker node.
# Create an untagged broker user separately before applying permissions.
if [ "$#" -ne 3 ]; then
    printf '%s\n' 'Usage: tenant-broker-permissions.sh VHOST USER TENANT_ID' >&2
    exit 2
fi
case "$3" in
    ''|system|*[!ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789_-]*)
        printf '%s\n' 'Invalid execution tenant ID' >&2
        exit 2 ;;
esac
if [ "${#3}" -gt 128 ]; then
    printf '%s\n' 'Invalid execution tenant ID' >&2
    exit 2
fi

ready="workflow\\.v1\\.ready\\.$3\\.[A-Za-z0-9_-]{1,100}"
dlx="workflow\\.v1\\.dlx\\.$3"
quarantine="workflow\\.v1\\.quarantine\\.$3"
exec rabbitmqctl set_permissions -p "$1" "$2" "^($ready|$dlx|$quarantine)$" "^($dlx|$quarantine)$" "^($ready|$dlx)$"
