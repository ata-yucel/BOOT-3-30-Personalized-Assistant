FROM kong:3.9.4-ubuntu

USER root

RUN apt-get update && \
    apt-get install -y --no-install-recommends logrotate && \
    rm -rf /var/lib/apt/lists/*

RUN mkdir -p /logs && chown kong:0 /logs && chmod 750 /logs

COPY logrotate.conf /etc/kong-logrotate.conf

USER kong