# Prometheus and Grafana

This folder contains a docker-compose file that will start a Prometheus and Grafana instance.
It is useful for testing Semaphore with Prometheus and Grafana.

Prometheus scrapes `/metrics` on port 1032 of the host, so the relay needs an `ops` listener there
(`semaphore --config bootstrap.yaml --ops-listen :1032`): the metrics are not served by the main listener.

To start the containers, run:

```bash
docker-compose up -d
```

It will launch Prometheus on port 9090 and Grafana on port 3000.
You can access Grafana at http://localhost:3000 as `admin`, with the password you export as `GRAFANA_ADMIN_PASSWORD` before `docker-compose up`.

To stop the containers, run:

```bash
docker-compose down
```
