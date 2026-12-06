# Deploying on Kubernetes

Plain Kubernetes manifests; no operator or CRDs are needed for the exporter itself. The
ServiceMonitor is optional and needs the Prometheus Operator. Run every command below from
the repository root, in the namespace you choose (`NAMESPACE`).

| File | What it is |
|---|---|
| `serviceaccount.yaml` | Identity for the pod; no Kubernetes API token mounted |
| `configmap.yaml` | Non-secret settings (`CLUSTER_NAME`, Kafka address, TLS file paths, ...) |
| `deployment.yaml` | One exporter instance: non-root, read-only root filesystem, probes, resources |
| `service.yaml` | In-cluster address for scraping and probing |
| `servicemonitor.yaml` | Optional: Prometheus Operator scrape over mTLS |
| `prometheusrule.yaml` | Optional: the alert rules of `deploy/prometheus/rules.yml` for the Prometheus Operator |

You need `kubectl`, Docker, `make`, `git` and `openssl` (see "Requirements" in the top-level README).

## 1. Build and push the image

The exporter is not published to a public registry: build it and push it to one your cluster
can pull from.

```bash
make image                                # this machine's CPU architecture
make image IMAGE_PLATFORM=linux/amd64     # e.g. from an Apple Silicon Mac for amd64 nodes
make scan IMAGE_PLATFORM=linux/amd64      # optional CVE check; rebuilds :dev, so pass the same platform
docker tag kafka-lag-age-exporter:dev REGISTRY/kafka-lag-age-exporter:2.0.0
docker push REGISTRY/kafka-lag-age-exporter:2.0.0     # prints the digest (sha256:...)
```

In `deploy/k8s/deployment.yaml`, set `image: REGISTRY/kafka-lag-age-exporter@sha256:<digest>`.
Pinning the digest keeps what you tested and what runs identical. For a local kind cluster,
`kind load docker-image kafka-lag-age-exporter:dev` with `image: kafka-lag-age-exporter:dev`
works instead.

## 2. Certificates for `/metrics` (mTLS)

- **Server certificate** for the exporter, with DNS SAN `kafka-lag-age-exporter`: the name the
  ServiceMonitor verifies, because Prometheus connects to pod IPs, which a certificate cannot
  list. Add `kafka-lag-age-exporter.NAMESPACE.svc` if anything scrapes through the Service name.
- **Client certificate** for Prometheus, signed by a CA the exporter trusts (its `ca.crt`).

Use your organisation's PKI in production. For a test setup, one private CA can sign both:

```bash
openssl req -x509 -newkey rsa:2048 -nodes -days 365 -subj "/CN=exporter-test-ca" \
  -addext "basicConstraints=critical,CA:TRUE" -addext "keyUsage=critical,keyCertSign,cRLSign" \
  -keyout ca.key -out ca.crt
openssl req -newkey rsa:2048 -nodes -subj "/CN=kafka-lag-age-exporter" -keyout server.key -out server.csr
openssl x509 -req -in server.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -out server.crt \
  -extfile <(printf "subjectAltName=DNS:kafka-lag-age-exporter,DNS:kafka-lag-age-exporter.NAMESPACE.svc\nextendedKeyUsage=serverAuth\nauthorityKeyIdentifier=keyid,issuer\n")
openssl req -newkey rsa:2048 -nodes -subj "/CN=prometheus" -keyout client.key -out client.csr
openssl x509 -req -in client.csr -CA ca.crt -CAkey ca.key -CAcreateserial -days 365 -out client.crt \
  -extfile <(printf "extendedKeyUsage=clientAuth\nauthorityKeyIdentifier=keyid,issuer\n")
```

## 3. Secrets

```bash
# The exporter's server certificate, and the CA that signs Prometheus's client certificate
kubectl -n NAMESPACE create secret generic kafka-lag-age-exporter-metrics-tls \
  --from-file=tls.crt=server.crt --from-file=tls.key=server.key --from-file=ca.crt=ca.crt
# For the ServiceMonitor (in the ServiceMonitor's namespace): Prometheus's client
# certificate, and the CA that signed the exporter's server certificate
kubectl -n NAMESPACE create secret generic kafka-lag-age-exporter-prometheus-client-tls \
  --from-file=tls.crt=client.crt --from-file=tls.key=client.key
kubectl -n NAMESPACE create secret generic kafka-lag-age-exporter-metrics-ca --from-file=ca.crt=ca.crt
```

Only if your Kafka needs them (the Deployment marks both optional):

```bash
# Kafka TLS files, referenced from configmap.yaml (KAFKA_SSL_*_LOCATION)
kubectl -n NAMESPACE create secret generic kafka-lag-age-exporter-kafka-tls \
  --from-file=ca.crt=kafka-ca.crt [--from-file=tls.crt=... --from-file=tls.key=...]
# SASL username and password as KAFKA_* variables, from a file readable only by you (mode 0600)
# holding the lines KAFKA_SASL_USERNAME=... and KAFKA_SASL_PASSWORD=...
kubectl -n NAMESPACE create secret generic kafka-lag-age-exporter-kafka-secret \
  --from-env-file=kafka-sasl.env
```

The exporter's Kafka principal needs the ACLs in the top-level README ("Before you deploy").

## 4. Configure and apply

Edit `deploy/k8s/configmap.yaml` (at least `CLUSTER_NAME` and `KAFKA_BOOTSTRAP_SERVERS`), then:

```bash
kubectl -n NAMESPACE apply -f deploy/k8s/serviceaccount.yaml -f deploy/k8s/configmap.yaml \
  -f deploy/k8s/deployment.yaml -f deploy/k8s/service.yaml
kubectl -n NAMESPACE apply -f deploy/k8s/servicemonitor.yaml   # only with the Prometheus Operator
kubectl -n NAMESPACE apply -f deploy/k8s/prometheusrule.yaml   # only with the Prometheus Operator
kubectl -n NAMESPACE rollout status deploy/kafka-lag-age-exporter
kubectl -n NAMESPACE get pods -l app.kubernetes.io/name=kafka-lag-age-exporter   # READY 1/1
```

The pod turns Ready once it has replayed `__consumer_offsets` (seconds at the tested limits).
A slow replay only delays readiness: nothing restarts the pod for it, because the liveness
probe does not depend on Kafka.

## Notes

- Both listeners bind the pod IP, so `kubectl port-forward` cannot reach them; check from
  inside the cluster, or look at the Prometheus target.
- Keep `enableServiceLinks: false` in your own manifests or charts: otherwise a Service named
  `kafka` injects `KAFKA_*` variables, which the exporter would pass to librdkafka.
- Memory: the Deployment requests 512Mi with a 768Mi limit, sized from the tested limits
  (README "Scaling and tuning"); raise them for larger instances.
- Sharding (README "Scaling and tuning"): per shard, copy `deployment.yaml` and `configmap.yaml` with a new
  name, and add a distinct `app.kubernetes.io/instance: <shard>` label to the Deployment's
  selector and pod template (selectors of two Deployments must not overlap). One Service and
  ServiceMonitor, selecting on `app.kubernetes.io/name`, can cover all shards. Never raise
  `replicas`: two copies of one instance would publish the same series.
