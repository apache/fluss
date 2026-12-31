---
title: "Deploying with Helm Charts"
sidebar_position: 5
---

# Deploying with Helm Charts

This page provides instructions for deploying a Fluss cluster on Kubernetes using Helm charts. The chart creates a distributed streaming storage system with CoordinatorServer and TabletServer components.

## Prerequisites

Before installing the Fluss Helm chart, ensure you have:

- Kubernetes
- Helm
- **For Local Development**: Minikube and Docker (see [Local Development with Minikube](#running-fluss-locally-with-minikube))

:::note
A Fluss cluster deployment requires a running ZooKeeper ensemble. To provide flexibility in deployment and enable reuse of existing infrastructure,
the Fluss Helm chart does not include a bundled ZooKeeper cluster. If you don’t already have a ZooKeeper running,
the installation documentation provides instructions for deploying one using Bitnami’s Helm chart.
:::

## Supported Versions

| Component | Minimum Version | Recommended Version |
|-----------|----------------|-------------------|
| [Kubernetes](https://kubernetes.io) | v1.19+ | v1.25+ |
| [Helm](https://helm.sh) | v3.8.0+ | v3.18.6+ |
| [ZooKeeper](https://zookeeper.apache.org) | v3.6+ | v3.8+ |
| [Apache Fluss](https://fluss.apache.org/docs/) (Container Image) | $FLUSS_VERSION$ | $FLUSS_VERSION$ |
| [Minikube](https://minikube.sigs.k8s.io) (Local Development) | v1.25+ | v1.32+ |
| [Docker](https://docs.docker.com/) (Local Development) | v20.10+ | v24.0+ |

## Installation

### Running Fluss locally with Minikube

For local testing and development, you can deploy Fluss on Minikube. This is ideal for development, testing and learning purposes.

#### Prerequisites

- Docker container runtime
- At least 4GB RAM available for Minikube
- At least 2 CPU cores available

#### Start Minikube

```bash
# Start Minikube with recommended settings for Fluss
minikube start

# Verify cluster is ready
kubectl cluster-info
```

#### Configure Docker Environment (Optional)

To build images directly in Minikube you need to configure the Docker CLI to use Minikube's internal Docker daemon:

```bash
# Configure shell to use Minikube's Docker daemon
eval $(minikube docker-env)
```

To build custom images please refer to [Custom Container Images](#custom-container-images).

### Installing the chart on a cluster

This installation process is generally working for a distributed Kubernetes cluster or a Minikube setup.

### Step 1: Deploy ZooKeeper (Optional if ZooKeeper is existing)

To start Zookeeper use Bitnami’s chart or your own deployment. If you have an existing Zookeeper cluster, you can skip this step. Example with Bitnami’s chart:

```bash
# Add Bitnami repository
helm repo add bitnami https://charts.bitnami.com/bitnami
helm repo update

# Deploy ZooKeeper
helm install zk bitnami/zookeeper
```
### Step 2: Deploy Fluss

#### Install from Helm repo

```bash
helm repo add fluss https://downloads.apache.org/fluss/helm-chart
helm repo update
helm install helm-repo/fluss
```

#### Install from Local Chart

```bash
helm install fluss ./helm
```

#### Install with Custom Values

You can customize the installation by providing your own `values.yaml` file or setting individual parameters via the `--set` flag. Using a custom values file:

```bash
helm install fluss ./helm -f my-values.yaml
```

Or for example to change the ZooKeeper address via the `--set` flag:

```bash
helm install fluss ./helm \
  --set configurationOverrides.zookeeper.address=<my-zk-cluster>:2181
```

### Cleanup

```bash
# Uninstall Fluss
helm uninstall fluss

# Uninstall ZooKeeper
helm uninstall zk

# Delete PVCs belonging to this release. Scope by instance: the
# app.kubernetes.io/name label is shared by every Fluss release in the
# namespace, and carries nameOverride when one is set.
kubectl delete pvc -l app.kubernetes.io/instance=fluss

# Stop Minikube
minikube stop

# Delete Minikube cluster
minikube delete
```

## Architecture Overview

The Fluss Helm chart deploys the following Kubernetes resources:

### Core Components
- **CoordinatorServer**: 1x StatefulSet with Headless Service for cluster coordination
- **TabletServer**: 3x StatefulSet with Headless Service for data storage and processing
- **ConfigMap**: Configuration management for `server.yaml` settings
- **Services**: Headless services providing stable pod DNS names, plus optional dedicated headless services when metrics are enabled

### Step 3: Verify Installation

```bash
# Check pod status
kubectl get pods -l app.kubernetes.io/name=fluss

# Check services
kubectl get svc -l app.kubernetes.io/name=fluss

# View logs
kubectl logs -l app.kubernetes.io/component=coordinator
kubectl logs -l app.kubernetes.io/component=tablet
```

## Configuration Parameters

The following table lists the configurable parameters of the Fluss chart, and their default values.

### Global Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `nameOverride` | Override the name of the chart | `""` |
| `fullnameOverride` | Override the full name of the resources | `""` |
| `uniqueResourceNames` | Give every resource a name unique to the release, and scope the ZooKeeper root path to the namespace and release, so that several Fluss clusters can share a namespace. See [Running several Fluss clusters in one namespace](#running-several-fluss-clusters-in-one-namespace). | `false` |

### Image Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `image.registry` | Container image registry | `""` |
| `image.repository` | Container image repository | `fluss` |
| `image.tag` | Container image tag | `$FLUSS_VERSION$` |
| `image.pullPolicy` | Container image pull policy | `IfNotPresent` |
| `image.pullSecrets` | Container image pull secrets | `[]` |

### Application Configuration

| Parameter | Description | Default |
|-----------|-------------|---------|
| `clusterDomain` | Kubernetes cluster domain used in chart-owned in-cluster advertised FQDNs | `cluster.local` |
| `listeners.internal.port` | Internal communication port | `9123` |
| `listeners.client.port` | Client port (in-cluster advertised address) | `9124` |
| `listeners.additional` | Extra listeners, keyed by listener name. See [Additional listeners](#additional-listeners) | `{}` |
| `listeners.additional.<NAME>.port` | Bind port of the listener (required; must differ from every other listener and metrics port) | |
| `listeners.additional.<NAME>.advertisedHost` | Advertised host (`hostname`/`IP` or `${NODE_IP}`). Setting a host, here or per component, makes the listener out-of-cluster, which requires `coordinator.numberOfReplicas: 1` | `""` |
| `listeners.additional.<NAME>.advertisedPort` | Advertised port of an out-of-cluster listener (defaults to its bind port) | `""` |
| `coordinator.listeners.additional.<NAME>.advertisedHost` | Coordinator advertised host (overrides the listener's host) | `""` |
| `coordinator.listeners.additional.<NAME>.advertisedPort` | Coordinator advertised port | `""` |
| `tablet.listeners.additional.<NAME>.advertisedHost` | Shared advertised host for every tablet (overrides the listener's host) | `""` |
| `tablet.listeners.additional.<NAME>.advertisedHosts` | Per-ordinal tablet hosts; length must equal `tablet.numberOfReplicas` | `[]` |
| `tablet.listeners.additional.<NAME>.advertisedPort` | Shared advertised port for every tablet | `""` |
| `tablet.listeners.additional.<NAME>.advertisedPorts` | Per-ordinal tablet ports; length must equal `tablet.numberOfReplicas` | `[]` |

### Security Configuration

| Parameter | Description | Default |
|-----------|-------------|---------|
| `security.client.sasl.mechanism` | Client listener SASL mechanism (`""`, `plain`) | `""` |
| `security.internal.sasl.mechanism` | Internal listener SASL mechanism (`""`, `plain`) | `""` |
| `security.additional.<NAME>.sasl.mechanism` | SASL mechanism of an additional listener (`""`, `plain`) | `""` |
| `security.client.sasl.plain.users` | Client listener username and password pairs for PLAIN | `[]` |
| `security.additional.<NAME>.sasl.plain.users` | Additional listener username and password pairs for PLAIN, same shape as `security.client.sasl.plain.users` | `[]` |
| `security.additional.<NAME>.protocol` | Protocol of an additional listener, written to `security.protocol.map` as-is, for example one supplied by an authentication plugin. Set either this, `sasl` or `mtls`. `SASL` and `mTLS` are rejected: use `sasl` or `mtls` | `PLAINTEXT` |
| `security.internal.sasl.plain.username` | Internal listener PLAIN username | `""` |
| `security.internal.sasl.plain.password` | Internal listener PLAIN password | `""` |
| `security.internal.sasl.plain.existingSecret` | Reference to a pre-existing Secret for internal SASL credentials | `{}` |
| `security.tls.listeners` | Listeners that use TLS, by name: `INTERNAL`, `CLIENT`, or a name from `listeners.additional`. Empty means no TLS. Written to `security.ssl.enabled.listeners`. See [Enabling Secure Connection](#enabling-secure-connection) | `[]` |
| `security.tls.existingSecret.name` | Secret with the certificate, key and CA files, for example one that cert-manager creates. Required when `security.tls.listeners` is not empty | `""` |
| `security.tls.existingSecret.certificateKey` | Key of the server certificate in the Secret | `tls.crt` |
| `security.tls.existingSecret.keyKey` | Key of the private key in the Secret, an unencrypted PKCS#8 key (`BEGIN PRIVATE KEY`) | `tls.key` |
| `security.tls.existingSecret.caKey` | Key of the CA certificates in the Secret. Empty, without `truststoreKey`, means the JVM default trust store, which rules out mTLS | `ca.crt` |
| `security.tls.existingSecret.keystoreKey` | Key of a keystore with the server certificate and key, instead of `certificateKey` and `keyKey` | `""` |
| `security.tls.existingSecret.truststoreKey` | Key of a truststore with the CA certificates, instead of `caKey` | `""` |
| `security.tls.existingSecret.storeType` | Type of the keystore and the truststore: `JKS` or `PKCS12` | `PKCS12` |
| `security.tls.existingSecret.keystorePassword` | Secret `name` and `key` of the keystore password, also used for the private key. Required with `keystoreKey`. `name` defaults to `security.tls.existingSecret.name` | `{}` |
| `security.tls.existingSecret.truststorePassword` | Secret `name` and `key` of the truststore password. Defaults to `keystorePassword` | `{}` |
| `security.internal.mtls.enabled` | Mutual TLS (mTLS) between the servers. Requires `INTERNAL` in `security.tls.listeners` and `super.users` in `configurationOverrides` | `false` |
| `security.client.mtls.enabled` | mTLS for clients of the `CLIENT` listener. Requires `CLIENT` in `security.tls.listeners` | `false` |
| `security.additional.<NAME>.mtls.enabled` | mTLS for clients of an additional listener. Requires the listener in `security.tls.listeners`. Set either this, `sasl` or `protocol` | `false` |

Only `plain` mechanism is supported for now. An empty string disables SASL and maps to the `PLAINTEXT` protocol.

If the internal SASL username or password is left empty, the chart automatically generates credentials based on the Helm release name:

- Username is set to the `"fluss-internal-user-<release-name>"`
- Password is set to the SHA-256 hash of `"fluss-internal-password-<release-name>"`

It is recommended to set these explicitly in production.

#### ZooKeeper SASL Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `security.zookeeper.sasl.mechanism` | ZooKeeper SASL mechanism (`""`, `plain`) | `""` |
| `security.zookeeper.sasl.plain.username` | ZooKeeper SASL username | `""` |
| `security.zookeeper.sasl.plain.password` | ZooKeeper SASL password | `""` |
| `security.zookeeper.sasl.plain.loginModuleClass` | JAAS login module class for ZooKeeper | `org.apache.fluss.shaded.zookeeper3.org.apache.zookeeper.server.auth.DigestLoginModule` |
| `security.zookeeper.sasl.plain.existingSecret` | Reference to a pre-existing Secret for ZooKeeper SASL credentials | `{}` |

#### Sourcing SASL Credentials from a Pre-existing Secret

To keep SASL passwords out of `values.yaml` and the Helm release storage, reference a Secret managed separately — e.g., via External Secrets Operator, Sealed Secrets, or a CI pipeline.

For internal and ZooKeeper listeners, set `existingSecret` on the listener:

```yaml
security:
  internal:
    sasl:
      mechanism: plain
      plain:
        existingSecret:
          name: fluss-internal-sasl   # required
          usernameKey: username       # optional, defaults to "username"
          passwordKey: password       # optional, defaults to "password"
  zookeeper:
    sasl:
      mechanism: plain
      plain:
        existingSecret:
          name: fluss-zk-sasl
```

Client users follow the same shape as internal/ZooKeeper listeners: each entry is either a literal `{username, password}` pair or an `existingSecret` reference that sources both fields from a Secret.

```yaml
security:
  client:
    sasl:
      mechanism: plain
      plain:
        users:
          - username: alice
            password: alice-literal-password   # literal — visible in values.yaml
          - existingSecret:                    # or resolved at pod startup
              name: fluss-client-sasl-bob
              usernameKey: username            # optional, defaults to "username"
              passwordKey: password            # optional, defaults to "password"
```

Whenever JAAS is required, the chart renders a ConfigMap (`<release>-fluss-sasl-jaas-config`) containing a `jaas.conf` *template* with `${FLUSS_JAAS_…}` placeholders — no credentials. An init container mounts that template, runs `envsubst` with credentials supplied via env vars (either literal `value:` entries from `values.yaml` or `valueFrom.secretKeyRef` to a pre-existing Secret), and writes the resolved `jaas.conf` to an in-memory `emptyDir` that the main Fluss container reads.

- Literal and Secret-sourced credentials can be mixed across listeners.
- When every credential comes from a Secret, no plaintext password lives in the Helm release.
- The init container reuses the main Fluss image (already present on the node), keeping zero extra image dependencies.

##### Example: External Secrets Operator

If you use [External Secrets Operator](https://external-secrets.io) to sync credentials from an upstream secret manager (AWS Secrets Manager, Vault, GCP Secret Manager, etc.), the flow is: upstream → `ExternalSecret` CR → a Kubernetes `Secret` → the chart.

For internal listener credentials stored at `prod/fluss/internal` in AWS Secrets Manager with fields `username` and `password`:

```yaml
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: fluss-internal-sasl
spec:
  refreshInterval: 1h
  secretStoreRef:
    name: aws-secretsmanager
    kind: SecretStore
  target:
    name: fluss-internal-sasl
  data:
    - secretKey: username
      remoteRef:
        key: prod/fluss/internal
        property: username
    - secretKey: password
      remoteRef:
        key: prod/fluss/internal
        property: password
```

Then in `values.yaml`:

```yaml
security:
  internal:
    sasl:
      mechanism: plain
      plain:
        existingSecret:
          name: fluss-internal-sasl
```

For the multi-user client listener, provision one Secret per user with `username` and `password` keys:

```yaml
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: fluss-client-sasl-alice
spec:
  refreshInterval: 1h
  secretStoreRef:
    name: aws-secretsmanager
    kind: SecretStore
  target:
    name: fluss-client-sasl-alice
  data:
    - secretKey: username
      remoteRef:
        key: prod/fluss/clients/alice
        property: username
    - secretKey: password
      remoteRef:
        key: prod/fluss/clients/alice
        property: password
---
apiVersion: external-secrets.io/v1beta1
kind: ExternalSecret
metadata:
  name: fluss-client-sasl-bob
spec:
  refreshInterval: 1h
  secretStoreRef:
    name: aws-secretsmanager
    kind: SecretStore
  target:
    name: fluss-client-sasl-bob
  data:
    - secretKey: username
      remoteRef:
        key: prod/fluss/clients/bob
        property: username
    - secretKey: password
      remoteRef:
        key: prod/fluss/clients/bob
        property: password
```

```yaml
security:
  client:
    sasl:
      mechanism: plain
      plain:
        users:
          - existingSecret: { name: fluss-client-sasl-alice }
          - existingSecret: { name: fluss-client-sasl-bob }
```

The same pattern works with Sealed Secrets, HashiCorp Vault Agent Injector (producing a native Secret), or any other controller that lands credentials in a `Secret` — the chart only cares about the final `Secret`, not how it got there.

### Metrics Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `metrics.reporters` | Comma-separated reporter selector; use `""` to disable metrics | `""` |
| `metrics.jmx.port` | JMX reporter port range | `9250` |
| `metrics.prometheus.port` | Prometheus reporter port | `9249` |
| `metrics.prometheus.service.portName` | Named port exposed on metrics services | `metrics` |
| `metrics.prometheus.service.labels` | Additional labels added to metrics services | `{}` |
| `metrics.prometheus.service.annotations` | Optional annotations added to metrics services | `{}` |

### Fluss Configuration Overrides

| Parameter | Description | Default |
|-----------|-------------|---------|
| `configurationOverrides.default.bucket.number` | Default number of buckets for tables | `3` |
| `configurationOverrides.default.replication.factor` | Default replication factor | `3` |
| `configurationOverrides.zookeeper.path.root` | ZooKeeper root path for Fluss. Becomes `/fluss-<namespace>/<release>` when `uniqueResourceNames` is enabled | `/fluss` |
| `configurationOverrides.zookeeper.address` | ZooKeeper ensemble address | `zk-zookeeper.{{ .Release.Namespace }}.svc.{{ .Values.clusterDomain }}:2181` |
| `configurationOverrides.remote.data.dir` | Remote data directory for snapshots | `/tmp/fluss/remote-data` |
| `configurationOverrides.data.dir` | Local data directory | `/tmp/fluss/data` |
| `configurationOverrides.internal.listener.name` | Internal listener name | `INTERNAL` |

### Secrets in Configuration Overrides

| Parameter | Description | Default |
|-----------|-------------|---------|
| `secrets.basePath` | Base directory for secret mounts | `/etc/fluss/secrets` |
| `secrets.mounts` | Secrets mounted as files under `<basePath>/<name>`, entries of `{name, secretName}` | `[]` |
| `secrets.env` | Secret values injected as env vars via `secretKeyRef`, entries of `{name, secretName, key}` | `[]` |

Any `configurationOverrides` value can reference a secret through a
[config provider marker](../security/secrets.md) instead of a literal, so the rendered
`server.yaml` ConfigMap never contains secret material. The chart generates the matching
`config.providers` settings, restricted to the declared mounts and env names.

```bash
kubectl create secret generic fluss-paimon-creds \
  --from-literal=access-key=... --from-literal=secret-key=...
```

```yaml
secrets:
  mounts:
    - name: paimon-creds
      secretName: fluss-paimon-creds

configurationOverrides:
  datalake.paimon.s3.access-key: ${directory:/etc/fluss/secrets/paimon-creds:access-key}
  datalake.paimon.s3.secret-key: ${directory:/etc/fluss/secrets/paimon-creds:secret-key}
```

Alternatively, a value can be injected as an environment variable:

```yaml
secrets:
  env:
    - name: PAIMON_S3_ACCESS_KEY
      secretName: fluss-paimon-creds
      key: access-key

configurationOverrides:
  datalake.paimon.s3.access-key: ${env:PAIMON_S3_ACCESS_KEY}
```

To rotate a secret, update the Kubernetes Secret and restart the pods
(`kubectl rollout restart statefulset -l app.kubernetes.io/name=fluss`); markers are resolved at
server startup.

This works with any Secret producer — for example, an
[External Secrets Operator](https://external-secrets.io/) `ExternalSecret` syncing from AWS
Secrets Manager or Vault into the referenced Secret. To restart pods automatically when the
Secret changes, a controller such as [Reloader](https://github.com/stakater/Reloader) can watch
it (annotate the StatefulSets with `secret.reloader.stakater.com/reload: "<secret-name>"`),
making rotation fully hands-off.

### Tablet Server Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `tablet.numberOfReplicas` | Number of TabletServer replicas to deploy | `3` |

### Coordinator Server Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `coordinator.numberOfReplicas` | Number of CoordinatorServer replicas to deploy. One replica is the elected leader and the others run as warm standbys. See [Coordinator High Availability](#coordinator-high-availability) | `1` |

### Scheduling Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `tablet.affinity` | Affinity rules for TabletServer pods | `{}` |
| `tablet.nodeSelector` | Node selector for TabletServer pods | `{}` |
| `tablet.tolerations` | Tolerations for TabletServer pods | `[]` |
| `tablet.topologySpreadConstraints` | Topology spread constraints for TabletServer pods | `[]` |
| `coordinator.affinity` | Affinity rules for CoordinatorServer pods | `{}` |
| `coordinator.nodeSelector` | Node selector for CoordinatorServer pods | `{}` |
| `coordinator.tolerations` | Tolerations for CoordinatorServer pods | `[]` |
| `coordinator.topologySpreadConstraints` | Topology spread constraints for CoordinatorServer pods | `[]` |

### Storage Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `coordinator.storage.enabled` | Enable persistent volume claims for CoordinatorServer | `false` |
| `coordinator.storage.size` | Coordinator persistent volume size | `1Gi` |
| `coordinator.storage.storageClass` | Coordinator storage class name | `nil` (uses default) |
| `tablet.storage.enabled` | Enable persistent volume claims for TabletServer | `false` |
| `tablet.storage.size` | Tablet persistent volume size | `1Gi` |
| `tablet.storage.storageClass` | Tablet storage class name | `nil` (uses default) |
| `tablet.storage.volumes` | Multi-disk volume list; takes precedence over `size`/`storageClass` | `[]` |
| `tablet.storage.volumes[*].name` | Volume name; mounted at `/tmp/fluss/<name>` | Required |
| `tablet.storage.volumes[*].size` | Persistent volume size for this disk | Required |
| `tablet.storage.volumes[*].storageClass` | Storage class name for this disk | `nil` (uses default) |

### Resource Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `resources.coordinatorServer.requests.cpu` | CPU requests for coordinator | Not set |
| `resources.coordinatorServer.requests.memory` | Memory requests for coordinator | Not set |
| `resources.coordinatorServer.limits.cpu` | CPU limits for coordinator | Not set |
| `resources.coordinatorServer.limits.memory` | Memory limits for coordinator | Not set |
| `resources.tabletServer.requests.cpu` | CPU requests for tablet servers | Not set |
| `resources.tabletServer.requests.memory` | Memory requests for tablet servers | Not set |
| `resources.tabletServer.limits.cpu` | CPU limits for tablet servers | Not set |
| `resources.tabletServer.limits.memory` | Memory limits for tablet servers | Not set |

### Pod Extension Parameters

| Parameter | Description | Default |
|-----------|-------------|---------|
| `coordinator.annotations` | Annotations to add to the CoordinatorServer StatefulSet | `{}` |
| `coordinator.service.annotations` | Annotations to add to the CoordinatorServer headless Service | `{}` |
| `coordinator.service.publishNotReadyAddresses` | Publish DNS records for CoordinatorServer pods before they are Ready, so a restarting server stays resolvable by its advertised hostname | `true` |
| `coordinator.extraVolumes` | Extra volumes to add to the CoordinatorServer pod spec | `[]` |
| `coordinator.extraVolumeMounts` | Extra volume mounts to add to the coordinator container | `[]` |
| `coordinator.initContainers` | Init containers to run before the coordinator container starts | `[]` |
| `coordinator.extraEnv` | Additional environment variables for the coordinator container | `[]` |
| `coordinator.envFrom` | Additional envFrom sources (e.g., Secrets, ConfigMaps) for the coordinator container | `[]` |
| `coordinator.podAnnotations` | Annotations to add to CoordinatorServer pods | `{}` |
| `coordinator.podLabels` | Additional labels to add to CoordinatorServer pods | `{}` |
| `coordinator.podDisruptionBudget.enabled` | Enable PodDisruptionBudget for CoordinatorServer | `false` |
| `coordinator.podDisruptionBudget.minAvailable` | Minimum available coordinator pods during disruption | Not set |
| `coordinator.podDisruptionBudget.maxUnavailable` | Maximum unavailable coordinator pods during disruption | Not set |
| `tablet.annotations` | Annotations to add to the TabletServer StatefulSet | `{}` |
| `tablet.service.annotations` | Annotations to add to the TabletServer headless Service | `{}` |
| `tablet.service.publishNotReadyAddresses` | Publish DNS records for TabletServer pods before they are Ready, so a restarting server stays resolvable by its advertised hostname | `true` |
| `tablet.extraVolumes` | Extra volumes to add to TabletServer pod specs | `[]` |
| `tablet.extraVolumeMounts` | Extra volume mounts to add to the tablet container | `[]` |
| `tablet.initContainers` | Init containers to run before the tablet container starts | `[]` |
| `tablet.extraEnv` | Additional environment variables for the tablet container | `[]` |
| `tablet.envFrom` | Additional envFrom sources (e.g., Secrets, ConfigMaps) for the tablet container | `[]` |
| `tablet.podAnnotations` | Annotations to add to TabletServer pods | `{}` |
| `tablet.podLabels` | Additional labels to add to TabletServer pods | `{}` |
| `tablet.podDisruptionBudget.enabled` | Enable PodDisruptionBudget for TabletServer | `false` |
| `tablet.podDisruptionBudget.minAvailable` | Minimum available tablet server pods during disruption | Not set |
| `tablet.podDisruptionBudget.maxUnavailable` | Maximum unavailable tablet server pods during disruption | Not set |

Workload and service annotations are where controllers such as
[Reloader](https://github.com/stakater/Reloader) (restart on Secret change) or Argo CD
(sync-waves) hook in:

```yaml
coordinator:
  annotations:
    secret.reloader.stakater.com/reload: fluss-internal-sasl
tablet:
  annotations:
    secret.reloader.stakater.com/reload: fluss-internal-sasl
```

## Advanced Configuration

### Injecting Environment Variables from External Secrets

You can inject environment variables from Kubernetes Secrets or ConfigMaps using `envFrom`. This is useful when combined with the [External Secrets Operator](https://external-secrets.io/) or similar tools that provision Secrets from external stores (AWS Secrets Manager, HashiCorp Vault, etc.).

```yaml
tablet:
  envFrom:
    - secretRef:
        name: aws-credentials
coordinator:
  envFrom:
    - secretRef:
        name: aws-credentials
```

You can also set individual environment variables using `extraEnv`:

```yaml
tablet:
  extraEnv:
    - name: AWS_REGION
      value: us-east-1
    - name: MY_SECRET
      valueFrom:
        secretKeyRef:
          name: my-secret
          key: password
```

### Custom ZooKeeper Configuration

For external ZooKeeper clusters:

```yaml
configurationOverrides:
  zookeeper.address: "zk1.example.com:2181,zk2.example.com:2181,zk3.example.com:2181"
  zookeeper.path.root: "/my-fluss-cluster"
```

### Running several Fluss clusters in one namespace

By default the chart gives each resource a fixed name (`coordinator-server`,
`tablet-server`, `fluss-conf-file`, and the matching headless Services — the
metrics Services already carry the release name) and puts every cluster on the
ZooKeeper root path `/fluss`. Two releases in the
same namespace would therefore collide on both.

Set `uniqueResourceNames` to give every resource a name unique to the release
and move the ZooKeeper root path to `/fluss-<namespace>/<release>`:

```bash
helm install orders ./helm --set uniqueResourceNames=true
helm install payments ./helm --set uniqueResourceNames=true
```

This gives you `orders-fluss-coordinator-server` alongside
`payments-fluss-coordinator-server`, on ZooKeeper roots
`/fluss-<namespace>/orders` and `/fluss-<namespace>/payments`. The root
carries the namespace because release names are only unique within one, so two
`orders` releases in different namespaces can share a ZooKeeper ensemble. It is
useful when namespace creation is restricted and one
team needs more than one cluster.

Two things still need attention:

- `configurationOverrides.remote.data.dir` holds kv snapshots and tiered log
  segments. Whenever it points at a real remote filesystem, such as
  `s3://bucket/fluss` or an HDFS path, both releases write to the same place,
  so give each one its own path. The chart default,
  `/tmp/fluss/remote-data`, is a path inside each pod's own container
  filesystem and is not shared.
- The release name becomes part of every generated name through
  `fluss.fullname`, which is the release name plus `-fluss`, or the release
  name on its own when it already contains `fluss`. That prefix has to stay
  within 33 characters — a StatefulSet name cannot exceed 52, because each pod
  labels itself with the StatefulSet name plus a 10 character revision hash —
  so a release name without `fluss` in it is limited to 27. Set
  `fullnameOverride` for anything longer. The chart fails the render
  with an explicit message when the prefix is too long. That check covers the
  resources named after `fluss.fullname`; the metrics Services are named from
  the release name alone and are not covered by it.

To enable the option on a cluster that already exists, read
[Enabling unique resource names on an existing release](#enabling-unique-resource-names-on-an-existing-release)
first.

### Network Configuration

By default the chart supports **in-cluster clients only**. Every coordinator and tablet server binds these listeners on the pod IP:

- **`INTERNAL`** (port `9123` by default): server-to-server communication.
- **`CLIENT`** (port `9124` by default): in-cluster client connections.
- **Additional listeners** (none by default): see [Additional listeners](#additional-listeners).

To use other bind ports:

```yaml
listeners:
  internal:
    port: 9123
  client:
    port: 9124
```

`CLIENT` advertises the StatefulSet pod FQDN:

```
CLIENT://<pod>.tablet-server-hs.<ns>.svc.<clusterDomain>:9124
```

`clusterDomain` defaults to `cluster.local`. Set it if your cluster uses a different DNS domain. The headless service name in that FQDN is `tablet-server-hs` (or `coordinator-server-hs`) unless `uniqueResourceNames` prefixes it.

`bind.listeners` and `advertised.listeners` are always written by the StatefulSet startup command. Do not set them in `configurationOverrides`.
If an existing deployment still sets either key there, upgrade will fail with `VALUES VALIDATION` until those overrides are moved to `listeners.*`.

Each server pod publishes the address it advertises for every listener as `FLUSS_ADVERTISED_LISTENER_*` environment variables. To check the addresses a pod registers, describe the pod:

```bash
kubectl describe pod tablet-server-0
```

#### Additional listeners

`listeners.additional` adds listeners next to `INTERNAL` and `CLIENT`, keyed by listener name. Names use upper case letters, digits and underscores, start with a letter, and have at most 15 characters, because the lower-case name becomes the Kubernetes port name (`MY_EXTRA` becomes `my-extra`). `INTERNAL` and `CLIENT` are reserved.

For each additional listener, the chart binds it on every coordinator and tablet pod, adds a container port and a headless Service port, and writes its protocol to `security.protocol.map`. A client that bootstraps on a listener reaches every server through that same listener.

Keys under `listeners.additional`, `security.additional` and `<component>.listeners.additional` are validated: unknown keys, and entries for a listener that does not exist, fail the render.

##### Security

The protocol of an additional listener comes from `security.additional.<NAME>`, independently of `CLIENT`:

- No entry: `PLAINTEXT`. For an out-of-cluster listener, the chart prints a `VALUES WARNING`.
- `sasl`: chart-managed SASL/PLAIN, with the same shape as `security.client.sasl`. The chart renders the listener's own JAAS section (`<name>.FlussServer`) from its `users`.
- `protocol`: written to `security.protocol.map` as-is. Use it for a protocol supplied by an authentication plugin, and configure the plugin through `configurationOverrides`. `SASL` is rejected here; use `sasl` instead.

Once any additional listener exists, the chart always writes `security.protocol.map`, so no listener falls back to `PLAINTEXT` by being left out of the map. For the same reason, `configurationOverrides` cannot set `security.protocol.map` while the chart writes it.

To share credentials between listeners, point their user entries at the same `existingSecret`:

```yaml
listeners:
  additional:
    EXTERNAL:
      port: 9125
security:
  client:
    sasl:
      mechanism: plain
      plain:
        users:
          - existingSecret: { name: fluss-sasl-alice }
  additional:
    EXTERNAL:
      sasl:
        mechanism: plain
        plain:
          users:
            - existingSecret: { name: fluss-sasl-alice }
```

SASL/PLAIN without TLS sends credentials in cleartext; keep out-of-cluster listeners on a trusted network.

##### Example: in-cluster listener with an authentication plugin

```yaml
listeners:
  additional:
    EXTRA:
      port: 9126
security:
  additional:
    EXTRA:
      protocol: MY_PLUGIN_PROTOCOL
```

`EXTRA` advertises each pod's in-cluster DNS name, like `CLIENT`, and the chart writes `security.protocol.map: INTERNAL:PLAINTEXT,CLIENT:PLAINTEXT,EXTRA:MY_PLUGIN_PROTOCOL`.

##### Example: out-of-cluster listener with per-pod DNS

This is the recommended setup. Each tablet gets its own DNS name, which you route to the pod, for example with a per-pod LoadBalancer:

```yaml
listeners:
  additional:
    EXTERNAL:
      port: 9125
security:
  additional:
    EXTERNAL:
      sasl:
        mechanism: plain
        plain:
          users:
            - existingSecret: { name: fluss-sasl-alice }
coordinator:
  listeners:
    additional:
      EXTERNAL:
        advertisedHost: coordinator-server-0.fluss.example.com
tablet:
  listeners:
    additional:
      EXTERNAL:
        advertisedHosts:
          - tablet-server-0.fluss.example.com
          - tablet-server-1.fluss.example.com
          - tablet-server-2.fluss.example.com
```

##### Example: clients on the node network, with node IPs and NodePorts

For clients outside Kubernetes that can reach the nodes' IPs, for example from the same VPC, over a VPN, or on an on-premises network. Every pod advertises the IP of its node and a unique port, for example a per-pod NodePort you create yourself:

```yaml
listeners:
  additional:
    EXTERNAL:
      port: 9125
      advertisedHost: "${NODE_IP}"
security:
  additional:
    EXTERNAL:
      sasl:
        mechanism: plain
        plain:
          users:
            - existingSecret: { name: fluss-sasl-alice }
coordinator:
  listeners:
    additional:
      EXTERNAL:
        advertisedPort: 30000
tablet:
  listeners:
    additional:
      EXTERNAL:
        advertisedPorts: [30001, 30002, 30003]
```

##### Example: `kubectl port-forward` from a laptop

The `FWD` listener advertises `127.0.0.1` with one local port per server. The coordinator and the tablets override the port independently, because `coordinator-server-0` and `tablet-server-0` both have ordinal 0:

```yaml
listeners:
  additional:
    FWD:
      port: 9127
      advertisedHost: "127.0.0.1"
security:
  additional:
    FWD:
      sasl:
        mechanism: plain
        plain:
          users:
            - username: dev
              password: dev-pass
coordinator:
  listeners:
    additional:
      FWD:
        advertisedPort: 19127
tablet:
  listeners:
    additional:
      FWD:
        advertisedPorts: [19128, 19129, 19130]
```

`kubectl port-forward` delivers traffic to `127.0.0.1` inside the target pod, but Fluss listens only on the pod IP, so a port-forward straight to a Fluss pod is refused. Port-forward to a relay pod instead: it listens on all its interfaces and forwards each local port to one Fluss server.

The relay below assumes the release runs in namespace `fluss` without `uniqueResourceNames`:

```yaml
apiVersion: v1
kind: Pod
metadata:
  name: fluss-fwd-relay
  namespace: fluss
spec:
  containers:
    - name: relay
      image: alpine/socat:1.8.0.3
      command:
        - sh
        - -c
        - |
          socat TCP-LISTEN:19127,fork,reuseaddr TCP:coordinator-server-0.coordinator-server-hs.fluss.svc.cluster.local:9127 &
          socat TCP-LISTEN:19128,fork,reuseaddr TCP:tablet-server-0.tablet-server-hs.fluss.svc.cluster.local:9127 &
          socat TCP-LISTEN:19129,fork,reuseaddr TCP:tablet-server-1.tablet-server-hs.fluss.svc.cluster.local:9127 &
          socat TCP-LISTEN:19130,fork,reuseaddr TCP:tablet-server-2.tablet-server-hs.fluss.svc.cluster.local:9127 &
          wait
```

```bash
kubectl -n fluss port-forward pod/fluss-fwd-relay 19127 19128 19129 19130
```

Bootstrap the client at `127.0.0.1:19127`, with SASL/PLAIN user `dev`.

### Enabling Secure Connection

The chart configures authentication and Transport Layer Security (TLS) encryption for each listener. They are separate settings:

| Listener values | Without TLS | With TLS |
|:---|:---|:---|
| none | `PLAINTEXT`: no authentication, no encryption | encryption only |
| `sasl.mechanism: plain` | SASL/PLAIN | SASL/PLAIN over TLS |
| `mtls.enabled: true` | not possible | mutual TLS (mTLS): the client presents a certificate |
| `protocol: <name>` (additional listeners only) | the protocol of a plugin | the protocol of a plugin over TLS |

A listener uses TLS when `security.tls.listeners` contains its name. By default the list is empty, and every listener uses the `PLAINTEXT` protocol.

#### SASL Authentication

You can set the SASL authentication by enabling the `plain` mechanism.

```yaml
security:
  client:
    sasl:
      mechanism: plain
      plain:
        users:
          - username: client-user
            password: client-password
  internal:
    sasl:
      mechanism: plain
      plain:
        username: internal-user
        password: internal-password
```

#### TLS Certificates

The servers read the certificate, the private key and the CA certificates from an existing Kubernetes Secret, named in `security.tls.existingSecret.name`. The Secret holds them as PEM files, or as a keystore and a truststore. The chart mounts the Secret at `/etc/fluss/tls` in every coordinator and tablet server pod. Every TLS listener presents the same server certificate.

The following [cert-manager](https://cert-manager.io/) `Certificate` creates such a Secret for a release in namespace `fluss`. The issuer `fluss-ca-issuer` stands for a CA issuer of your cluster, which also writes `ca.crt` to the Secret:

```yaml
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: fluss-server
  namespace: fluss
spec:
  secretName: fluss-server-tls
  commonName: fluss-server
  privateKey:
    algorithm: RSA
    size: 2048
    encoding: PKCS8
  usages:
    - server auth
    - client auth
  dnsNames:
    - "*.coordinator-server-hs.fluss.svc.cluster.local"
    - "*.tablet-server-hs.fluss.svc.cluster.local"
  issuerRef:
    name: fluss-ca-issuer
    kind: Issuer
```

- `privateKey.encoding: PKCS8`: cert-manager writes PKCS#1 keys by default, and the servers reject them.
- `usages`: `server auth` for the listeners. Keep `client auth` for mTLS between the servers: each server then presents the same certificate to the other servers as a client.
- `dnsNames`: clients and servers connect to the pod FQDN on the headless Services, so the certificate must cover both of them. With `uniqueResourceNames: true`, the Service names start with a prefix, for example `my-fluss-tablet-server-hs` for release `my-fluss`. With a custom `clusterDomain`, replace `cluster.local`. For an additional listener with an `advertisedHost`, add that host name.

The default key names in the Secret are the ones cert-manager writes: `tls.crt`, `tls.key` and `ca.crt`. Set `security.tls.existingSecret.certificateKey`, `keyKey` and `caKey` for other names. An empty `caKey` makes the servers check certificates against the default trust store of the JVM, for example for a certificate from a public certificate authority. mTLS needs a CA file, so it then fails the render.

To use keystore and truststore files instead of PEM files, set `keystoreKey` and `truststoreKey`. A keystore replaces the certificate and key files, and a truststore replaces the CA file. You can also combine a keystore with a PEM CA file, or PEM certificate and key files with a truststore. `storeType` sets the type of both files, `JKS` or `PKCS12`, and is `PKCS12` by default.

The servers read the store passwords from Secrets, as environment variables, so the passwords are not in the ConfigMap. `keystorePassword` is required with a keystore, and is also the password of the private key. `truststorePassword` defaults to `keystorePassword`. Without either, the servers read the truststore without a password. The Secret `name` of a password defaults to `security.tls.existingSecret.name`.

cert-manager writes PKCS12 files to the Secret when the `Certificate` above also sets:

```yaml
spec:
  keystores:
    pkcs12:
      create: true
      passwordSecretRef:
        name: fluss-tls-password
        key: password
```

The chart then reads them with:

```yaml
security:
  tls:
    listeners: [INTERNAL, CLIENT]
    existingSecret:
      name: fluss-server-tls
      keystoreKey: keystore.p12
      truststoreKey: truststore.p12
      keystorePassword:
        name: fluss-tls-password
        key: password
```

The readiness probe reads its configuration as `;`-separated pairs, so a store password must not contain `;`.

#### Enabling TLS

SASL over TLS for clients, encryption only between the servers:

```yaml
security:
  tls:
    listeners: [INTERNAL, CLIENT]
    existingSecret:
      name: fluss-server-tls
  client:
    sasl:
      mechanism: plain
      plain:
        users:
          - existingSecret:
              name: fluss-client-sasl
secrets:
  env:
    # SASL options of the readiness probe, for example
    # client.security.protocol:SASL;client.security.sasl.mechanism:PLAIN;client.security.sasl.username:...;client.security.sasl.password:...
    - name: READINESS_HEALTH_CHECK_AUTH
      secretName: fluss-probe
      key: auth
```

The chart adds the TLS options of the readiness probe itself, so `healthCheckAuth` or `READINESS_HEALTH_CHECK_AUTH` holds only the SASL options. The probe applies them after the TLS options of the chart, so they can also override them.

mTLS between the servers, encryption only for clients:

```yaml
security:
  tls:
    listeners: [INTERNAL, CLIENT]
    existingSecret:
      name: fluss-server-tls
  internal:
    mtls:
      enabled: true
configurationOverrides:
  super.users: User:CN=fluss-server
```

The servers skip access control list (ACL) checks on the internal listener, so an mTLS internal listener accepts only the principals in `super.users`. Add the principal of the server certificate. With the default [principal mapping rules](../security/authentication.md#principal-mapping-rules), the principal is the full distinguished name of the certificate subject, `User:CN=fluss-server` for the `Certificate` above. The render fails without `super.users`.

With `security.client.mtls.enabled: true`, the readiness probe presents the server certificate on `CLIENT`. With `authorizer.enabled: true`, the probe then needs `DESCRIBE` on the cluster, so the render also requires `super.users`.

TLS for clients only:

```yaml
security:
  tls:
    listeners: [CLIENT]
    existingSecret:
      name: fluss-server-tls
```

The servers then connect to each other without TLS, by pod IP.

From these values, the chart writes the `security.ssl.*` options to `server.yaml`, the `client.security.ssl.*` options for the connections between the servers when `INTERNAL` uses TLS, and the TLS options of the readiness probe when `CLIENT` uses TLS. While `security.tls.listeners` is not empty, `configurationOverrides` cannot set any `security.ssl.*` or `client.security.ssl.*` option, except these tuning options: `security.ssl.enabled.protocols`, `security.ssl.cipher.suites`, `security.ssl.principal.mapping.rules`, `security.ssl.reload.interval`, `client.security.ssl.enabled.protocols`, `client.security.ssl.cipher.suites`, `client.security.ssl.reload.interval` and `client.security.ssl.endpoint.identification.algorithm`.

#### Connecting Clients in the Cluster

A client connects to `CLIENT` by the pod FQDN and checks the server certificate against the CA certificates, for example:

```yaml
bootstrap.servers: coordinator-server-0.coordinator-server-hs.fluss.svc.cluster.local:9124
client.security.ssl.enabled: true
client.security.ssl.ca.path: /etc/fluss-client/ca.crt
```

With SASL on `CLIENT`, add `client.security.protocol: SASL`, `client.security.sasl.mechanism: PLAIN` and the user. With mTLS on `CLIENT`, add `client.security.protocol: mTLS` and the certificate of the client, see [mTLS Client-Side Configuration](../security/authentication.md#mtls-client-side-configuration).

#### Certificate Renewal

The chart mounts the Secret without `subPath`, so Kubernetes updates the files in the pods when cert-manager renews the certificate. The servers check the files every `security.ssl.reload.interval`, 5 minutes by default, and load the new certificate without a restart. See [Certificate Rotation](../security/authentication.md#certificate-rotation).

#### Limitations

Turning TLS on or off for `INTERNAL` on a running cluster needs a full restart. During a rolling update, old and new pods cannot connect to each other.

### Enabling ZooKeeper SASL Authentication

You can enable ZooKeeper ensemble SASL authentication, with the following values in the Fluss Helm chart:

```yaml
security:
  zookeeper:
    sasl:
      mechanism: plain
      plain:
        username: fluss-zk-user
        password: fluss-zk-password
```

The `security.zookeeper.sasl.plain.username` and `security.zookeeper.sasl.plain.password` fields are required when `security.zookeeper.sasl.mechanism` is set to `plain`.

ZooKeeper SASL can be enabled independently or together with the listeners SASL authentication.

### Metrics and Monitoring

When `metrics.reporters` is set, the chart adds the following `server.yaml` configuration entries:

- `metrics.reporters`: comma-separated reporter names from `metrics.reporters`
- `metrics.reporter.<name>.port`: port value from `metrics.<name>.port`

These values are managed by the chart and cannot be set via `configurationOverrides`. All other metrics reporter options (refer to the [Fluss configuration](https://fluss.apache.org/docs/maintenance/configuration/#metrics)) should be specified via `configurationOverrides`.

#### Prometheus Annotation Based Scraping

The example values below show how to add annotations to the metrics services so that a Prometheus server can discover and scrape them automatically based on the annotations:

```yaml
metrics:
  reporters: prometheus
  prometheus:
    port: 9249
    service:
      annotations:
        prometheus.io/scrape: "true"
        prometheus.io/path: "/metrics"
        prometheus.io/port: "9249"
```

#### Prometheus ServiceMonitor Based Scraping

Similarly, if using the [Prometheus Operator](https://prometheus-operator.dev/), use the values below to add labels to the metrics services:

```yaml
metrics:
  reporters: prometheus
  prometheus:
    port: 9249
    service:
      portName: metrics
      labels:
        monitoring: enabled
```

Then create a [`ServiceMonitor`](https://prometheus-operator.dev/docs/api-reference/api/#monitoring.coreos.com/v1.ServiceMonitor) that selects them matching the labels:

```yaml
apiVersion: monitoring.coreos.com/v1
kind: ServiceMonitor
metadata:
  name: fluss-metrics
spec:
  selector:
    matchLabels:
      monitoring: enabled
  endpoints:
    # Matches `metrics.prometheus.service.portName`
    - port: metrics
```

### Storage Configuration

Configure different storage volumes for coordinator or tablet pods:

```yaml
coordinator:
  storage:
    enabled: true
    size: 5Gi
    storageClass: fast-ssd

tablet:
  storage:
    enabled: true
    size: 20Gi
    storageClass: fast-ssd
```

#### Multiple Disks per Tablet Server (JBOD)

Tablet servers can spread data across multiple local disks via the `data.dirs`
configuration. Declare one volume per disk under `tablet.storage.volumes`; each
entry becomes its own PersistentVolumeClaim mounted at `/tmp/fluss/<name>`, and
the chart renders `data.dirs` with all mount paths in `server.yaml`:

```yaml
tablet:
  storage:
    enabled: true
    volumes:
      - name: data-0
        size: 100Gi
        storageClass: fast-ssd
      - name: data-1
        size: 100Gi
        storageClass: fast-ssd
```

When `volumes` is set it takes precedence over the single-disk `size` and
`storageClass` keys, and `configurationOverrides` must not set `data.dirs`
itself. The server ignores the default `data.dir` whenever `data.dirs` is
configured.

:::warning
Kubernetes forbids changing the `volumeClaimTemplates` of an existing
StatefulSet. To switch an existing release from the single-disk layout to
`volumes` (or to change the volume list), delete the tablet StatefulSet while
keeping its pods and claims (`kubectl delete statefulset tablet-server
--cascade=orphan`) before upgrading, or install a fresh release. Data on the
old single PVC is not migrated to the new volume layout automatically.
:::

Configure remote storage:

```yaml
configurationOverrides:
  data.dir: "/data/fluss"
  remote.data.dir: "s3://my-bucket/fluss-data"
```

### Pod Scheduling

By default, Kubernetes may schedule all tablet server pods on the same node. Even with replication factor 3, a single node failure could take out all replicas simultaneously, causing data loss for segments not yet tiered to remote storage.

Use pod anti-affinity to spread tablet server pods across availability zones and nodes:

```yaml
tablet:
  affinity:
    podAntiAffinity:
      preferredDuringSchedulingIgnoredDuringExecution:
        - weight: 100
          podAffinityTerm:
            topologyKey: topology.kubernetes.io/zone
            labelSelector:
              matchLabels:
                app.kubernetes.io/instance: <release-name>
                app.kubernetes.io/component: tablet
        - weight: 50
          podAffinityTerm:
            topologyKey: kubernetes.io/hostname
            labelSelector:
              matchLabels:
                app.kubernetes.io/instance: <release-name>
                app.kubernetes.io/component: tablet
```

Replace `<release-name>` with your Helm release name (the value passed to `helm install`) so the selector scopes to pods of this release only. This matters when multiple Fluss releases share the cluster — otherwise anti-affinity would count pods across releases.

This configuration prioritizes zone-level spreading (weight 100) while also avoiding co-location on the same node (weight 50). For stricter guarantees, use `requiredDuringSchedulingIgnoredDuringExecution` instead — but note that pods will stay pending if no suitable node is available.

Alternatively, use `topologySpreadConstraints` for even distribution across failure domains:

```yaml
tablet:
  topologySpreadConstraints:
    - maxSkew: 1
      topologyKey: topology.kubernetes.io/zone
      whenUnsatisfiable: ScheduleAnyway
      labelSelector:
        matchLabels:
          app.kubernetes.io/instance: <release-name>
          app.kubernetes.io/component: tablet
    - maxSkew: 1
      topologyKey: kubernetes.io/hostname
      whenUnsatisfiable: ScheduleAnyway
      labelSelector:
        matchLabels:
          app.kubernetes.io/instance: <release-name>
          app.kubernetes.io/component: tablet
```

You can also pin pods to specific nodes using `nodeSelector` or allow scheduling on tainted nodes with `tolerations`:

```yaml
tablet:
  nodeSelector:
    workload: fluss
  tolerations:
    - key: dedicated
      operator: Equal
      value: fluss
      effect: NoSchedule
```

The same scheduling fields are available for coordinator servers under `coordinator.affinity`, `coordinator.nodeSelector`, `coordinator.tolerations`, and `coordinator.topologySpreadConstraints`.

### Loading Filesystem Plugins via Init Containers

Fluss discovers filesystem plugins at startup by scanning subdirectories under `$FLUSS_HOME/plugins/`.  
To load a plugin that is not bundled in the base image, you can use an init container to download the plugin jar
into a shared `emptyDir` volume before the main container starts.

The example below loads the Azure filesystem plugin (`fluss-fs-azure`)
so that Fluss can read and write remote data to Azure Blob Storage
(the example is for version `0.9`, adapt to your necessities):

```yaml
_fsAzurePlugin: &fsAzurePlugin
  extraVolumes:
    - name: azure-plugin
      emptyDir: {}
  extraVolumeMounts:
    - name: azure-plugin
      mountPath: /opt/fluss/plugins/azure
      subPath: azure
  initContainers:
    - name: download-fs-azure
      image: alpine:3.20
      command:
        - sh
        - -c
        - |
          wget -O /plugins/azure/fluss-fs-azure-$FLUSS_VERSION$.jar \
            $FLUSS_MAVEN_REPO_URL$/org/apache/fluss/fluss-fs-azure/$FLUSS_VERSION$/fluss-fs-azure-$FLUSS_VERSION$.jar
      volumeMounts:
        - name: azure-plugin
          mountPath: /plugins

coordinator:
  <<: *fsAzurePlugin

tablet:
  <<: *fsAzurePlugin
```

## Upgrading

### Upgrade the Chart

```bash
# Upgrade to a newer chart version
helm upgrade fluss ./helm

# Upgrade with new configuration
helm upgrade fluss ./helm -f values-new.yaml
```

The server and JAAS ConfigMaps are hashed into a `checksum/config` pod annotation, so an upgrade
that only changes configuration still rolls the servers onto it. Changes inside referenced Secrets
are not tracked; restart the pods for those as described in
[Secrets in Configuration Overrides](#secrets-in-configuration-overrides).

### Listener configuration overrides

`bind.listeners` and `advertised.listeners` in `configurationOverrides` fail the render. The chart writes both from `listeners.*`. Move any existing overrides there before upgrading, or the upgrade stops with `VALUES VALIDATION`. The same applies to `security.protocol.map` whenever the chart writes it, that is with chart-managed SASL or any `listeners.additional` entry: set each listener's protocol through `security.*` values instead.

### Enabling unique resource names on an existing release

Turning on `uniqueResourceNames` renames the StatefulSets, and a StatefulSet
cannot be renamed in place. Helm creates the new one and deletes the old one,
so the pods are replaced rather than rolled and the cluster restarts.

The headless Services are renamed too. Anything that reaches the cluster through
`coordinator-server-hs`, such as `bootstrap.servers` in clients and Flink jobs,
needs the new name afterwards: the coordinator StatefulSet name from the render
below, plus `-hs`.

Pin the ZooKeeper root path the release uses today, so the new pods inherit the
existing cluster metadata. Read it from the running configuration:

```bash
kubectl get configmap fluss-conf-file -n <namespace> \
  -o jsonpath='{.data.server\.yaml}' | grep zookeeper.path.root
```

```yaml
uniqueResourceNames: true
configurationOverrides:
  zookeeper.path.root: /fluss   # or the root the release already uses
```

Without the pin they start against an empty `/fluss-<namespace>/<release>` and
the old cluster's metadata is left behind.

The pin is permanent: this release keeps its current root for good. That is
safe to leave alongside others, because the scoped roots sit under
`/fluss-<namespace>`, a sibling of `/fluss` rather than a child. Fluss uses the
root as a ZooKeeper namespace, so a release nested under this one would sit
among its data.

The claims created from `volumeClaimTemplates` are named
`data-<statefulset>-<ordinal>`, so renaming the StatefulSets renames every
claim. Left alone, the new pods start on fresh empty volumes and the old claims
are orphaned.

Read the new StatefulSet names off a render rather than assuming a prefix:
`fluss.fullname` collapses to the release name on its own when that already
contains `fluss`, and `fullnameOverride` replaces it outright.

```bash
helm template <release> ./helm -n <namespace> --set uniqueResourceNames=true -f <your-values> \
  | awk '/^kind: StatefulSet/{f=1} f&&/^  name:/{print $2; f=0}'
```

A release called `prod` prints `prod-fluss-coordinator-server` and
`prod-fluss-tablet-server`, so its claims are `data-prod-fluss-tablet-server-0`
and so on. A release called `fluss` prints `fluss-tablet-server`, and its claim
is `data-fluss-tablet-server-0` — not `data-fluss-fluss-tablet-server-0`.

The volumes can be carried over. A StatefulSet creates a claim only when one of
that name is missing, so **the job is to make sure each new claim binds to the
volume its predecessor used.** You do that from the volume: a PersistentVolume
whose `claimRef` names a claim is
[reserved](https://kubernetes.io/docs/concepts/storage/persistent-volumes/#reserving-a-persistentvolume)
for it, even before that claim exists. Reserve each volume for the claim the new
StatefulSet is going to create, and the rest happens on its own.

:::warning
The cluster is down for the whole procedure, not just for the upgrade at the
end. Any `helm upgrade` that enables this option replaces the pods rather than
rolling them, but here the outage also covers the manual steps in between, so
plan a maintenance window. If a GitOps controller syncs this release, suspend
it first, or it will recreate the StatefulSets you delete in step 2.
:::

Test this on a non-production cluster first. Binding behaviour varies by
storage class: reserving a volume under `WaitForFirstConsumer` — the default on
EKS and GKE — takes a different path through the scheduler than immediate
binding does.

Do not change `storage.size` in this upgrade. Each new claim has to fit the
volume you reserve for it, and one that asks for more will not bind at all: the
pod never starts and the data is never picked up.

Back up or snapshot the volumes before you start. Pass `-n <namespace>` to
every command below: the old names are the same in every namespace, so a
command run against the wrong one acts on another cluster. Then:

1. Write down which volume backs which claim. You need this mapping in step 4,
   and it is gone once the claims are deleted.

   ```bash
   kubectl get pvc -n <namespace> -l app.kubernetes.io/instance=<release> \
     -o custom-columns=CLAIM:.metadata.name,VOLUME:.spec.volumeName
   ```

   Select on `instance`, not on `app.kubernetes.io/name`: the `name` label
   changes with `nameOverride`, and every release in the namespace shares it.

   ```
   CLAIM                      VOLUME
   data-coordinator-server-0  pvc-8f3a1c02-...
   data-tablet-server-0       pvc-b71e4d55-...
   data-tablet-server-1       pvc-2c9f0ab8-...
   data-tablet-server-2       pvc-5d84e719-...
   ```

   Then make each volume survive its claim being deleted:

   ```bash
   kubectl patch pv <volume> -p '{"spec":{"persistentVolumeReclaimPolicy":"Retain"}}'
   ```

2. Delete the old StatefulSets, then wait for their pods to go. Nothing
   recreates them: a StatefulSet is a top-level object, and Helm only acts on
   the release when you run a command against it. The release is simply
   without them until step 5.

   ```bash
   kubectl delete statefulset -n <namespace> coordinator-server tablet-server
   kubectl wait --for=delete pod -n <namespace> -l app.kubernetes.io/instance=<release> --timeout=5m
   ```

   Do not skip the wait: a claim cannot be deleted while a pod still refers to
   it, and one left stuck in `Terminating` fails the upgrade at step 5.

3. Delete every old claim listed in step 1. Each volume becomes `Released`.

   ```bash
   kubectl delete pvc -n <namespace> data-coordinator-server-0 \
     data-tablet-server-0 data-tablet-server-1 data-tablet-server-2
   ```

4. Point each volume at the claim the new StatefulSet will create, using the
   names from the render above and keeping the ordinal the same. The volume
   that backed `data-tablet-server-1` is reserved for the new tablet claim
   ending `-1`, and so on for every claim including the coordinator's. Ordinals
   matter because a tablet server takes its id from its pod ordinal: cross two
   of them over and a server boots on another server's data, with nothing to
   warn you.

   The claim need not exist yet. What matters is that the reference carries no
   `uid` — a stale one leaves the volume `Released` rather than reserved. So
   replace the whole `claimRef`, or null the `uid` explicitly; setting only
   `name` keeps it.

   ```bash
   kubectl patch pv <volume> --type json -p '[{
     "op": "replace",
     "path": "/spec/claimRef",
     "value": {
       "namespace": "<namespace>",
       "name": "data-<new-statefulset>-<ordinal>"
     }
   }]'
   ```

   Check the result before going on. Every volume should read `Available`
   with this namespace and its new claim name against it:

   ```bash
   kubectl get pv -o custom-columns=NAME:.metadata.name,PHASE:.status.phase,NAMESPACE:.spec.claimRef.namespace,CLAIM:.spec.claimRef.name
   ```

5. Run the upgrade, repeating every `-f` and `--set` the release already had
   alongside the settings above:

   ```bash
   helm upgrade <release> ./helm -n <namespace> -f <your-values> -f <the-settings-above>
   ```

   Do not use `--reuse-values`: it replaces the new chart's defaults with the
   old release's values. Pass every value explicitly, or use
   `--reset-then-reuse-values` (Helm 3.14 or later). The new StatefulSets create
   their claims, each binds to the volume reserved for it, and the pods come up
   on the original disks.

If it goes wrong, the way back is the way in. The volumes are on `Retain`, so
patch each `claimRef` to the old claim name instead and upgrade again without
`uniqueResourceNames`.

Restore each volume's original reclaim policy afterwards if it was not
`Retain`.

This needs no upkeep afterwards. The claims are created and labelled by the
StatefulSet controller, exactly as they would have been on a fresh install, so
you are not left owning extra objects. Later upgrades do not revisit them:
`volumeClaimTemplates` is immutable once a StatefulSet exists, the controller
only creates claims that are missing, and nothing deletes them — the claims are
not part of the Helm release, and the StatefulSet's claim retention policy
defaults to keeping them on both deletion and scale-down. Each `claimRef`
becomes an ordinary binding once its claim appears and stays that way.

With `storage.enabled: false`, the default, the pods use `emptyDir` and there
is nothing to preserve: run the upgrade and let the pods come back empty.

Delete the old StatefulSets first even then, and wait for their pods. Helm
creates the new resources before deleting the old ones, so the two generations
overlap and collide on their ZooKeeper identities. The server that arrives
second retries for 60 seconds and then crash-loops until a later attempt wins.
An ungraceful exit holds the old identity until its session expires, which
`zookeeper.client.session-timeout` also defaults to 60 seconds.

### Rolling Updates

The StatefulSets support rolling updates. When you update the configuration, pods will be restarted one by one to maintain availability.

#### Cluster Health Readiness Probe

The TabletServer readiness probe performs a two-step check to ensure safe rolling upgrades:

1. **Local TCP port check** — confirms the TabletServer process is up and listening.
2. **Cluster health check** — calls the Coordinator's Cluster Health API to confirm cluster status is GREEN (all replicas
   in-sync, all leaders active) across the cluster.

Only when both steps pass is the pod marked as Ready, allowing the StatefulSet controller to proceed to the next pod.
If the Coordinator does not support the Cluster Health API (e.g., during a mixed-version upgrade from an older version),
the probe immediately falls back to TCP-only port readiness.

You can tune the probe parameters in your values:

```yaml
tablet:
  readinessProbe:
    # Timeout in ms for the RPC call to Coordinator (default: 5000)
    rpcTimeoutMs: 5000
    # Standard Kubernetes probe parameters (tuned for recovery checks)
    failureThreshold: 200
    timeoutSeconds: 10
    initialDelaySeconds: 15
    periodSeconds: 5
```

| Parameter          | Default | Description                                                                                                                                    |
|--------------------|---------|------------------------------------------------------------------------------------------------------------------------------------------------|
| `rpcTimeoutMs`     | `5000`  | Timeout in milliseconds for the RPC call to the Coordinator.                                                                                   |
| `failureThreshold` | `360`   | Max consecutive probe failures before marking the pod as unready. With `periodSeconds=5`, this allows up to ~30 minutes for recovery.          |
| `periodSeconds`    | `5`     | How often the probe runs.                                                                                                                      |

:::note
The Coordinator should be upgraded **after** all TabletServers are fully upgraded and recovered.
:::

### Coordinator High Availability

Set `coordinator.numberOfReplicas` above `1` to run the CoordinatorServer with high availability.
One replica is elected leader. The others run as warm standbys and take over through leader
election when the leader fails. The default is `1`, so high availability is opt-in.

```yaml
coordinator:
  numberOfReplicas: 3
  podDisruptionBudget:
    enabled: true
    maxUnavailable: 1
```

#### Coordinator Readiness Probe

A standby coordinator binds the same client port as the leader, so a TCP check cannot tell a
healthy standby from a hung one. The coordinator readiness probe instead sends a cluster health
request to the local server, and the answer tells the probe the server's role:

- The **leader** answers. It is Ready with any cluster health status, so a coordinator rollout
  does not depend on TabletServer health. The TabletServer probes already hold a rolling upgrade
  until the cluster has recovered.
- A **standby** rejects the request, which shows that it handles requests. The probe then asks
  the other coordinator pods, through their headless Service DNS names, for the cluster
  description. The standby becomes Ready once the leader lists the pod's advertised address
  among the standby coordinators. The leader lists a coordinator while its ZooKeeper
  registration exists. A rolling update therefore stops at a restarted pod when no leader
  answers, or when the leader does not see the pod. The probe asks all other coordinators at
  once, so a hung coordinator cannot use up the probe timeout before the leader is asked.
  After an unclean exit, the old registration stays until its ZooKeeper session expires
  (`zookeeper.client.session-timeout`, 60 seconds by default). A pod that restarts within that
  time can become Ready on the old registration.

The role check runs only while a pod starts. Once it passes, or once the
`healthCheckTimeoutSeconds` budget (20 minutes by default) runs out, the probe switches to a
TCP-only check for the rest of the pod's life. A later ZooKeeper outage therefore cannot mark
every coordinator NotReady at the same time. The probe parameters are the same as the
TabletServer ones, under `coordinator.readinessProbe.*`.

When the client listener enforces SASL, both readiness probes need a credential. The chart
fails to render if either one has none. Set `healthCheckAuth` on both
`coordinator.readinessProbe` and `tablet.readinessProbe`, or keep the credential out of the
StatefulSet spec by reading it from a Secret into the `READINESS_HEALTH_CHECK_AUTH` env var,
which the probe reads:

```yaml
secrets:
  env:
    - name: READINESS_HEALTH_CHECK_AUTH
      secretName: fluss-probe-auth
      key: health-check-auth  # e.g. client.security.protocol:SASL;client.sasl.mechanism:PLAIN;...
```

An entry in `secrets.env` reaches both components. A `READINESS_HEALTH_CHECK_AUTH` entry in
`coordinator.extraEnv` or `tablet.extraEnv` covers that component only. The chart cannot see
variables loaded through `envFrom`, so they do not satisfy this check.

The probe script ships inside the Fluss image, so this chart version needs an image whose
`readiness-check.sh` supports the coordinator role (Fluss 1.1 or later). A standby probe that
finds no leader that lists it, while another coordinator runs a version without the cluster
description API, falls back to the TCP-only check at once.
An older image ships a `readiness-check.sh`
that ignores the role and runs the TabletServer check against the coordinator. That check
expects a TabletServer at the probed address and fails on any coordinator, leader or standby.
Every coordinator pod then stays NotReady until the `healthCheckTimeoutSeconds` budget expires
and the probe falls back to the TCP-only check. The rollout completes, but each coordinator pod
waits out the full budget, one after another. Images without
`readiness-check.sh` never become Ready under this chart. Upgrade the chart and the image
together, or lower `healthCheckTimeoutSeconds` for the transition rollout. An older chart with a
newer image keeps its TCP-only coordinator probe and is not affected.

#### Running More Than One Replica

- **Client bootstrap:** list every coordinator replica in `bootstrap.servers`, for example
  `coordinator-server-0.coordinator-server-hs.<ns>:9124,coordinator-server-1.coordinator-server-hs.<ns>:9124,coordinator-server-2.coordinator-server-hs.<ns>:9124`.
  A standby answers client requests with `NotCoordinatorLeaderException` and clients retry the
  other bootstrap addresses, so any live replica in the list keeps bootstrap working during a
  failover.
- **Checking the replicas:** `Admin.describeCluster()` returns the leader as
  `getCoordinatorServer()` and the other registered replicas as `getCoordinatorStandbys()` (see
  [Cluster Inspection](../apis/java/index.md#cluster-inspection)). A listed standby is registered
  with ZooKeeper. Whether it is also serving requests is what its readiness probe reports.
- **PodDisruptionBudget:** enable `coordinator.podDisruptionBudget` with `maxUnavailable: 1` so
  voluntary disruptions (node drains) never take down more than one coordinator at a time.
- **Rolling updates:** the StatefulSet updates one pod at a time, from the highest ordinal down.
  When the leader restarts, a standby takes over through leader election. The restarted pod
  rejoins as a standby and becomes Ready once the new leader lists it.
- **Spreading:** use `coordinator.affinity` or `coordinator.topologySpreadConstraints` to keep
  replicas on separate nodes or zones. Replicas on the same node share its failure domain.

## Custom Container Images

### Building Custom Images

To build and use custom Fluss images:

1. Build the project with Maven:
```bash
mvn clean package -DskipTests
```

2. Build the Docker image:
```bash
# Copy build artifacts
cp -r build-target/* docker/fluss/build-target

# Build image
cd docker
docker build -t my-registry/fluss:custom-tag .
```

3. Use in Helm values:
```yaml
image:
  registry: my-registry
  repository: fluss
  tag: custom-tag
  pullPolicy: Always
```

## Monitoring and Observability

### Health Checks

The chart includes liveness and readiness probes. Liveness uses a TCP socket check:

```yaml
livenessProbe:
  tcpSocket:
    port: 9124
  initialDelaySeconds: 10
  periodSeconds: 3
  failureThreshold: 100
```

Readiness depends on the server role. TabletServers check cluster health before reporting
Ready, so a rolling upgrade waits for recovery (see
[Cluster Health Readiness Probe](#cluster-health-readiness-probe)). CoordinatorServers check
whether they are the leader or a standby that the leader lists (see
[Coordinator Readiness Probe](#coordinator-readiness-probe)).

### Logs

Access logs from different components:

```bash
# Coordinator logs
kubectl logs -l app.kubernetes.io/component=coordinator -f

# Tablet server logs
kubectl logs -l app.kubernetes.io/component=tablet -f

# Specific pod logs
kubectl logs coordinator-server-0 -f
kubectl logs tablet-server-0 -f
```

## Troubleshooting

### Common Issues

#### Pod Startup Issues

**Symptoms**: Pods stuck in `Pending` or `CrashLoopBackOff` state

**Solutions**:
```bash
# Check pod events
kubectl describe pod <pod-name>

# Check resource availability
kubectl describe nodes

# Verify ZooKeeper connectivity
kubectl exec -it <fluss-pod> -- nc -zv <zookeeper-host> 2181
```

#### Image Pull Errors

**Symptoms**: `ImagePullBackOff` or `ErrImagePull`

**Solutions**:
- Verify image repository and tag exist
- Check pull secrets configuration
- Ensure network connectivity to registry


#### Connection Issues

**Symptoms**: Clients cannot connect to Fluss cluster

**Solutions**:
```bash
# Check service endpoints
kubectl get endpoints

# Test network connectivity
kubectl exec -it <client-pod> -- nc -zv <fluss-service> 9124

# Verify DNS resolution
kubectl exec -it <client-pod> -- nslookup <fluss-service>
```

### Debug Commands

```bash
# Get all resources
kubectl get all -l app.kubernetes.io/name=fluss

# Check configuration
kubectl get configmap fluss-conf-file -o yaml


# Get detailed pod information
kubectl get pods -o wide -l app.kubernetes.io/name=fluss
```
