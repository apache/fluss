#
# Licensed to the Apache Software Foundation (ASF) under one
# or more contributor license agreements.  See the NOTICE file
# distributed with this work for additional information
# regarding copyright ownership.  The ASF licenses this file
# to you under the Apache License, Version 2.0 (the
# "License"); you may not use this file except in compliance
# with the License.  You may obtain a copy of the License at
#
#      http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
{{/*
The listener model: every listener a pod binds, fully resolved, plus the errors
and warnings found while reading the values. "fluss.listeners.model", at the end
of this file, builds it; the helpers before it are its steps, in the order a
reader needs them.

It is the only reader of listeners.*, security.tls, security.internal,
security.client, security.additional and <component>.listeners.additional, and it reads each of
those maps once: every check runs where its value is read, so each error names
the key that causes it. It reads security.tls through "fluss.tls.model" in
_tls.tpl. The listener outputs in _listeners_outputs.tpl, the TLS outputs in
_tls.tpl, the JAAS and SASL helpers, and the chart validation all fill their part
from it.

Shape:
  listeners:              INTERNAL, CLIENT, then listeners.additional sorted by name
    - name                Fluss listener name
      port                bind port
      portName            Kubernetes port name
      tls                 true when the listener is in security.tls.listeners
      security            how the listener authenticates; protocol is its security.protocol.map value:
                            { protocol: SASL, mechanism: plain, users: [ ... ] }
                                chart-managed SASL; users are { username, password } or
                                { existingSecret }, and the JAAS env vars and sections are
                                written from them, INTERNAL and CLIENT included
                            { protocol: mTLS, mtls: true }
                                chart-managed mTLS (mtls.enabled); clients present a
                                certificate that the server checks against the CA file
                            { protocol: X }    any other protocol (PLAINTEXT when unset)
      env                 per component, the FLUSS_ADVERTISED_LISTENER_* env vars as
                          { name: value } in Kubernetes $(VAR) syntax: the only copy of
                          each address. One variable for a shared address, one per
                          ordinal (<NAME>__<ordinal>) for per-pod addresses
      advertised          per component, ${VAR} references to those env vars:
                            "ref"         the same address for every pod, however many there are
                            [ref, ...]    one entry per ordinal, from per-ordinal values; a pod
                                          past the end stops at start
                            ""            not in advertised.listeners
                          Shared or per-pod is decided from the values, never from the
                          replica count, which can change outside Helm
  protocolMap             security.protocol.map value; "" when the chart does not write it
  tls                     from security.tls:
    listeners             names of the listeners that use TLS; empty means no TLS
    secretName            Secret with the certificate files, mounted at mountPath
    mountPath             /etc/fluss/tls
    certificatePath       the PEM server certificate file under mountPath; "" with a keystore
    keyPath               its PEM private key file; "" with a keystore
    keystorePath          the keystore file with certificate and key; "" with PEM files
    caPath                the PEM CA file; "" with a truststore or an empty caKey
    truststorePath        the truststore file; "" when security.tls.existingSecret.truststoreKey is empty
    storeType             JKS or PKCS12, the type of the keystore and the truststore
    keystorePasswordEnv   env var with the keystore password; "" without a keystore password
    truststorePasswordEnv env var with the truststore password; "" without one
    env                   the password env vars, as [ { name, secretName, key } ]
  errors                  render errors, reported at the key that causes them
  warnings                render warnings

Example (release fluss), with:
  listeners:
    additional:
      EXTERNAL: { port: 9125 }
      EXTRA:    { port: 9126 }
  security:
    tls: { listeners: [CLIENT, EXTERNAL], existingSecret: { name: fluss-server-tls } }
    internal: { sasl: { mechanism: plain } }               # no user set: the chart generates one
    client:   { sasl: { mechanism: plain, plain: { users: [ { username: app, password: app-pass } ] } } }
    additional:
      EXTERNAL: { sasl: { mechanism: plain, plain: { users: [ { existingSecret: { name: fluss-external } } ] } } }
      EXTRA:    { protocol: MY_PLUGIN }
  tablet:
    numberOfReplicas: 3
    listeners:
      additional:
        EXTERNAL: { advertisedHosts: [tablet-0.example.com, tablet-1.example.com, tablet-2.example.com] }
  coordinator:
    numberOfReplicas: 1
    listeners:
      additional:
        EXTERNAL: { advertisedHost: coordinator.example.com }
  ->
  listeners:
    - name: INTERNAL
      port: 9123
      portName: internal
      tls: false
      security: { protocol: SASL, mechanism: plain, users: [ { username: fluss-internal-user-fluss, password: <sha256 of "fluss-internal-password-fluss"> } ] }
      env:
        tablet:      { FLUSS_ADVERTISED_LISTENER_INTERNAL: "$(POD_IP):9123" }
        coordinator: { FLUSS_ADVERTISED_LISTENER_INTERNAL: "$(POD_IP):9123" }
      advertised: { tablet: "", coordinator: "" }
    - name: CLIENT
      port: 9124
      portName: client
      tls: true
      security: { protocol: SASL, mechanism: plain, users: [ { username: app, password: app-pass } ] }
      env:
        tablet:      { FLUSS_ADVERTISED_LISTENER_CLIENT: "$(POD_NAME).tablet-server-hs.$(POD_NAMESPACE).svc.cluster.local:9124" }
        coordinator: { FLUSS_ADVERTISED_LISTENER_CLIENT: "$(POD_NAME).coordinator-server-hs.$(POD_NAMESPACE).svc.cluster.local:9124" }
      advertised:
        tablet:      "${FLUSS_ADVERTISED_LISTENER_CLIENT}"
        coordinator: "${FLUSS_ADVERTISED_LISTENER_CLIENT}"
    - name: EXTERNAL
      port: 9125
      portName: external
      tls: true
      security: { protocol: SASL, mechanism: plain, users: [ { existingSecret: { name: fluss-external } } ] }
      env:
        tablet:
          FLUSS_ADVERTISED_LISTENER_EXTERNAL__0: tablet-0.example.com:9125
          FLUSS_ADVERTISED_LISTENER_EXTERNAL__1: tablet-1.example.com:9125
          FLUSS_ADVERTISED_LISTENER_EXTERNAL__2: tablet-2.example.com:9125
        coordinator: { FLUSS_ADVERTISED_LISTENER_EXTERNAL: coordinator.example.com:9125 }
      advertised:
        tablet:      ["${FLUSS_ADVERTISED_LISTENER_EXTERNAL__0}", "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__1}", "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__2}"]
        coordinator: "${FLUSS_ADVERTISED_LISTENER_EXTERNAL}"
    - name: EXTRA
      port: 9126
      portName: extra
      tls: false
      security: { protocol: MY_PLUGIN }
      env:
        tablet:      { FLUSS_ADVERTISED_LISTENER_EXTRA: "$(POD_NAME).tablet-server-hs.$(POD_NAMESPACE).svc.cluster.local:9126" }
        coordinator: { FLUSS_ADVERTISED_LISTENER_EXTRA: "$(POD_NAME).coordinator-server-hs.$(POD_NAMESPACE).svc.cluster.local:9126" }
      advertised:
        tablet:      "${FLUSS_ADVERTISED_LISTENER_EXTRA}"
        coordinator: "${FLUSS_ADVERTISED_LISTENER_EXTRA}"
  protocolMap: INTERNAL:SASL,CLIENT:SASL,EXTERNAL:SASL,EXTRA:MY_PLUGIN
  tls:
    listeners: [CLIENT, EXTERNAL]
    secretName: fluss-server-tls
    mountPath: /etc/fluss/tls
    certificatePath: /etc/fluss/tls/tls.crt
    keyPath: /etc/fluss/tls/tls.key
    keystorePath: ""
    caPath: /etc/fluss/tls/ca.crt
    truststorePath: ""
    storeType: PKCS12
    keystorePasswordEnv: ""
    truststorePasswordEnv: ""
    env: []
  errors: []
  warnings: []
*/}}

{{/*
Kubernetes cluster domain used in chart-owned in-cluster FQDNs.
Usage:
  include "fluss.listeners.clusterDomain" .
Example:
  clusterDomain unset          -> cluster.local
  clusterDomain: example.local -> example.local
*/}}
{{- define "fluss.listeners.clusterDomain" -}}
{{- .Values.clusterDomain | default "cluster.local" | toString | trim -}}
{{- end -}}

{{/*
Errors for unknown keys in a values map, as a YAML array; empty when all keys
are known.
Usage:
  include "fluss.listeners.unknownKeys" (dict "map" $m "allowed" (list "port") "path" "listeners.additional.EXTRA") | fromYamlArray
Example, with map { port: 9126, advertiseHost: x }, allowed [port, advertisedHost, advertisedPort]
and path listeners.additional.EXTRA:
  -> [ "listeners.additional.EXTRA.advertiseHost is not a known key; allowed: port, advertisedHost, advertisedPort" ]
*/}}
{{- define "fluss.listeners.unknownKeys" -}}
{{- $errors := list -}}
{{- $allowed := .allowed -}}
{{- $path := .path -}}
{{- range $key, $_ := .map -}}
{{- if not (has $key $allowed) -}}
{{- $errors = append $errors (printf "%s.%s is not a known key; allowed: %s" $path $key (join ", " $allowed)) -}}
{{- end -}}
{{- end -}}
{{- toYaml ($errors | default list) -}}
{{- end -}}

{{/*
Number of unique stringified items in a list.
Usage:
  include "fluss.listeners.uniqueCount" $list
Example: [a, b, a] -> 2
*/}}
{{- define "fluss.listeners.uniqueCount" -}}
{{- $seen := dict -}}
{{- range $item := . -}}
{{- $_ := set $seen ($item | toString) true -}}
{{- end -}}
{{- len $seen -}}
{{- end -}}

{{/*
The env vars and advertised entry of one listener on one component. A shared
address (the same for every pod, however many there are) is one variable,
FLUSS_ADVERTISED_LISTENER_<NAME>. Per-pod addresses, from per-ordinal values,
are one variable per ordinal, FLUSS_ADVERTISED_LISTENER_<NAME>__<ordinal> (the
double underscore cannot clash with another listener's name), even with a
single entry, so that a pod with no entry stops at start. Env values use
Kubernetes $(VAR) syntax, so the shell token ${NODE_IP} becomes $(NODE_IP).
Usage:
  include "fluss.listeners.model.publish" (dict "name" "CLIENT" "shared" $address) | fromYaml
  include "fluss.listeners.model.publish" (dict "name" "EXTERNAL" "perPod" $addresses) | fromYaml
Example (name EXTERNAL):
  shared "coordinator.example.com:9125"
  -> env:        { FLUSS_ADVERTISED_LISTENER_EXTERNAL: coordinator.example.com:9125 }
     advertised: "${FLUSS_ADVERTISED_LISTENER_EXTERNAL}"
  perPod [ "tablet-0.example.com:9125", "tablet-1.example.com:9125" ]
  -> env:        { FLUSS_ADVERTISED_LISTENER_EXTERNAL__0: tablet-0.example.com:9125,
                   FLUSS_ADVERTISED_LISTENER_EXTERNAL__1: tablet-1.example.com:9125 }
     advertised: [ "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__0}", "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__1}" ]
*/}}
{{- define "fluss.listeners.model.publish" -}}
{{- $env := dict -}}
{{- $advertised := "" -}}
{{- if .perPod -}}
{{- $refs := list -}}
{{- range $i, $address := .perPod -}}
{{- $var := printf "FLUSS_ADVERTISED_LISTENER_%s__%d" $.name $i -}}
{{- $_ := set $env $var ($address | replace "${NODE_IP}" "$(NODE_IP)") -}}
{{- $refs = append $refs (printf "${%s}" $var) -}}
{{- end -}}
{{- $advertised = $refs -}}
{{- else -}}
{{- $var := printf "FLUSS_ADVERTISED_LISTENER_%s" .name -}}
{{- $_ := set $env $var (.shared | replace "${NODE_IP}" "$(NODE_IP)") -}}
{{- $advertised = printf "${%s}" $var -}}
{{- end -}}
{{- toYaml (dict "env" $env "advertised" $advertised) -}}
{{- end -}}

{{/*
In-cluster address of a listener on each component's pods: the pod FQDN on the
component's headless Service, in Kubernetes $(VAR) syntax, with the given port.
Usage:
  include "fluss.listeners.model.podAddress" (dict "ctx" . "port" 9124) | fromYaml
Example (port 9124, default clusterDomain):
  -> { tablet: "$(POD_NAME).tablet-server-hs.$(POD_NAMESPACE).svc.cluster.local:9124",
       coordinator: "$(POD_NAME).coordinator-server-hs.$(POD_NAMESPACE).svc.cluster.local:9124" }
*/}}
{{- define "fluss.listeners.model.podAddress" -}}
{{- $domain := include "fluss.listeners.clusterDomain" .ctx -}}
{{- /* Service helpers, not the bare suffix: uniqueResourceNames prefixes the headless Services. */ -}}
{{- toYaml (dict
      "tablet" (printf "$(POD_NAME).%s.$(POD_NAMESPACE).svc.%s:%d" (include "fluss.tablet.serviceName" .ctx) $domain (.port | int))
      "coordinator" (printf "$(POD_NAME).%s.$(POD_NAMESPACE).svc.%s:%d" (include "fluss.coordinator.serviceName" .ctx) $domain (.port | int))) -}}
{{- end -}}

{{/*
Replica count of each component.
Usage:
  include "fluss.listeners.model.replicas" . | fromYaml
Example, with default values -> { tablet: 3, coordinator: 1 }
*/}}
{{- define "fluss.listeners.model.replicas" -}}
{{- toYaml (dict "tablet" (.Values.tablet.numberOfReplicas | int) "coordinator" (.Values.coordinator.numberOfReplicas | default 1 | int)) -}}
{{- end -}}

{{/*
The mechanism of one listener's chart-managed SASL, from its sasl values, and
the error when it is not supported. Shared by every listener.
Usage:
  include "fluss.listeners.model.saslMechanism" (dict "path" "security.client" "sasl" $sasl) | fromYaml
Example (path security.client):
  sasl { mechanism: PLAIN } -> { mechanism: plain, errors: [] }
  sasl { mechanism: scram } -> { mechanism: scram, errors: [ "security.client.sasl.mechanism must be empty or: plain" ] }
*/}}
{{- define "fluss.listeners.model.saslMechanism" -}}
{{- $errors := list -}}
{{- $sasl := .sasl | default dict -}}
{{- $mechanism := "" -}}
{{- if kindIs "map" $sasl -}}
{{- $mechanism = index $sasl "mechanism" | default "" | toString | lower | trim -}}
{{- end -}}
{{- if not (has $mechanism (list "" "plain")) -}}
{{- $errors = append $errors (printf "%s.sasl.mechanism must be empty or: plain" .path) -}}
{{- end -}}
{{- toYaml (dict "mechanism" $mechanism "errors" ($errors | default list)) -}}
{{- end -}}

{{/*
The security object of a model entry: the listener's security.protocol.map
value and, only when that is SASL, its chart-managed SASL mechanism and users,
or, mTLS when enabled. SASL and mTLS settings therefore cannot
disagree with the protocol; a listener cannot set both (see
"fluss.listeners.model.mtls").
Usage:
  include "fluss.listeners.model.securityEntry" (dict "mechanism" "plain" "users" $users) | fromYaml
  include "fluss.listeners.model.securityEntry" (dict "mechanism" "" "mtls" true) | fromYaml
  include "fluss.listeners.model.securityEntry" (dict "mechanism" "" "protocol" "MY_PLUGIN") | fromYaml
Example:
  mechanism plain, users [ { username: app, password: app-pass } ]
  -> { protocol: SASL, mechanism: plain, users: [ { username: app, password: app-pass } ] }
  mechanism "", mtls true          -> { protocol: mTLS, mtls: true }
  mechanism "", protocol MY_PLUGIN -> { protocol: MY_PLUGIN }
  mechanism "", no protocol        -> { protocol: PLAINTEXT }
*/}}
{{- define "fluss.listeners.model.securityEntry" -}}
{{- if ne (.mechanism | default "") "" -}}
{{- toYaml (dict "protocol" "SASL" "mechanism" .mechanism "users" (.users | default list)) -}}
{{- else if .mtls -}}
{{- toYaml (dict "protocol" "mTLS" "mtls" true) -}}
{{- else -}}
{{- toYaml (dict "protocol" (.protocol | default "PLAINTEXT")) -}}
{{- end -}}
{{- end -}}

{{/*
The mTLS switch of one listener, from its mtls values, and the errors in them.
A missing or null mtls block means mTLS off, the same as the default. A listener
with chart-managed SASL cannot also use mTLS, and an mTLS listener must use TLS,
which the server also checks at start. Shared by every listener.
Usage:
  include "fluss.listeners.model.mtls" (dict "path" "security.client" "name" "CLIENT" "mtls" $mtls "mechanism" $mechanism "tlsListeners" $tlsListeners) | fromYaml
Example (path security.client, name CLIENT):
  mtls { enabled: true }, mechanism "", tlsListeners [INTERNAL, CLIENT] -> { enabled: true, errors: [] }
  mtls null                                                            -> { enabled: false, errors: [] }
  mtls { enabled: true }, mechanism plain
  -> errors: [ "security.client sets both sasl.mechanism and mtls.enabled; set one of them" ]
  mtls { enabled: true }, tlsListeners [INTERNAL]
  -> errors: [ "security.client.mtls.enabled needs TLS on CLIENT; add CLIENT to security.tls.listeners" ]
*/}}
{{- define "fluss.listeners.model.mtls" -}}
{{- $errors := list -}}
{{- $mtls := .mtls | default dict -}}
{{- $enabled := false -}}
{{- if not (kindIs "map" $mtls) -}}
{{- $errors = append $errors (printf "%s.mtls must be a map, for example { enabled: true }" .path) -}}
{{- else -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $mtls "allowed" (list "enabled") "path" (printf "%s.mtls" .path)) | fromYamlArray) -}}
{{- $enabled = eq (index $mtls "enabled" | toString | lower | trim) "true" -}}
{{- end -}}
{{- if $enabled -}}
{{- if ne (.mechanism | default "") "" -}}
{{- $errors = append $errors (printf "%s sets both sasl.mechanism and mtls.enabled; set one of them" .path) -}}
{{- end -}}
{{- if not (has .name .tlsListeners) -}}
{{- $errors = append $errors (printf "%s.mtls.enabled needs TLS on %s; add %s to security.tls.listeners" .path .name .name) -}}
{{- end -}}
{{- end -}}
{{- toYaml (dict "enabled" $enabled "errors" ($errors | default list)) -}}
{{- end -}}

{{/*
Errors that do not belong to one listener: an empty cluster domain, and the
listener keys set in configurationOverrides that the chart always writes.
Usage:
  include "fluss.listeners.model.globalErrors" . | fromYamlArray
Example:
  default values                                        -> []
  configurationOverrides: { bind.listeners: "..." }     -> [ "configurationOverrides cannot set bind.listeners; ..." ]
*/}}
{{- define "fluss.listeners.model.globalErrors" -}}
{{- $errors := list -}}

{{- /* The cluster domain is part of every in-cluster advertised address. */ -}}
{{- if eq (include "fluss.listeners.clusterDomain" .) "" -}}
{{- $errors = append $errors "clusterDomain must not be empty" -}}
{{- end -}}

{{- /* The chart always writes bind.listeners and advertised.listeners. */ -}}
{{- $overrides := .Values.configurationOverrides | default dict -}}
{{- if hasKey $overrides "bind.listeners" -}}
{{- $errors = append $errors "configurationOverrides cannot set bind.listeners; the chart always writes it from listeners.* values" -}}
{{- end -}}
{{- if hasKey $overrides "advertised.listeners" -}}
{{- $errors = append $errors "configurationOverrides cannot set advertised.listeners; the chart always writes it from listeners.* values" -}}
{{- end -}}

{{- toYaml ($errors | default list) -}}
{{- end -}}

{{/*
The input maps of the additional listeners, each read once: listeners.additional,
security.additional, tablet.listeners.additional and
coordinator.listeners.additional. An entry that names no listener gets an
error, since it would otherwise be ignored.
Usage:
  include "fluss.listeners.model.inputs" . | fromYaml
Example, with:
  listeners.additional: { EXTRA: { port: 9126 } }
  security.additional: { EXTRA: { protocol: MY_PLUGIN }, GHOST: { protocol: X } }
  ->
  additional:  { EXTRA: { port: 9126 } }
  security:    { EXTRA: { protocol: MY_PLUGIN }, GHOST: { protocol: X } }
  tablet:      {}
  coordinator: {}
  errors: [ "security.additional.GHOST has no matching listeners.additional.GHOST" ]
*/}}
{{- define "fluss.listeners.model.inputs" -}}
{{- $errors := list -}}

{{- /* listeners.additional: the listeners themselves. */ -}}
{{- $additional := .Values.listeners.additional | default dict -}}

{{- /* <component>.listeners.additional: per-component overrides of existing listeners. */ -}}
{{- $overrides := dict -}}
{{- range $component := list "tablet" "coordinator" -}}
{{- $map := dig "listeners" "additional" dict (index $.Values $component | default dict) | default dict -}}
{{- range $name, $_ := $map -}}
{{- if not (hasKey $additional $name) -}}
{{- $errors = append $errors (printf "%s.listeners.additional.%s has no matching listeners.additional.%s" $component $name $name) -}}
{{- end -}}
{{- end -}}
{{- $_ := set $overrides $component $map -}}
{{- end -}}

{{- /* security.additional: the security of existing listeners. */ -}}
{{- $security := .Values.security.additional | default dict -}}
{{- range $name, $_ := $security -}}
{{- if not (hasKey $additional $name) -}}
{{- $errors = append $errors (printf "security.additional.%s has no matching listeners.additional.%s" $name $name) -}}
{{- end -}}
{{- end -}}

{{- toYaml (dict "additional" $additional "security" $security "tablet" $overrides.tablet "coordinator" $overrides.coordinator "errors" ($errors | default list)) -}}
{{- end -}}

{{/*
The built-in listeners, with the errors in their security values. INTERNAL
carries server-to-server traffic. Without TLS it is not in advertised.listeners,
so Fluss advertises its bind address, the pod IP. With TLS it advertises the pod
FQDN, like CLIENT, because a server certificate with DNS names does not cover
the pod IP. Its SASL user is the single resolved user
(security.internal.sasl.plain, else a default generated from the release
name), which servers also use as clients; with mTLS, servers present the
server certificate to each other instead. CLIENT serves in-cluster clients and
the probes, and advertises the pod FQDN.
Usage:
  include "fluss.listeners.model.builtin" (dict "ctx" . "tlsListeners" $tlsListeners) | fromYaml
Example: the INTERNAL and CLIENT entries of the example at the top of this
file, with errors: []. With security.client.sasl: { mechanism: plain } and no users:
  -> errors: [ "security.client.sasl.plain.users must contain at least one user when the matching mechanism is plain" ]
With tlsListeners [INTERNAL, CLIENT] and security.internal.mtls: { enabled: true }:
  -> INTERNAL: { tls: true, security: { protocol: mTLS, mtls: true },
                 env: { tablet: { FLUSS_ADVERTISED_LISTENER_INTERNAL: "$(POD_NAME).tablet-server-hs.$(POD_NAMESPACE).svc.cluster.local:9123" }, coordinator: ... },
                 advertised: { tablet: "${FLUSS_ADVERTISED_LISTENER_INTERNAL}", coordinator: "${FLUSS_ADVERTISED_LISTENER_INTERNAL}" } }
*/}}
{{- define "fluss.listeners.model.builtin" -}}
{{- $ctx := .ctx -}}
{{- $tlsListeners := .tlsListeners -}}
{{- $errors := list -}}
{{- $replicas := include "fluss.listeners.model.replicas" $ctx | fromYaml -}}
{{- $overrides := $ctx.Values.configurationOverrides | default dict -}}

{{- /* INTERNAL: SASL with its single resolved user. */ -}}
{{- $internalSasl := include "fluss.listeners.model.saslMechanism" (dict "path" "security.internal" "sasl" $ctx.Values.security.internal.sasl) | fromYaml -}}
{{- $errors = concat $errors $internalSasl.errors -}}
{{- $internalUsers := list -}}
{{- if eq $internalSasl.mechanism "plain" -}}
{{- if include "fluss.security.sasl.plain.internal.fromSecret" $ctx -}}
{{- $internalUsers = list (dict "existingSecret" $ctx.Values.security.internal.sasl.plain.existingSecret) -}}
{{- else -}}
{{- $internalUsers = list (dict "username" (include "fluss.security.sasl.plain.internal.username" $ctx) "password" (include "fluss.security.sasl.plain.internal.password" $ctx)) -}}
{{- end -}}
{{- end -}}

{{- /* INTERNAL: mTLS. The server rejects every other certificate on an mTLS internal listener, and does not start without super.users. */ -}}
{{- $internalMtls := include "fluss.listeners.model.mtls" (dict "path" "security.internal" "name" "INTERNAL" "mtls" (dig "internal" "mtls" dict $ctx.Values.security) "mechanism" $internalSasl.mechanism "tlsListeners" $tlsListeners) | fromYaml -}}
{{- $errors = concat $errors $internalMtls.errors -}}
{{- if and $internalMtls.enabled (not (hasKey $overrides "super.users")) -}}
{{- $errors = append $errors "security.internal.mtls.enabled needs super.users in configurationOverrides, with the principal of the server certificate (for example User:CN=fluss-server with the default principal mapping rules); the servers authenticate to each other with it" -}}
{{- end -}}

{{- /* INTERNAL: the chart writes client.security.protocol for SASL or mTLS, after configurationOverrides, so a different user value would be dropped. The same value is accepted, as before TLS support. */ -}}
{{- $chartProtocol := ternary "mTLS" "SASL" $internalMtls.enabled -}}
{{- if and (or (ne $internalSasl.mechanism "") $internalMtls.enabled) (hasKey $overrides "client.security.protocol") (ne (toString (get $overrides "client.security.protocol")) $chartProtocol) -}}
{{- $errors = append $errors "configurationOverrides cannot set client.security.protocol while the chart writes it (security.internal.sasl.mechanism or security.internal.mtls.enabled)" -}}
{{- end -}}

{{- /* INTERNAL: without TLS, published as the pod IP on every component and never advertised. With TLS, the pod FQDN, advertised like CLIENT. */ -}}
{{- $internalPort := $ctx.Values.listeners.internal.port | int -}}
{{- $internalTls := has "INTERNAL" $tlsListeners -}}
{{- $internalEnv := dict -}}
{{- $internalAdvertised := dict -}}
{{- if $internalTls -}}
{{- $internalAddress := include "fluss.listeners.model.podAddress" (dict "ctx" $ctx "port" $internalPort) | fromYaml -}}
{{- range $component := list "tablet" "coordinator" -}}
{{- $published := include "fluss.listeners.model.publish" (dict "name" "INTERNAL" "shared" (index $internalAddress $component)) | fromYaml -}}
{{- $_ := set $internalEnv $component $published.env -}}
{{- $_ := set $internalAdvertised $component $published.advertised -}}
{{- end -}}
{{- else -}}
{{- $podIpEnv := dict "FLUSS_ADVERTISED_LISTENER_INTERNAL" (printf "$(POD_IP):%d" $internalPort) -}}
{{- $internalEnv = dict "tablet" $podIpEnv "coordinator" $podIpEnv -}}
{{- $internalAdvertised = dict "tablet" "" "coordinator" "" -}}
{{- end -}}
{{- $internal := dict "name" "INTERNAL" "port" $internalPort "portName" "internal" "tls" $internalTls
      "security" (include "fluss.listeners.model.securityEntry" (dict "mechanism" $internalSasl.mechanism "users" $internalUsers "mtls" $internalMtls.enabled) | fromYaml)
      "env" $internalEnv
      "advertised" $internalAdvertised -}}

{{- /* CLIENT: SASL with a users list, validated like every additional listener's. */ -}}
{{- $clientSasl := include "fluss.listeners.model.saslMechanism" (dict "path" "security.client" "sasl" $ctx.Values.security.client.sasl) | fromYaml -}}
{{- $errors = concat $errors $clientSasl.errors -}}
{{- $clientUsers := dig "sasl" "plain" "users" list ($ctx.Values.security.client | default dict) -}}
{{- if eq $clientSasl.mechanism "plain" -}}
{{- $errors = concat $errors (include "fluss.security.sasl.validatePlainUsersList" (dict "users" $clientUsers "path" "security.client.sasl.plain.users") | splitList "\n" | compact) -}}
{{- end -}}

{{- /* CLIENT: mTLS. The readiness probe presents the server certificate, and with the authorizer enabled the health check needs DESCRIBE on the cluster. */ -}}
{{- $clientMtls := include "fluss.listeners.model.mtls" (dict "path" "security.client" "name" "CLIENT" "mtls" (dig "client" "mtls" dict $ctx.Values.security) "mechanism" $clientSasl.mechanism "tlsListeners" $tlsListeners) | fromYaml -}}
{{- $errors = concat $errors $clientMtls.errors -}}
{{- if and $clientMtls.enabled (eq (index $overrides "authorizer.enabled" | toString | lower | trim) "true") (not (hasKey $overrides "super.users")) -}}
{{- $errors = append $errors "security.client.mtls.enabled with authorizer.enabled needs super.users in configurationOverrides, with the principal of the server certificate (for example User:CN=fluss-server with the default principal mapping rules); the readiness probe presents the server certificate and needs DESCRIBE on the cluster" -}}
{{- end -}}

{{- /* CLIENT: the pod FQDN, shared by every pod of a component. */ -}}
{{- $clientPort := $ctx.Values.listeners.client.port | int -}}
{{- $podAddress := include "fluss.listeners.model.podAddress" (dict "ctx" $ctx "port" $clientPort) | fromYaml -}}
{{- $clientEnv := dict -}}
{{- $clientAdvertised := dict -}}
{{- range $component := list "tablet" "coordinator" -}}
{{- $published := include "fluss.listeners.model.publish" (dict "name" "CLIENT" "shared" (index $podAddress $component)) | fromYaml -}}
{{- $_ := set $clientEnv $component $published.env -}}
{{- $_ := set $clientAdvertised $component $published.advertised -}}
{{- end -}}
{{- $client := dict "name" "CLIENT" "port" $clientPort "portName" "client" "tls" (has "CLIENT" $tlsListeners)
      "security" (include "fluss.listeners.model.securityEntry" (dict "mechanism" $clientSasl.mechanism "users" $clientUsers "mtls" $clientMtls.enabled) | fromYaml)
      "env" $clientEnv
      "advertised" $clientAdvertised -}}

{{- toYaml (dict "listeners" (list $internal $client) "errors" ($errors | default list)) -}}
{{- end -}}

{{/*
Security of one additional listener, from its security.additional.<name>
values (spec; unset means PLAINTEXT): its model security entry (see
"fluss.listeners.model.securityEntry"), and the errors in those values. SASL
users are validated like CLIENT's.
Usage:
  include "fluss.listeners.model.security" (dict "name" "EXTRA" "spec" $spec "tlsListeners" $tlsListeners) | fromYaml
Example:
  spec { protocol: MY_PLUGIN }
  -> { security: { protocol: MY_PLUGIN }, errors: [] }
  spec { sasl: { mechanism: plain, plain: { users: [ { username: dev, password: dev-pass } ] } } }
  -> { security: { protocol: SASL, mechanism: plain, users: [ { username: dev, password: dev-pass } ] }, errors: [] }
  spec { mtls: { enabled: true } }, tlsListeners [EXTRA]
  -> { security: { protocol: mTLS, mtls: true }, errors: [] }
  spec { protocol: sasl } (name EXTRA)
  -> errors: [ "security.additional.EXTRA.protocol cannot be SASL; set security.additional.EXTRA.sasl ..." ]
*/}}
{{- define "fluss.listeners.model.security" -}}
{{- $path := printf "security.additional.%s" .name -}}
{{- $errors := list -}}

{{- /* Values: sasl, mtls or protocol, at most one of them. */ -}}
{{- $spec := .spec | default dict -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $spec "allowed" (list "sasl" "mtls" "protocol") "path" $path) | fromYamlArray) -}}
{{- if and (hasKey $spec "sasl") (hasKey $spec "protocol") -}}
{{- $errors = append $errors (printf "%s sets both sasl and protocol; set one of them" $path) -}}
{{- end -}}
{{- if and (hasKey $spec "mtls") (hasKey $spec "protocol") -}}
{{- $errors = append $errors (printf "%s sets both mtls and protocol; set one of them" $path) -}}
{{- end -}}

{{- /* protocol: passed through as-is. An empty one would silently become PLAINTEXT, and a comma or colon would add entries to security.protocol.map, changing other listeners' protocols. SASL needs credentials, so it must come from sasl; mTLS needs the TLS options, so it must come from mtls. */ -}}
{{- $protocol := index $spec "protocol" | default "" | toString | trim -}}
{{- if hasKey $spec "protocol" -}}
{{- if not (regexMatch "^[^,:\\s]+$" $protocol) -}}
{{- $errors = append $errors (printf "%s.protocol must be one protocol name, without commas, colons or whitespace" $path) -}}
{{- else if eq (upper $protocol) "SASL" -}}
{{- $errors = append $errors (printf "%s.protocol cannot be SASL; set %s.sasl so the chart renders the listener's credentials" $path $path) -}}
{{- else if eq (upper $protocol) "MTLS" -}}
{{- $errors = append $errors (printf "%s.protocol cannot be mTLS; set %s.mtls.enabled so the chart renders the TLS options" $path $path) -}}
{{- end -}}
{{- end -}}

{{- /* sasl: the same shape and checks as security.client.sasl. */ -}}
{{- $sasl := include "fluss.listeners.model.saslMechanism" (dict "path" $path "sasl" (index $spec "sasl")) | fromYaml -}}
{{- $errors = concat $errors $sasl.errors -}}
{{- $users := dig "sasl" "plain" "users" list $spec -}}
{{- if eq $sasl.mechanism "plain" -}}
{{- $errors = concat $errors (include "fluss.security.sasl.validatePlainUsersList" (dict "users" $users "path" (printf "%s.sasl.plain.users" $path)) | splitList "\n" | compact) -}}
{{- end -}}

{{- /* mtls: the same shape and checks as security.client.mtls. */ -}}
{{- $mtls := include "fluss.listeners.model.mtls" (dict "path" $path "name" .name "mtls" (index $spec "mtls") "mechanism" $sasl.mechanism "tlsListeners" .tlsListeners) | fromYaml -}}
{{- $errors = concat $errors $mtls.errors -}}

{{- /* The security object: SASL with its users, else mTLS, else the protocol passed through, else PLAINTEXT. */ -}}
{{- $entry := include "fluss.listeners.model.securityEntry" (dict "mechanism" $sasl.mechanism "users" $users "mtls" $mtls.enabled "protocol" $protocol) | fromYaml -}}

{{- toYaml (dict "security" $entry "errors" ($errors | default list)) -}}
{{- end -}}

{{/*
Addressing of one additional listener, per component, from its values (spec)
and its tablet and coordinator overrides: its env vars and advertised entries,
and the errors and warnings in those values. A listener is out-of-cluster as
soon as an advertised host is set for it at any level. Per-ordinal lists
(advertisedHosts, advertisedPorts) are supported for tablets only, until
per-ordinal coordinator addresses are; the address code itself is the same for
both components.
Usage:
  include "fluss.listeners.model.addressing" (dict "ctx" . "name" "EXTERNAL" "port" 9125 "spec" $spec "tablet" $tablet "coordinator" $coordinator) | fromYaml
Without a host, the listener is in-cluster: each component gets its pod FQDN on
the bind port, as EXTRA in the example at the top of this file.
Example (name EXTERNAL, port 9125), with spec { port: 9125 },
tablet { advertisedHosts: [tablet-0.example.com, tablet-1.example.com, tablet-2.example.com] }
and coordinator { advertisedHost: coordinator.example.com }:
  -> env:        { tablet: { FLUSS_ADVERTISED_LISTENER_EXTERNAL__0: tablet-0.example.com:9125, __1: ..., __2: ... },
                   coordinator: { FLUSS_ADVERTISED_LISTENER_EXTERNAL: coordinator.example.com:9125 } }
     advertised: { tablet: [ "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__0}", "${..._EXTERNAL__1}", "${..._EXTERNAL__2}" ],
                   coordinator: "${FLUSS_ADVERTISED_LISTENER_EXTERNAL}" }
     outOfCluster: true, errors: [], warnings: []
*/}}
{{- define "fluss.listeners.model.addressing" -}}
{{- $ctx := .ctx -}}
{{- $name := .name -}}
{{- $spec := .spec -}}
{{- $bindPort := toString .port -}}
{{- $path := printf "listeners.additional.%s" $name -}}
{{- $errors := list -}}
{{- $warnings := list -}}
{{- $replicas := include "fluss.listeners.model.replicas" $ctx | fromYaml -}}
{{- $overrides := dict "tablet" (.tablet | default dict) "coordinator" (.coordinator | default dict) -}}

{{- /* Per-component overrides: known keys only; coordinators have no per-ordinal lists yet. */ -}}
{{- $tabletPath := printf "tablet.listeners.additional.%s" $name -}}
{{- $coordPath := printf "coordinator.listeners.additional.%s" $name -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $overrides.tablet "allowed" (list "advertisedHost" "advertisedHosts" "advertisedPort" "advertisedPorts") "path" $tabletPath) | fromYamlArray) -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $overrides.coordinator "allowed" (list "advertisedHost" "advertisedPort") "path" $coordPath) | fromYamlArray) -}}

{{- /* Out-of-cluster as soon as an advertised host is set at any level. */ -}}
{{- $outOfCluster := not (empty (or (index $spec "advertisedHost") (index $overrides.tablet "advertisedHost") (index $overrides.tablet "advertisedHosts") (index $overrides.coordinator "advertisedHost"))) -}}
{{- $env := dict -}}
{{- $advertised := dict -}}
{{- if $outOfCluster -}}

{{- /* Per component: its pods' addresses, from per-ordinal lists (tablets only) or from its host and port (its override, else the listener's; the port defaults to the bind port). */ -}}
{{- $missingHost := false -}}
{{- range $component := list "tablet" "coordinator" -}}
{{- $override := index $overrides $component -}}
{{- $compPath := printf "%s.listeners.additional.%s" $component $name -}}
{{- $count := index $replicas $component | int -}}
{{- $host := tpl (index $override "advertisedHost" | default (index $spec "advertisedHost") | default "" | toString | trim) $ctx | trim -}}
{{- $port := tpl (index $override "advertisedPort" | default (index $spec "advertisedPort") | default $bindPort | toString | trim) $ctx | trim -}}
{{- $hosts := list -}}
{{- $ports := list -}}
{{- if eq $component "tablet" -}}

{{- /* Tablet per-ordinal lists: lists only (anything else would be ignored), not together with their scalar, one unique, non-empty entry per replica. */ -}}
{{- range $field := list "advertisedHosts" "advertisedPorts" -}}
{{- $raw := index $override $field -}}
{{- if and $raw (not (kindIs "slice" $raw)) -}}
{{- $errors = append $errors (printf "%s.%s must be a list" $compPath $field) -}}
{{- end -}}
{{- end -}}
{{- $rawHosts := index $override "advertisedHosts" | default list -}}
{{- $rawPorts := index $override "advertisedPorts" | default list -}}
{{- if kindIs "slice" $rawHosts -}}
{{- $hosts = $rawHosts -}}
{{- end -}}
{{- if kindIs "slice" $rawPorts -}}
{{- $ports = $rawPorts -}}
{{- end -}}
{{- if and $hosts (index $override "advertisedHost") -}}
{{- $errors = append $errors (printf "%s.advertisedHost and advertisedHosts cannot both be set" $compPath) -}}
{{- end -}}
{{- if and $ports (index $override "advertisedPort") -}}
{{- $errors = append $errors (printf "%s.advertisedPort and advertisedPorts cannot both be set" $compPath) -}}
{{- end -}}
{{- if $hosts -}}
{{- if ne (len $hosts) $count -}}
{{- $errors = append $errors (printf "%s.advertisedHosts length must equal tablet.numberOfReplicas (%d)" $compPath $count) -}}
{{- end -}}
{{- if ne (len $hosts) (include "fluss.listeners.uniqueCount" $hosts | int) -}}
{{- $errors = append $errors (printf "%s.advertisedHosts values must be unique" $compPath) -}}
{{- end -}}
{{- range $i, $h := $hosts -}}
{{- $resolved := tpl ($h | toString) $ctx -}}
{{- /* Fluss accepts an empty host, and would register :<port>. */ -}}
{{- if eq ($resolved | trim) "" -}}
{{- $errors = append $errors (printf "%s.advertisedHosts[%d] must not be empty" $compPath $i) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if $ports -}}
{{- if ne (len $ports) $count -}}
{{- $errors = append $errors (printf "%s.advertisedPorts length must equal tablet.numberOfReplicas (%d)" $compPath $count) -}}
{{- end -}}
{{- if ne (len $ports) (include "fluss.listeners.uniqueCount" $ports | int) -}}
{{- $errors = append $errors (printf "%s.advertisedPorts values must be unique" $compPath) -}}
{{- end -}}
{{- end -}}

{{- /* Tablets sharing one address cannot all be reached: clients connect to each bucket leader directly. */ -}}
{{- if gt $count 1 -}}
{{- $uniqueHosts := and (eq (len $hosts) $count) (eq (len $hosts) (include "fluss.listeners.uniqueCount" $hosts | int)) -}}
{{- $uniquePorts := and (eq (len $ports) $count) (eq (len $ports) (include "fluss.listeners.uniqueCount" $ports | int)) -}}
{{- if not (or $uniqueHosts $uniquePorts) -}}
{{- $warnings = append $warnings (printf "%s advertised host/port is the same for every tablet pod (tablet.numberOfReplicas is %d). Set %s.advertisedHosts or advertisedPorts with one unique entry per replica." $path $count $compPath) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- /* The component's addresses: per pod when per-ordinal values are given (entry i of each list, else its host and port), otherwise one shared address. Decided from the values, not from the replica count, which can change outside Helm. */ -}}
{{- if and (not $hosts) (not $host) -}}
{{- $missingHost = true -}}
{{- end -}}
{{- $published := dict -}}
{{- if or $hosts $ports -}}
{{- $addresses := list -}}
{{- range $i := until (max (len $hosts) (len $ports) | int) -}}
{{- $podHost := $host -}}
{{- if lt $i (len $hosts) -}}
{{- $podHost = tpl (index $hosts $i | toString) $ctx | trim -}}
{{- end -}}
{{- $podPort := $port -}}
{{- if lt $i (len $ports) -}}
{{- $podPort = index $ports $i | toString | trim -}}
{{- end -}}
{{- $addresses = append $addresses (printf "%s:%s" $podHost $podPort) -}}
{{- end -}}
{{- $published = include "fluss.listeners.model.publish" (dict "name" $name "perPod" $addresses) | fromYaml -}}
{{- else -}}
{{- $published = include "fluss.listeners.model.publish" (dict "name" $name "shared" (printf "%s:%s" $host $port)) | fromYaml -}}
{{- end -}}
{{- $_ := set $env $component $published.env -}}
{{- $_ := set $advertised $component $published.advertised -}}
{{- end -}}

{{- /* Every component needs a host. */ -}}
{{- if $missingHost -}}
{{- $errors = append $errors (printf "%s advertises an out-of-cluster address, so every component needs a host: set %s.advertisedHost (or %s.advertisedHost/advertisedHosts and %s.advertisedHost)" $path $path $tabletPath $coordPath) -}}
{{- end -}}

{{- /* Coordinators cannot share an out-of-cluster address: a standby rejects metadata. */ -}}
{{- if gt (index $replicas "coordinator" | int) 1 -}}
{{- $errors = append $errors (printf "%s advertises an out-of-cluster address, which is not supported when coordinator.numberOfReplicas is greater than 1: every coordinator would advertise the same address, and a standby rejects metadata. Per-ordinal coordinator addresses are not supported yet" $path) -}}
{{- end -}}
{{- else -}}

{{- /* In-cluster: the pod FQDN on the bind port, so an advertised port alone has no effect. */ -}}
{{- if or (index $spec "advertisedPort") (index $overrides.tablet "advertisedPort") (index $overrides.tablet "advertisedPorts") (index $overrides.coordinator "advertisedPort") -}}
{{- $errors = append $errors (printf "%s sets an advertised port but no advertisedHost; in-cluster listeners always advertise their bind port, so set an advertisedHost or remove the advertised port" $path) -}}
{{- end -}}
{{- $podAddress := include "fluss.listeners.model.podAddress" (dict "ctx" $ctx "port" .port) | fromYaml -}}
{{- range $component := list "tablet" "coordinator" -}}
{{- $published := include "fluss.listeners.model.publish" (dict "name" $name "shared" (index $podAddress $component)) | fromYaml -}}
{{- $_ := set $env $component $published.env -}}
{{- $_ := set $advertised $component $published.advertised -}}
{{- end -}}
{{- end -}}

{{- toYaml (dict "env" $env "advertised" $advertised "outOfCluster" $outOfCluster "errors" ($errors | default list) "warnings" ($warnings | default list)) -}}
{{- end -}}

{{/*
One additional listener: its model entry,
plus the errors and warnings in its slice of each input map: listeners.additional.<name>
(spec), security.additional.<name> (security) and
<component>.listeners.additional.<name> (tablet, coordinator).
Usage:
  include "fluss.listeners.model.additional" (dict "ctx" . "name" "EXTRA" "spec" $spec "security" $security "tablet" $tablet "coordinator" $coordinator "tlsListeners" $tlsListeners) | fromYaml
Example (name EXTRA), with spec { port: 9126 }, security { protocol: MY_PLUGIN } and tlsListeners []:
  -> entry: { name: EXTRA, port: 9126, portName: extra, tls: false, security: { protocol: MY_PLUGIN },
              env: ..., advertised: ... }
     errors: []
     warnings: []
  With spec {}
  -> errors: [ "listeners.additional.EXTRA.port must be a positive integer" ]
*/}}
{{- define "fluss.listeners.model.additional" -}}
{{- $name := .name -}}
{{- $path := printf "listeners.additional.%s" $name -}}
{{- $errors := list -}}
{{- $warnings := list -}}

{{- /* Name: it becomes part of shell variable names in the start command, and a double underscore would clash with the per-ordinal FLUSS_ADVERTISED_LISTENER_<NAME>__<ordinal> variables. */ -}}
{{- if not (regexMatch "^[A-Z][A-Z0-9]*(_[A-Z0-9]+)*$" $name) -}}
{{- $errors = append $errors (printf "%s: listener names must be upper case letters, digits and single underscores, and start with a letter" $path) -}}
{{- end -}}
{{- if has $name (list "INTERNAL" "CLIENT") -}}
{{- $errors = append $errors (printf "%s: %s is reserved; configure it under listeners.%s" $path $name (lower $name)) -}}
{{- end -}}

{{- /* Values: known keys and a port. */ -}}
{{- $spec := .spec | default dict -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $spec "allowed" (list "port" "advertisedHost" "advertisedPort") "path" $path) | fromYamlArray) -}}
{{- $port := index $spec "port" | default 0 | int -}}
{{- if le $port 0 -}}
{{- $errors = append $errors (printf "%s.port must be a positive integer" $path) -}}
{{- end -}}

{{- /* Security: protocol and chart-managed SASL, from security.additional.<name>. */ -}}
{{- $security := include "fluss.listeners.model.security" (dict "name" $name "spec" .security "tlsListeners" .tlsListeners) | fromYaml -}}
{{- $errors = concat $errors $security.errors -}}

{{- /* Addressing: env vars and advertised entries, per component. */ -}}
{{- $addressing := include "fluss.listeners.model.addressing" (dict "ctx" .ctx "name" $name "port" $port "spec" $spec "tablet" .tablet "coordinator" .coordinator) | fromYaml -}}
{{- $errors = concat $errors $addressing.errors -}}

{{- /* An out-of-cluster listener on PLAINTEXT is unauthenticated outside the cluster. */ -}}
{{- /* Fluss matches protocol names ignoring case, so plaintext is PLAINTEXT too. */ -}}
{{- if and $addressing.outOfCluster (eq (upper $security.security.protocol) "PLAINTEXT") -}}
{{- $warnings = append $warnings (printf "%s advertises an out-of-cluster address with PLAINTEXT; an unauthenticated listener is exposed outside the cluster. Set security.additional.%s.sasl, or keep the listener on a trusted network." $path $name) -}}
{{- end -}}
{{- $warnings = concat $warnings $addressing.warnings -}}

{{- $entry := dict "name" $name "port" $port "portName" ($name | lower | replace "_" "-") "tls" (has $name .tlsListeners)
      "security" $security.security
      "env" $addressing.env
      "advertised" $addressing.advertised -}}

{{- toYaml (dict "entry" $entry "errors" ($errors | default list) "warnings" ($warnings | default list)) -}}
{{- end -}}

{{/*
Errors for bind ports used twice, by two listeners or by a listener and a
metrics reporter. Listeners with an invalid port (0) are skipped; they already
have an error.
Usage:
  include "fluss.listeners.model.portErrors" (dict "ctx" . "listeners" $listeners) | fromYamlArray
Example, with listeners [ { name: CLIENT, port: 9124 }, { name: EXTRA, port: 9124 } ]:
  -> [ "listeners CLIENT and EXTRA both use port 9124" ]
*/}}
{{- define "fluss.listeners.model.portErrors" -}}
{{- $errors := list -}}
{{- $seen := dict -}}
{{- /* dig, not field access: metrics.prometheus or metrics.jmx may be null, which metrics validation reports. */ -}}
{{- $metrics := .ctx.Values.metrics | default dict -}}
{{- $promPort := dig "prometheus" "port" 9249 $metrics | default 9249 | int -}}
{{- $jmxPort := dig "jmx" "port" 9250 $metrics | default 9250 | int -}}
{{- range .listeners -}}
{{- $port := .port | int -}}
{{- if gt $port 0 -}}

{{- /* Another listener on the same port. */ -}}
{{- $key := toString $port -}}
{{- if hasKey $seen $key -}}
{{- $errors = append $errors (printf "listeners %s and %s both use port %d" (index $seen $key) .name $port) -}}
{{- else -}}
{{- $_ := set $seen $key .name -}}
{{- end -}}

{{- /* A metrics reporter on the same port. */ -}}
{{- if eq $port $promPort -}}
{{- $errors = append $errors (printf "listener %s port %d must differ from metrics.prometheus.port" .name $port) -}}
{{- end -}}
{{- if eq $port $jmxPort -}}
{{- $errors = append $errors (printf "listener %s port %d must differ from metrics.jmx.port" .name $port) -}}
{{- end -}}

{{- end -}}
{{- end -}}
{{- toYaml ($errors | default list) -}}
{{- end -}}

{{/*
Builds the listener model described at the top of this file. Build it once
per template file and pass it to the helpers that need it.
Usage:
  include "fluss.listeners.model" . | fromYaml
Example: see the top of this file.
*/}}
{{- define "fluss.listeners.model" -}}
{{- $errors := list -}}
{{- $warnings := list -}}

{{- /* Global checks: the cluster domain, and server keys the chart always writes. */ -}}
{{- $errors = concat $errors (include "fluss.listeners.model.globalErrors" . | fromYamlArray) -}}

{{- /* Inputs: listeners.additional, security.additional and <component>.listeners.additional, each read once. */ -}}
{{- $inputs := include "fluss.listeners.model.inputs" . | fromYaml -}}

{{- /* TLS: the listeners that use it and the certificate files, read before the listeners that check against them. */ -}}
{{- $tls := include "fluss.tls.model" . | fromYaml -}}
{{- $errors = concat $errors $tls.errors -}}
{{- $warnings = concat $warnings $tls.warnings -}}

{{- /* Built-in listeners: INTERNAL and CLIENT, with the errors in their security values. */ -}}
{{- $builtin := include "fluss.listeners.model.builtin" (dict "ctx" . "tlsListeners" $tls.listeners) | fromYaml -}}
{{- $listeners := $builtin.listeners -}}
{{- $errors = concat $errors $builtin.errors -}}

{{- /* Additional listeners, in name order, each given its slice of every input map. */ -}}
{{- range $name, $spec := $inputs.additional -}}
{{- $result := include "fluss.listeners.model.additional" (dict "ctx" $ "name" $name "spec" $spec
      "security" (index $inputs.security $name)
      "tablet" (index $inputs.tablet $name)
      "coordinator" (index $inputs.coordinator $name)
      "tlsListeners" $tls.listeners) | fromYaml -}}
{{- $listeners = append $listeners $result.entry -}}
{{- $errors = concat $errors $result.errors -}}
{{- $warnings = concat $warnings $result.warnings -}}
{{- end -}}

{{- /* Errors found while reading the input maps: entries that name no listener. */ -}}
{{- $errors = concat $errors $inputs.errors -}}

{{- /* Bind ports must be unique across listeners and metrics reporters. */ -}}
{{- $errors = concat $errors (include "fluss.listeners.model.portErrors" (dict "ctx" . "listeners" $listeners) | fromYamlArray) -}}

{{- /* TLS listener names must name a listener, exactly as the server matches them. */ -}}
{{- $names := list -}}
{{- range $listeners -}}
{{- $names = append $names .name -}}
{{- end -}}
{{- range $tls.listeners -}}
{{- if not (has . $names) -}}
{{- $errors = append $errors (printf "security.tls.listeners contains %s, which is not a listener; known listeners: %s" . (join ", " $names)) -}}
{{- end -}}
{{- end -}}

{{- /* TLS on INTERNAL or CLIENT: servers and the readiness probe connect by pod host name, which resolves before the pod is Ready only with publishNotReadyAddresses. */ -}}
{{- if or (has "INTERNAL" $tls.listeners) (has "CLIENT" $tls.listeners) -}}
{{- range $component := list "tablet" "coordinator" -}}
{{- if eq (dig "service" "publishNotReadyAddresses" true (index $.Values $component) | toString) "false" -}}
{{- $errors = append $errors (printf "%s.service.publishNotReadyAddresses must be true while INTERNAL or CLIENT uses TLS; the servers and the readiness probe connect by pod host name, which does not resolve before the pod is Ready otherwise" $component) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- /* security.protocol.map is written with chart-managed SASL or mTLS, or as soon as an additional listener exists, so that no listener falls back to PLAINTEXT by omission. configurationOverrides cannot set it then. */ -}}
{{- $sasl := false -}}
{{- $mtls := false -}}
{{- $entries := list -}}
{{- range $listeners -}}
{{- if ne (dig "security" "mechanism" "" .) "" -}}
{{- $sasl = true -}}
{{- end -}}
{{- if dig "security" "mtls" false . -}}
{{- $mtls = true -}}
{{- end -}}
{{- $entries = append $entries (printf "%s:%s" .name .security.protocol) -}}
{{- end -}}
{{- $protocolMap := "" -}}
{{- if or $sasl $mtls (gt (len $inputs.additional) 0) -}}
{{- $protocolMap = join "," $entries -}}
{{- if hasKey (.Values.configurationOverrides | default dict) "security.protocol.map" -}}
{{- $errors = append $errors "configurationOverrides cannot set security.protocol.map while the chart writes it (chart-managed SASL or mTLS, or listeners.additional); set each listener's protocol through security.* values instead" -}}
{{- end -}}
{{- end -}}

{{- /* mTLS: the servers check client certificates against the CA file or truststore. */ -}}
{{- if and $mtls (not $tls.caPath) (not $tls.truststorePath) -}}
{{- $errors = append $errors "security.tls.existingSecret.caKey or truststoreKey must be set while a listener uses mTLS; the servers check client certificates against these trusted certificates" -}}
{{- end -}}

{{- $tlsOut := omit $tls "errors" "warnings" -}}
{{- toYaml (dict "listeners" ($listeners | default list) "protocolMap" $protocolMap "tls" $tlsOut "errors" ($errors | default list) "warnings" ($warnings | default list)) -}}
{{- end -}}
