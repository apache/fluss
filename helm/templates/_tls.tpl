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
TLS: reads security.tls and writes the TLS options of server.yaml and of the
readiness probe. "fluss.listeners.model" calls "fluss.tls.model" and returns the
result as its tls field. The checks that also need the listeners stay there.
*/}}

{{/*
One TLS store password reference, from security.tls.existingSecret.<field>. An
empty or null value means no password. The Secret name defaults to
existingSecret.name.
Usage:
  include "fluss.tls.password" (dict "field" "keystorePassword" "value" $value "secretName" $secretName) | fromYaml
Example (field keystorePassword, secretName fluss-server-tls):
  value { key: password }                         -> { set: true, secretName: fluss-server-tls, key: password, errors: [] }
  value { name: fluss-tls-password, key: pass }   -> { set: true, secretName: fluss-tls-password, key: pass, errors: [] }
  value null                                      -> { set: false, ... errors: [] }
  value { name: fluss-tls-password }
  -> errors: [ "security.tls.existingSecret.keystorePassword.key must be set; ..." ]
*/}}
{{- define "fluss.tls.password" -}}
{{- $path := printf "security.tls.existingSecret.%s" .field -}}
{{- $errors := list -}}
{{- $value := .value | default dict -}}
{{- if not (kindIs "map" $value) -}}
{{- $errors = append $errors (printf "%s must be a map, for example { name: fluss-tls-password, key: password }" $path) -}}
{{- $value = dict -}}
{{- end -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $value "allowed" (list "name" "key") "path" $path) | fromYamlArray) -}}
{{- $key := index $value "key" | default "" | toString | trim -}}
{{- $set := not (empty $value) -}}
{{- if and $set (not $key) -}}
{{- $errors = append $errors (printf "%s.key must be set; name the key of the password in the Secret %s.name (default: security.tls.existingSecret.name)" $path $path) -}}
{{- end -}}
{{- toYaml (dict "set" $set "secretName" (index $value "name" | default .secretName | toString | trim) "key" $key "errors" ($errors | default list)) -}}
{{- end -}}

{{/*
The TLS settings from security.tls, with their errors and warnings; the fields
are listed in the header of _listeners_model.tpl. A missing or null security.tls
means no TLS.
Usage:
  include "fluss.tls.model" . | fromYaml
Example:
  security.tls: { listeners: [INTERNAL, CLIENT], existingSecret: { name: fluss-server-tls } }
  -> listeners: [INTERNAL, CLIENT], secretName: fluss-server-tls, mountPath: /etc/fluss/tls,
     certificatePath: /etc/fluss/tls/tls.crt, keyPath: /etc/fluss/tls/tls.key, keystorePath: "",
     caPath: /etc/fluss/tls/ca.crt, truststorePath: "", storeType: PKCS12,
     keystorePasswordEnv: "", truststorePasswordEnv: "", env: [], errors: [], warnings: []
  security.tls.existingSecret: { name: fluss-server-tls, keystoreKey: keystore.p12, truststoreKey: truststore.p12,
                                 keystorePassword: { name: fluss-tls-password, key: password } }
  -> certificatePath: "", keyPath: "", keystorePath: /etc/fluss/tls/keystore.p12,
     caPath: "", truststorePath: /etc/fluss/tls/truststore.p12, storeType: PKCS12,
     keystorePasswordEnv: FLUSS_TLS_KEYSTORE_PASSWORD, truststorePasswordEnv: FLUSS_TLS_KEYSTORE_PASSWORD,
     env: [ { name: FLUSS_TLS_KEYSTORE_PASSWORD, secretName: fluss-tls-password, key: password } ]
  security.tls: { listeners: [CLIENT] } (no Secret name)
  -> errors: [ "security.tls.existingSecret.name must be set when security.tls.listeners is not empty; ..." ]
*/}}
{{- define "fluss.tls.model" -}}
{{- $errors := list -}}
{{- $warnings := list -}}
{{- $mountPath := "/etc/fluss/tls" -}}
{{- $tls := dig "tls" dict .Values.security | default dict -}}
{{- if not (kindIs "map" $tls) -}}
{{- $errors = append $errors "security.tls must be a map" -}}
{{- $tls = dict -}}
{{- end -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $tls "allowed" (list "listeners" "existingSecret") "path" "security.tls") | fromYamlArray) -}}

{{- /* listeners: the names, as given; "fluss.listeners.model" checks them. */ -}}
{{- $rawListeners := index $tls "listeners" | default list -}}
{{- $listeners := list -}}
{{- if kindIs "slice" $rawListeners -}}
{{- range $rawListeners -}}
{{- $listeners = append $listeners (toString . | trim) -}}
{{- end -}}
{{- else -}}
{{- $errors = append $errors "security.tls.listeners must be a list of listener names, for example [INTERNAL, CLIENT]" -}}
{{- end -}}

{{- /* existingSecret: the Secret name and the key of each file in it. An empty caKey and truststoreKey leave the trusted certificates unset, so the JVM default trust store applies. */ -}}
{{- $secret := index $tls "existingSecret" | default dict -}}
{{- if not (kindIs "map" $secret) -}}
{{- $errors = append $errors "security.tls.existingSecret must be a map" -}}
{{- $secret = dict -}}
{{- end -}}
{{- $errors = concat $errors (include "fluss.listeners.unknownKeys" (dict "map" $secret "allowed" (list "name" "certificateKey" "keyKey" "caKey" "keystoreKey" "truststoreKey" "storeType" "keystorePassword" "truststorePassword") "path" "security.tls.existingSecret") | fromYamlArray) -}}
{{- $secretName := index $secret "name" | default "" | toString | trim -}}
{{- $certificateKey := index $secret "certificateKey" | default "tls.crt" | toString | trim -}}
{{- $keyKey := index $secret "keyKey" | default "tls.key" | toString | trim -}}
{{- $caKey := index $secret "caKey" | default "" | toString | trim -}}
{{- $keystoreKey := index $secret "keystoreKey" | default "" | toString | trim -}}
{{- $truststoreKey := index $secret "truststoreKey" | default "" | toString | trim -}}
{{- if $listeners -}}
{{- if not $secretName -}}
{{- $errors = append $errors "security.tls.existingSecret.name must be set when security.tls.listeners is not empty; name the Secret that holds the certificate, key and CA files" -}}
{{- end -}}
{{- else if $secretName -}}
{{- $warnings = append $warnings "security.tls.existingSecret.name is set, but security.tls.listeners is empty, so no listener uses TLS and the chart does not mount the Secret. Add listener names to security.tls.listeners to enable TLS." -}}
{{- end -}}

{{- /* A keystore replaces the PEM certificate and key, and a truststore the PEM CA file; the server rejects both for the same material. The PEM keys count as unset at their defaults, so a Secret from cert-manager can hold both. */ -}}
{{- if and $keystoreKey (or (not (has $certificateKey (list "" "tls.crt"))) (not (has $keyKey (list "" "tls.key")))) -}}
{{- $errors = append $errors "security.tls.existingSecret sets keystoreKey together with certificateKey or keyKey; set the keystore or the PEM certificate and key" -}}
{{- end -}}
{{- if and $truststoreKey (not (has $caKey (list "" "ca.crt"))) -}}
{{- $errors = append $errors "security.tls.existingSecret sets truststoreKey together with caKey; set the truststore or the PEM CA file" -}}
{{- end -}}

{{- /* storeType: the type of both stores, as the server names them. */ -}}
{{- $storeType := index $secret "storeType" | default "PKCS12" | toString | upper | trim -}}
{{- if not (has $storeType (list "JKS" "PKCS12")) -}}
{{- $errors = append $errors "security.tls.existingSecret.storeType must be JKS or PKCS12" -}}
{{- end -}}

{{- /* Passwords: the keystore needs one; the truststore uses its own, else the keystore's, else none. Each one is an env var from its Secret. */ -}}
{{- $keystorePassword := include "fluss.tls.password" (dict "field" "keystorePassword" "value" (index $secret "keystorePassword") "secretName" $secretName) | fromYaml -}}
{{- $truststorePassword := include "fluss.tls.password" (dict "field" "truststorePassword" "value" (index $secret "truststorePassword") "secretName" $secretName) | fromYaml -}}
{{- $errors = concat $errors $keystorePassword.errors $truststorePassword.errors -}}
{{- if and $keystoreKey (not $keystorePassword.set) -}}
{{- $errors = append $errors "security.tls.existingSecret.keystorePassword must be set with keystoreKey, for example { name: fluss-tls-password, key: password }" -}}
{{- end -}}
{{- if and $keystorePassword.set (not $keystoreKey) (not $truststoreKey) -}}
{{- $errors = append $errors "security.tls.existingSecret.keystorePassword is set, but keystoreKey and truststoreKey are empty; remove it or set a store" -}}
{{- end -}}
{{- if and $truststorePassword.set (not $truststoreKey) -}}
{{- $errors = append $errors "security.tls.existingSecret.truststorePassword is set, but truststoreKey is empty; remove it or set truststoreKey" -}}
{{- end -}}
{{- $env := list -}}
{{- $keystorePasswordEnv := "" -}}
{{- $truststorePasswordEnv := "" -}}
{{- if and $listeners $keystorePassword.set -}}
{{- $keystorePasswordEnv = "FLUSS_TLS_KEYSTORE_PASSWORD" -}}
{{- $env = append $env (dict "name" $keystorePasswordEnv "secretName" $keystorePassword.secretName "key" $keystorePassword.key) -}}
{{- end -}}
{{- if and $listeners $truststoreKey -}}
{{- if $truststorePassword.set -}}
{{- $truststorePasswordEnv = "FLUSS_TLS_TRUSTSTORE_PASSWORD" -}}
{{- $env = append $env (dict "name" $truststorePasswordEnv "secretName" $truststorePassword.secretName "key" $truststorePassword.key) -}}
{{- else -}}
{{- $truststorePasswordEnv = $keystorePasswordEnv -}}
{{- end -}}
{{- end -}}

{{- /* configurationOverrides: the chart writes config.providers for the password env vars, after configurationOverrides, so a user's value would be dropped. */ -}}
{{- if $env -}}
{{- range $key, $_ := (.Values.configurationOverrides | default dict) -}}
{{- if hasPrefix "config.providers" $key -}}
{{- $errors = append $errors (printf "configurationOverrides cannot set %s while the chart writes it for the TLS store passwords; use secrets.mounts or secrets.env, which the chart adds to the same config.providers lines" $key) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- /* configurationOverrides: only the TLS tuning keys. The chart's lines come after configurationOverrides in server.yaml, so a user's value would be dropped without a message, and the server rejects a keystore next to PEM files. */ -}}
{{- if $listeners -}}
{{- $tuning := list "security.ssl.enabled.protocols" "security.ssl.cipher.suites" "security.ssl.principal.mapping.rules" "security.ssl.reload.interval" "client.security.ssl.enabled.protocols" "client.security.ssl.cipher.suites" "client.security.ssl.reload.interval" "client.security.ssl.endpoint.identification.algorithm" -}}
{{- range $key, $_ := (.Values.configurationOverrides | default dict) -}}
{{- if and (or (hasPrefix "security.ssl." $key) (hasPrefix "client.security.ssl." $key)) (not (has $key $tuning)) -}}
{{- $errors = append $errors (printf "configurationOverrides cannot set %s while security.tls.listeners is not empty; the chart writes the TLS options from security.tls (allowed TLS keys: %s)" $key (join ", " $tuning)) -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- toYaml (dict
      "listeners" $listeners
      "secretName" $secretName
      "mountPath" $mountPath
      "certificatePath" (ternary "" (printf "%s/%s" $mountPath $certificateKey) (ne $keystoreKey ""))
      "keyPath" (ternary "" (printf "%s/%s" $mountPath $keyKey) (ne $keystoreKey ""))
      "keystorePath" (ternary (printf "%s/%s" $mountPath $keystoreKey) "" (ne $keystoreKey ""))
      "caPath" (ternary (printf "%s/%s" $mountPath $caKey) "" (and (ne $caKey "") (eq $truststoreKey "")))
      "truststorePath" (ternary (printf "%s/%s" $mountPath $truststoreKey) "" (ne $truststoreKey ""))
      "storeType" $storeType
      "keystorePasswordEnv" $keystorePasswordEnv
      "truststorePasswordEnv" $truststorePasswordEnv
      "env" $env
      "errors" ($errors | default list)
      "warnings" ($warnings | default list)) -}}
{{- end -}}

{{/*
The certificate file options of one side of a TLS connection, as a YAML array of
"<prefix><option><sep><value>" strings. Part "trust" gives the truststore or CA
file, part "key" the keystore or the certificate and key files. passwordRef is a
printf format for the password env var reference.
Usage:
  include "fluss.tls.files" (dict "tls" $model.tls "part" "trust" "prefix" "security.ssl." "sep" ": " "passwordRef" "${env:%s}") | fromYamlArray
Example, with prefix client.security.ssl., sep ":", passwordRef "${%s}", and a
keystore and truststore with one password:
  part trust
  - client.security.ssl.truststore.path:/etc/fluss/tls/truststore.p12
  - client.security.ssl.truststore.type:PKCS12
  - client.security.ssl.truststore.password:${FLUSS_TLS_KEYSTORE_PASSWORD}
  part key
  - client.security.ssl.keystore.path:/etc/fluss/tls/keystore.p12
  - client.security.ssl.keystore.type:PKCS12
  - client.security.ssl.keystore.password:${FLUSS_TLS_KEYSTORE_PASSWORD}
*/}}
{{- define "fluss.tls.files" -}}
{{- $tls := .tls -}}
{{- $p := .prefix -}}
{{- $sep := .sep -}}
{{- $lines := list -}}
{{- if eq .part "trust" -}}
{{- if $tls.truststorePath -}}
{{- $lines = concat $lines (list (printf "%struststore.path%s%s" $p $sep $tls.truststorePath) (printf "%struststore.type%s%s" $p $sep $tls.storeType)) -}}
{{- if $tls.truststorePasswordEnv -}}
{{- $lines = append $lines (printf "%struststore.password%s%s" $p $sep (printf .passwordRef $tls.truststorePasswordEnv)) -}}
{{- end -}}
{{- else if $tls.caPath -}}
{{- $lines = append $lines (printf "%sca.path%s%s" $p $sep $tls.caPath) -}}
{{- end -}}
{{- else if $tls.keystorePath -}}
{{- $lines = concat $lines (list (printf "%skeystore.path%s%s" $p $sep $tls.keystorePath) (printf "%skeystore.type%s%s" $p $sep $tls.storeType) (printf "%skeystore.password%s%s" $p $sep (printf .passwordRef $tls.keystorePasswordEnv))) -}}
{{- else -}}
{{- $lines = concat $lines (list (printf "%scertificate.path%s%s" $p $sep $tls.certificatePath) (printf "%skey.path%s%s" $p $sep $tls.keyPath)) -}}
{{- end -}}
{{- toYaml ($lines | default list) -}}
{{- end -}}

{{/*
The TLS options of server.yaml, one per line, or empty without TLS. When INTERNAL
uses TLS, the server also connects to other servers over TLS, and presents its own
certificate when INTERNAL uses mTLS. Passwords are ${env:...} references, resolved
through the env config provider ("fluss.secrets.configLines").
Usage:
  include "fluss.tls.config" $model
Example, with model tls { listeners: [INTERNAL, CLIENT], certificatePath: /etc/fluss/tls/tls.crt,
keyPath: /etc/fluss/tls/tls.key, caPath: /etc/fluss/tls/ca.crt } and INTERNAL on mTLS:
  security.ssl.enabled.listeners: INTERNAL,CLIENT
  security.ssl.certificate.path: /etc/fluss/tls/tls.crt
  security.ssl.key.path: /etc/fluss/tls/tls.key
  security.ssl.ca.path: /etc/fluss/tls/ca.crt
  client.security.ssl.enabled: true
  client.security.ssl.ca.path: /etc/fluss/tls/ca.crt
  client.security.protocol: mTLS
  client.security.ssl.certificate.path: /etc/fluss/tls/tls.crt
  client.security.ssl.key.path: /etc/fluss/tls/tls.key
With a keystore, the certificate and key lines are instead:
  security.ssl.keystore.path: /etc/fluss/tls/keystore.p12
  security.ssl.keystore.type: PKCS12
  security.ssl.keystore.password: ${env:FLUSS_TLS_KEYSTORE_PASSWORD}
*/}}
{{- define "fluss.tls.config" -}}
{{- $tls := .tls -}}
{{- if $tls.listeners -}}
{{- $lines := list (printf "security.ssl.enabled.listeners: %s" (join "," $tls.listeners)) -}}
{{- $server := dict "tls" $tls "prefix" "security.ssl." "sep" ": " "passwordRef" "${env:%s}" -}}
{{- $client := dict "tls" $tls "prefix" "client.security.ssl." "sep" ": " "passwordRef" "${env:%s}" -}}
{{- $lines = concat $lines (include "fluss.tls.files" (merge (dict "part" "key") $server) | fromYamlArray) (include "fluss.tls.files" (merge (dict "part" "trust") $server) | fromYamlArray) -}}
{{- range .listeners -}}
{{- if and (eq .name "INTERNAL") .tls -}}
{{- $lines = append $lines "client.security.ssl.enabled: true" -}}
{{- $lines = concat $lines (include "fluss.tls.files" (merge (dict "part" "trust") $client) | fromYamlArray) -}}
{{- if .security.mtls -}}
{{- $lines = append $lines "client.security.protocol: mTLS" -}}
{{- $lines = concat $lines (include "fluss.tls.files" (merge (dict "part" "key") $client) | fromYamlArray) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- join "\n" $lines -}}
{{- end -}}
{{- end -}}

{{/*
The TLS options of the readiness probe, as ";"-separated key:value pairs for
READINESS_HEALTH_CHECK_AUTH, or empty unless CLIENT uses TLS. Passwords are
${VAR} references that the shell expands, so they cannot contain ";". The start
command appends the user's healthCheckAuth after these pairs, so the user's
values win.
Usage:
  include "fluss.tls.probeAuth" $model
Example, with CLIENT on TLS and the default key names:
  client.security.ssl.enabled:true;client.security.ssl.ca.path:/etc/fluss/tls/ca.crt
With CLIENT on mTLS, also:
  ;client.security.protocol:mTLS;client.security.ssl.certificate.path:/etc/fluss/tls/tls.crt;client.security.ssl.key.path:/etc/fluss/tls/tls.key
*/}}
{{- define "fluss.tls.probeAuth" -}}
{{- $tls := .tls -}}
{{- $pairs := list -}}
{{- range .listeners -}}
{{- if and (eq .name "CLIENT") .tls -}}
{{- $client := dict "tls" $tls "prefix" "client.security.ssl." "sep" ":" "passwordRef" "${%s}" -}}
{{- $pairs = append $pairs "client.security.ssl.enabled:true" -}}
{{- $pairs = concat $pairs (include "fluss.tls.files" (merge (dict "part" "trust") $client) | fromYamlArray) -}}
{{- if .security.mtls -}}
{{- $pairs = append $pairs "client.security.protocol:mTLS" -}}
{{- $pairs = concat $pairs (include "fluss.tls.files" (merge (dict "part" "key") $client) | fromYamlArray) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- join ";" $pairs -}}
{{- end -}}
