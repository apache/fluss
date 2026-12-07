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
Listener outputs. Each helper formats the listener model ("fluss.listeners.model"
in _listeners_model.tpl), built once per template file and passed in; the two
validation entry points at the end build it themselves for _validate.tpl.
*/}}

{{/*
bind.listeners value written into server.yaml at pod start: every listener on
the pod IP.
Usage:
  include "fluss.listeners.bind" $model
Example, with model listeners INTERNAL (9123), CLIENT (9124) and EXTRA (9126):
  INTERNAL://${POD_IP}:9123, CLIENT://${POD_IP}:9124, EXTRA://${POD_IP}:9126
*/}}
{{- define "fluss.listeners.bind" -}}
{{- $parts := list -}}
{{- range .listeners -}}
{{- $parts = append $parts (printf "%s://${POD_IP}:%d" .name (.port | int)) -}}
{{- end -}}
{{- join ", " $parts -}}
{{- end -}}

{{/*
FLUSS_ADVERTISED_LISTENER_* env entries of a component: every variable in the
model's env for it, in listener order. The values reference POD_* and NODE_IP
via $(VAR), so they must be rendered after those entries.
Usage:
  include "fluss.listeners.advertisedEnv" (dict "model" $model "component" "tablet")
Example (component tablet), with model entries:
  - { name: CLIENT,   env: { tablet: { FLUSS_ADVERTISED_LISTENER_CLIENT: "$(POD_NAME).tablet-server-hs.$(POD_NAMESPACE).svc.cluster.local:9124" } } }
  - { name: EXTERNAL, env: { tablet: { FLUSS_ADVERTISED_LISTENER_EXTERNAL__0: tablet-0.example.com:9125,
                                       FLUSS_ADVERTISED_LISTENER_EXTERNAL__1: tablet-1.example.com:9125 } } }
  ->
  - { name: FLUSS_ADVERTISED_LISTENER_CLIENT,      value: "$(POD_NAME).tablet-server-hs.$(POD_NAMESPACE).svc.cluster.local:9124" }
  - { name: FLUSS_ADVERTISED_LISTENER_EXTERNAL__0, value: tablet-0.example.com:9125 }
  - { name: FLUSS_ADVERTISED_LISTENER_EXTERNAL__1, value: tablet-1.example.com:9125 }
*/}}
{{- define "fluss.listeners.advertisedEnv" -}}
{{- $component := .component -}}
{{- range .model.listeners }}
{{- range $name, $value := index .env $component }}
- name: {{ $name }}
  value: {{ $value | quote }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
Shell run at pod start, before advertised.listeners is written: for every
listener with per-pod addresses on this component, pick this pod's entry by
ordinal into <NAME>_ADVERTISED_ADDRESS, and stop the start when there is none
(kubectl scale bypasses the render-time length check). Commands are joined
with "; ". Empty when no listener has per-pod addresses.
Usage:
  include "fluss.listeners.ordinalSetup" (dict "model" $model "component" "tablet")
Example (component tablet), with a model entry
{ name: EXTERNAL, advertised: { tablet: [ "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__0}", "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__1}" ] } }:
  eval "EXTERNAL_ADVERTISED_ADDRESS=\${FLUSS_ADVERTISED_LISTENER_EXTERNAL__${FLUSS_SERVER_ID}}"
  if [ -z "$EXTERNAL_ADVERTISED_ADDRESS" ]; then echo "EXTERNAL advertised address for ordinal ${FLUSS_SERVER_ID} is missing; ..." >&2; exit 1; fi
*/}}
{{- define "fluss.listeners.ordinalSetup" -}}
{{- $component := .component -}}
{{- $parts := list -}}
{{- range .model.listeners -}}
{{- if kindIs "slice" (index .advertised $component) -}}
{{- $var := printf "%s_ADVERTISED_ADDRESS" .name -}}
{{- $parts = append $parts (printf "eval \"%s=\\${FLUSS_ADVERTISED_LISTENER_%s__${FLUSS_SERVER_ID}}\"" $var .name) -}}
{{- $parts = append $parts (printf "if [ -z \"$%s\" ]; then echo \"%s advertised address for ordinal ${FLUSS_SERVER_ID} is missing; %s.listeners.additional.%s has fewer per-ordinal entries than %s replicas (scaled outside Helm?)\" >&2; exit 1; fi" $var .name $component .name $component) -}}
{{- end -}}
{{- end -}}
{{- join "; " $parts -}}
{{- end -}}

{{/*
advertised.listeners value written into server.yaml at pod start: every
listener this component advertises. A shared address is written as is; for
per-pod addresses, this pod's entry, picked by "fluss.listeners.ordinalSetup",
is read from <NAME>_ADVERTISED_ADDRESS.
Usage:
  include "fluss.listeners.advertised" (dict "model" $model "component" "tablet")
Example (component tablet), with model entries:
  - { name: INTERNAL, advertised: { tablet: "" } }
  - { name: CLIENT,   advertised: { tablet: "${FLUSS_ADVERTISED_LISTENER_CLIENT}" } }
  - { name: EXTERNAL, advertised: { tablet: [ "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__0}", "${FLUSS_ADVERTISED_LISTENER_EXTERNAL__1}" ] } }
  -> CLIENT://${FLUSS_ADVERTISED_LISTENER_CLIENT}, EXTERNAL://$EXTERNAL_ADVERTISED_ADDRESS
*/}}
{{- define "fluss.listeners.advertised" -}}
{{- $component := .component -}}
{{- $parts := list -}}
{{- range .model.listeners -}}
{{- $advertised := index .advertised $component -}}
{{- if kindIs "slice" $advertised -}}
{{- $parts = append $parts (printf "%s://$%s_ADVERTISED_ADDRESS" .name .name) -}}
{{- else if $advertised -}}
{{- $parts = append $parts (printf "%s://%s" .name $advertised) -}}
{{- end -}}
{{- end -}}
{{- join ", " $parts -}}
{{- end -}}

{{/*
Container ports, one per listener.
Usage:
  include "fluss.listeners.containerPorts" $model
Example, with model listeners INTERNAL (9123), CLIENT (9124) and EXTRA (9126):
  - { name: internal, containerPort: 9123 }
  - { name: client,   containerPort: 9124 }
  - { name: extra,    containerPort: 9126 }
*/}}
{{- define "fluss.listeners.containerPorts" -}}
{{- range .listeners }}
- name: {{ .portName }}
  containerPort: {{ .port | int }}
{{- end }}
{{- end -}}

{{/*
Headless Service ports, one per listener.
Usage:
  include "fluss.listeners.servicePorts" $model
Example, with model listeners INTERNAL (9123), CLIENT (9124) and EXTRA (9126):
  - { name: internal, protocol: TCP, port: 9123, targetPort: internal }
  - { name: client,   protocol: TCP, port: 9124, targetPort: client }
  - { name: extra,    protocol: TCP, port: 9126, targetPort: extra }
*/}}
{{- define "fluss.listeners.servicePorts" -}}
{{- range .listeners }}
- name: {{ .portName }}
  protocol: TCP
  port: {{ .port | int }}
  targetPort: {{ .portName }}
{{- end }}
{{- end -}}

{{/*
Listener errors for "fluss.validateError" in _validate.tpl: the model's errors,
one per line.
Usage:
  include "fluss.listeners.validateError" .
Example:
  model errors []                                                  -> ""
  model errors [ "listeners CLIENT and EXTRA both use port 9124" ] -> listeners CLIENT and EXTRA both use port 9124
*/}}
{{- define "fluss.listeners.validateError" -}}
{{- $model := include "fluss.listeners.model" . | fromYaml -}}
{{- join "\n" $model.errors -}}
{{- end -}}

{{/*
Listener warnings for "fluss.validateWarning" in _validate.tpl: the model's
warnings, one per line.
Usage:
  include "fluss.listeners.validateWarning" .
Example:
  model warnings [] -> ""
  listeners.additional.EXTERNAL: { port: 9125, advertisedHost: fluss.example.com }, no security entry
  -> listeners.additional.EXTERNAL advertises an out-of-cluster address with PLAINTEXT; ...
     listeners.additional.EXTERNAL advertised host/port is the same for every tablet pod ...
*/}}
{{- define "fluss.listeners.validateWarning" -}}
{{- $model := include "fluss.listeners.model" . | fromYaml -}}
{{- join "\n" $model.warnings -}}
{{- end -}}
