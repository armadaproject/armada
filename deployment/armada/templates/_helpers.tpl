
{{- define "armada.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "armada.config.name" -}}
{{- printf "%s-%s" ( include "armada.name" .) "config" -}}
{{- end }}

{{- define "armada.config.filename" -}}
{{- printf "%s%s" ( include "armada.config.name" .) ".yaml" -}}
{{- end }}

{{- define "armada.users.name" -}}
{{- printf "%s-%s" ( include "armada.name" .) "users" -}}
{{- end }}

{{- define "armada.users.filename" -}}
{{- printf "%s%s" ( include "armada.users.name" .) ".yaml" -}}
{{- end }}

{{- define "armada.resource-quantity" -}}
    {{- $value := . -}}
    {{- $unit := 1.0 -}}
    {{- if typeIs "string" . -}}
        {{- $base2 := dict "Ki" 0x1p10 "Mi" 0x1p20 "Gi" 0x1p30 "Ti" 0x1p40 "Pi" 0x1p50 "Ei" 0x1p60 -}}
        {{- $base10 := dict "m" 1e-3 "k" 1e3 "M" 1e6 "G" 1e9 "T" 1e12 "P" 1e15 "E" 1e18 -}}
        {{- range $k, $v := merge $base2 $base10 -}}
            {{- if hasSuffix $k $ -}}
                {{- $value = trimSuffix $k $ -}}
                {{- $unit = $v -}}
            {{- end -}}
        {{- end -}}
    {{- end -}}
    {{- mulf (float64 $value) $unit -}}
{{- end -}}

{{- define "armada.gomemlimit" -}}
    {{- with .Values.resources }}{{ with .limits }}{{ with .memory -}}
        {{- include "armada.resource-quantity" . | float64 | mulf 0.95 | ceil | int -}}
    {{- end }}{{ end }}{{ end -}}
{{- end -}}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "armada.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "armada.labels.identity" -}}
app: {{ include "armada.name" . }}
{{- end -}}

{{/*
Common labels
*/}}
{{- define "armada.labels.all" -}}
{{ include "armada.labels.identity" . }}
chart: {{ include "armada.chart" . }}
release: {{ .Release.Name }}
{{- if .Values.additionalLabels }}
{{ toYaml .Values.additionalLabels }}
{{- end }}
{{- end -}}

{{/*
TLS hostnames shared by the gRPC and REST Ingresses. Both must list the same hosts as they share a secretName,
and cert-manager creates one Certificate per secretName.
*/}}
{{- define "armada.ingress.tlsHostnames" -}}
{{- concat (.Values.grpcHostnames | default .Values.hostnames) (.Values.restHostnames | default .Values.hostnames) | uniq | toYaml -}}
{{- end -}}

{{/* A namespaced Issuer is rendered with ingress.annotations on both Ingresses. */}}
{{- define "armada.ingress.clusterIssuerAnnotations" -}}
{{- $annotations := .Values.ingress.annotations | default dict -}}
{{- if hasKey $annotations "cert-manager.io/issuer" -}}
  {{- if not (get $annotations "cert-manager.io/issuer") -}}
    {{- fail "ingress.annotations[cert-manager.io/issuer] must not be empty" -}}
  {{- end -}}
  {{- if or .Values.clusterIssuer (hasKey $annotations "cert-manager.io/cluster-issuer") (hasKey $annotations "certmanager.k8s.io/cluster-issuer") -}}
    {{- fail "Set either clusterIssuer or ingress.annotations[cert-manager.io/issuer], not both" -}}
  {{- end -}}
{{- else -}}
{{- $issuer := required "A value is required for .Values.clusterIssuer" .Values.clusterIssuer -}}
certmanager.k8s.io/cluster-issuer: {{ $issuer }}
cert-manager.io/cluster-issuer: {{ $issuer }}
{{- end -}}
{{- end -}}
