{{- define "semantic-bus.fullname" -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "semantic-bus.labels" -}}
app.kubernetes.io/name: {{ include "semantic-bus.fullname" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/part-of: ai4work
{{- end -}}

{{- define "semantic-bus.selectorLabels" -}}
app.kubernetes.io/name: {{ include "semantic-bus.fullname" . }}
{{- end -}}
