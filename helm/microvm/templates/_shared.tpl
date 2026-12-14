{{- /* Every chart carries this file unchanged; each include sits in a with, so it renders nothing when empty. */ -}}

{{- /* The labels the sandboxes worker puts beside the chart's own on each pod that runs the sidecar, never on a pod that runs only the sandbox. */ -}}
{{- define "shared.podLabels" -}}
{{- with .Values.podLabels }}{{ toYaml . }}{{ end }}
{{- end -}}

{{- /* The sidecar's TEMPORAL_TLS_*, where the sandboxes worker names a Secret. */ -}}
{{- define "shared.temporalTLSEnv" -}}
{{- with .Values.temporal.tls }}{{ if .secret -}}
- name: TEMPORAL_TLS_CA_PATH
  value: {{ printf "%s/ca.crt" .path | quote }}
- name: TEMPORAL_TLS_CERT_PATH
  value: {{ printf "%s/tls.crt" .path | quote }}
- name: TEMPORAL_TLS_KEY_PATH
  value: {{ printf "%s/tls.key" .path | quote }}
{{- with .serverName }}
- name: TEMPORAL_TLS_SERVER_NAME
  value: {{ . | quote }}
{{- end }}
{{- end }}{{ end }}
{{- end -}}

{{- /* The sidecar's mount of that Secret, read-only. */ -}}
{{- define "shared.temporalTLSMount" -}}
{{- with .Values.temporal.tls }}{{ if .secret -}}
- name: temporal-tls
  mountPath: {{ .path }}
  readOnly: true
{{- end }}{{ end }}
{{- end -}}

{{- /* The Secret's volume, holding only the keys the sidecar reads. */ -}}
{{- define "shared.temporalTLSVolume" -}}
{{- with .Values.temporal.tls }}{{ if .secret -}}
- name: temporal-tls
  secret:
    secretName: {{ .secret }}
    items:
      - key: ca.crt
        path: ca.crt
      - key: tls.crt
        path: tls.crt
      - key: tls.key
        path: tls.key
{{- end }}{{ end }}
{{- end -}}
