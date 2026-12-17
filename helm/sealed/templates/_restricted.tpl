{{- /* What Pod Security restricted asks of a container, beside its pod's runAsNonRoot and seccomp; the UID is the argument. */ -}}
{{- define "sealed.restricted" -}}
runAsUser: {{ . }}
allowPrivilegeEscalation: false
capabilities:
  drop: [ALL]
{{- end -}}
