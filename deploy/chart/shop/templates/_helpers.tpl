{{- define "shop.release" -}}
{{- $r := merge (dict) (index .root.Values .kind | default dict | dig .role dict) .root.Values.defaultRelease -}}
{{- toYaml $r -}}
{{- end -}}

{{- define "shop.env" -}}
- {name: ROLE, value: {{ .role | quote }}}
- {name: TRACK, value: {{ .track | quote }}}
- {name: VERSION, value: {{ .rel.version | quote }}}
- {name: FAULT_ERROR_RATE, value: {{ .rel.errorRate | quote }}}
- {name: FAULT_LATENCY_MS, value: {{ .rel.latencyMs | quote }}}
- {name: FAULT_CPU_MS, value: {{ .rel.cpuMs | quote }}}
- {name: FAULT_CRASH, value: {{ .rel.crash | quote }}}
- {name: FAULT_UNREADY, value: {{ .rel.unready | quote }}}
- {name: FAULT_CONSUME_MS, value: {{ .rel.consumeMs | quote }}}
- {name: STATE_DIR, value: /state}
- {name: OTEL_EXPORTER_OTLP_ENDPOINT, value: {{ .root.Values.otlpEndpoint | quote }}}
- name: CPU_LIMIT_MILLICORES
  valueFrom: {resourceFieldRef: {containerName: app, resource: limits.cpu, divisor: 1m}}
{{- end -}}
