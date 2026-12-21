{{- define "weiche.proxyTemplate" -}}
{{- $p := .Values.proxy -}}
{{- $caps := $p.capabilities.add | default (list) -}}
{{- if $p.hostNetwork -}}
{{- $caps = append $caps "NET_BIND_SERVICE" | uniq -}}
{{- end -}}
{{- $port := $p.http3.advertisedPort -}}
{{- if and (ne $port nil) (or (not (regexMatch "^[0-9]+$" (toString $port))) (lt (int $port) 1) (gt (int $port) 65535)) -}}
{{- fail "proxy.http3.advertisedPort must be between 1 and 65535" -}}
{{- end -}}
{{- $metrics := $p.metrics | default dict -}}
{{- $annotations := $p.podAnnotations | default dict -}}
{{- if $metrics.enabled -}}
{{- $annotations = merge (dict) $annotations (dict "prometheus.io/scrape" "true" "prometheus.io/port" (printf "%d" (int $metrics.port)) "prometheus.io/path" "/metrics") -}}
{{- end -}}
{{- $env := $p.extraEnv | default (list) -}}
{{- $hasRustLog := false -}}
{{- range $p.extraEnv -}}
{{- if eq .name "RUST_LOG" -}}{{- $hasRustLog = true -}}{{- end -}}
{{- end -}}
{{- if and $p.log.level (not $hasRustLog) -}}
{{- $env = prepend $env (dict "name" "RUST_LOG" "value" $p.log.level) -}}
{{- end -}}
metadata:
  labels: {{ $p.podLabels | toJson }}
  annotations: {{ $annotations | toJson }}
spec:
  nodeSelector: {{ merge (dict "kubernetes.io/os" "linux") $p.nodeSelector | toJson }}
  terminationGracePeriodSeconds: {{ $p.terminationGracePeriodSeconds }}
  {{- with .Values.imagePullSecrets }}
  imagePullSecrets: {{ . | toJson }}
  {{- end }}
  {{- if $p.hostNetwork }}
  hostNetwork: true
  dnsPolicy: {{ default "ClusterFirstWithHostNet" $p.dnsPolicy | quote }}
  {{- else }}
  {{- with $p.dnsPolicy }}
  dnsPolicy: {{ . | quote }}
  {{- end }}
  securityContext:
    sysctls:
      - name: net.ipv4.ip_unprivileged_port_start
        value: "0"
  {{- end }}
  {{- with $p.tolerations }}
  tolerations: {{ . | toJson }}
  {{- end }}
  {{- with $p.affinity }}
  affinity: {{ . | toJson }}
  {{- end }}
  {{- with $p.topologySpreadConstraints }}
  topologySpreadConstraints: {{ . | toJson }}
  {{- end }}
  {{- with $p.priorityClassName }}
  priorityClassName: {{ . | quote }}
  {{- end }}
  volumes:
    - name: run
      emptyDir: {medium: Memory}
    - name: settings
      downwardAPI:
        items:
          - path: proxy.json
            fieldRef: {fieldPath: "metadata.annotations['weiche.io/proxy-config']"}
          - path: pod-uid
            fieldRef: {fieldPath: metadata.uid}
  containers:
    - name: proxy
      image: {{ include "weiche.image" . | quote }}
      imagePullPolicy: {{ .Values.image.pullPolicy }}
      {{- if and (has "BPF" $caps) (has "PERFMON" $caps) }}
      command: ["/usr/local/bin/weiche-bpf"]
      {{- end }}
      args: [proxy]
      {{- if $metrics.enabled }}
      ports:
        - name: metrics
          containerPort: {{ int $metrics.port }}
          protocol: TCP
      {{- end }}
      {{- with $env }}
      env: {{- toYaml . | nindent 8 }}
      {{- end }}
      resources: {{ $p.resources | toJson }}
      volumeMounts:
        - {name: run, mountPath: /run/weiche}
        - {name: settings, mountPath: /etc/weiche, readOnly: true}
        - {name: control, mountPath: /etc/weiche-control, readOnly: true}
      readinessProbe:
        exec: {command: ["/usr/local/bin/weiche", "ready"]}
        periodSeconds: 1
        failureThreshold: 1
      securityContext:
        runAsNonRoot: true
        runAsUser: 65532
        allowPrivilegeEscalation: false
        capabilities:
          drop: ["ALL"]
          {{- with $caps }}
          add: {{ . | toJson }}
          {{- end }}
        seccompProfile: {{ $p.seccompProfile | toJson }}
{{- end -}}
