{{- define "weiche.proxyTemplate" -}}
{{- $p := .Values.proxy -}}
{{- $port := $p.http3.advertisedPort -}}
{{- if and (ne $port nil) (or (not (regexMatch "^[0-9]+$" (toString $port))) (lt (int $port) 1) (gt (int $port) 65535)) -}}
{{- fail "proxy.http3.advertisedPort must be between 1 and 65535" -}}
{{- end -}}
{{- $metrics := $p.metrics | default dict -}}
{{- $annotations := $p.podAnnotations | default dict -}}
{{- if $metrics.enabled -}}
{{- $annotations = merge (dict) $annotations (dict "prometheus.io/scrape" "true" "prometheus.io/port" (printf "%d" (int $metrics.port)) "prometheus.io/path" "/metrics") -}}
{{- end -}}
{{- $trace := merge (dict) ($p.trafficTrace | default dict) (dict "enabled" false) -}}
{{- /* A string such as "false" is truthy and could enable collection by accident. */ -}}
{{- if not (kindIs "bool" $trace.enabled) -}}
{{- fail "proxy.trafficTrace.enabled must be a boolean" -}}
{{- end -}}
{{- $env := $p.extraEnv | default (list) -}}
{{- $hasRustLog := false -}}
{{- range $p.extraEnv -}}
{{- if hasPrefix "WEICHE_TRAFFIC_" .name -}}
{{- fail "configure recording through proxy.trafficTrace, not proxy.extraEnv" -}}
{{- end -}}
{{- if eq .name "RUST_LOG" -}}{{- $hasRustLog = true -}}{{- end -}}
{{- end -}}
{{- if and $p.log.level (not $hasRustLog) -}}
{{- $env = prepend $env (dict "name" "RUST_LOG" "value" $p.log.level) -}}
{{- end -}}
{{- if $trace.enabled -}}
{{- /* Reject invalid budgets before an unusable proxy template reaches a gateway. */ -}}
{{- range $key, $max := dict "sampleEvery" 4294967295 "segmentMiB" 1024 "segments" 256 -}}
{{- $value := index $trace $key -}}
{{- if or (not (regexMatch "^[0-9]+$" (toString $value))) (lt (int $value) 1) (gt (int $value) (int $max)) -}}
{{- fail (printf "proxy.trafficTrace.%s must be between 1 and %d" $key (int $max)) -}}
{{- end -}}
{{- end -}}
{{- /* Each replica owns its rotation window even on a shared claim. */ -}}
{{- $env = append $env (dict "name" "WEICHE_TRAFFIC_POD_UID" "valueFrom" (dict "fieldRef" (dict "fieldPath" "metadata.uid"))) -}}
{{- $env = append $env (dict "name" "WEICHE_TRAFFIC_DIR" "value" "/var/lib/weiche-traffic/$(WEICHE_TRAFFIC_POD_UID)") -}}
{{- $env = append $env (dict "name" "WEICHE_TRAFFIC_SAMPLE_EVERY" "value" (toString $trace.sampleEvery)) -}}
{{- $env = append $env (dict "name" "WEICHE_TRAFFIC_SEGMENT_MIB" "value" (toString $trace.segmentMiB)) -}}
{{- $env = append $env (dict "name" "WEICHE_TRAFFIC_SEGMENTS" "value" (toString $trace.segments)) -}}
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
  {{- end }}
  {{- if or (not $p.hostNetwork) $trace.enabled }}
  securityContext:
    {{- if $trace.enabled }}
    fsGroup: 65532
    fsGroupChangePolicy: OnRootMismatch
    {{- end }}
    {{- if not $p.hostNetwork }}
    sysctls:
      - name: net.ipv4.ip_unprivileged_port_start
        value: "0"
    {{- end }}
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
    {{- if $trace.enabled }}
    - name: traffic
      {{- if $trace.existingClaim }}
      persistentVolumeClaim:
        claimName: {{ $trace.existingClaim | quote }}
      {{- else }}
      emptyDir:
        sizeLimit: {{ printf "%dMi" (add 1 (mul $trace.segmentMiB $trace.segments)) }}
      {{- end }}
    {{- end }}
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
        {{- if $trace.enabled }}
        - {name: traffic, mountPath: /var/lib/weiche-traffic}
        {{- end }}
        - {name: settings, mountPath: /etc/weiche, readOnly: true}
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
          {{- if $p.hostNetwork }}
          add: ["NET_BIND_SERVICE"]
          {{- end }}
        seccompProfile: {{ $p.seccompProfile | toJson }}
{{- end -}}
