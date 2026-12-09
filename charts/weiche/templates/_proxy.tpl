{{- define "weiche.proxyTemplate" -}}
{{- $p := .Values.proxy -}}
{{- $port := $p.http3.advertisedPort -}}
{{- if and (ne $port nil) (or (lt (int $port) 1) (gt (int $port) 65535)) -}}
{{- fail "proxy.http3.advertisedPort must be between 1 and 65535" -}}
{{- end -}}
{{- $metrics := $p.metrics | default dict -}}
{{- $annotations := $p.podAnnotations | default dict -}}
{{- if $metrics.enabled -}}
{{- $annotations = merge (dict) $annotations (dict "prometheus.io/scrape" "true" "prometheus.io/port" (printf "%d" (int $metrics.port)) "prometheus.io/path" "/metrics") -}}
{{- end -}}
{{- $extra := dict -}}
{{- range $p.extraEnv -}}
{{- if has .name (list "POD_UID" "WEICHE_GATEWAY" "WEICHE_GATEWAY_UID" "WEICHE_GATEWAY_CLASS" "WEICHE_GATEWAY_CONTROLLER" "WEICHE_GATEWAY_SERVICE" "WEICHE_BIND_ADDRESS" "WEICHE_PROVISIONER_BINDING" "WEICHE_HTTP3" "WEICHE_HTTP3_PORT" "WEICHE_METRICS_ADDR") -}}
{{- fail (printf "proxy.extraEnv cannot override %s" .name) -}}
{{- end -}}
{{- $_ := set $extra .name true -}}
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
  containers:
    - name: proxy
      image: {{ include "weiche.image" . | quote }}
      imagePullPolicy: {{ .Values.image.pullPolicy }}
      args: ["proxy", "$(WEICHE_GATEWAY)"]
      {{- if $metrics.enabled }}
      ports:
        - name: metrics
          containerPort: {{ int $metrics.port }}
          protocol: TCP
      {{- end }}
      env:
        - name: WEICHE_GATEWAY
          valueFrom: {fieldRef: {fieldPath: spec.serviceAccountName}}
        - name: WEICHE_GATEWAY_UID
          valueFrom: {fieldRef: {fieldPath: "metadata.labels['weiche.io/gateway-uid']"}}
        - name: WEICHE_GATEWAY_CLASS
          value: {{ include "weiche.gatewayClassName" . | quote }}
        - name: WEICHE_GATEWAY_CONTROLLER
          value: {{ .Values.gatewayClass.controllerName | quote }}
        - name: WEICHE_GATEWAY_SERVICE
          value: {{ pick $p.service "type" "ipFamilies" "ipFamilyPolicy" | toJson | quote }}
        - name: WEICHE_BIND_ADDRESS
          value: {{ $p.bindAddress | quote }}
        - name: WEICHE_PROVISIONER_BINDING
          value: {{ include "weiche.provisionerRole" . | quote }}
        - name: POD_UID
          valueFrom: {fieldRef: {fieldPath: metadata.uid}}
        {{- if $metrics.enabled }}
        - name: WEICHE_METRICS_ADDR
          value: {{ printf "[::]:%d" (int $metrics.port) | quote }}
        {{- end }}
        {{- if $p.http3.enabled }}
        - name: WEICHE_HTTP3
          value: "true"
        {{- with $port }}
        - name: WEICHE_HTTP3_PORT
          value: {{ . | quote }}
        {{- end }}
        {{- end }}
        {{- if and $p.log.level (not (hasKey $extra "RUST_LOG")) }}
        - name: RUST_LOG
          value: {{ $p.log.level | quote }}
        {{- end }}
        {{- with $p.extraEnv }}
        {{- toYaml . | nindent 8 }}
        {{- end }}
      resources: {{ $p.resources | toJson }}
      volumeMounts: [{name: run, mountPath: /run/weiche}]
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
