{{/*
Expand the name of the chart.
*/}}
{{- define "bloodraven.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
We truncate at 63 chars because some Kubernetes name fields are limited to this.
*/}}
{{- define "bloodraven.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{/*
Create chart name and version as used by the chart label.
*/}}
{{- define "bloodraven.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "bloodraven.labels" -}}
helm.sh/chart: {{ include "bloodraven.chart" . }}
{{ include "bloodraven.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{/*
Selector labels
*/}}
{{- define "bloodraven.selectorLabels" -}}
app.kubernetes.io/name: {{ include "bloodraven.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Create the name of the service account to use.
*/}}
{{- define "bloodraven.serviceAccountName" -}}
{{- if .Values.serviceAccount.create }}
{{- default (include "bloodraven.fullname" .) .Values.serviceAccount.name }}
{{- else if .Values.serviceAccount.name }}
{{- .Values.serviceAccount.name }}
{{- else }}
{{- fail "serviceAccount.name is required when serviceAccount.create=false; the chart binds the operator ClusterRole to it, so it must not fall back to the namespace's default ServiceAccount" }}
{{- end }}
{{- end }}

{{/*
Auxiliary Service name used by sidecars for operator status checks.
*/}}
{{- define "bloodraven.auxiliaryServiceName" -}}
{{- default "bloodraven" .Values.auxiliary.service.name | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Operator image reference.
*/}}
{{- define "bloodraven.image" -}}
{{- $tag := .Values.image.tag | default .Chart.AppVersion }}
{{- printf "%s:%s" .Values.image.repository $tag }}
{{- end }}

{{/*
Default MySQL sidecar image (BLOODRAVEN_SIDECAR_IMAGE): the image a failover
group runs when spec.sidecar.image is empty.
*/}}
{{- define "bloodraven.sidecarImage" -}}
{{- $tag := .Values.sidecar.image.tag | default .Chart.AppVersion }}
{{- printf "%s:%s" .Values.sidecar.image.repository $tag }}
{{- end }}

{{/*
BLOODRAVEN_WS_MAX_CLIENTS value. Missing, null or blank keeps the default
100 and 0 disables the cap. Anything that is not a whole number from 0 to
2147483647 fails the render: the operator would otherwise fall back to 100
silently, and a lossy int64 coercion would turn junk into 0 (unlimited).
*/}}
{{- define "bloodraven.wsMaxClients" -}}
{{- $v := .Values.auxiliary.service.wsMaxClients -}}
{{- $msg := printf "auxiliary.service.wsMaxClients must be a whole number from 0 (unlimited) to 2147483647, got %v" $v -}}
{{- if kindIs "invalid" $v -}}
100
{{- else if kindIs "string" $v -}}
{{- $s := trim $v -}}
{{- if eq $s "" -}}
100
{{- else if regexMatch "^[0-9]{1,10}$" $s -}}
{{- if gt (atoi $s) 2147483647 }}{{ fail $msg }}{{ end -}}
{{- atoi $s -}}
{{- else -}}
{{- fail $msg -}}
{{- end -}}
{{- else if or (kindIs "float64" $v) (kindIs "int64" $v) (kindIs "int" $v) -}}
{{- $f := float64 $v -}}
{{- if or (lt $f 0.0) (gt $f 2147483647.0) (ne $f (float64 (int64 $f))) }}{{ fail $msg }}{{ end -}}
{{- int64 $f -}}
{{- else -}}
{{- fail $msg -}}
{{- end -}}
{{- end }}

{{/*
--mysqldatabase-max-concurrent-reconciles value. A missing mysqlDatabase map or
key, null or blank (`helm upgrade --reuse-values` from a release before it)
keeps the default 4. Anything that is not a whole number from 1 to 64 fails
the render, because the operator refuses it at start (exit code 2) and the
pod would crash-loop instead.
*/}}
{{- define "bloodraven.mysqlDatabaseMaxConcurrentReconciles" -}}
{{- $m := .Values.mysqlDatabase -}}
{{- if and (not (kindIs "invalid" $m)) (not (kindIs "map" $m)) -}}
{{- fail (printf "mysqlDatabase must be a map (mysqlDatabase.maxConcurrentReconciles: 1-64), got %v" $m) -}}
{{- end -}}
{{- $v := "" -}}
{{- if kindIs "map" $m -}}{{- $v = get $m "maxConcurrentReconciles" -}}{{- end -}}
{{- $msg := printf "mysqlDatabase.maxConcurrentReconciles must be a whole number from 1 to 64, got %v" $v -}}
{{- if or (kindIs "invalid" $v) (and (kindIs "string" $v) (eq (trim $v) "")) -}}
4
{{- else if kindIs "string" $v -}}
{{- $s := trim $v -}}
{{- if not (regexMatch "^[0-9]{1,2}$" $s) }}{{ fail $msg }}{{ end -}}
{{- if or (lt (atoi $s) 1) (gt (atoi $s) 64) }}{{ fail $msg }}{{ end -}}
{{- atoi $s -}}
{{- else if or (kindIs "float64" $v) (kindIs "int64" $v) (kindIs "int" $v) -}}
{{- $f := float64 $v -}}
{{- if or (lt $f 1.0) (gt $f 64.0) (ne $f (float64 (int64 $f))) }}{{ fail $msg }}{{ end -}}
{{- int64 $f -}}
{{- else -}}
{{- fail $msg -}}
{{- end -}}
{{- end }}

{{/*
bloodraven.userMountsTmp is non-empty when extraVolumeMounts already mounts
something at /tmp. The chart then leaves /tmp to that volume instead of
adding its own (two mounts at one path make the pod invalid).
*/}}
{{- define "bloodraven.userMountsTmp" -}}
{{- range (.Values.extraVolumeMounts | default list) -}}
{{- if eq (trimSuffix "/" (.mountPath | default "")) "/tmp" -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{/*
"true" or "false": whether the usage report is on. A missing telemetry key
(`helm upgrade --reuse-values` from a release before it) is on;
`telemetry: false` is off. Anything that is not a map or a boolean fails.
*/}}
{{- define "bloodraven.telemetryEnabled" -}}
{{- $t := .Values.telemetry -}}
{{- if kindIs "invalid" $t -}}
true
{{- else if kindIs "bool" $t -}}
{{- $t -}}
{{- else if kindIs "map" $t -}}
{{- if not (hasKey $t "enabled") -}}
true
{{- else if kindIs "bool" $t.enabled -}}
{{- $t.enabled -}}
{{- else -}}
{{- fail (printf "telemetry.enabled must be true or false, got %v" $t.enabled) -}}
{{- end -}}
{{- else -}}
{{- fail (printf "telemetry must be a map (telemetry.enabled: true|false), got %v" $t) -}}
{{- end -}}
{{- end -}}

{{/*
"Operator" or "Platform": the idAssignment value. A missing key (`helm upgrade
--reuse-values` from a release before it) is Operator; anything else fails.
*/}}
{{- define "bloodraven.idAssignment" -}}
{{- $v := .Values.idAssignment | default "Operator" -}}
{{- if not (has $v (list "Operator" "Platform")) -}}
{{- fail (printf "idAssignment must be Operator or Platform, got %v" $v) -}}
{{- end -}}
{{- $v -}}
{{- end -}}

{{/*
The usage report endpoint override, empty for the default. It must be an
http(s) URL: the operator turns the report off for anything else.
*/}}
{{- define "bloodraven.telemetryEndpoint" -}}
{{- $t := .Values.telemetry -}}
{{- if kindIs "map" $t -}}
{{- with $t.endpoint -}}
{{- if not (regexMatch "^https?://[^/\\s]+" .) -}}
{{- fail (printf "telemetry.endpoint must be an http(s) URL, got %q" .) -}}
{{- end -}}
{{- . -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
bloodraven.byteQuantityError: why a byte quantity (a string) is refused,
empty when the operator accepts it. It is the operator's parseWholeBytes
(cmd/bloodraven/memlimit.go) in template arithmetic: the same pattern (the
Kubernetes quantity grammar without a minus sign, at least one digit, an
exponent of at most nine digits) and the same rule, a whole number of bytes
from 0 to 9223372036854775807; TestTenantSnapshotBudgetChartParity holds
them equal. Every number it computes fits in an int64:

- D is the significant digits (no leading or trailing zeros) and the value
  D x 10^e x 2^k (k from a binary suffix, e from the fraction, a decimal
  suffix or an exponent).
- e >= 0: whole. Above the limit when D with e zeros has more than 19
  digits, else when it exceeds 9223372036854775807 / 2^k.
- e < 0: D x 10^e x 2^k is whole exactly when -e <= k and 5^-e divides D
  (D has no trailing zero, so it brings no factor 2 and 5 together); D is
  divided by 5 digit by digit -e times (at most 60), which keeps every
  remainder below 5. The quotient Q then gives the value Q x 2^(k+e),
  checked as above.
*/}}
{{- define "bloodraven.byteQuantityError" -}}
{{- $v := trim (toString .) -}}
{{- $re := "^\\+?([0-9]*)(\\.([0-9]*))?(Ki|Mi|Gi|Ti|Pi|Ei|[eE][+-]?[0-9]{1,9}|n|u|m|k|M|G|T|P|E)?$" -}}
{{- $why := "" -}}
{{- if not (regexMatch $re $v) -}}
{{- $why = "must be a byte quantity such as 96Mi" -}}
{{- else -}}
{{- $int := regexReplaceAll $re $v "${1}" -}}
{{- $frac := regexReplaceAll $re $v "${3}" -}}
{{- $suffix := regexReplaceAll $re $v "${4}" -}}
{{- $binary := dict "Ki" 10 "Mi" 20 "Gi" 30 "Ti" 40 "Pi" 50 "Ei" 60 -}}
{{- $decimal := dict "n" -9 "u" -6 "m" -3 "k" 3 "M" 6 "G" 9 "T" 12 "P" 15 "E" 18 -}}
{{- $k := 0 -}}
{{- $e := 0 -}}
{{- if hasKey $binary $suffix -}}
{{- $k = int (get $binary $suffix) -}}
{{- else if hasKey $decimal $suffix -}}
{{- $e = int (get $decimal $suffix) -}}
{{- else if ne $suffix "" -}}
{{- $e = atoi (substr 1 -1 $suffix) -}}
{{- end -}}
{{- $e = sub $e (len $frac) -}}
{{- $d := regexReplaceAll "^0+" (print $int $frac) "" -}}
{{- if eq (print $int $frac) "" -}}
{{- $why = "must be a byte quantity such as 96Mi" -}}
{{- else if ne $d "" -}}
{{- $trimmed := regexReplaceAll "0+$" $d "" -}}
{{- $e = add $e (sub (len $d) (len $trimmed)) -}}
{{- $digits := "" -}}
{{- $shift := 0 -}}
{{- if gt $e 19 -}}
{{- $why = "too large" -}}
{{- else if ge $e 0 -}}
{{- $digits = print $trimmed (repeat (int $e) "0") -}}
{{- $shift = $k -}}
{{- else if gt (sub 0 $e) $k -}}
{{- $why = "not whole" -}}
{{- else -}}
{{- $q := $trimmed -}}
{{- range until (int (sub 0 $e)) -}}
{{- if not $why -}}
{{- $out := "" -}}
{{- $r := 0 -}}
{{- range $c := splitList "" $q -}}
{{- $cur := add (mul $r 10) (atoi $c) -}}
{{- $out = print $out (div $cur 5) -}}
{{- $r = mod $cur 5 -}}
{{- end -}}
{{- if ne (int $r) 0 -}}
{{- $why = "not whole" -}}
{{- end -}}
{{- $q = regexReplaceAll "^0+" $out "" -}}
{{- end -}}
{{- end -}}
{{- $digits = $q -}}
{{- $shift = add $k $e -}}
{{- end -}}
{{- if not $why -}}
{{- $limit := 9223372036854775807 -}}
{{- range until (int $shift) -}}
{{- $limit = div $limit 2 -}}
{{- end -}}
{{- if or (gt (len $digits) 19) (and (eq (len $digits) 19) (gt $digits "9223372036854775807")) -}}
{{- $why = "too large" -}}
{{- else if gt (int64 (atoi $digits)) (int64 $limit) -}}
{{- $why = "too large" -}}
{{- end -}}
{{- end -}}
{{- if eq $why "not whole" -}}
{{- $why = "must be a whole number of bytes" -}}
{{- else if eq $why "too large" -}}
{{- $why = "must be at most 9223372036854775807 bytes" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $why -}}
{{- end -}}
