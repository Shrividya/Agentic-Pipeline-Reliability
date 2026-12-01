#!/usr/bin/env bash
# Verifies the egress policy from inside the cluster: throwaway pods in apr-agents try to reach things
# they should and should not reach. Exits non-zero if any expectation is wrong.
# Probe pods satisfy the namespace's `restricted` Pod Security Standard.
#
# curl exit codes used below: 0 = completed, 6 = could not resolve host, 28 = timed out.
set -u
CTX="${CTX:-kind-apr}"
NS=apr-agents
IMAGE="${PROBE_IMAGE:-curlimages/curl:8.10.1}"
fail=0

run_probe() {  # run_probe <name> <extra-label-json> <curl args...>; sets $rc to curl's exit code
  local name="$1" labels="$2"; shift 2
  local args overrides
  args=$(printf '%s\n' "$@" | python3 -c 'import sys,json; print(json.dumps(sys.stdin.read().splitlines()))')
  overrides=$(cat <<JSON
{"metadata":{"labels":{"app":"apr-agent"$labels}},
 "spec":{"automountServiceAccountToken":false,
  "securityContext":{"runAsNonRoot":true,"runAsUser":100,"seccompProfile":{"type":"RuntimeDefault"}},
  "containers":[{"name":"probe","image":"$IMAGE","args":$args,
   "securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}}}]}}
JSON
)
  kubectl --context "$CTX" -n "$NS" run "probe-$name" --rm -i --restart=Never --quiet \
    --image="$IMAGE" --overrides="$overrides" >/dev/null 2>&1
  rc=$?
}

check() {  # check <name> <description> <condition-result 0|1> <detail>
  if [ "$3" -eq 0 ]; then echo "PASS  $1: $2"; else echo "FAIL  $1: $2 ($4)"; fail=1; fi
}

T=(-sS -m 6 --connect-timeout 4 -o /dev/null)
LLM=',"apr.io/egress-llm":"true"'

run_probe dns "" "${T[@]}" http://example.com/
check dns "DNS resolves (curl got past name lookup)" "$([ "$rc" -ne 6 ]; echo $?)" "exit $rc"

run_probe internet "" "${T[@]}" https://1.1.1.1
check internet "arbitrary internet host is blocked" "$([ "$rc" -ne 0 ]; echo $?)" "exit $rc"

run_probe metadata "" "${T[@]}" http://169.254.169.254/
check metadata "cloud metadata address is blocked" "$([ "$rc" -ne 0 ]; echo $?)" "exit $rc"

run_probe airflow "" "${T[@]}" http://airflow-api-server.airflow.svc.cluster.local:8080/
check airflow "other namespaces are unreachable" "$([ "$rc" -ne 0 ]; echo $?)" "exit $rc"

run_probe claude-unlabelled "" "${T[@]}" https://api.anthropic.com/
check claude-unlabelled "Claude API blocked without the egress-llm label" "$([ "$rc" -ne 0 ]; echo $?)" "exit $rc"

run_probe claude-labelled "$LLM" "${T[@]}" https://api.anthropic.com/
check claude-labelled "Claude API reachable with the egress-llm label" "$([ "$rc" -eq 0 ]; echo $?)" "exit $rc"

run_probe other-labelled "$LLM" "${T[@]}" https://1.1.1.1
check other-labelled "labelled pods still cannot reach other hosts" "$([ "$rc" -ne 0 ]; echo $?)" "exit $rc"

exit $fail
