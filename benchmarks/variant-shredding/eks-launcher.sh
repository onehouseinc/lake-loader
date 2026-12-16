#!/usr/bin/env bash
# Runs a lake-loader main class on Kubernetes as a SparkApplication of the Spark operator
# (kubeflow/spark-operator), and waits for it to finish. Exits 0 only when the application
# completed, so the benchmark scripts record failed runs as failed.
#
# The pods use the public Spark image. An init container copies the jars from S3 into each pod
# before Spark starts, so no custom image is needed: the lake-loader jar, the Hudi Spark 4.1 bundle,
# and the hadoop-aws and AWS SDK bundle jars that S3A needs. The service account must be able to
# read those jars and read and write BENCHMARK_ROOT (for example through IRSA on EKS).
#
# Needs kubectl, pointed at the cluster by KUBECONFIG, and jq on this machine. EKS_DRY_RUN=true prints
# the SparkApplication instead of submitting it.
#
# Use it through the benchmark scripts with BENCHMARK_ROOT on s3a://:
#   LAUNCHER=benchmarks/variant-shredding/eks-launcher.sh
# Usage: eks-launcher.sh <main class> <args...>

set -euo pipefail

: "${EKS_JAR_URIS:?Set EKS_JAR_URIS to the space-separated s3:// URIs of the lake-loader jar, the Hudi bundle, hadoop-aws and the AWS SDK bundle}"
: "${EKS_AWS_REGION:?Set EKS_AWS_REGION to the AWS region of the buckets}"
: "${EKS_NAMESPACE:=default}"
: "${EKS_SERVICE_ACCOUNT:=spark}"
: "${EKS_APP_PREFIX:=vsb}"
: "${EKS_SPARK_IMAGE:=apache/spark:4.1.1-scala2.13-java17-ubuntu}"
: "${EKS_SPARK_VERSION:=4.1.1}"
: "${EKS_AWS_CLI_IMAGE:=amazon/aws-cli:2.17.0}"
# Only nodes of this instance type run the application; empty = any node.
: "${EKS_INSTANCE_TYPE:=}"
: "${EKS_DRIVER_CORES:=2}"
: "${EKS_DRIVER_MEMORY:=4g}"
: "${EKS_EXECUTOR_INSTANCES:=1}"
: "${EKS_EXECUTOR_CORES:=4}"
: "${EKS_EXECUTOR_MEMORY:=8g}"
# Spark event logs, e.g. s3a://<bucket>/<prefix>/spark-events; empty = off.
: "${EKS_EVENT_LOG_DIR:=}"
# How often the application's state is checked, and how long it may run before it is given up on.
: "${EKS_POLL_SECONDS:=15}"
: "${EKS_TIMEOUT_SECONDS:=7200}"
# While the cluster cannot be reached, how often the wait is logged again.
: "${CLUSTER_WAIT_LOG_SECONDS:=600}"
# Delete the SparkApplication (and so its pods) once it ends. A failed one is kept to look into
# unless EKS_KEEP_FAILED=false.
: "${EKS_DELETE_FINISHED:=true}"
: "${EKS_KEEP_FAILED:=true}"
# The operator deletes an application this long after it ends, as a backstop when this script is
# killed before it can clean up. Long enough to look into a kept failure.
: "${EKS_TTL_SECONDS:=86400}"

LAKE_LOADER_JAR_NAME=lake-loader.jar
JARS_DIR=/opt/spark/bench-jars

# Started without a stderr, every ">&2" below would fail, the deletes included.
{ : >&2; } 2>/dev/null || exec 2>/dev/null

# In a subshell: when stderr is a closed pipe, bash 3.2 keeps the unwritten text, and the next
# $(...) in this shell would pick it up.
log() {
  (echo "[$(date '+%Y-%m-%d %H:%M:%S')] $*" >&2) || true
}

for tool in kubectl jq; do
  command -v "$tool" >/dev/null || { echo "$tool is not installed" >&2; exit 1; }
done

main_class=$1
shift

# Names the application after the run's experiment id (-e) when there is one, else after the main
# class, plus a timestamp. The name is also the executor pod name prefix, which Spark caps at
# 47 characters (63 minus room for its "-exec-<n>" suffix).
MAX_APP_NAME=47
TIMESTAMP_LENGTH=10
run_label=""
args=("$@")
for ((i = 0; i < ${#args[@]} - 1; i++)); do
  if [[ "${args[i]}" == "-e" ]]; then
    run_label=${args[i + 1]}
  fi
done
[[ -n "$run_label" ]] || run_label=${main_class##*.}
label_room=$((MAX_APP_NAME - ${#EKS_APP_PREFIX} - TIMESTAMP_LENGTH - 2))
if ((label_room < 1)); then
  echo "EKS_APP_PREFIX '$EKS_APP_PREFIX' leaves no room for the run name" >&2
  exit 1
fi
run_label=$(echo "$run_label" | tr '[:upper:]_' '[:lower:]-' | tr -cd 'a-z0-9-' | cut -c1-"$label_room")
app_name="$EKS_APP_PREFIX-$run_label-$(date '+%m%d%H%M%S')"

# The init container's copy command: each URI into the jars folder, the lake-loader jar (the first
# URI) under a fixed name so the application can point at it.
fetch_cmd="set -e"
first=true
for uri in $EKS_JAR_URIS; do
  if $first; then
    fetch_cmd+="; aws s3 cp --only-show-errors '$uri' $JARS_DIR/$LAKE_LOADER_JAR_NAME"
    first=false
  else
    fetch_cmd+="; aws s3 cp --only-show-errors '$uri' $JARS_DIR/"
  fi
done
fetch_cmd+="; ls -la $JARS_DIR"

# Spark settings: the benchmark's own (space-separated key=value), then what this launcher needs.
spark_conf='{}'
for conf in ${BENCHMARK_SPARK_CONF:-}; do
  spark_conf=$(jq -c --arg k "${conf%%=*}" --arg v "${conf#*=}" '. + {($k): $v}' <<<"$spark_conf")
done
spark_conf=$(jq -c \
  --arg cp "$JARS_DIR/*" \
  --arg region "$EKS_AWS_REGION" \
  --arg prefix "$app_name" \
  --arg type "$EKS_INSTANCE_TYPE" \
  --arg events "$EKS_EVENT_LOG_DIR" \
  '. + {
    "spark.driver.extraClassPath": $cp,
    "spark.executor.extraClassPath": $cp,
    "spark.dynamicAllocation.enabled": "false",
    "spark.hadoop.fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
    "spark.hadoop.fs.s3a.aws.credentials.provider": "software.amazon.awssdk.auth.credentials.WebIdentityTokenFileCredentialsProvider",
    "spark.hadoop.fs.s3a.endpoint.region": $region,
    "spark.kubernetes.executor.podNamePrefix": $prefix
  }
  + (if $type == "" then {} else {
    "spark.kubernetes.driver.node.selector.node.kubernetes.io/instance-type": $type,
    "spark.kubernetes.executor.node.selector.node.kubernetes.io/instance-type": $type
  } end)
  + (if $events == "" then {} else {
    "spark.eventLog.enabled": "true",
    "spark.eventLog.dir": $events
  } end)' <<<"$spark_conf")

app_args='[]'
if ((${#args[@]} > 0)); then
  app_args=$(printf '%s\n' "${args[@]}" | jq -R . | jq -sc .)
fi

spec=$(jq -n \
  --arg name "$app_name" \
  --arg ns "$EKS_NAMESPACE" \
  --arg sa "$EKS_SERVICE_ACCOUNT" \
  --arg prefix "$EKS_APP_PREFIX" \
  --arg image "$EKS_SPARK_IMAGE" \
  --arg version "$EKS_SPARK_VERSION" \
  --arg cli "$EKS_AWS_CLI_IMAGE" \
  --arg region "$EKS_AWS_REGION" \
  --arg main "$main_class" \
  --arg jar "local://$JARS_DIR/$LAKE_LOADER_JAR_NAME" \
  --arg dir "$JARS_DIR" \
  --arg fetch "$fetch_cmd" \
  --arg dcores "$EKS_DRIVER_CORES" \
  --arg dmem "$EKS_DRIVER_MEMORY" \
  --arg einst "$EKS_EXECUTOR_INSTANCES" \
  --arg ecores "$EKS_EXECUTOR_CORES" \
  --arg emem "$EKS_EXECUTOR_MEMORY" \
  --arg ttl "$EKS_TTL_SECONDS" \
  --argjson conf "$spark_conf" \
  --argjson args "$app_args" \
  '{
    apiVersion: "sparkoperator.k8s.io/v1beta2",
    kind: "SparkApplication",
    metadata: {name: $name, namespace: $ns, labels: {bench: $prefix}},
    spec: {
      type: "Scala",
      mode: "cluster",
      image: $image,
      imagePullPolicy: "IfNotPresent",
      sparkVersion: $version,
      mainClass: $main,
      mainApplicationFile: $jar,
      arguments: $args,
      sparkConf: $conf,
      restartPolicy: {type: "Never"},
      timeToLiveSeconds: ($ttl | tonumber),
      volumes: [{name: "bench-jars", emptyDir: {}}],
      driver: {
        cores: ($dcores | tonumber),
        memory: $dmem,
        serviceAccount: $sa,
        labels: {bench: $prefix, app: $name},
        volumeMounts: [{name: "bench-jars", mountPath: $dir}],
        initContainers: [{name: "fetch-jars", image: $cli, command: ["sh", "-c"], args: [$fetch],
          env: [{name: "AWS_REGION", value: $region}],
          volumeMounts: [{name: "bench-jars", mountPath: $dir}]}]
      },
      executor: {
        instances: ($einst | tonumber),
        cores: ($ecores | tonumber),
        memory: $emem,
        serviceAccount: $sa,
        labels: {bench: $prefix, app: $name},
        volumeMounts: [{name: "bench-jars", mountPath: $dir}],
        initContainers: [{name: "fetch-jars", image: $cli, command: ["sh", "-c"], args: [$fetch],
          env: [{name: "AWS_REGION", value: $region}],
          volumeMounts: [{name: "bench-jars", mountPath: $dir}]}]
      }
    }
  }')

if [[ "${EKS_DRY_RUN:-false}" == "true" ]]; then
  echo "$spec"
  exit 0
fi

# Every call goes to the context that was current at the start, so switching the kubeconfig's context
# while this runs cannot point it at another cluster. The timeout keeps a dead connection from
# blocking the script.
kube_context=$(kubectl config current-context) || {
  echo "The kubeconfig has no current context" >&2
  exit 1
}
kube() {
  kubectl --context "$kube_context" --request-timeout=60s -n "$EKS_NAMESPACE" "$@"
}

delete_app() {
  kube delete sparkapplication "$app_name" --ignore-not-found --wait=false >&2 ||
    log "Could not delete $app_name; delete it by hand, or it holds its nodes until it ends"
}

# Waits while the cluster cannot be reached, typically because the login behind the kubeconfig has
# expired, so that a run is neither submitted nor given up on until access is back.
# Before anything is submitted, a cluster that answers "no" fails at once. Later it is waited out
# like any other lost access, so that a running application is never left behind.
# Sets cluster_waited to whether access was lost.
wait_for_cluster() {
  local output answer waited_since=$SECONDS last_logged=-1
  cluster_waited=false
  while true; do
    output=$(kube auth can-i get sparkapplications 2>&1 || true)
    # The answer, or the error, is the last line; warnings can come before it.
    answer=${output##*$'\n'}
    case "$answer" in
      yes)
        if ((last_logged >= 0)); then
          log "Cluster reachable again after $((SECONDS - waited_since))s"
          cluster_waited=true
        fi
        return 0
        ;;
      # "no", or "no - <reason>" when the authorizer gives one.
      no | "no - "*)
        if ! $submitted; then
          log "The cluster denies reading sparkapplications in $EKS_NAMESPACE; check the kubeconfig and its context"
          exit 1
        fi
        ;;
    esac
    if ((last_logged < 0 || SECONDS - last_logged >= CLUSTER_WAIT_LOG_SECONDS)); then
      log "No access to the cluster (has the login expired?); waiting for it: $answer"
      last_logged=$SECONDS
    fi
    sleep "$EKS_POLL_SECONDS"
  done
}

# Interrupted or killed: a running application would keep holding nodes and writing its table, so
# delete it; one that has ended is left to its time to live. Then die of the same signal: after a
# plain exit, bash running run-matrix.sh would take Ctrl-C as handled and go on to the next run.
on_signal() {
  # Ignored until the delete is done, so that a second signal does not stop it.
  trap '' INT TERM HUP
  case "$state" in
    COMPLETED | FAILED | SUBMISSION_FAILED) ;;
    *)
      log "Interrupted; deleting $app_name"
      delete_app
      ;;
  esac
  trap - INT TERM HUP
  kill -s "$1" $$
}

state=""
submitted=false
wait_for_cluster
log "Submitting $app_name ($main_class)"
# Set before submitting, so an interruption while the request is in flight cleans up too.
# SIGPIPE is ignored because the output may be gone by then (a closed terminal, or a tee that Ctrl-C
# stopped too), and writing to it would otherwise end the script before the delete.
trap '' PIPE
trap 'on_signal INT' INT
trap 'on_signal TERM' TERM
trap 'on_signal HUP' HUP
# create, not apply: a name that already exists fails here, rather than reading another run's state.
if ! create_output=$(kube create -f - <<<"$spec" 2>&1); then
  log "Could not submit $app_name: $create_output"
  # The request may have gone through even though its response was lost, so delete the application,
  # once the cluster can be reached.
  if [[ "$create_output" != *AlreadyExists* ]]; then
    submitted=true
    wait_for_cluster
    delete_app
  fi
  exit 1
fi
submitted=true

started=$SECONDS
while true; do
  if output=$(kube get sparkapplication "$app_name" \
    -o jsonpath='{.status.applicationState.state}' 2>&1); then
    state=${output##*$'\n'}
  else
    state=""
    if [[ "$output" == *"(NotFound)"* ]]; then
      log "$app_name no longer exists; it was deleted before its result was read"
      exit 1
    fi
    # Time spent without access does not count toward the timeout: the application kept running.
    paused_at=$SECONDS
    wait_for_cluster
    started=$((started + SECONDS - paused_at))
    # The application may have ended while access was down, so read its state before any timeout.
    if $cluster_waited; then
      continue
    fi
  fi
  case "$state" in
    COMPLETED | FAILED | SUBMISSION_FAILED) break ;;
  esac
  if ((SECONDS - started > EKS_TIMEOUT_SECONDS)); then
    log "$app_name still ${state:-without a state} after ${EKS_TIMEOUT_SECONDS}s; giving up on it"
    state=TIMED_OUT
    break
  fi
  sleep "$EKS_POLL_SECONDS"
done

driver_pod=$(kube get sparkapplication "$app_name" \
  -o jsonpath='{.status.driverInfo.podName}' 2>/dev/null || true)
if [[ -n "$driver_pod" ]]; then
  if [[ "$state" != "COMPLETED" ]]; then
    kube logs "$driver_pod" -c fetch-jars >&2 || true
  fi
  kube logs "$driver_pod" -c spark-kubernetes-driver >&2 || true
fi
if [[ "$state" != "COMPLETED" ]]; then
  error=$(kube get sparkapplication "$app_name" \
    -o jsonpath='{.status.applicationState.errorMessage}' 2>/dev/null || true)
  [[ -z "$error" ]] || log "$app_name error: $error"
fi
log "$app_name ended $state after $((SECONDS - started))s"

if [[ "$state" == "COMPLETED" ]]; then
  if [[ "$EKS_DELETE_FINISHED" == "true" ]]; then
    delete_app
  fi
  exit 0
fi
# A timed-out application is still running and holding nodes, so it is always deleted.
if [[ "$state" == "TIMED_OUT" ]]; then
  wait_for_cluster
  delete_app
elif [[ "$EKS_DELETE_FINISHED" == "true" && "$EKS_KEEP_FAILED" != "true" ]]; then
  delete_app
fi
exit 1
