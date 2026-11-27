"""Run the laboratory against ONLY the named local kind cluster.

Python 3 standard library; kubectl and kind must be installed separately.
No credentials or kubeconfig are included in collected evidence.
"""
import argparse
import csv
import datetime
import json
import math
import os
from pathlib import Path
import secrets
import shlex
import subprocess
import time

ROOT = Path(__file__).resolve().parents[1]
NS = "skills-lab"
IMAGE = "skills-lab:hw3"
ENV = os.environ.copy()
SUMMARY = ROOT / "results" / "run-summary.json"


def run(args, log=None, check=True, stdin=None):
    result = subprocess.run(args, input=stdin, text=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, env=ENV)
    if log:
        path = ROOT / "logs" / log
        path.write_text("$ " + shlex.join(args) + "\n" + result.stdout)
    if check and result.returncode:
        raise RuntimeError(shlex.join(args) + "\n" + result.stdout)
    return result


def k(*args, **kwargs):
    return run(["kubectl", "--context", "kind-skills-lab", *args], **kwargs)


def get(kind, name=None, namespace=NS):
    args = ["get", kind]
    if name:
        args.append(name)
    if namespace:
        args += ["-n", namespace]
    args += ["-o", "json"]
    return json.loads(k(*args).stdout)


def manifest(filename, data):
    path = ROOT / "k8s" / (filename + ".json")
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")
    return path


def apply(filename, data):
    path = manifest(filename, data)
    k("apply", "-f", str(path))


def record(name, data):
    path = ROOT / "results" / (name + ".json")
    path.write_text(json.dumps(data, ensure_ascii=False, indent=2) + "\n")


def summary_update(**data):
    current = json.loads(SUMMARY.read_text()) if SUMMARY.exists() else {}
    current.update(data)
    SUMMARY.write_text(json.dumps(current, ensure_ascii=False, indent=2) + "\n")


def wait_for(fn, timeout=180, explanation="condition"):
    until = time.monotonic() + timeout
    last = None
    while time.monotonic() < until:
        last = fn()
        if last:
            return last
        time.sleep(2)
    raise TimeoutError(explanation + ": " + str(last))


def resources(memory="256Mi", cpu="250m", limit_cpu="1"):
    return {"requests": {"cpu": cpu, "memory": "64Mi"}, "limits": {"cpu": limit_cpu, "memory": memory}}


def s3_env():
    return [{"name": "S3_ENDPOINT", "value": "http://rustfs:9000"}, {"name": "S3_BUCKET", "value": "hh-lake"},
            *[{"name": name, "valueFrom": {"secretKeyRef": {"name": "s3-credentials", "key": name}}}
              for name in ["AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY"]]]


def job(name, args, memory="256Mi", local=False, s3=False):
    container = {"name": "calculate", "image": IMAGE, "imagePullPolicy": "Never", "args": args,
                 "resources": resources(memory)}
    # Request must never exceed an intentionally small OOM limit.
    container["resources"]["requests"]["memory"] = "16Mi" if memory in ["32Mi", "48Mi"] else "64Mi"
    spec = {"restartPolicy": "Never", "containers": [container], "terminationGracePeriodSeconds": 2}
    if local:
        container["volumeMounts"] = [{"name": "input", "mountPath": "/input", "readOnly": True}]
        spec["volumes"] = [{"name": "input", "hostPath": {"path": "/lab-input", "type": "Directory"}}]
    if s3:
        container["env"] = s3_env()
    return {"apiVersion": "batch/v1", "kind": "Job", "metadata": {"name": name, "namespace": NS},
            "spec": {"backoffLimit": 0, "template": {"metadata": {"labels": {"app": name}}, "spec": spec}}}


def execute_job(name, data, timeout=180):
    apply(name, data)
    status = wait_for(lambda: (s if (s := get("job", name)["status"]).get("succeeded") or s.get("failed") else None),
                      timeout=timeout, explanation=name)
    pods = get("pods", namespace=NS)
    pods = [p for p in pods["items"] if p["metadata"].get("labels", {}).get("job-name") == name]
    record(name + "-pods", pods)
    k("describe", "job", name, "-n", NS, log=name + "-describe.txt")
    for index, pod in enumerate(pods):
        k("describe", "pod", pod["metadata"]["name"], "-n", NS, log=name + f"-pod-{index}.txt")
    output = k("logs", "job/" + name, "-n", NS, check=False, log=name + ".txt").stdout
    return status, pods, output


def initialize():
    assert k("config", "current-context").stdout.strip() == "kind-skills-lab"
    apply("namespace", {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": NS}})
    k("get", "nodes", "-o", "wide", log="01-nodes.txt")
    k("version", "-o", "json", log="01-versions.txt")
    run(["docker", "info", "--format", "Server={{.ServerVersion}} CPUs={{.NCPU}} Memory={{.MemTotal}}"], log="01-docker.txt")
    record("nodes", get("nodes", namespace=None))
    summary_update(started_at=datetime.datetime.now(datetime.timezone.utc).isoformat(), cluster="kind-skills-lab")


def memory():
    status, pods, output = execute_job("memory-profile", job("memory-profile", ["calculate"], "1024Mi", local=True))
    assert status.get("succeeded"), output
    measured = json.loads(output)
    record("memory-profile", measured)
    oom_name = None
    for limit in ["64Mi", "32Mi"]:
        name = "memory-oom-" + limit.lower()
        status, pods, output = execute_job(name, job(name, ["calculate"], limit, local=True))
        terminations = [s.get("state", {}).get("terminated", {}) for p in pods for s in p["status"].get("containerStatuses", [])]
        if any(t.get("reason") == "OOMKilled" for t in terminations):
            oom_name, oom_limit = name, limit
            break
    assert oom_name, "No OOMKilled observed"
    limit_mib = max(64, math.ceil(measured["peak_rss_mib"] * 1.30 / 16) * 16)
    good = f"memory-tuned-{limit_mib}mi"
    status, pods, output = execute_job(good, job(good, ["calculate"], f"{limit_mib}Mi", local=True))
    assert status.get("succeeded"), output
    result = json.loads(output)
    assert result["top10_pairs"] == json.loads((ROOT / "app/expected_top10.json").read_text())
    record("memory-tuned", result)
    summary_update(memory={"profile_limit": "1024Mi", "peak_rss_mib": measured["peak_rss_mib"],
                           "oom_job": oom_name, "oom_limit": oom_limit, "tuned_limit_mib": limit_mib,
                           "formula": "ceil(peak_RSS_MiB * 1.30 / 16) * 16", "tuned_success": True})
    print("MEMORY:", json.dumps(json.loads(SUMMARY.read_text())["memory"], ensure_ascii=False), flush=True)


def storage():
    apply("lab-infra", {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": "lab-infra"},
                        "value": 200000, "globalDefault": False, "preemptionPolicy": "PreemptLowerPriority"})
    secret = {"apiVersion": "v1", "kind": "Secret", "metadata": {"name": "s3-credentials", "namespace": NS},
              "type": "Opaque", "stringData": {"AWS_ACCESS_KEY_ID": "student-lab", "AWS_SECRET_ACCESS_KEY": secrets.token_urlsafe(30)}}
    # The Secret is sent over stdin; its values never enter a log or repository file.
    k("apply", "-f", "-", stdin=json.dumps(secret))
    apply("rustfs-pvc", {"apiVersion": "v1", "kind": "PersistentVolumeClaim", "metadata": {"name": "rustfs-data", "namespace": NS},
                        "spec": {"accessModes": ["ReadWriteOnce"], "resources": {"requests": {"storage": "16Gi"}}}})
    rust_env = [{"name": "RUSTFS_ACCESS_KEY", "valueFrom": {"secretKeyRef": {"name": "s3-credentials", "key": "AWS_ACCESS_KEY_ID"}}},
                {"name": "RUSTFS_SECRET_KEY", "valueFrom": {"secretKeyRef": {"name": "s3-credentials", "key": "AWS_SECRET_ACCESS_KEY"}}},
                {"name": "RUSTFS_VOLUMES", "value": "/data/disk{1...4}"},
                {"name": "RUSTFS_ADDRESS", "value": ":9000"}, {"name": "RUSTFS_CONSOLE_ENABLE", "value": "false"},
                {"name": "RUSTFS_UNSAFE_BYPASS_DISK_CHECK", "value": "true"},
                {"name": "RUSTFS_STORAGE_CLASS_STANDARD", "value": "EC:2"}]
    mount = [{"name": "data", "mountPath": "/data"}]
    apply("rustfs", {"apiVersion": "apps/v1", "kind": "Deployment", "metadata": {"name": "rustfs", "namespace": NS},
        "spec": {"replicas": 1, "strategy": {"type": "Recreate"}, "selector": {"matchLabels": {"app": "rustfs"}},
        "template": {"metadata": {"labels": {"app": "rustfs"}}, "spec": {
            "securityContext": {"fsGroup": 10001}, "priorityClassName": "lab-infra",
            "initContainers": [{"name": "directories", "image": IMAGE, "imagePullPolicy": "Never",
                "command": ["python", "-c", "import os; [os.makedirs('/data/disk'+str(i), exist_ok=True) for i in range(1,5)]"],
                "volumeMounts": mount, "resources": resources("64Mi", "50m", "250m")}],
            "containers": [{"name": "rustfs", "image": "rustfs/rustfs:1.0.1", "args": ["/data/disk{1...4}"],
                "env": rust_env, "ports": [{"containerPort": 9000}], "volumeMounts": mount,
                "resources": {"requests": {"cpu": "250m", "memory": "256Mi"}, "limits": {"cpu": "2", "memory": "2Gi"}},
                "readinessProbe": {"tcpSocket": {"port": 9000}, "initialDelaySeconds": 5, "periodSeconds": 3}}],
            "volumes": [{"name": "data", "persistentVolumeClaim": {"claimName": "rustfs-data"}}]}}}})
    apply("rustfs-service", {"apiVersion": "v1", "kind": "Service", "metadata": {"name": "rustfs", "namespace": NS},
                            "spec": {"selector": {"app": "rustfs"}, "ports": [{"port": 9000, "targetPort": 9000}]}})
    k("rollout", "status", "deployment/rustfs", "-n", NS, "--timeout=240s", log="05-rustfs-rollout.txt")
    data = job("prepare-input", ["prepare", "--parts", "4"], "512Mi", local=True, s3=True)
    data["spec"]["template"]["spec"]["containers"][0]["resources"]["limits"]["cpu"] = "2"
    status, pods, output = execute_job("prepare-input", data, timeout=300)
    assert status.get("succeeded"), output
    record("input-manifest", json.loads(output))
    k("get", "deployment,service,pvc,pods", "-n", NS, "-o", "wide", log="05-s3-resources.txt")
    k("logs", "deployment/rustfs", "-n", NS, "--tail=70", log="05-rustfs.txt")
    indexed = job("skills-parallel", ["calculate"], "256Mi", s3=True)
    indexed["spec"].update(completionMode="Indexed", completions=4, parallelism=4)
    indexed["spec"]["template"]["spec"]["containers"][0]["env"].append(
        {"name": "JOB_COMPLETION_INDEX", "valueFrom": {"fieldRef": {"fieldPath": "metadata.annotations['batch.kubernetes.io/job-completion-index']"}}})
    apply("skills-parallel", indexed)
    # Capture overlapping Running Pods, not just parallelism requested in the spec.
    def overlapping():
        p = get("pods")
        running = [x for x in p["items"] if x["metadata"].get("labels", {}).get("job-name") == "skills-parallel"
                   and x["status"]["phase"] == "Running"]
        return p if len(running) >= 2 else None
    overlap = wait_for(overlapping,
        timeout=120, explanation="parallel workers running together")
    record("parallel-overlap", overlap)
    k("get", "pods", "-n", NS, "-l", "job-name=skills-parallel", "-o", "wide", log="06-parallel-running.txt")
    wait_for(lambda: get("job", "skills-parallel")["status"].get("succeeded", 0) == 4, timeout=300, explanation="parallel completions")
    record("parallel-job", get("job", "skills-parallel"))
    for pod in get("pods")["items"]:
        if pod["metadata"].get("labels", {}).get("job-name") == "skills-parallel":
            index = pod["metadata"]["annotations"]["batch.kubernetes.io/job-completion-index"]
            output = k("logs", pod["metadata"]["name"], "-n", NS, log=f"06-worker-{index}.txt").stdout
            record("worker-" + index, json.loads(output))
    status, pods, output = execute_job("skills-merge", job("skills-merge", ["merge", "--parts", "4"], "256Mi", s3=True))
    assert status.get("succeeded"), output
    merged = json.loads(output)
    assert merged["matches_homework3"] and merged["rows"] == 229388
    record("final-top10", merged)
    with (ROOT / "results/top10.csv").open("w", encoding="utf-8", newline="") as f:
        writer = csv.writer(f); writer.writerow(["skill_1", "skill_2", "count"])
        writer.writerows([*row["skills"], row["count"]] for row in merged["top10_pairs"])
    summary_update(s3={"type": "RustFS", "bucket": "hh-lake", "persistent": True, "parts": 4,
                       "parallel_successes": 4, "matches_homework3": True})
    print("S3 AND PARALLEL: complete, top10 matches", flush=True)


def cpu_milli(value):
    return int(value[:-1]) if value.endswith("m") else int(float(value) * 1000)


def sleeper(name, cpu, priority=None, namespace=NS):
    spec = {"restartPolicy": "Never", "terminationGracePeriodSeconds": 1,
            "containers": [{"name": "task", "image": IMAGE, "imagePullPolicy": "Never",
              "command": ["python", "-c", "import time; print('task running', flush=True); time.sleep(1200)"],
              "resources": {"requests": {"cpu": f"{cpu}m", "memory": "32Mi"},
                            "limits": {"cpu": f"{cpu}m", "memory": "64Mi"}}}]}
    if priority:
        spec["priorityClassName"] = priority
    return {"apiVersion": "v1", "kind": "Pod", "metadata": {"name": name, "namespace": namespace}, "spec": spec}


def scheduling():
    apply("lab-infra", {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": "lab-infra"},
                        "value": 200000, "globalDefault": False, "preemptionPolicy": "PreemptLowerPriority"})
    k("patch", "deployment", "rustfs", "-n", NS, "--type=merge", "-p",
      json.dumps({"spec": {"template": {"spec": {"priorityClassName": "lab-infra"}}}}))
    k("rollout", "status", "deployment/rustfs", "-n", NS, "--timeout=120s")
    node = get("nodes", namespace=None)["items"][0]
    alloc = cpu_milli(node["status"]["allocatable"]["cpu"])
    used = 0
    for p in json.loads(k("get", "pods", "-A", "-o", "json").stdout)["items"]:
        if p["status"]["phase"] in ("Succeeded", "Failed") or not p["spec"].get("nodeName"):
            continue
        used += max(sum(cpu_milli(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in p["spec"]["containers"]),
                    max([cpu_milli(c.get("resources", {}).get("requests", {}).get("cpu", "0")) for c in p["spec"].get("initContainers", [])] or [0]))
    filler_cpu = alloc - used - 250
    assert filler_cpu > 500, "Cluster too small"
    for name, value in [("lab-low", 100), ("lab-high", 100000)]:
        apply(name, {"apiVersion": "scheduling.k8s.io/v1", "kind": "PriorityClass", "metadata": {"name": name},
                     "value": value, "globalDefault": False, "preemptionPolicy": "PreemptLowerPriority"})
    apply("cpu-holder", sleeper("cpu-holder", filler_cpu, "lab-low"))
    k("wait", "pod/cpu-holder", "-n", NS, "--for=condition=Ready", "--timeout=90s")
    apply("cpu-waiting", sleeper("cpu-waiting", 500, "lab-low"))
    def insufficient():
        pod = get("pod", "cpu-waiting")
        return pod if any(c.get("reason") == "Unschedulable" and "Insufficient cpu" in c.get("message", "") for c in pod["status"].get("conditions", [])) else None
    pending = wait_for(insufficient, timeout=90, explanation="Insufficient cpu")
    record("cpu-pending", pending)
    k("describe", "pod", "cpu-waiting", "-n", NS, log="07-cpu-pending.txt")
    k("get", "pods", "-n", NS, log="07-cpu-pods.txt")
    k("delete", "pod", "cpu-waiting", "-n", NS, "--wait=true")
    apply("cpu-high", sleeper("cpu-high", 500, "lab-high"))
    k("wait", "pod/cpu-high", "-n", NS, "--for=condition=Ready", "--timeout=120s")
    def preempted():
        p = get("pod", "cpu-holder")
        return p if p["status"].get("reason") == "Preempted" or any(c.get("reason") == "PreemptionByScheduler" for c in p["status"].get("conditions", [])) else None
    victim = wait_for(preempted, timeout=90, explanation="preemption victim")
    record("preemption-victim", victim)
    record("preemption-high", get("pod", "cpu-high"))
    k("describe", "pod", "cpu-holder", "-n", NS, log="08-preempted-low.txt")
    k("describe", "pod", "cpu-high", "-n", NS, log="08-high-priority.txt")
    k("get", "events", "-n", NS, "--sort-by=.metadata.creationTimestamp", log="08-events.txt")
    k("delete", "pod", "cpu-high", "-n", NS, "--wait=true")
    summary_update(scheduling={"allocatable_cpu_m": alloc, "existing_requests_cpu_m": used, "holder_cpu_m": filler_cpu,
                               "remaining_cpu_m": 250, "contender_cpu_m": 500, "insufficient_cpu": True, "preemption": True})
    print("SCHEDULING: Pending/Insufficient cpu and real preemption observed", flush=True)


def quota():
    namespace = "skills-quota"
    apply("quota-namespace", {"apiVersion": "v1", "kind": "Namespace", "metadata": {"name": namespace}})
    apply("quota", {"apiVersion": "v1", "kind": "ResourceQuota", "metadata": {"name": "lab-quota", "namespace": namespace},
                    "spec": {"hard": {"requests.cpu": "500m", "requests.memory": "256Mi", "limits.cpu": "1", "limits.memory": "512Mi", "pods": "3"}}})
    apply("quota-first", sleeper("quota-first", 400, namespace=namespace))
    k("wait", "pod/quota-first", "-n", namespace, "--for=condition=Ready", "--timeout=90s")
    path = manifest("quota-rejected", sleeper("quota-rejected", 400, namespace=namespace))
    result = k("create", "-f", str(path), check=False, log="09-quota-rejected.txt")
    assert result.returncode and "exceeded quota" in result.stdout and "requests.cpu" in result.stdout
    k("describe", "quota", "lab-quota", "-n", namespace, log="09-quota-status.txt")
    record("quota", get("resourcequota", "lab-quota", namespace=namespace))
    summary_update(quota={"namespace": namespace, "cpu_limit": "500m", "first_request": "400m", "second_request": "400m", "rejected": True})
    k("delete", "pod", "quota-first", "-n", namespace, "--wait=true")
    print("QUOTA: second Pod rejected by API (exceeded quota)", flush=True)


def collect():
    k("get", "jobs,pods,deployment,service,pvc", "-n", NS, "-o", "wide", log="10-final-state.txt")
    k("get", "events", "-n", NS, "--sort-by=.metadata.creationTimestamp", log="10-all-events.txt")
    summary_update(finished_at=datetime.datetime.now(datetime.timezone.utc).isoformat())
    print(SUMMARY.read_text(), flush=True)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("stage", choices=["initialize", "memory", "storage", "scheduling", "quota", "collect"])
    parser.add_argument("--kubeconfig", default=os.environ.get("KUBECONFIG", str(ROOT / ".state/kubeconfig")))
    args = parser.parse_args()
    ENV["KUBECONFIG"] = str(Path(args.kubeconfig).resolve())
    for name in ["logs", "results", "k8s"]:
        (ROOT / name).mkdir(exist_ok=True)
    globals()[args.stage]()


if __name__ == "__main__":
    main()
