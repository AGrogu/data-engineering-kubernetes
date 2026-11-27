"""Create a separate local cluster; never change the user's default kubeconfig."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import platform
import shutil
import subprocess
import urllib.request

ROOT = Path(__file__).resolve().parents[1]
NODE = "kindest/node:v1.36.4@sha256:099e049362a1526b2db71494e1947aae99bd16290d7c895f2b7ea312e3cbfaed"
KIND_SHA256_DARWIN_ARM64 = "0c8c7dbe5e23594a198b786c4bc13dacc101fa6196b0cb0b23a1ca44e61f4b4f"


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", required=True, help="Path to the instructor's it_vacancies_2024.csv")
    args = parser.parse_args()
    data = Path(args.input).expanduser().resolve()
    if not data.is_file():
        raise SystemExit("Input CSV not found")
    state = ROOT / ".state"
    state.mkdir(exist_ok=True)
    kind = shutil.which("kind")
    if not kind:
        if (platform.system(), platform.machine()) != ("Darwin", "arm64"):
            raise SystemExit("Install kind v0.33.0 for your platform first")
        local = state / "kind"
        if not local.exists():
            urllib.request.urlretrieve("https://github.com/kubernetes-sigs/kind/releases/download/v0.33.0/kind-darwin-arm64", local)
        if hashlib.sha256(local.read_bytes()).hexdigest() != KIND_SHA256_DARWIN_ARM64:
            raise SystemExit("kind SHA-256 mismatch")
        local.chmod(0o755)
        kind = str(local)
    subprocess.run(["docker", "info"], check=True, stdout=subprocess.DEVNULL)
    existing = subprocess.check_output([kind, "get", "clusters"], text=True).splitlines()
    if "skills-lab" in existing:
        raise SystemExit("skills-lab already exists; use its dedicated kubeconfig or choose a fresh environment")
    config = {"kind": "Cluster", "apiVersion": "kind.x-k8s.io/v1alpha4", "name": "skills-lab",
              "nodes": [{"role": "control-plane", "extraMounts": [{"hostPath": str(data),
              "containerPath": "/lab-input/it_vacancies_2024.csv", "readOnly": True}]}]}
    path = state / "kind-config.json"
    path.write_text(json.dumps(config, indent=2))
    subprocess.run([kind, "create", "cluster", "--name", "skills-lab", "--config", str(path), "--image", NODE,
                    "--kubeconfig", str(state / "kubeconfig"), "--wait", "180s"], check=True)
    subprocess.run(["docker", "build", "-t", "skills-lab:hw3", str(ROOT)], check=True)
    subprocess.run(["docker", "pull", "rustfs/rustfs:1.0.1"], check=True)
    machine = "arm64" if platform.machine() in ("arm64", "aarch64") else "amd64"
    for image in ["skills-lab:hw3", "rustfs/rustfs:1.0.1"]:
        # Explicit platform avoids incomplete multi-platform manifests in Docker's image store.
        export = subprocess.Popen(["docker", "image", "save", "--platform=linux/" + machine, image], stdout=subprocess.PIPE)
        imported = subprocess.run(["docker", "exec", "-i", "skills-lab-control-plane", "ctr", "--namespace=k8s.io",
                                  "images", "import", "--platform=linux/" + machine, "-"], stdin=export.stdout)
        export.stdout.close()
        code = export.wait()
        if code or imported.returncode:
            raise SystemExit("Image import failed")
    print("Created kind-skills-lab. Run scripts/lab.py stages; kubeconfig: " + str(state / "kubeconfig"))


if __name__ == "__main__":
    main()
