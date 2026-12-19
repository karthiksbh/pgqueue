"""Week 4: a short chaos run on every CI build (the full run is `manage.py chaos`),
plus the Kubernetes hits against a fake kubectl."""

import json
from pathlib import Path

import pytest
from django.core.management import CommandError, call_command

from example.shop.management.commands import chaos

pytestmark = pytest.mark.django_db(transaction=True)  # the workers are separate processes


@pytest.mark.parametrize("mode", ["kill", "term"])
def test_nothing_lost_or_doubled_when_workers_are_hit(mode: str, tmp_path: Path) -> None:
    # Raises CommandError if any check fails.
    call_command(
        "chaos", jobs=600, workers=3, concurrency=2, mode=mode, every=0.5, lease=2, out=tmp_path
    )


def test_rejects_a_mode_the_target_cannot_do(tmp_path: Path) -> None:
    with pytest.raises(CommandError, match="supports"):
        call_command("chaos", target="k8s", mode="stop", out=tmp_path)


class FakeKubectl:
    """Answers the few kubectl calls _Pods makes and records them, and its docker
    exec on a node. Set on the class, so neither is bound to _Pods."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, ...]] = []

    def __call__(self, *args: str) -> str:
        self.calls.append(args)
        if args[:2] == ("get", "deploy/worker"):
            return "2"
        if args[:3] == ("get", "pod", "worker-a"):
            return "k3d-node-0"
        if args[:2] == ("get", "pods"):
            items = [
                {"metadata": {"name": "worker-a"}},
                {"metadata": {"name": "worker-b", "deletionTimestamp": "now"}},  # terminating
            ]
            return json.dumps({"items": items})
        return ""

    def node_exec(self, node: str, *argv: str) -> bool:
        self.calls.append(("docker", "exec", node, *argv))
        return True  # the worker process was found and killed


@pytest.mark.parametrize(
    ("mode", "expected"),
    [
        ("kill", ("delete", "pod", "worker-a", "--wait=false")),  # after the SIGKILL
        ("delete", ("delete", "pod", "worker-a", "--force", "--grace-period=0")),
        ("term", ("delete", "pod", "worker-a", "--wait=false")),
        ("rollout", ("rollout", "status", "deploy/worker", "--timeout=5m")),
    ],
)
def test_k8s_hits(mode: str, expected: tuple[str, ...], monkeypatch: pytest.MonkeyPatch) -> None:
    kubectl = FakeKubectl()
    monkeypatch.setattr(chaos._Pods, "_kubectl", kubectl)
    monkeypatch.setattr(chaos._Pods, "_node_exec", kubectl.node_exec)
    pods = chaos._Pods({"namespace": "pgqueue", "concurrency": 4})

    assert pods.hit(mode) == mode
    assert kubectl.calls[-1] == expected  # never a pod that's already terminating
    sigkill = (
        "docker",
        "exec",
        "k3d-node-0",
        "sh",
        "-c",
        chaos._KILL_WORKER_OF_POD,
        "sh",
        "worker-a",
    )
    assert (sigkill in kubectl.calls) == (mode == "kill")

    pods.hit("scale")
    pods.close()
    assert kubectl.calls[-1] == ("scale", "deploy/worker", "--replicas=2")  # back to the start
