import json
from dataclasses import replace
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from sentrygrid.demo.service import Config, check_state, create_app
from sentrygrid.demo.topology import ROLES


def config(tmp_path: Path, role: str = "search", **kw: object) -> Config:
    base = Config.from_env()
    return replace(base, role=ROLES[role], state_dir=tmp_path, base_cpu_ms=0, **kw)  # type: ignore[arg-type]


def test_a_leaf_service_answers_work(tmp_path: Path) -> None:
    with TestClient(create_app(config(tmp_path))) as c:
        assert c.post("/work").status_code == 200
        assert 'sg_requests_total{code="200",route="work"}' in c.get("/metrics/").text


def test_a_release_with_errors_fails_every_request_at_rate_one(tmp_path: Path) -> None:
    with TestClient(create_app(config(tmp_path, error_rate=1.0))) as c:
        assert c.post("/work").status_code == 500


def test_an_unready_release_fails_readiness_only(tmp_path: Path) -> None:
    with TestClient(create_app(config(tmp_path, unready=True))) as c:
        assert c.get("/readyz").status_code == 503
        assert c.get("/healthz").status_code == 200


def test_the_gateway_rejects_an_unknown_route(tmp_path: Path) -> None:
    with TestClient(create_app(config(tmp_path, role="gateway"))) as c:
        assert c.post("/nowhere").status_code == 404


def test_corrupted_state_stops_the_next_start(tmp_path: Path) -> None:
    check_state(tmp_path)
    assert "started" in json.loads((tmp_path / "state.json").read_text())
    (tmp_path / "state.json").write_text("{corrupt")
    with pytest.raises(json.JSONDecodeError):
        check_state(tmp_path)
