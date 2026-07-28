from typing import Any

from sentrygrid.chaos.ledger import LABEL, Emit, Ledger


class Core:
    def __init__(self) -> None:
        self.maps: list[dict[str, Any]] = []

    def create_namespaced_config_map(self, ns: str, body: dict[str, Any]) -> None:
        self.maps.append(body)

    def list_namespaced_config_map(self, ns: str, label_selector: str) -> dict[str, Any]:
        key, value = label_selector.split("=")
        return {"items": [m for m in self.maps if m["metadata"]["labels"][key] == value]}


def test_rows_come_back_in_the_order_written_and_only_for_their_run() -> None:
    core = Core()
    run, other = Ledger("incidents", core), Ledger("releases", core)
    emit = Emit(run)
    emit({"id": 3, "recovered": True})
    other.append({"id": 9})
    emit({"stop": "harness error", "during": 4})
    emit({"id": 4, "recovered": False})
    assert [r.get("id") for r in run.rows()] == [3, None, 4]
    assert run.decided() == {3, 4}
    assert all(m["metadata"]["labels"][LABEL] in ("incidents", "releases") for m in core.maps)


def test_a_new_ledger_has_nothing_decided() -> None:
    assert Ledger("fresh", Core()).decided() == set()
