"""Déploiement du flux NiFi : séquence d'appels REST et contenu des requêtes (API simulée)."""

import json
import re

import pytest
import responses

from ingestion.nifi import deploy_flow as df

BASE = "https://localhost:8443/nifi-api"


def _fake_nifi(validation="VALID", existing_groups=()):
    """Simule l'API NiFi et enregistre les processeurs / connexions créés."""
    state = {"processors": {}, "connections": [], "updates": {}, "started": False}
    counter = {"n": 0}

    def new_id():
        counter["n"] += 1
        return f"id-{counter['n']}"

    responses.add(responses.POST, f"{BASE}/access/token", body="jwt-token", status=201)
    responses.add(responses.GET, f"{BASE}/flow/process-groups/root",
                  json={"processGroupFlow": {"id": "root"}})
    responses.add(responses.GET, f"{BASE}/process-groups/root/process-groups",
                  json={"processGroups": [{"component": {"name": n}} for n in existing_groups]})
    responses.add(responses.POST, f"{BASE}/process-groups/root/process-groups",
                  json={"id": "pg-1", "revision": {"version": 1}})

    def create_processor(request):
        body = json.loads(request.body)
        pid = new_id()
        state["processors"][pid] = body["component"]
        return 201, {}, json.dumps({"id": pid, "revision": {"version": 1}})

    def update_processor(request):
        pid = request.url.rsplit("/", 1)[-1]
        state["updates"][pid] = json.loads(request.body)
        return 200, {}, json.dumps({"id": pid})

    def get_processor(request):
        pid = request.url.rsplit("/", 1)[-1]
        return 200, {}, json.dumps({"component": {
            "name": state["processors"][pid]["name"], "validationStatus": validation,
            "validationErrors": ["erreur simulée"] if validation == "INVALID" else None}})

    def create_connection(request):
        state["connections"].append(json.loads(request.body)["component"])
        return 201, {}, json.dumps({"id": new_id()})

    def start(request):
        state["started"] = json.loads(request.body)["state"] == "RUNNING"
        return 200, {}, "{}"

    responses.add_callback(responses.POST, f"{BASE}/process-groups/pg-1/processors", create_processor)
    responses.add_callback(responses.PUT, re.compile(f"{BASE}/processors/.+"), update_processor)
    responses.add_callback(responses.GET, re.compile(f"{BASE}/processors/.+"), get_processor)
    responses.add_callback(responses.POST, f"{BASE}/process-groups/pg-1/connections", create_connection)
    responses.add(responses.GET, f"{BASE}/process-groups/pg-1/download", json={"flowContents": {}})
    responses.add_callback(responses.PUT, f"{BASE}/flow/process-groups/pg-1", start)
    return state


def _client():
    nifi = df.NiFi("https://localhost:8443", "admin", "secret-password")
    nifi.login(wait_seconds=5)
    return nifi


@responses.activate
def test_deploy_builds_complete_flow(tmp_path, monkeypatch):
    monkeypatch.setattr(df, "FLOW_EXPORT", tmp_path / "flow.json")
    monkeypatch.setattr(df, "REPO_ROOT", tmp_path)
    state = _fake_nifi()
    zones = df.zones_payload(df.Path(__file__).resolve().parents[2] / "config" / "zones.csv")

    df.deploy(_client(), zones, "30 min", start=True, export=True)

    types = [p["type"].rsplit(".", 1)[-1] for p in state["processors"].values()]
    assert types == ["GenerateFlowFile", "SplitJson", "EvaluateJsonPath", "UpdateAttribute",
                     "InvokeHTTP", "UpdateAttribute", "PublishKafka_2_6", "PublishKafka_2_6"]
    assert len(state["connections"]) == len(df.CONNECTIONS)
    assert state["started"] is True
    assert (tmp_path / "flow.json").exists()

    configs = {state["processors"][pid]["name"]: body["component"]["config"]
               for pid, body in state["updates"].items()}
    generate = next(c for n, c in configs.items() if n.startswith("1 -"))
    assert generate["schedulingPeriod"] == "30 min"
    assert json.loads(generate["properties"]["generate-ff-custom-text"])[1]["zone_id"] == "CAS"
    invoke = next(c for n, c in configs.items() if n.startswith("5 -"))
    assert invoke["properties"]["Remote URL"].startswith("https://api.open-meteo.com/v1/forecast?latitude=${latitude}")
    assert invoke["autoTerminatedRelationships"] == ["Original"]
    kafka = next(c for n, c in configs.items() if n.startswith("7 -"))
    assert kafka["properties"]["topic"] == "${KAFKA_TOPIC_METEO}"
    assert kafka["properties"]["kafka-key"] == "${zone_id}"
    assert kafka["properties"]["attribute-name-regex"].split("|")[0] == "zone_id"

    loops = [c for c in state["connections"] if c["source"]["id"] == c["destination"]["id"]]
    assert sorted(c["selectedRelationships"][0] for c in loops) == ["Retry", "failure", "failure"]
    assert all(c.get("bends") for c in loops)


@responses.activate
def test_invalid_processor_stops_before_start(tmp_path, monkeypatch):
    monkeypatch.setattr(df, "FLOW_EXPORT", tmp_path / "flow.json")
    state = _fake_nifi(validation="INVALID")
    with pytest.raises(SystemExit, match="non démarré"):
        df.deploy(_client(), "[]", "30 min", start=True, export=True)
    assert state["started"] is False


@responses.activate
def test_existing_group_is_not_duplicated():
    _fake_nifi(existing_groups=["MeteoRoute Forecast"])
    with pytest.raises(SystemExit, match="existe déjà"):
        df.deploy(_client(), "[]", "30 min", start=True, export=False)


@responses.activate
def test_bad_credentials_give_clear_message():
    responses.add(responses.POST, f"{BASE}/access/token", status=401)
    with pytest.raises(SystemExit, match="NIFI_PASSWORD"):
        df.NiFi("https://localhost:8443", "admin", "bad").login(wait_seconds=5)


def test_container_access_uses_ip_and_allowed_host_header(monkeypatch):
    monkeypatch.setattr(df.socket, "gethostbyname", lambda host: "172.18.0.9")
    nifi = df.NiFi("https://nifi:8443", "admin", "x")
    assert nifi.base == "https://172.18.0.9:8443/nifi-api"
    assert nifi.session.headers["Host"] == "localhost:8443"


def test_env_file_parsing(tmp_path):
    env = tmp_path / ".env"
    env.write_text("# commentaire\nNIFI_USERNAME=admin\nNIFI_PASSWORD=\"test-nifi-password-123\"\n", encoding="utf-8")
    assert df.read_env_file(env) == {"NIFI_USERNAME": "admin", "NIFI_PASSWORD": "test-nifi-password-123"}
