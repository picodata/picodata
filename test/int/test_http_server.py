import base64
import hashlib
import hmac
import json
import ssl
import time
from pathlib import Path
from typing import Any, Dict, Optional, Tuple
from urllib.error import HTTPError
from urllib.request import Request, urlopen

import pytest
from conftest import (
    Cluster,
    CommandFailed,
    Instance,
    Retriable,
    TarantoolError,
)

USERNAME = "test_auth"
PASSWORD = "test_auth1A!"


def create_user(instance: Instance):
    try:
        instance.sql(f"CREATE USER \"{USERNAME}\" WITH PASSWORD '{PASSWORD}' USING chap-sha1 OPTION (TIMEOUT = 3.0);")
    except Exception as e:
        if not isinstance(e, TarantoolError):
            raise e


def set_jwt_enabled(instance: Instance, enabled: bool):
    try:
        instance.sql("ALTER SYSTEM RESET jwt_secret" if enabled else "ALTER SYSTEM SET jwt_secret = ''")
    except Exception as e:
        if not isinstance(e, TarantoolError):
            raise e


def authorize(instance: Instance, username: str, password) -> Tuple[Dict[str, str], int]:
    create_user(instance)
    http_listen = instance.http_listen
    request = Request(
        f"http://{http_listen}/api/v1/session",
        data=json.dumps({"username": username, "password": password}).encode(),
        method="POST",
    )
    try:
        with urlopen(request) as response:
            response_data = response.read().decode()
            result = json.loads(response_data)
            return result, response.status
    except HTTPError as e:
        response_data = e.read().decode("utf-8")
        result = json.loads(response_data)
        return result, e.status  # type: ignore


def get_auth_token(instance: Instance) -> str:
    return authorize(instance, USERNAME, PASSWORD)[0]["auth"]


@pytest.fixture
def auth_token(request, instance: Instance) -> Optional[str]:
    auth_type = request.param
    if auth_type == "unauthorized":
        set_jwt_enabled(instance, False)
        return None

    set_jwt_enabled(instance, True)
    return get_auth_token(instance)


def get_authorized(url: str, auth_token: str) -> Any:
    request = Request(url, headers={"Authorization": f"Bearer {auth_token}"}, method="GET")
    return urlopen(request)


def get_unauthorized(url: str) -> Any:
    request = Request(url, method="GET")
    return urlopen(request)


def get_url(url: str, auth_token: Optional[str]) -> Any:
    if auth_token is None:
        return get_unauthorized(url)

    return get_authorized(url, auth_token)


def decode_jwt_claims(token: str) -> Dict[str, Any]:
    _, encoded_payload, _ = token.split(".")
    padding_length = (-len(encoded_payload)) % 4
    padded_payload = encoded_payload + ("=" * padding_length)
    payload_bytes = base64.urlsafe_b64decode(padded_payload)
    return json.loads(payload_bytes)


def make_expired_token(token: str, secret: str) -> str:
    return replace_jwt_claims(token, secret, exp=0)


def replace_jwt_claims(token: str, secret: str, **updates: Any) -> str:
    # Stage 1: Split the token and decode its claims.
    header = token.split(".")[0]
    claims = decode_jwt_claims(token)

    # Stage 2: Update the claims and re-encode the payload.
    claims.update(updates)
    payload_json = json.dumps(claims, separators=(",", ":"))
    encoded_payload = base64.urlsafe_b64encode(payload_json.encode()).rstrip(b"=").decode()
    unsigned_token = f"{header}.{encoded_payload}"

    # Stage 3: Sign and rebuild the token.
    signature_bytes = hmac.new(
        secret.encode(),
        unsigned_token.encode(),
        hashlib.sha256,
    ).digest()
    encoded_signature = base64.urlsafe_b64encode(signature_bytes).rstrip(b"=").decode()

    return f"{unsigned_token}.{encoded_signature}"


def get_voter_raft_ids(instance: Instance) -> set:
    """Return set of raft_ids that are currently raft voters."""
    result = instance.eval("local t = box.space._raft_state:get('voters'); return t and t[2] or {}")
    return set(result if result else [])


def test_http_routes(instance: Instance):
    instance.eval(
        """
        pico.httpd:route({path = '/hello', method = 'GET'}, function(req)
            return {
                status = 200,
                body = 'world'
            }
        end)
        """
    )
    http_listen = instance.http_listen
    with urlopen(f"http://{http_listen}/hello") as response:
        assert response.read() == b"world"


@pytest.mark.webui
@pytest.mark.parametrize("auth_token", ["authorized", "unauthorized"], indirect=True)
def test_webui_basic(instance: Instance, auth_token: Optional[str]):
    http_listen = instance.http_listen

    instance_version = instance.eval("return pico.PICODATA_VERSION")
    instance_slab = instance.call("box.slab.info")
    capacity_usage = round(instance_slab["quota_used"] * 100 / instance_slab["quota_size"], 1)

    with urlopen(f"http://{http_listen}/") as response:
        assert response.headers.get("content-type") == "text/html"

    with get_url(f"http://{http_listen}/api/v1/tiers", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert json.load(response) == [
            {
                "replicasets": [
                    {
                        "state": "Online",
                        "replicasetState": "ready",
                        "version": instance_version,
                        "instances": [
                            {
                                "uuid": instance.uuid(),
                                "failureDomain": {},
                                "isLeader": True,
                                "isVoter": True,
                                "isRaftLeader": True,
                                "currentState": "Online",
                                "targetState": "Online",
                                "name": "default_1_1",
                                "version": instance_version,
                                "httpAddress": http_listen,
                                "binaryAddress": instance.iproto_listen,
                                "pgAddress": instance.pg_listen,
                            }
                        ],
                        "instanceCount": 1,
                        "capacityUsage": capacity_usage,
                        "memory": {
                            "usable": instance_slab["quota_size"],
                            "used": instance_slab["quota_used"],
                        },
                        "uuid": instance.replicaset_uuid(),
                        "name": "default_1",
                    }
                ],
                "replicasetCount": 1,
                "rf": 1,
                "bucketCount": 3000,
                "instanceCount": 1,
                "can_vote": True,
                "name": "default",
                "services": [],
                "capacityUsage": capacity_usage,
                "memory": {
                    "usable": instance_slab["quota_size"],
                    "used": instance_slab["quota_used"],
                },
            }
        ]

    with get_url(f"http://{http_listen}/api/v1/cluster", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert json.load(response) == {
            "capacityUsage": capacity_usage,
            "clusterName": instance.cluster_name,
            "clusterVersion": instance_version,
            "leaderUuid": instance.uuid(),
            "replicasetsCount": 1,
            "replicasetsState": {"ready": 1, "notReady": 0, "expelled": 0, "toBeExpelled": 0},
            "instancesCurrentStateOffline": 0,
            "currentInstaceVersion": instance_version,
            "memory": {
                "usable": instance_slab["quota_size"],
                "used": instance_slab["quota_used"],
            },
            "instancesCurrentStateOnline": 1,
            "plugins": [],
        }

    # Test behavior when HTTP address is missing from _pico_peer_address.
    # This documents expected behavior for clusters upgrading from pre-26.1.
    raft_id = instance.sql(f"SELECT raft_id FROM _pico_instance WHERE name = '{instance.name}'")[0][0]
    instance.sql(f"DELETE FROM _pico_peer_address WHERE raft_id = {raft_id} AND connection_type = 'http'")

    with get_url(f"http://{http_listen}/api/v1/tiers", auth_token) as response:
        tiers = json.load(response)
        http_address = tiers[0]["replicasets"][0]["instances"][0]["httpAddress"]
        assert http_address == "", "httpAddress should be empty when not in _pico_peer_address"


def test_cluster_raft_leader_uuid(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2, init_replication_factor=1)

    def check_voters():
        assert get_voter_raft_ids(i1) == {i1.raft_id, i2.raft_id}

    Retriable().call(check_voters)
    leader = cluster.wait_leader_elected()
    follower = i2 if leader is i1 else i1
    auth_token = get_auth_token(follower)
    url = f"http://{follower.http_listen}/api/v1/cluster"

    with get_authorized(url, auth_token) as response:
        assert json.load(response)["leaderUuid"] == leader.uuid()

    leader.kill()
    follower.call("pico.raft_tick", 200)

    def check_no_leader():
        assert follower.raft_leader_id() == 0

    Retriable().call(check_no_leader)
    with get_authorized(url, auth_token) as response:
        assert "leaderUuid" not in json.load(response)


def test_webui_memory_multiple_tiers_multiple_replicasets(cluster: Cluster):
    """Each tier aggregates only its own replicasets independently of other tiers."""
    cluster_cfg = """
    cluster:
        name: test
        tier:
            red:
                replication_factor: 1
            blue:
                replication_factor: 1
    """
    cluster.set_config_file(yaml=cluster_cfg)

    # red: two replicasets (i1 → red_1, i2 → red_2)
    # blue: two replicasets (i3 → blue_1, i4 → blue_2)
    i1 = cluster.add_instance(wait_online=True, tier="red")
    i2 = cluster.add_instance(wait_online=True, tier="red")
    i3 = cluster.add_instance(wait_online=True, tier="blue")
    i4 = cluster.add_instance(wait_online=True, tier="blue")

    create_user(i1)
    auth_token = get_auth_token(i1)

    i1_slab = i1.call("box.slab.info")
    i2_slab = i2.call("box.slab.info")
    i3_slab = i3.call("box.slab.info")
    i4_slab = i4.call("box.slab.info")

    with get_url(f"http://{i1.http_listen}/api/v1/memory", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert sorted(json.load(response), key=lambda t: t["name"]) == [
            {
                "name": "blue",
                "usable": i3_slab["quota_size"] + i4_slab["quota_size"],
                "used": i3_slab["quota_used"] + i4_slab["quota_used"],
                "replicasets": [
                    {
                        "name": "blue_1",
                        "usable": i3_slab["quota_size"],
                        "used": i3_slab["quota_used"],
                    },
                    {
                        "name": "blue_2",
                        "usable": i4_slab["quota_size"],
                        "used": i4_slab["quota_used"],
                    },
                ],
            },
            {
                "name": "red",
                "usable": i1_slab["quota_size"] + i2_slab["quota_size"],
                "used": i1_slab["quota_used"] + i2_slab["quota_used"],
                "replicasets": [
                    {
                        "name": "red_1",
                        "usable": i1_slab["quota_size"],
                        "used": i1_slab["quota_used"],
                    },
                    {
                        "name": "red_2",
                        "usable": i2_slab["quota_size"],
                        "used": i2_slab["quota_used"],
                    },
                ],
            },
        ]


@pytest.mark.webui
def test_webui_with_plugin(cluster: Cluster):
    cluster_cfg = """
    cluster:
        name: test
        tier:
            red:
                replication_factor: 1
            blue:
                replication_factor: 1
            green:
                replication_factor: 1
    """
    cluster.set_config_file(yaml=cluster_cfg)

    plugin_1 = "testplug"
    plugin_1_services = ["testservice_1", "testservice_2"]
    plugin_2 = "testplug_small"
    plugin_2_service = "testservice_1"
    version_1 = "0.1.0"

    i1 = cluster.add_instance(wait_online=True, tier="red")
    i2 = cluster.add_instance(wait_online=True, tier="blue")
    i3 = cluster.add_instance(wait_online=True, tier="green")

    i1.call("pico.install_plugin", plugin_1, version_1)
    i1.call("pico.install_plugin", plugin_2, version_1)
    i1.call(
        "pico.service_append_tier",
        plugin_1,
        version_1,
        plugin_1_services[0],
        "red",
    )
    i1.call(
        "pico.service_append_tier",
        plugin_1,
        version_1,
        plugin_1_services[1],
        "blue",
    )
    i1.call(
        "pico.service_append_tier",
        plugin_2,
        version_1,
        plugin_2_service,
        "blue",
    )

    http_listen = i1.http_listen
    instance_version = i1.eval("return pico.PICODATA_VERSION")

    with urlopen(f"http://{http_listen}/") as response:
        assert response.headers.get("content-type") == "text/html"

    create_user(i1)
    auth_token = get_auth_token(i1)

    voter_ids = get_voter_raft_ids(i1)
    leader_raft_id = i1.raft_leader_id()
    i1_raft_id = i1.call(".proc_raft_info")["id"]
    i2_raft_id = i2.call(".proc_raft_info")["id"]
    i3_raft_id = i3.call(".proc_raft_info")["id"]

    instance_template = {
        "failureDomain": {},
        "isLeader": True,
        "currentState": "Online",
        "targetState": "Online",
        "version": instance_version,
    }
    instance_1 = {
        **instance_template,
        "uuid": i1.uuid(),
        "name": "red_1_1",
        "isVoter": i1_raft_id in voter_ids,
        "isRaftLeader": i1_raft_id == leader_raft_id,
        "binaryAddress": i1.iproto_listen,
        "pgAddress": i1.pg_listen,
        "httpAddress": i1.http_listen,
    }
    instance_2 = {
        **instance_template,
        "uuid": i2.uuid(),
        "name": "blue_1_1",
        "isVoter": i2_raft_id in voter_ids,
        "isRaftLeader": i2_raft_id == leader_raft_id,
        "binaryAddress": i2.iproto_listen,
        "pgAddress": i2.pg_listen,
        "httpAddress": i2.http_listen,
    }
    instance_3 = {
        **instance_template,
        "uuid": i3.uuid(),
        "name": "green_1_1",
        "isVoter": i3_raft_id in voter_ids,
        "isRaftLeader": i3_raft_id == leader_raft_id,
        "binaryAddress": i3.iproto_listen,
        "pgAddress": i3.pg_listen,
        "httpAddress": i3.http_listen,
    }

    replicaset_template = {
        "state": "Online",
        "replicasetState": "ready",
        "version": instance_version,
        "instanceCount": 1,
        "capacityUsage": 0.0,
        "memory": {
            "usable": 67108864,
            "used": 0,
        },
        "uuid": i1.replicaset_uuid(),
        "name": "r1",
    }
    r1 = {
        **replicaset_template,
        "uuid": i1.replicaset_uuid(),
        "name": "red_1",
        "instances": [instance_1],
    }
    r2 = {
        **replicaset_template,
        "uuid": i2.replicaset_uuid(),
        "name": "blue_1",
        "instances": [instance_2],
    }
    r3 = {
        **replicaset_template,
        "uuid": i3.replicaset_uuid(),
        "name": "green_1",
        "instances": [instance_3],
    }

    tier_template = {
        "replicasetCount": 1,
        "rf": 1,
        "bucketCount": 3000,
        "instanceCount": 1,
        "can_vote": True,
        "capacityUsage": 0.0,
        "memory": {
            "usable": 67108864,
            "used": 0,
        },
    }

    tier_red = {
        **tier_template,
        "name": "red",
        "services": [plugin_1_services[0]],
        "replicasets": [r1],
    }
    tier_blue = {
        **tier_template,
        "name": "blue",
        "services": [plugin_1_services[1], plugin_2_service],
        "replicasets": [r2],
    }
    tier_green = {**tier_template, "name": "green", "services": [], "replicasets": [r3]}

    with get_url(f"http://{http_listen}/api/v1/tiers", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert sorted(json.load(response), key=lambda tier: tier["name"]) == [
            tier_blue,
            tier_green,
            tier_red,
        ]

    with get_url(f"http://{http_listen}/api/v1/cluster", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert json.load(response) == {
            "capacityUsage": 0.0,
            "clusterName": cluster.name,
            "replicasetsCount": 3,
            "replicasetsState": {"ready": 3, "notReady": 0, "expelled": 0, "toBeExpelled": 0},
            "instancesCurrentStateOnline": 3,
            "instancesCurrentStateOffline": 0,
            "currentInstaceVersion": instance_version,
            "clusterVersion": instance_version,
            "leaderUuid": i1.raft_leader_uuid(),
            "memory": {"usable": 201326592, "used": 0},
            "plugins": [
                plugin_1 + " " + version_1,
                plugin_2 + " " + version_1,
            ],
        }


@pytest.mark.webui
def test_webui_replicaset_state(cluster: Cluster):
    cluster_cfg = """
    cluster:
        name: test
        tier:
            red:
                replication_factor: 2
    """
    cluster.set_config_file(yaml=cluster_cfg)

    i1 = cluster.add_instance(wait_online=True, tier="red")
    i2 = cluster.add_instance(wait_online=True, tier="red")
    i3 = cluster.add_instance(wait_online=True, tier="red")
    i4 = cluster.add_instance(wait_online=True, tier="red")

    # 1. Make i3 the leader via transfer
    # 2. Kill i3
    # 3. Wait for a new leader to be elected
    # 4. Check that replicaset status == Online
    leader = cluster.leader()
    leader.raft_transfer_leadership(i3.raft_id)
    i3.kill()
    cluster.wait_has_states(i3, "Offline", "Offline")

    # With check_quorum, advance raft clock to trigger immediate election.
    for i in [i1, i2, i4]:
        i.call("pico.raft_tick", 100)

    cluster.wait_leader_elected([i1, i2, i4])

    # we have to query i4 to avoid incosistency in cluster view
    # data from global tables (as instance state etc) could be
    # distributed in cluster with delay significant enough to
    # cause flaks in tests
    http_listen = i4.http_listen
    instance_version = i1.eval("return pico.PICODATA_VERSION")

    with urlopen(f"http://{http_listen}/") as response:
        assert response.headers.get("content-type") == "text/html"

    create_user(i4)
    auth_token = get_auth_token(i4)

    voter_ids = get_voter_raft_ids(i4)
    leader_raft_id = i4.raft_leader_id()
    i1_raft_id = i1.call(".proc_raft_info")["id"]
    i2_raft_id = i2.call(".proc_raft_info")["id"]
    i3_raft_id = i4.sql("SELECT raft_id FROM _pico_instance WHERE name = 'red_2_1'")[0][0]
    i3_uuid = i4.sql("SELECT uuid FROM _pico_instance WHERE name = 'red_2_1'")[0][0]
    i4_raft_id = i4.call(".proc_raft_info")["id"]

    instance_template = {
        "failureDomain": {},
        "currentState": "Online",
        "targetState": "Online",
        "version": instance_version,
    }
    instance_1 = {
        **instance_template,
        "uuid": i1.uuid(),
        "name": "red_1_1",
        "isLeader": True,
        "isVoter": i1_raft_id in voter_ids,
        "isRaftLeader": i1_raft_id == leader_raft_id,
        "binaryAddress": i1.iproto_listen,
        "pgAddress": i1.pg_listen,
        "httpAddress": i1.http_listen,
    }
    instance_2 = {
        **instance_template,
        "uuid": i2.uuid(),
        "name": "red_1_2",
        "isLeader": False,
        "isVoter": i2_raft_id in voter_ids,
        "isRaftLeader": i2_raft_id == leader_raft_id,
        "binaryAddress": i2.iproto_listen,
        "pgAddress": i2.pg_listen,
        "httpAddress": i2.http_listen,
    }
    instance_3 = {
        **instance_template,
        "uuid": i3_uuid,
        "name": "red_2_1",
        "isLeader": False,
        "isVoter": i3_raft_id in voter_ids,
        "isRaftLeader": i3_raft_id == leader_raft_id,
        "currentState": "Offline",
        "targetState": "Offline",
        "binaryAddress": i3.iproto_listen,
        "pgAddress": i3.pg_listen,
        # HTTP address is read from storage, so available even when instance is offline
        "httpAddress": i3.http_listen,
    }
    instance_4 = {
        **instance_template,
        "uuid": i4.uuid(),
        "name": "red_2_2",
        "isLeader": True,
        "isVoter": i4_raft_id in voter_ids,
        "isRaftLeader": i4_raft_id == leader_raft_id,
        "binaryAddress": i4.iproto_listen,
        "pgAddress": i4.pg_listen,
        "httpAddress": i4.http_listen,
    }

    replicaset_template = {
        "state": "Online",
        "replicasetState": "ready",
        "version": instance_version,
        "instanceCount": 2,
        "capacityUsage": 0.0,
    }
    r1 = {
        **replicaset_template,
        "state": "Online",
        "replicasetState": "ready",
        "uuid": i1.replicaset_uuid(),
        "name": "red_1",
        "instances": [instance_1, instance_2],
        "memory": {
            "usable": 67108864,
            "used": 0,
        },
    }
    r2 = {
        **replicaset_template,
        "state": "Online",
        "replicasetState": "ready",
        # use i4, as i3 is already dead
        "uuid": i4.replicaset_uuid(),
        "name": "red_2",
        "instances": [instance_3, instance_4],
        "memory": {
            "usable": 67108864,
            "used": 0,
        },
    }

    tier_red = {
        "replicasetCount": 2,
        "rf": 2,
        "bucketCount": 3000,
        "instanceCount": 4,
        "can_vote": True,
        "name": "red",
        "services": [],
        "replicasets": [r1, r2],
        "capacityUsage": 0.0,
        "memory": {
            # r1.memory.usable + r2.memory.usable
            "usable": 134217728,
            "used": 0,
        },
    }

    with get_url(f"http://{http_listen}/api/v1/tiers", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert sorted(json.load(response), key=lambda tier: tier["name"]) == [
            tier_red,
        ], "/api/v1/tier"

    with get_url(f"http://{http_listen}/api/v1/cluster", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert json.load(response) == {
            "capacityUsage": 0.0,
            "clusterName": cluster.name,
            "replicasetsCount": 2,
            "replicasetsState": {"ready": 2, "notReady": 0, "expelled": 0, "toBeExpelled": 0},
            "instancesCurrentStateOnline": 3,
            "instancesCurrentStateOffline": 1,
            "currentInstaceVersion": instance_version,
            "clusterVersion": instance_version,
            "leaderUuid": i4.raft_leader_uuid(),
            "memory": {"usable": 134217728, "used": 0},
            "plugins": [],
        }, "/api/v1/cluster"


def assert_replicaset_state_counts(
    body: dict[str, Any], *, ready: int, not_ready: int = 0, expelled: int = 0, to_be_expelled: int = 0
):
    state_counts = body["replicasetsState"]
    assert state_counts == {
        "ready": ready,
        "notReady": not_ready,
        "expelled": expelled,
        "toBeExpelled": to_be_expelled,
    }
    assert sum(state_counts.values()) == body["replicasetsCount"]


@pytest.mark.parametrize(
    "instance_count, ready, not_ready",
    [
        pytest.param(2, 1, 0, id="all-ready"),
        pytest.param(1, 0, 1, id="none-ready"),
        pytest.param(5, 2, 1, id="mixed"),
    ],
)
def test_cluster_replicaset_readiness_counts(cluster: Cluster, instance_count: int, ready: int, not_ready: int):
    for _ in range(instance_count):
        cluster.add_instance(init_replication_factor=2)
    instance = cluster.wait_governor_status("idle").leader
    auth_token = get_auth_token(instance)

    with get_url(f"http://{instance.http_listen}/api/v1/cluster", auth_token) as response:
        assert_replicaset_state_counts(json.load(response), ready=ready, not_ready=not_ready)


def test_cluster_counts_after_expel(cluster: Cluster):
    # instancesCurrentStateOffline must count only instances that are
    # genuinely Offline. Previously it was computed as instances -
    # instances_online, which also counted Expelled instances (they remain
    # visible in _pico_instance) as if they were offline.
    i1, _, i3 = cluster.deploy(instance_count=3, init_replication_factor=1)
    auth_token = get_auth_token(i1)
    cluster_url = f"http://{i1.http_listen}/api/v1/cluster"

    def get_cluster_info():
        with get_url(cluster_url, auth_token) as response:
            assert response.headers.get("content-type") == "application/json"
            return json.load(response)

    assert_replicaset_state_counts(get_cluster_info(), ready=3)

    # Keep the replicaset in to-be-expelled until the HTTP response is checked.
    i3.call("pico._inject_error", "TIMEOUT_IN_PROC_WAIT_BUCKET_COUNT", True)
    with pytest.raises(CommandFailed) as err:
        cluster.expel(i3, force=True, timeout=1)
    assert "Timeout: expel confirmation didn't arrive in time" in err.value.stderr

    def check_expel_started():
        assert i1.sql("SELECT state FROM _pico_replicaset WHERE name = ?", i3.replicaset_name) == [["to-be-expelled"]]

    Retriable().call(check_expel_started)
    assert_replicaset_state_counts(get_cluster_info(), ready=2, to_be_expelled=1)

    # i3 stays visible in _pico_instance with current_state == "Expelled",
    # while i1 and i2 remain online.
    i3.call("pico._inject_error", "TIMEOUT_IN_PROC_WAIT_BUCKET_COUNT", False)
    i1.wait_has_states("Expelled", "Expelled", target=i3)

    body = get_cluster_info()
    assert_replicaset_state_counts(body, ready=2, expelled=1)
    assert body["instancesCurrentStateOnline"] == 2
    assert body["instancesCurrentStateOffline"] == 0


@pytest.mark.webui
def test_webui_can_vote_flag(cluster: Cluster):
    cluster_cfg = """
    cluster:
        name: test
        tier:
            red:
                replication_factor: 1
            blue:
                replication_factor: 1
                can_vote: false
    """
    cluster.set_config_file(yaml=cluster_cfg)

    i1 = cluster.add_instance(wait_online=True, tier="red")
    i2 = cluster.add_instance(wait_online=True, tier="blue")

    http_listen = i1.http_listen
    instance_version = i1.eval("return pico.PICODATA_VERSION")

    with urlopen(f"http://{http_listen}/") as response:
        assert response.headers.get("content-type") == "text/html"

    create_user(i1)
    auth_token = get_auth_token(i1)

    instance_template = {
        "failureDomain": {},
        "isLeader": True,
        "currentState": "Online",
        "targetState": "Online",
        "version": instance_version,
    }
    instance_1 = {
        **instance_template,
        "uuid": i1.uuid(),
        "name": "red_1_1",
        # i1 is the only voter (red tier has can_vote=True, blue tier has can_vote=False)
        "isVoter": True,
        "isRaftLeader": True,
        "binaryAddress": i1.iproto_listen,
        "pgAddress": i1.pg_listen,
        "httpAddress": i1.http_listen,
    }
    instance_2 = {
        **instance_template,
        "uuid": i2.uuid(),
        "name": "blue_1_1",
        # i2 is a learner (blue tier has can_vote=False)
        "isVoter": False,
        "isRaftLeader": False,
        "binaryAddress": i2.iproto_listen,
        "pgAddress": i2.pg_listen,
        "httpAddress": i2.http_listen,
    }

    replicaset_template = {
        "state": "Online",
        "replicasetState": "ready",
        "version": instance_version,
        "instanceCount": 1,
        "capacityUsage": 0.0,
        "memory": {
            "usable": 67108864,
            "used": 0,
        },
        "uuid": i1.replicaset_uuid(),
        "name": "r1",
    }
    r1 = {
        **replicaset_template,
        "uuid": i1.replicaset_uuid(),
        "name": "red_1",
        "instances": [instance_1],
    }
    r2 = {
        **replicaset_template,
        "uuid": i2.replicaset_uuid(),
        "name": "blue_1",
        "instances": [instance_2],
    }

    tier_template = {
        "replicasetCount": 1,
        "rf": 1,
        "bucketCount": 3000,
        "instanceCount": 1,
        "capacityUsage": 0.0,
        "memory": {
            "usable": 67108864,
            "used": 0,
        },
    }

    tier_red = {
        **tier_template,
        "name": "red",
        "services": [],
        "replicasets": [r1],
        "can_vote": True,
    }
    tier_blue = {
        **tier_template,
        "can_vote": False,
        "name": "blue",
        "services": [],
        "replicasets": [r2],
    }

    with get_url(f"http://{http_listen}/api/v1/tiers", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert sorted(json.load(response), key=lambda tier: tier["name"]) == [
            tier_blue,
            tier_red,
        ]


def test_webui_replicaset_state_field(cluster: Cluster):
    """Test that replicasetState in /api/v1/tiers reflects the actual replicaset state
    from _pico_replicaset, not to be confused with the existing `state` field which
    represents the leader instance's state (kept for backward compatibility).
    """
    cluster_cfg = """
    cluster:
        name: test
        tier:
            red:
                replication_factor: 2
    """
    cluster.set_config_file(yaml=cluster_cfg)

    i1 = cluster.add_instance(wait_online=True, tier="red")

    http_listen = i1.http_listen
    create_user(i1)
    auth_token = get_auth_token(i1)

    # Only 1 of 2 required instances joined: replicaset should be "not-ready".
    with get_url(f"http://{http_listen}/api/v1/tiers", auth_token) as response:
        tiers = json.load(response)
        replicaset = tiers[0]["replicasets"][0]
        assert replicaset["replicasetState"] == "not-ready", (
            "replicasetState should be 'not-ready' when replicaset is not yet filled up to the replication factor"
        )

    cluster.add_instance(wait_online=True, tier="red")
    # Wait until governor sets the replicaset to ready state.
    cluster.wait_governor_status("idle")

    # Now replicaset has rf=2 instances, it should become "ready".
    with get_url(f"http://{http_listen}/api/v1/tiers", auth_token) as response:
        tiers = json.load(response)
        replicaset = tiers[0]["replicasets"][0]
        assert replicaset["replicasetState"] == "ready", (
            "replicasetState should be 'ready' once the replicaset is filled up to the replication factor"
        )


@pytest.mark.webui
def test_webui_https(cluster: Cluster):
    https_certs_path = Path(__file__).parent.parent / "https_certs"
    cluster_cfg = f"""
    cluster:
        name: test
        tier:
            red:
                replication_factor: 1
    instance:
        http:
            tls:
                enabled: true
                key_file: {https_certs_path / "key.pem"}
                cert_file: {https_certs_path / "cert.pem"}
                password_file: {https_certs_path / "password.txt"}
    """
    cluster.set_config_file(yaml=cluster_cfg)

    i1 = cluster.add_instance(wait_online=True, tier="red")

    https_listen = i1.http_listen

    # Create contxext to validate SSL over self-signed cert
    context = ssl.create_default_context()
    context.load_verify_locations(cafile=https_certs_path / "cert.pem")

    with urlopen(f"https://{https_listen}/", context=context) as response:
        assert response.headers.get("content-type") == "text/html"


def test_jwt_session_login_success(instance: Instance):
    response_data, status_code = authorize(instance, USERNAME, PASSWORD)

    assert status_code == 200
    assert "auth" in response_data
    assert "refresh" in response_data
    assert isinstance(response_data["auth"], str)
    assert isinstance(response_data["refresh"], str)
    assert len(response_data["auth"].split(".")) == 3
    assert len(response_data["refresh"].split(".")) == 3
    assert decode_jwt_claims(response_data["auth"])["privileges"] == ["login"]
    assert "privileges" not in decode_jwt_claims(response_data["refresh"])


def test_jwt_session_login_invalid_credentials(instance: Instance):
    response_data, status_code = authorize(instance, USERNAME, "wrongpass")

    assert status_code == 401
    assert response_data["error"] == "wrongCredentials"
    assert response_data["errorMessage"] == "invalid credentials"

    response_data, status_code = authorize(instance, "someuser", "wrongpass")

    assert status_code == 401
    assert response_data["error"] == "wrongCredentials"
    assert response_data["errorMessage"] == "invalid credentials"


@pytest.mark.parametrize("scheme", ["Bearer", "bearer", "BEARER", "bEaReR"])
def test_jwt_session_refresh_success(instance: Instance, scheme: str):
    http_listen = instance.http_listen

    response_data, _ = authorize(instance, USERNAME, PASSWORD)
    refresh_token = response_data["refresh"]

    request = Request(
        f"http://{http_listen}/api/v1/session",
        headers={"Authorization": f"{scheme} {refresh_token}"},
        method="GET",
    )
    with urlopen(request) as response:
        new_tokens = json.loads(response.read().decode())
        status_code = response.status

    assert status_code == 200

    assert "auth" in new_tokens
    assert "refresh" in new_tokens
    assert isinstance(new_tokens["auth"], str)
    assert isinstance(new_tokens["refresh"], str)
    assert len(new_tokens["auth"].split(".")) == 3
    assert len(new_tokens["refresh"].split(".")) == 3
    assert decode_jwt_claims(new_tokens["auth"])["privileges"] == ["login"]
    assert "privileges" not in decode_jwt_claims(new_tokens["refresh"])


def logout(instance: Instance, authorization: str):
    request = Request(
        f"http://{instance.http_listen}/api/v1/session",
        headers={"Authorization": authorization},
        method="DELETE",
    )
    with urlopen(request) as response:
        assert response.status == 204
        assert response.read() == b""


def assert_refresh_revoked(instance: Instance, token: str):
    with pytest.raises(HTTPError) as error:
        get_authorized(f"http://{instance.http_listen}/api/v1/session", token)
    assert error.value.code == 401
    assert json.load(error.value) == {"error": "authError", "errorMessage": "token has been revoked"}


def test_jwt_logout(instance: Instance):
    tokens, status = authorize(instance, USERNAME, PASSWORD)
    assert status == 200
    refresh = tokens["refresh"]

    # Logout is idempotent and retains the token through expiration leeway.
    for _ in range(2):
        logout(instance, f"Bearer {refresh}")
        assert instance.sql('SELECT jwt, retain_until FROM "_pico_revoked_jwt"') == [
            [refresh, decode_jwt_claims(refresh)["exp"] + 60]
        ]
        assert_refresh_revoked(instance, refresh)

    # Revoking the refresh token leaves already issued access tokens valid.
    with get_authorized(f"http://{instance.http_listen}/api/v1/tiers", tokens["auth"]) as response:
        assert response.status == 200


@pytest.mark.parametrize("kind", ["malformed", "expired", "no_login"])
def test_jwt_logout_invalid_token(instance: Instance, kind: str):
    secret = "logout-test-secret"
    instance.sql(f"ALTER SYSTEM SET jwt_secret = '{secret}'")
    tokens, _ = authorize(instance, USERNAME, PASSWORD)
    refresh = tokens["refresh"]
    if kind == "malformed":
        token = "not-a-jwt"
    elif kind == "expired":
        token = make_expired_token(refresh, secret)
    else:
        instance.sql(f'ALTER USER "{USERNAME}" WITH NOLOGIN')
        token = refresh
    logout(instance, f"Bearer {token}")
    if kind == "no_login":
        # A valid refresh token is revoked even after LOGIN was removed.
        assert instance.sql('SELECT jwt, retain_until FROM "_pico_revoked_jwt"') == [
            [refresh, decode_jwt_claims(refresh)["exp"] + 60]
        ]
        assert_refresh_revoked(instance, refresh)
        return
    assert instance.sql('SELECT * FROM "_pico_revoked_jwt"') == []
    with get_authorized(f"http://{instance.http_listen}/api/v1/session", refresh) as response:
        assert response.status == 200


@pytest.mark.parametrize(
    "kind", ["valid", "expired", "wrong_signature", "expired_wrong_signature", "no_exp", "invalid_exp", "auth_disabled"]
)
def test_jwt_logout_rejects_auth_token(instance: Instance, kind: str):
    secret = "logout-test-secret"
    instance.sql(f"ALTER SYSTEM SET jwt_secret = '{secret}'")
    tokens, _ = authorize(instance, USERNAME, PASSWORD)
    auth = tokens["auth"]
    if "expired" in kind:
        auth = make_expired_token(auth, secret)
    if "wrong_signature" in kind:
        auth = replace_jwt_claims(auth, "another-secret")
    if kind == "no_exp":
        auth = replace_jwt_claims(auth, secret, exp=None)
    if kind == "invalid_exp":
        auth = replace_jwt_claims(auth, secret, exp="invalid")
    if kind == "auth_disabled":
        set_jwt_enabled(instance, False)

    request = Request(
        f"http://{instance.http_listen}/api/v1/session",
        headers={"Authorization": f"Bearer {auth}"},
        method="DELETE",
    )
    with pytest.raises(HTTPError) as error:
        urlopen(request)
    assert error.value.code == 401
    assert json.load(error.value) == {"error": "authError", "errorMessage": "invalid token type"}
    assert instance.sql('SELECT * FROM "_pico_revoked_jwt"') == []
    with get_authorized(f"http://{instance.http_listen}/api/v1/session", tokens["refresh"]) as response:
        assert response.status == 200


@pytest.mark.parametrize("authorization", [None, "", "Basic abc", "Bearer", "Bearer "])
def test_jwt_logout_requires_bearer_header(instance: Instance, authorization: Optional[str]):
    headers = {} if authorization is None else {"Authorization": authorization}
    request = Request(f"http://{instance.http_listen}/api/v1/session", headers=headers, method="DELETE")
    with pytest.raises(HTTPError) as error:
        urlopen(request)
    assert error.value.code == 401
    assert json.load(error.value) == {"error": "authError", "errorMessage": "invalid authorization header"}


def test_jwt_logout_deleted_user(instance: Instance):
    tokens, _ = authorize(instance, USERNAME, PASSWORD)
    instance.sql(f'DROP USER "{USERNAME}"')
    logout(instance, f"Bearer {tokens['refresh']}")
    assert instance.sql('SELECT jwt FROM "_pico_revoked_jwt"') == [[tokens["refresh"]]]
    assert_refresh_revoked(instance, tokens["refresh"])


def test_jwt_logout_disabled_auth(instance: Instance):
    tokens, _ = authorize(instance, USERNAME, PASSWORD)
    set_jwt_enabled(instance, False)
    logout(instance, f"Bearer {tokens['refresh']}")
    logout(instance, "Bearer invalid")
    assert instance.sql('SELECT * FROM "_pico_revoked_jwt"') == []


def test_jwt_revocation_clusterwide_and_persistent(cluster: Cluster):
    i1, i2 = cluster.deploy(instance_count=2)
    tokens, _ = authorize(i1, USERNAME, PASSWORD)
    cluster.raft_wait_index(i1.raft_get_index())
    # Write on a follower, then immediately attempt refresh on the other node.
    follower = i2 if i1.raft_leader_id() == i1.raft_id else i1
    other = i1 if follower is i2 else i2
    logout(follower, f"Bearer {tokens['refresh']}")
    assert_refresh_revoked(other, tokens["refresh"])
    other.restart()
    other.wait_online()
    assert_refresh_revoked(other, tokens["refresh"])


def test_jwt_revocation_cleanup(instance: Instance):
    secret = "logout-test-secret"
    instance.sql(f"ALTER SYSTEM SET jwt_secret = '{secret}'")
    tokens, _ = authorize(instance, USERNAME, PASSWORD)
    # Still valid during the 60-second leeway, so logout must record this token.
    refresh = replace_jwt_claims(tokens["refresh"], secret, exp=int(time.time()) - 30)
    logout(instance, f"Bearer {refresh}")
    assert instance.sql('SELECT jwt, retain_until FROM "_pico_revoked_jwt"') == [
        [refresh, decode_jwt_claims(refresh)["exp"] + 60]
    ]
    assert_refresh_revoked(instance, refresh)

    # Move the retention deadline to the past to exercise the real background
    # worker without waiting for the token lifetime. Keep a future record too.
    logout(instance, f"Bearer {tokens['refresh']}")
    instance.sql('UPDATE "_pico_revoked_jwt" SET retain_until = 0 WHERE jwt = ?', refresh)

    def check_cleanup():
        assert instance.sql('SELECT jwt FROM "_pico_revoked_jwt"') == [[tokens["refresh"]]]

    Retriable().call(check_cleanup)


@pytest.mark.parametrize("scheme", ["Bearer", "bearer", "BEARER", "bEaReR"])
def test_jwt_accepts_auth_token_scheme_casing(instance: Instance, scheme: str):
    set_jwt_enabled(instance, True)
    token = get_auth_token(instance)
    request = Request(
        f"http://{instance.http_listen}/api/v1/tiers",
        headers={"Authorization": f"{scheme} {token}"},
        method="GET",
    )

    with urlopen(request) as response:
        assert response.status == 200


def test_jwt_rejects_missing_token(instance: Instance):
    set_jwt_enabled(instance, True)

    with pytest.raises(HTTPError) as error:
        get_unauthorized(f"http://{instance.http_listen}/api/v1/tiers")

    assert error.value.code == 401
    assert str(error.value.fp.read(), "utf-8") == '{"error":"authError","errorMessage":"invalid authorization header"}'


def test_jwt_rejects_token_with_invalid_signature(instance: Instance):
    set_jwt_enabled(instance, True)
    token = get_auth_token(instance)
    header, payload, signature = token.split(".")
    # The replacement must be a *canonical* base64url final character. In the last
    # char of a 43-char (unpadded, 32-byte HMAC-SHA256) signature only the top 4 bits
    # carry data, so a canonical encoder can only emit chars whose alphabet index is
    # a multiple of 4: A, E, I, M, Q, U, Y, c, g, k, o, s, w, 0, 4, 8.
    replacement = "E" if signature[-1] != "E" else "A"
    token = f"{header}.{payload}.{signature[:-1]}{replacement}"

    with pytest.raises(HTTPError) as error:
        get_authorized(f"http://{instance.http_listen}/api/v1/tiers", token)

    assert error.value.code == 401
    assert (
        str(error.value.fp.read(), "utf-8")
        == '{"error":"authError","errorMessage":"invalid jwt: signature has failed verification"}'
    )


def test_jwt_rejects_expired_token(instance: Instance):
    secret = "test-jwt-secret"
    instance.sql(f"ALTER SYSTEM SET jwt_secret = '{secret}'")
    token = make_expired_token(get_auth_token(instance), secret)

    with pytest.raises(HTTPError) as error:
        get_authorized(f"http://{instance.http_listen}/api/v1/tiers", token)

    assert error.value.code == 401
    assert (
        str(error.value.fp.read(), "utf-8")
        == '{"error":"sessionExpired","errorMessage":"invalid jwt: token has expired"}'
    )


def assert_token_lifetime(token: str, expected: int, issued_after: float, issued_before: float):
    exp = decode_jwt_claims(token)["exp"]
    # `exp` is truncated to whole seconds.
    assert int(issued_after) + expected <= exp <= int(issued_before) + expected + 1


def test_jwt_token_lifetimes(instance: Instance):
    set_jwt_enabled(instance, True)
    http_listen = instance.http_listen

    def login_and_refresh(auth_lifetime: int, refresh_lifetime: int):
        before = time.time()
        tokens, status = authorize(instance, USERNAME, PASSWORD)
        after = time.time()
        assert status == 200
        assert_token_lifetime(tokens["auth"], auth_lifetime, before, after)
        assert_token_lifetime(tokens["refresh"], refresh_lifetime, before, after)

        before = time.time()
        with get_authorized(f"http://{http_listen}/api/v1/session", tokens["refresh"]) as response:
            assert response.status == 200
            tokens = json.loads(response.read().decode())
        after = time.time()
        assert_token_lifetime(tokens["auth"], auth_lifetime, before, after)
        assert_token_lifetime(tokens["refresh"], refresh_lifetime, before, after)

    # Defaults: 30 minutes and 120 hours.
    login_and_refresh(30 * 60, 120 * 60 * 60)

    instance.sql("ALTER SYSTEM SET jwt_auth_token_lifetime = 120")
    instance.sql("ALTER SYSTEM SET jwt_refresh_token_lifetime = 600")
    login_and_refresh(120, 600)

    instance.sql("ALTER SYSTEM RESET jwt_refresh_token_lifetime")
    instance.sql("ALTER SYSTEM RESET jwt_auth_token_lifetime")
    login_and_refresh(30 * 60, 120 * 60 * 60)


def test_jwt_token_lifetimes_validation(instance: Instance):
    def read(key: str) -> int:
        [[value]] = instance.sql("SELECT value FROM _pico_db_config WHERE key = ?", key)
        return value

    for param in ["jwt_auth_token_lifetime", "jwt_refresh_token_lifetime"]:
        with pytest.raises(TarantoolError, match=f"invalid value for '{param}': expected unsigned"):
            instance.sql(f"ALTER SYSTEM SET {param} = -1")

    # The refresh token must outlive the auth token.
    with pytest.raises(
        TarantoolError,
        match="invalid value for 'jwt_auth_token_lifetime': "
        r"'jwt_refresh_token_lifetime' \(432000\) must be greater than 'jwt_auth_token_lifetime' \(432000\)",
    ):
        instance.sql("ALTER SYSTEM SET jwt_auth_token_lifetime = 432000")

    with pytest.raises(
        TarantoolError,
        match="invalid value for 'jwt_refresh_token_lifetime': "
        r"'jwt_refresh_token_lifetime' \(1000\) must be greater than 'jwt_auth_token_lifetime' \(1800\)",
    ):
        instance.sql("ALTER SYSTEM SET jwt_refresh_token_lifetime = 1000")

    assert read("jwt_auth_token_lifetime") == 1800
    assert read("jwt_refresh_token_lifetime") == 432000

    instance.sql("ALTER SYSTEM SET jwt_auth_token_lifetime = 60")
    instance.sql("ALTER SYSTEM SET jwt_refresh_token_lifetime = 61")
    assert read("jwt_auth_token_lifetime") == 60
    assert read("jwt_refresh_token_lifetime") == 61

    # Resetting one parameter to its default is validated as well.
    with pytest.raises(
        TarantoolError,
        match="invalid value for 'jwt_auth_token_lifetime': "
        r"'jwt_refresh_token_lifetime' \(61\) must be greater than 'jwt_auth_token_lifetime' \(1800\)",
    ):
        instance.sql("ALTER SYSTEM RESET jwt_auth_token_lifetime")

    instance.sql("ALTER SYSTEM RESET jwt_refresh_token_lifetime")
    instance.sql("ALTER SYSTEM RESET jwt_auth_token_lifetime")
    assert read("jwt_auth_token_lifetime") == 1800
    assert read("jwt_refresh_token_lifetime") == 432000

    # Defaults are consistent, so resetting everything always works.
    instance.sql("ALTER SYSTEM SET jwt_auth_token_lifetime = 10")
    instance.sql("ALTER SYSTEM SET jwt_refresh_token_lifetime = 20")
    instance.sql("ALTER SYSTEM RESET ALL")
    assert read("jwt_auth_token_lifetime") == 1800
    assert read("jwt_refresh_token_lifetime") == 432000


@pytest.mark.parametrize("auth_token", ["authorized", "unauthorized"], indirect=True)
def test_ui_config(instance: Instance, auth_token):
    http_listen = instance.http_listen

    with get_url(f"http://{http_listen}/api/v1/config", auth_token) as response:
        assert response.headers.get("content-type") == "application/json"
        assert response.status == 200
        assert json.loads(response.read().decode()) == {"isAuthEnabled": auth_token is not None}


def test_healthcheck_k8s_probes(cluster: Cluster):
    """
    Test K8s health check probes (startup, live, ready) lifecycle.
    They are designed to comply with k8s specs:
    https://kubernetes.io/docs/concepts/configuration/liveness-readiness-startup-probes/

    Test flow:
    1. Deploy 2 instances with RF=3 -> startup 503 (replicaset not ready)
    2. Reduce RF to 2 -> startup 200 (RF met)
    3. Verify live and ready return 200
    4. Put i1 Offline -> startup 200 (latched), ready 503
    """
    # Configure cluster with RF=3
    cluster.set_config_file(
        yaml=f"""
cluster:
    name: {cluster.name}
    tier:
        default:
            replication_factor: 3
"""
    )

    # Step 1: Deploy 2 instances - RF=3 so replicaset is not ready
    i1, i2 = cluster.deploy(instance_count=2, tier="default")
    http_listen = i1.http_listen
    base_url = f"http://{http_listen}/api/v1/health"

    # Startup probe should return 503 (replicaset not ready - only 2 of 3)
    try:
        with get_unauthorized(f"{base_url}/startup") as response:
            assert False, f"Expected 503, got {response.status}"
    except HTTPError as e:
        assert e.code == 503, f"Expected 503, got {e.code}"
        body = json.loads(e.read())
        assert body["status"] == "not_ready"
        assert "replicaset" in body["reason"].lower()

    # Step 2: Reduce RF to 2 to make replicaset ready
    i1.sql("UPDATE _pico_tier SET replication_factor = 2")

    # Wait for startup to return 200
    deadline = time.monotonic() + 10
    startup_ok = False
    while time.monotonic() < deadline:
        try:
            with get_unauthorized(f"{base_url}/startup") as response:
                if response.status == 200:
                    startup_ok = True
                    break
        except HTTPError:
            pass
        time.sleep(0.2)
    assert startup_ok, "Startup probe did not return 200 after RF was met"

    # Step 3: Check that live and ready also return 200
    with get_unauthorized(f"{base_url}/live") as response:
        assert response.status == 200, f"Expected live to return 200, got {response.status}"

    with get_unauthorized(f"{base_url}/ready") as response:
        assert response.status == 200, f"Expected ready to return 200, got {response.status}"

    # Step 4: Put i1 into offline state to test latching behavior
    i1.call("pico._inject_error", "SENTINEL_CONNECTION_POOL_CALL_FAILURE", True)

    assert i1.cluster_name is not None
    assert i1.cluster_uuid is not None
    leader = cluster.leader()
    leader.call(
        ".proc_update_instance_v2",
        [
            i1.name,
            i1.cluster_name,
            i1.cluster_uuid,
            None,  # current_state
            "Offline",  # target_state
            None,  # failure_domain
            False,  # dont_retry
            None,  # picodata_version
        ],
        "k8s_probes_test",
    )
    i1.wait_has_states("Offline", "Offline")

    with get_unauthorized(f"{base_url}/startup") as response:
        assert response.status == 200, "Startup should remain 200 after going offline (latched)"

    with get_unauthorized(f"{base_url}/live") as response:
        assert response.status == 200, "Live should return 200 even when offline"

    try:
        with get_unauthorized(f"{base_url}/ready") as response:
            assert False, f"Expected ready to return 503 when offline, got {response.status}"
    except HTTPError as e:
        assert e.code == 503, f"Expected 503, got {e.code}"
        body = json.loads(e.read())
        assert body["status"] == "not_ready"
        assert "offline" in body["reason"].lower()

    # Cleanup
    i1.call("pico._inject_error", "SENTINEL_CONNECTION_POOL_CALL_FAILURE", False)


def test_healthcheck_status_api(cluster: Cluster):
    """
    Test health check status API (/api/v1/health/status) lifecycle.

    This test validates:
    1. Healthy state with data accuracy (instance info, raft, buckets, cluster)
    2. Unhealthy state when instance is offline
    """
    i1, i2, i3 = cluster.deploy(instance_count=3)
    http_listen = i1.http_listen
    status_url = f"http://{http_listen}/api/v1/health/status"

    create_user(i1)
    auth_token = get_auth_token(i1)

    # Wait for startup and bucket distribution
    Retriable().call(lambda: get_authorized(f"http://{http_listen}/api/v1/health/startup", auth_token))
    cluster.wait_until_buckets_balanced()

    # Validate healthy status with data accuracy
    with get_authorized(status_url, auth_token) as response:
        assert response.status == 200, "Status endpoint should return 200"
        body = json.load(response)

    # Get actual instance info for comparison
    instance_info = i1.call(".proc_instance_info")
    raft_info = i1.call(".proc_raft_info")

    # Instance info
    assert body["name"] == i1.name
    assert body["uuid"] == instance_info["uuid"]
    assert body["raftId"] == instance_info["raft_id"]
    assert body["tier"] == instance_info["tier"]
    assert body["replicaset"] == instance_info["replicaset_name"]
    assert body["currentState"] == instance_info["current_state"]["variant"]
    assert body["targetState"] == instance_info["target_state"]["variant"]
    assert body["version"] == i1.picodata_version()

    # Raft status
    raft = body["raft"]
    assert raft["term"] == raft_info["term"]
    assert raft["leaderId"] == raft_info["leader_id"]
    assert raft["appliedIndex"] == raft_info["applied"]

    # Bucket status
    buckets = body["buckets"]
    tier_name = instance_info["tier"]
    expected_bucket_count = i1.sql(f"SELECT bucket_count FROM _pico_tier WHERE name = '{tier_name}'")[0][0]
    assert buckets["total"] == expected_bucket_count
    assert buckets["active"] > 0
    assert buckets["sending"] == 0
    assert buckets["garbage"] == 0

    # Cluster info
    cluster_info = body["cluster"]
    assert cluster_info["uuid"] == i1.cluster_uuid
    expected_version = i1.call("box.space._pico_property:get", "cluster_version")[1]
    assert cluster_info["version"] == expected_version

    # Timestamp and uptime
    assert body["timestamp"] > 0
    assert body["uptimeSeconds"] > 0

    # Healthy status
    assert body["status"] == "healthy", f"Expected healthy, got: {body['status']}"
    assert len(body.get("issues", [])) == 0, "Expected no issues for healthy status"

    # Every tier runs elections, so the master owns the synchro queue, and
    # that's healthy.
    limbo_owner = i1.eval("return box.info.synchro.queue.owner")
    assert limbo_owner == i1.eval("return box.info.id")
    assert body["limboOwner"] == limbo_owner, f"Expected limboOwner={limbo_owner}, got: {body['limboOwner']}"

    # Validate unhealthy status
    # inject SENTINEL_CONNECTION_POOL_CALL_FAILURE to disable instance auto-online
    i1.call("pico._inject_error", "SENTINEL_CONNECTION_POOL_CALL_FAILURE", True)

    assert i1.cluster_name is not None
    assert i1.cluster_uuid is not None
    leader = cluster.leader()
    leader.call(
        ".proc_update_instance_v2",
        [
            i1.name,
            i1.cluster_name,
            i1.cluster_uuid,
            None,
            "Offline",
            None,
            False,
            None,
        ],
        "status_api_test",
    )
    i1.wait_has_states("Offline", "Offline")

    with get_authorized(status_url, auth_token) as response:
        assert response.status == 200
        body = json.load(response)

    assert body["status"] == "broken", f"Expected broken, got: {body['status']}"
    assert body["targetStateReason"] == "status_api_test"
    issues = body.get("issues", [])
    assert any("offline" in r.lower() for r in issues), f"Expected offline issue: {issues}"

    # Cleanup
    i1.call("pico._inject_error", "SENTINEL_CONNECTION_POOL_CALL_FAILURE", False)


def test_kubernetes_probes_disabled(cluster: Cluster):
    """
    Test that kubernetes_probes: false disables K8s health probe endpoints.
    The endpoints should return 404 when disabled.
    """
    cluster.set_config_file(
        yaml=f"""
cluster:
    name: {cluster.name}
    tier:
        default:
            replication_factor: 1
instance:
    http:
        kubernetes_probes: false
"""
    )

    i1 = cluster.add_instance(wait_online=True, tier="default")
    http_listen = i1.http_listen
    base_url = f"http://{http_listen}/api/v1/health"

    # K8s probes should return 404 when disabled
    for endpoint in ["live", "ready", "startup"]:
        try:
            with get_unauthorized(f"{base_url}/{endpoint}") as response:
                assert False, f"Expected 404 for {endpoint}, got {response.status}"
        except HTTPError as e:
            assert e.code == 404, f"Expected 404 for {endpoint}, got {e.code}"


@pytest.mark.parametrize("auth_token", ["authorized", "unauthorized"], indirect=True)
def test_instance_detail_api(instance: Instance, auth_token: Optional[str]):
    """
    Test GET /api/v1/instance/:uuid returns full instance info.

    Verifies fields from _pico_instance, instance config, and box.info.replication.
    """
    http_listen = instance.http_listen

    instance_info = instance.call(".proc_instance_info")
    uuid = instance_info["uuid"]

    url = f"http://{http_listen}/api/v1/instance/{uuid}"
    with get_url(url, auth_token) as response:
        assert response.status == 200
        assert "application/json" in response.headers["Content-Type"]
        body = json.load(response)

    # Fields from _pico_instance
    assert body["uuid"] == instance_info["uuid"]
    assert body["name"] == instance_info["name"]
    assert body["raftId"] == instance_info["raft_id"]
    assert body["replicasetName"] == instance_info["replicaset_name"]
    assert body["replicasetUuid"] == instance_info["replicaset_uuid"]
    assert body["currentState"] == instance_info["current_state"]["variant"]
    assert body["targetState"] == instance_info["target_state"]["variant"]
    assert body["tier"] == instance_info["tier"]
    assert body["picodataVersion"] == instance_info["picodata_version"]
    assert "plugin" not in body

    # Config fields must be non-empty strings
    assert body["instanceDir"]
    assert body["backupDir"]
    assert body["adminSocket"]
    assert body["shareDir"]

    # Log section
    log = body["log"]
    assert "level" in log
    assert "format" in log

    # Memtx section
    memtx = body["memtx"]
    assert "memory" in memtx
    assert "systemMemory" in memtx
    assert "maxTupleSize" in memtx

    # Vinyl section
    vinyl = body["vinyl"]
    assert "memory" in vinyl
    assert "cache" in vinyl
    assert "bloomFpr" in vinyl

    # Replication must be a JSON object or array
    assert isinstance(body["replication"], dict)


def test_instance_detail_api_not_found(instance: Instance):
    """
    Test GET /api/v1/instance/:uuid returns 404 for an unknown UUID.
    """
    http_listen = instance.http_listen
    set_jwt_enabled(instance, False)

    fake_uuid = "00000000-0000-0000-0000-000000000000"
    url = f"http://{http_listen}/api/v1/instance/{fake_uuid}"

    try:
        with get_unauthorized(url) as response:
            assert False, f"Expected 404 but got {response.status}"
    except HTTPError as e:
        assert e.code == 404
        body = json.loads(e.read().decode())
        assert body["error"] == "notFound"


def test_instance_detail_api_rpc(cluster: Cluster):
    """
    Test GET /api/v1/instance/:uuid fetches data from a remote instance via RPC.

    Queries i2's instance detail from i1's HTTP server.
    """
    i1, i2 = cluster.deploy(instance_count=2)
    http_listen = i1.http_listen

    set_jwt_enabled(i1, False)

    i2_info = i2.call(".proc_instance_info")
    i2_uuid = i2_info["uuid"]

    url = f"http://{http_listen}/api/v1/instance/{i2_uuid}"
    with get_unauthorized(url) as response:
        assert response.status == 200
        body = json.load(response)

    # Fields from _pico_instance for i2
    assert body["uuid"] == i2_uuid
    assert body["name"] == i2_info["name"]
    assert body["raftId"] == i2_info["raft_id"]
    assert body["replicasetName"] == i2_info["replicaset_name"]

    # Config fields from i2
    assert body["instanceDir"]
    assert body["backupDir"]
    assert body["adminSocket"]

    # Replication info from i2's box.info
    assert isinstance(body["replication"], dict)


def test_plugin_listener_addresses_api(cluster: Cluster):
    listen = f"{cluster.base_host}:{cluster.port_distributor.get()}"
    listen_only = f"{cluster.base_host}:{cluster.port_distributor.get()}"
    advertise = "plugin.example.com:9777"
    services = {
        "listenerservice": {"listener": {"enabled": True, "listen": listen, "advertise": advertise}},
        "listenonlyservice": {"listener": {"listen": listen_only}},
        "disabledservice": {"listener": {"enabled": False, "advertise": "plugin.example.com:9778"}},
    }
    leader = cluster.add_instance()
    set_jwt_enabled(leader, False)
    cluster.set_config_file(
        config={
            "cluster": {"name": cluster.name, "tier": {"default": {}}},
            "instance": {"plugin": {"test_plugin": {"service": services}}},
        },
    )
    second = cluster.add_instance()

    with get_unauthorized(f"http://{leader.http_listen}/api/v1/tiers") as response:
        [tier] = json.load(response)

    def instance_by_uuid(tier, uuid):
        return next(
            instance
            for replicaset in tier["replicasets"]
            for instance in replicaset["instances"]
            if instance["uuid"] == uuid
        )

    leader_info = instance_by_uuid(tier, leader.uuid())
    second_info = instance_by_uuid(tier, second.uuid())
    assert "pluginAddresses" not in leader_info
    assert second_info["pluginAddresses"] == {
        "test_plugin.listenerservice": advertise,
        "test_plugin.listenonlyservice": listen_only,
    }


def test_instance_detail_api_plugin_config(cluster: Cluster, tmp_path: Path):
    listen = f"{cluster.base_host}:{cluster.port_distributor.get()}"
    listen_only = f"{cluster.base_host}:{cluster.port_distributor.get()}"
    advertise = "plugin.example.com:9777"
    tls = {
        "enabled": False,
        "cert_file": str(tmp_path / "server.crt"),
        "key_file": str(tmp_path / "server.key"),
        "ca_file": str(tmp_path / "ca.crt"),
        "password_file": str(tmp_path / "key-password"),
    }
    services: dict[str, dict[str, dict[str, object]]] = {
        "listenerservice": {"listener": {"enabled": True, "listen": listen, "advertise": advertise}},
        "listenonlyservice": {"listener": {"listen": listen_only}},
        "disabledservice": {"listener": {"enabled": False, "tls": tls}},
    }
    instance_config = {"plugin": {"test_plugin": {"service": services}}}
    leader = cluster.add_instance()
    set_jwt_enabled(leader, False)
    cluster.set_config_file(
        config={
            "cluster": {"name": cluster.name, "tier": {"default": {}}},
            "instance": instance_config,
        },
    )
    second = cluster.add_instance()
    second_uuid = second.uuid()

    expected_services = {
        **services,
        "listenonlyservice": {"listener": {"enabled": None, "listen": listen_only}},
    }
    for source in (second, leader):
        with get_unauthorized(f"http://{source.http_listen}/api/v1/instance/{second_uuid}") as response:
            assert json.load(response)["plugin"] == {"test_plugin": {"service": expected_services}}

    with get_unauthorized(f"http://{second.http_listen}/api/v1/instance/{leader.uuid()}") as response:
        assert "plugin" not in json.load(response)
