import json
import time
from pathlib import Path

from common import nifi


GROUP_NAME = "BigDataNiFi Lab5"
VERSION = "1.28.0"


def wait_state(path, key, expected, timeout=120):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        entity = nifi(path)
        if entity["component"].get(key) == expected:
            return entity
        time.sleep(1)
    raise TimeoutError(f"NiFi {path} did not reach {expected}: {entity['component'].get('validationErrors')}")


def setup_nifi():
    root = nifi("/flow/process-groups/root")["processGroupFlow"]["id"]
    groups = nifi(f"/process-groups/{root}/process-groups")["processGroups"]
    group = next((item for item in groups if item["component"]["name"] == GROUP_NAME), None)
    if group is None:
        group = nifi(f"/process-groups/{root}/process-groups", "POST", {
            "revision": {"version": 0},
            "component": {"name": GROUP_NAME, "position": {"x": 100, "y": 100}},
        })
    group_id = group["id"]
    schema = Path("/flow/schema.avsc").read_text(encoding="utf-8")

    def service(name, kind, artifact, properties):
        items = nifi(f"/flow/process-groups/{group_id}/controller-services")["controllerServices"]
        entity = next((item for item in items if item["component"]["name"] == name), None)
        if entity is None:
            entity = nifi(f"/process-groups/{group_id}/controller-services", "POST", {
                "revision": {"version": 0},
                "component": {"name": name, "type": kind,
                              "bundle": {"group": "org.apache.nifi", "artifact": artifact, "version": VERSION}},
            })
        service_id = entity["id"]
        if entity["component"]["state"] != "ENABLED":
            entity = nifi(f"/controller-services/{service_id}")
            entity = nifi(f"/controller-services/{service_id}", "PUT", {
                "revision": entity["revision"], "component": {"id": service_id, "properties": properties},
            })
            if entity["component"].get("validationErrors"):
                raise RuntimeError(f"{name}: {entity['component']['validationErrors']}")
            nifi(f"/controller-services/{service_id}/run-status", "PUT", {
                "revision": entity["revision"], "state": "ENABLED", "disconnectedNodeAcknowledged": False,
            })
            wait_state(f"/controller-services/{service_id}", "state", "ENABLED")
        return service_id

    reader = service("Sale JSON reader", "org.apache.nifi.json.JsonTreeReader",
                     "nifi-record-serialization-services-nar", {
                         "schema-access-strategy": "schema-text-property", "schema-text": schema,
                     })
    writer = service("Sale JSON writer", "org.apache.nifi.json.JsonRecordSetWriter",
                     "nifi-record-serialization-services-nar", {"Schema Write Strategy": "no-schema"})
    pool = service("PostgreSQL lab_db", "org.apache.nifi.dbcp.DBCPConnectionPool", "nifi-dbcp-service-nar", {
        "Database Connection URL": "jdbc:postgresql://postgres:5432/lab_db",
        "Database Driver Class Name": "org.postgresql.Driver",
        "database-driver-locations": "/opt/nifi/nifi-current/drivers/postgresql.jar",
        "Database User": "postgres", "Password": "postgres", "Validation-query": "SELECT 1",
    })

    def processor(name, kind, artifact, position, properties, terminated=()):
        items = nifi(f"/process-groups/{group_id}/processors")["processors"]
        entity = next((item for item in items if item["component"]["name"] == name), None)
        if entity is None:
            entity = nifi(f"/process-groups/{group_id}/processors", "POST", {
                "revision": {"version": 0}, "component": {
                    "name": name, "type": kind, "position": {"x": position[0], "y": position[1]},
                    "bundle": {"group": "org.apache.nifi", "artifact": artifact, "version": VERSION},
                },
            })
        processor_id = entity["id"]
        if entity["component"]["state"] != "RUNNING":
            nifi(f"/processors/{processor_id}", "PUT", {
                "revision": entity["revision"], "component": {"id": processor_id, "config": {
                    "properties": properties, "schedulingPeriod": "1 sec", "concurrentlySchedulableTaskCount": 1,
                    "autoTerminatedRelationships": list(terminated),
                }},
            })
        return processor_id

    consume = processor("Kafka sales JSON", "org.apache.nifi.processors.kafka.pubsub.ConsumeKafkaRecord_2_6",
                        "nifi-kafka-2-6-nar", (100, 100), {
                            "bootstrap.servers": "kafka:9092", "topic": "sales", "group.id": "nifi-sales-lab5",
                            "auto.offset.reset": "earliest", "record-reader": reader, "record-writer": writer,
                            "security.protocol": "PLAINTEXT", "max.poll.records": "500",
                        })
    database = processor("PostgreSQL raw sales UPSERT", "org.apache.nifi.processors.standard.PutDatabaseRecord",
                         "nifi-standard-nar", (650, 100), {
                             "put-db-record-record-reader": reader, "put-db-record-dcbp-service": pool,
                             "db-type": "PostgreSQL", "put-db-record-statement-type": "UPSERT",
                             "put-db-record-schema-name": "public", "put-db-record-table-name": "raw_sales",
                             "put-db-record-update-keys": "event_id", "put-db-record-unmatched-field-behavior": "Fail on Unmatched Fields",
                         }, ("success",))
    failures = processor("Save failed records", "org.apache.nifi.processors.standard.PutFile",
                         "nifi-standard-nar", (650, 450), {
                             "Directory": "/opt/nifi/nifi-current/failures", "Create Missing Directories": "true",
                             "Conflict Resolution Strategy": "replace",
                         }, ("success",))

    def connection(source, target, relationships):
        items = nifi(f"/process-groups/{group_id}/connections")["connections"]
        if any(item["component"]["source"]["id"] == source
               and item["component"]["destination"]["id"] == target
               and set(item["component"]["selectedRelationships"]) == set(relationships) for item in items):
            return
        nifi(f"/process-groups/{group_id}/connections", "POST", {
            "revision": {"version": 0}, "component": {
                "source": {"id": source, "groupId": group_id, "type": "PROCESSOR"},
                "destination": {"id": target, "groupId": group_id, "type": "PROCESSOR"},
                "selectedRelationships": relationships, "backPressureObjectThreshold": 1000,
                "backPressureDataSizeThreshold": "10 MB",
            },
        })

    connection(consume, database, ["success"])
    connection(consume, failures, ["parse.failure"])
    connection(database, failures, ["failure"])
    connection(database, database, ["retry"])
    connection(failures, failures, ["failure"])
    for processor_id in (database, failures, consume):
        entity = nifi(f"/processors/{processor_id}")
        if entity["component"]["state"] != "RUNNING":
            errors = entity["component"].get("validationErrors", [])
            if errors:
                raise RuntimeError(f"{entity['component']['name']}: {errors}")
            nifi(f"/processors/{processor_id}/run-status", "PUT", {
                "revision": entity["revision"], "state": "RUNNING", "disconnectedNodeAcknowledged": False,
            })
            wait_state(f"/processors/{processor_id}", "state", "RUNNING")
    flow = nifi(f"/process-groups/{group_id}/download?includeReferencedServices=true", raw=True)
    Path("/flow/flow.json").write_bytes(flow)
    print(f"NIFI OK: Kafka -> PutDatabaseRecord UPSERT; group {group_id}; exported /flow/flow.json", flush=True)


def flow_status():
    root = nifi("/flow/process-groups/root")["processGroupFlow"]["id"]
    groups = nifi(f"/process-groups/{root}/process-groups")["processGroups"]
    group = next(item for item in groups if item["component"]["name"] == GROUP_NAME)
    return nifi(f"/flow/process-groups/{group['id']}")["processGroupFlow"]["flow"]
