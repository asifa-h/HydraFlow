"""Publish immutable v1 contracts and verify compatibility through Apicurio v3."""
import argparse
import copy
import hashlib
import json
from pathlib import Path
from urllib.error import HTTPError
from urllib.request import Request, urlopen
from zipfile import ZipFile

from jsonschema import Draft202012Validator

BASE = "http://registry:8080/apis/registry/v3/groups/hydraflow/artifacts"
API = "http://api:8000/api/v1"
ARTIFACTS = {"environment": "environment-v1.json", "upstream-document": "upstream-document-v1.json"}


def request(url, payload=None, *, allow_missing=False):
    body = None if payload is None else json.dumps(payload).encode()
    req = Request(url, data=body, headers={"Content-Type": "application/json"})
    try:
        with urlopen(req, timeout=15) as response:
            content = response.read()
            return json.loads(content) if content else None
    except HTTPError as error:
        if allow_missing and error.code == 404:
            return None
        raise


def version_body(version, schema):
    return {"version": version, "content": {"content": json.dumps(schema), "contentType": "application/json"}}


def ensure_contract(artifact, schema):
    version = schema["properties"]["schema_version"]["const"]
    root = f"{BASE}/{artifact}"
    content_url = f"{root}/versions/{version}/content"
    if request(root, allow_missing=True) is None:
        try:
            request(BASE, {"artifactId": artifact, "artifactType": "JSON",
                           "firstVersion": version_body(version, schema)})
        except HTTPError as error:
            if error.code != 409:
                raise
    if request(content_url) != schema:
        raise ValueError(f"{artifact} {version} differs from the immutable registry version")
    rule_url = root + "/rules/COMPATIBILITY"
    if request(rule_url, allow_missing=True) is None:
        try:
            request(root + "/rules", {"ruleType": "COMPATIBILITY", "config": "BACKWARD_TRANSITIVE"})
        except HTTPError as error:
            if error.code != 409:
                raise
    if request(rule_url)["config"] != "BACKWARD_TRANSITIVE":
        raise ValueError(f"Unexpected compatibility policy for {artifact}")
    return root


def verify_evolution(root, schema):
    before = request(root + "/versions")["count"]
    dry_run = root + "/versions?dryRun=true"
    compatible = copy.deepcopy(schema)
    compatible["required"].remove("event_id")
    request(dry_run, version_body("compatible-probe", compatible))
    incompatible = copy.deepcopy(schema)
    incompatible["properties"]["event_id"] = {"type": "integer"}
    try:
        request(dry_run, version_body("incompatible-probe", incompatible))
    except HTTPError as error:
        detail = error.read().decode()
        if error.code not in (400, 409, 422) or "COMPATIBILITY" not in detail.upper():
            raise RuntimeError(f"Unexpected dry-run response {error.code}: {detail[:450]}") from error
    else:
        raise ValueError("Registry accepted an incompatible event_id type")
    if request(root + "/versions")["count"] != before:
        raise ValueError("Registry dry run changed version history")
    return before


def validate_samples(artifact, schema):
    if artifact == "environment":
        items = request(API + "/observations?limit=500")["items"]
    else:
        items = request(API + "/official-alerts?active_only=false&limit=100")
    if not items:
        raise ValueError(f"No published {artifact} samples available")
    validator = Draft202012Validator(schema)
    for item in items:
        validator.validate(item["payload"])
    return len(items)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--samples", action="store_true", help="Also validate records returned by the live API")
    args = parser.parse_args()
    history = json.loads(Path("/history.json").read_bytes())
    for artifact, filename in ARTIFACTS.items():
        schema = json.loads((Path("/contracts") / filename).read_bytes())
        Draft202012Validator.check_schema(schema)
        digest = hashlib.sha256(json.dumps(schema, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
        version = schema["properties"]["schema_version"]["const"]
        if history[artifact].get(version) != digest:
            raise ValueError(f"Unrecognized contract content for {artifact} {version}")
        if artifact == "environment":
            with ZipFile("/flink-build/hydraflow-stream.jar") as jar:
                if json.loads(jar.read(filename)) != schema:
                    raise ValueError("Rebuild Flink to match the measurement contract")
        try:
            root = ensure_contract(artifact, schema)
            count = verify_evolution(root, schema)
        except HTTPError as error:
            raise RuntimeError(f"{artifact} HTTP {error.code}: {error.read().decode()[:600]}") from error
        result = {"artifact": artifact, "version": version, "versions": count, "sha256": digest,
                  "compatible": "accepted", "breaking": "rejected"}
        if args.samples:
            result["validated_samples"] = validate_samples(artifact, schema)
        print(json.dumps(result))


if __name__ == "__main__":
    main()
