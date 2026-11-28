"""#189: the census of every retained ``source``/``target`` (family, action) pair.

Each pair a producer on this tree emits through a legacy endpoint is DISCOVERED
here, never listed by hand, and must carry exactly one disposition in the tracked
table ``tests/fixtures/process_ir/endpoint_action_dispositions.json``:

* ``registered-with-evidence`` — admitted by ``CONNECTOR_CALL_CAPABILITIES_V1`` in
  that role, citing the evidence the row rests on;
* ``retired-with-rationale`` — a formerly admitted bypass the compiler now
  refuses, with the reason;
* ``compatibility-only`` — a producer outside the production surface;
* ``listener-entry`` — a Web Services Server Listen start in frozen XML: the
  #158 listener entry, which is not an endpoint.

Discovery never goes through admission: a recipe is run through its own
registered executor and component preparer, not the compiler, so an unsupported
pair a producer starts emitting cannot vanish from the census by being refused.

Producers enumerated:

* every executable descriptor of the PRODUCTION recipe registry, over its
  example and over every member of the REST method vocabulary at each input
  field typed with it (by annotation identity), plus the fan-out's cache-staged
  legs;
* the direct-unit import draft (``api_to_api_sync``), over the same vocabulary;
* every endpoint in ``examples/authoring``, ``examples/m8``, ``examples/m11``;
* the connector shapes of every ACTIVE SURVIVOR golden's frozen XML.

Every module of ``src/boomi_mcp`` that constructs an endpoint node is named in
the table's ``constructor_modules``, so a new production constructor fails here
until it is given a census route or a disposition.
"""

from __future__ import annotations

import ast
import copy
import json
import re
import sys
import typing
from collections import Counter
from pathlib import Path
from types import MappingProxyType, SimpleNamespace

import pydantic
import pytest

_HERE = Path(__file__).resolve().parent
_ROOT = _HERE.parent
_src = str(_ROOT / "src")
if _src not in sys.path:
    sys.path.insert(0, _src)
sys.path.insert(0, str(_HERE))

from boomi_mcp.authoring.workflow import _connector_metadata_from_components  # noqa: E402
from boomi_mcp.compiler.process_ir.connector_capabilities import (  # noqa: E402
    canonicalize_connector_metadata,
    endpoint_roles_for,
    lookup_capability,
)
from boomi_mcp.recipes import component_material  # noqa: E402
from boomi_mcp.recipes.engine import _validate_input  # noqa: E402
from boomi_mcp.recipes.registry import production_registry  # noqa: E402

_TABLE_PATH = _HERE / "fixtures" / "process_ir" / "endpoint_action_dispositions.json"
_GOLDENS = _HERE / "fixtures" / "wave_gate" / "goldens.jsonl"
_EXAMPLE_DIRS = ("examples/authoring", "examples/m8", "examples/m11")
_DISPOSITIONS = ("registered-with-evidence", "retired-with-rationale", "compatibility-only",
                 "listener-entry")
_METHODS = component_material._RestMethodV2
_ROLES = ("source", "target")

# ---------------------------------------------------------------------------
# Discovery
# ---------------------------------------------------------------------------


def _canonical_pair(family, action):
    canonical_family, canonical_action = canonicalize_connector_metadata(family or "", action or "")
    # Casefolded for the key only: the capability table looks actions up casefolded,
    # and the frozen SOAP survivors spell EXECUTE both ways.
    return canonical_family, canonical_action.casefold()


def _endpoints(node, site="root"):
    """(site, role, operation_ref) for every endpoint node under ``node``."""
    found = []
    if isinstance(node, dict):
        if node.get("kind") in _ROLES:
            found.append((site, node["kind"], node["operation_ref"]))
        for key, value in node.items():
            child_site = {"legs": "branch_leg", "true_arm": "decision_true_arm",
                          "false_arm": "decision_false_arm"}.get(key, site)
            found.extend(_endpoints(value, child_site))
    elif isinstance(node, list):
        for value in node:
            found.extend(_endpoints(value, site))
    return found


def _branch_leg_handoffs(node):
    """(handoff, operation_ref) for every branch-leg target, read off the EMITTED body.

    A leg is ``document_cache`` only when it opens with a ``cache_get`` of a cache
    that a sibling leg's terminal ``cache_put`` writes; any other target leg is
    ``document_stream``. Read from the ProcessIR itself, never from the input
    that asked for the staging, so a body that drops the cache write or read is
    observed as a stream leg.
    """
    found = []
    if isinstance(node, dict):
        if node.get("kind") == "branch":
            legs = node.get("legs") or ()
            written = {leg["terminal"].get("cache_ref") for leg in legs
                       if (leg.get("terminal") or {}).get("kind") == "cache_put"}
            for leg in legs:
                terminal = leg.get("terminal") or {}
                if terminal.get("kind") != "target":
                    continue
                staged = any(step.get("kind") == "cache_get"
                             and step.get("cache_ref") in written
                             for step in leg.get("steps") or ())
                found.append(("document_cache" if staged else "document_stream",
                              terminal["operation_ref"]))
        for value in node.values():
            found.extend(_branch_leg_handoffs(value))
    elif isinstance(node, list):
        for value in node:
            found.extend(_branch_leg_handoffs(value))
    return found


def _staged_assignment(raw):
    """The (handoff, method) pairs the generator asked for, one per target leg."""
    modes = {link["to_part"]: link["handoff"]["mode"]
             for link in raw.get("links") or () if link.get("handoff")}
    return sorted((modes[target["part_key"]], target["method"].casefold())
                  for target in raw["targets"])


def _method_paths(model, prefix=()):
    """Every input-field path typed with the REST method vocabulary (by identity)."""
    paths = []
    for name, field in model.model_fields.items():
        annotation = field.annotation
        if annotation is _METHODS:
            paths.append(prefix + (name,))
            continue
        for arm in typing.get_args(annotation) or (annotation,):
            for inner in typing.get_args(arm) or (arm,):
                if isinstance(inner, type) and issubclass(inner, pydantic.BaseModel):
                    paths.extend(_method_paths(inner, prefix + (name,)))
    return paths


def _set_path(raw, path, value):
    """Set ``value`` at ``path`` in ``raw``, fanning out over every list element."""
    head, rest = path[0], path[1:]
    target = raw.get(head)
    if target is None:
        if rest:
            return
        raw[head] = value
        return
    items = target if isinstance(target, list) else [target]
    for item in items:
        if rest:
            _set_path(item, rest, value)
        else:
            raw[head] = value


def _fanout_cache_staged(raw, rotation):
    """The fan-out example with its first target staged through a document cache.

    Each leg gets its own method, rotated through the vocabulary by ``rotation``,
    so across the rotations every method lands on the cache-staged leg AND on the
    stream leg, and within one rotation the legs differ — a regression confined
    to one handoff route or one leg changes what that leg is observed to carry.
    """
    parts = [target["part_key"] for target in raw.get("targets") or ()]
    if not parts or "transform" not in raw:
        return None
    methods = typing.get_args(_METHODS)
    shape = raw["transform"]["part_key"]
    staged = copy.deepcopy(raw)
    for index, target in enumerate(staged["targets"]):
        target["method"] = methods[(rotation + index) % len(methods)]
    staged["links"] = [{"from_part": raw["source"]["part_key"], "to_part": shape}] + [
        {"from_part": shape, "to_part": part,
         "handoff": {"mode": "document_cache" if index == 0 else "document_stream"}}
        for index, part in enumerate(parts)
    ]
    return staged


def _recipe_scenarios(descriptor, model):
    for example in descriptor.examples:
        yield "example:" + example.example_id, example.raw_input, example.component_material
        for path in _method_paths(model):
            for method in typing.get_args(_METHODS):
                raw = copy.deepcopy(example.raw_input)
                _set_path(raw, path, method)
                yield "method:{0}={1}".format("/".join(path), method), raw, example.component_material
        for rotation in range(len(typing.get_args(_METHODS))):
            staged = _fanout_cache_staged(example.raw_input, rotation)
            if staged is None:
                break
            yield ("cache_staged:{0}:{1}".format(example.example_id, rotation), staged,
                   example.component_material)


def _observe_recipes(registry=None):
    registry = registry or production_registry()
    observations, scenarios, staged = [], Counter(), []
    for descriptor in registry.descriptors():
        if descriptor.entry_kind != "executable_recipe":
            continue
        producer = "recipe:{0}@{1}".format(descriptor.recipe_id, descriptor.recipe_version)
        model = registry.input_model_for(descriptor)
        preparation = registry.component_preparation_for(descriptor)
        for scenario, raw, material in _recipe_scenarios(descriptor, model):
            validated = _validate_input(descriptor, registry, raw)
            components = ()
            if preparation is not None:
                material_model, preparer = preparation
                prepared = preparer(validated, material_model.model_validate(dict(material)),
                                    base_catalog=MappingProxyType({}))
                components = prepared.supporting_components
            metadata = _connector_metadata_from_components(components)
            scenarios[producer] += 1
            for contribution in registry.executor_for(descriptor)(validated):
                if contribution.contribution_kind != "process_unit":
                    continue
                body = contribution.unit.process_ir.model_dump(mode="json", exclude_none=True)
                for site, role, ref in _endpoints(body["body"]):
                    family, action = metadata.get(ref[len("$ref:"):], (None, None))
                    assert family and action, (producer, scenario, ref)
                    observations.append((producer, site, role) + _canonical_pair(family, action))
                if scenario.startswith("cache_staged:"):
                    # Kept apart from the census key, which carries no scenario
                    # or leg identity: per staged scenario, what the generator
                    # asked for beside what the emitted body actually carries.
                    emitted = sorted(
                        (handoff, _canonical_pair(*metadata[ref[len("$ref:"):]])[1])
                        for handoff, ref in _branch_leg_handoffs(body["body"]))
                    staged.append((producer, scenario, _staged_assignment(raw), emitted))
    return observations, scenarios, staged


def _observe_import_drafts():
    from test_integration_import import _rest_to_rest_artifact, act

    observations = []
    for method in typing.get_args(_METHODS):
        artifact = _rest_to_rest_artifact()
        artifact["target"]["method"] = method
        result = act("generic_integration_description", artifact)
        draft = result.get("authoring_request_draft")
        assert draft, (method, result.get("gaps"))
        components = [SimpleNamespace(key=c["key"], config=c.get("config") or {})
                      for c in draft["intent"]["components"]]
        metadata = _connector_metadata_from_components(components)
        for unit in draft["intent"]["units"]:
            for site, role, ref in _endpoints(unit["process_ir"]["body"]):
                family, action = metadata[ref[len("$ref:"):]]
                observations.append(("import:api_to_api_sync", site, role)
                                    + _canonical_pair(family, action))
    return observations


def _component_lists(node):
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "components" and isinstance(value, list):
                yield value
            else:
                yield from _component_lists(value)
    elif isinstance(node, list):
        for value in node:
            yield from _component_lists(value)


def _observe_examples():
    observations = []
    for directory in _EXAMPLE_DIRS:
        for path in sorted((_ROOT / directory).rglob("*.json")):
            document = json.loads(path.read_text(encoding="utf-8"))
            endpoints = _endpoints(document)
            if not endpoints:
                continue
            components = [SimpleNamespace(key=c["key"], config=c.get("config") or {})
                          for listed in _component_lists(document) for c in listed
                          if isinstance(c, dict) and "key" in c]
            metadata = _connector_metadata_from_components(components)
            producer = "example:" + str(path.relative_to(_ROOT))
            for site, role, ref in endpoints:
                assert ref[len("$ref:"):] in metadata, (producer, ref)
                family, action = metadata[ref[len("$ref:"):]]
                observations.append((producer, site, role) + _canonical_pair(family, action))
    return observations


_CONNECTOR_SHAPE = re.compile(r"<shape\b[^>]*\bshapetype=\"(?P<shape>[a-z]+)\"[^>]*>.*?</shape>", re.S)
_ACTION = re.compile(r"<connectoraction\b(?P<attrs>[^>]*)>")


def _survivor_rows():
    rows = [json.loads(line) for line in _GOLDENS.read_text(encoding="utf-8").splitlines() if line.strip()]
    return [row for row in rows if row.get("kind") == "golden" and row.get("state") == "active"
            and row.get("disposition") == "survivor"]


def _observe_survivor_goldens():
    observations, by_golden = [], {}
    for row in _survivor_rows():
        xml = (_ROOT / row["expected_file"]).read_text(encoding="utf-8")
        pairs = set()
        for shape in _CONNECTOR_SHAPE.finditer(xml):
            for action in _ACTION.finditer(shape.group(0)):
                attrs = dict(re.findall(r'(\w+)="([^"]*)"', action.group("attrs")))
                site = "listener_start" if shape.group("shape") == "start" else "connectoraction"
                pair = _canonical_pair(attrs["connectorType"], attrs["actionType"])
                pairs.add(pair)
                observations.append(("golden:active_survivors", site, "xml") + pair)
        by_golden[row["id"]] = pairs
    return observations, by_golden


def _table():
    return json.loads(_TABLE_PATH.read_text(encoding="utf-8"))


def _key(row):
    return (row["producer"], row["site"], row["role"], row["family"], row["action"].casefold())


def _compare(observed, rows):
    """(missing, stale, duplicate) between observed keys and table rows."""
    keys = Counter(_key(row) for row in rows)
    duplicate = sorted(key for key, count in keys.items() if count > 1)
    missing = sorted(set(observed) - set(keys))
    stale = sorted(set(keys) - set(observed))
    return missing, stale, duplicate


@pytest.fixture(scope="module")
def observed():
    recipes, scenarios, staged = _observe_recipes()
    goldens, by_golden = _observe_survivor_goldens()
    return SimpleNamespace(
        recipes=recipes, scenarios=scenarios, staged=staged,
        goldens=goldens, by_golden=by_golden,
        drafts=_observe_import_drafts(), examples=_observe_examples(),
    )


def _discovered(observed):
    return set(observed.recipes + observed.drafts + observed.examples + observed.goldens)


def _discovered_rows(rows):
    return [row for row in rows if not row["producer"].startswith("retired:")]


# ---------------------------------------------------------------------------
# The census
# ---------------------------------------------------------------------------


def test_the_table_is_well_formed():
    table = _table()
    assert table["version"] == 1
    for row in table["rows"]:
        assert row["disposition"] in _DISPOSITIONS, row
        reference = row.get("evidence") if row["disposition"] == "registered-with-evidence" \
            else row.get("rationale")
        assert reference, row
    for module, entry in table["constructor_modules"].items():
        assert (_ROOT / module).is_file(), module
        assert entry["route"] in ("recipe_registry", "import_draft", "compatibility-only"), entry
        assert entry.get("rationale"), entry


def test_every_discovered_endpoint_pair_has_exactly_one_disposition(observed):
    missing, stale, duplicate = _compare(_discovered(observed), _discovered_rows(_table()["rows"]))
    assert not missing, "undispositioned endpoint pairs: {0}".format(missing)
    assert not stale, "table rows no producer emits any more: {0}".format(stale)
    assert not duplicate, duplicate


def test_every_executable_descriptor_has_a_runnable_scenario(observed):
    executable = {
        "recipe:{0}@{1}".format(d.recipe_id, d.recipe_version)
        for d in production_registry().descriptors() if d.entry_kind == "executable_recipe"
    }
    assert executable == set(observed.scenarios), (executable, observed.scenarios)
    emitting = {producer for producer, *_rest in observed.recipes}
    endpoint_free = set(_table()["endpoint_free_producers"])
    assert executable - emitting == endpoint_free, (executable - emitting, endpoint_free)


def test_rest_targets_expand_over_the_full_method_vocabulary(observed):
    vocabulary = {method.casefold() for method in typing.get_args(_METHODS)}
    expanded = {}
    for producer, _site, role, family, action in observed.recipes + observed.drafts:
        if role == "target" and family == canonicalize_connector_metadata("rest", "GET")[0]:
            expanded.setdefault(producer, set()).add(action)
    assert expanded, "no REST target was observed at all"
    for producer, actions in expanded.items():
        assert actions == vocabulary, (producer, actions)


def test_every_cache_staged_scenario_emits_the_handoffs_it_asked_for(observed):
    """The census key drops scenario and leg identity, so it cannot see a staged leg.

    This node does, per staged scenario: the emitted body's (handoff, method)
    pairs — the handoff read from the body's own cache_put/cache_get, not from
    the scenario's name — equal the pairs the generator assigned. Expectations
    come from each example's own assignment, so any example shape and any
    number of targets is graded against itself.
    """
    assert observed.staged, "no cache-staged scenario was generated at all"
    for producer, scenario, asked, emitted in observed.staged:
        assert emitted == asked, (producer, scenario, asked, emitted)
    vocabulary = {method.casefold() for method in typing.get_args(_METHODS)}
    cached = {}
    for producer, scenario, asked, _emitted in observed.staged:
        example = scenario.split(":")[1]
        cached.setdefault((producer, example), set()).update(
            method for handoff, method in asked if handoff == "document_cache")
    for key, methods in cached.items():
        assert methods == vocabulary, (key, methods)


def test_the_handoff_reader_sees_a_dropped_cache_write_or_read():
    """Non-vacuity: a staged body that loses its cache_put or its cache_get reads as stream."""
    staged = {"kind": "branch", "legs": [
        {"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:c"}},
        {"steps": [{"kind": "cache_get", "cache_ref": "$ref:c"}],
         "terminal": {"kind": "target", "operation_ref": "$ref:a"}},
        {"steps": [], "terminal": {"kind": "target", "operation_ref": "$ref:b"}},
    ]}
    assert sorted(_branch_leg_handoffs(staged)) == [
        ("document_cache", "$ref:a"), ("document_stream", "$ref:b")]
    no_write = copy.deepcopy(staged)
    no_write["legs"][0]["terminal"] = {"kind": "stop"}
    no_read = copy.deepcopy(staged)
    no_read["legs"][1]["steps"] = []
    for damaged in (no_write, no_read):
        assert ("document_cache", "$ref:a") not in _branch_leg_handoffs(damaged)


def test_registered_rows_are_admitted_in_their_role_and_retired_rows_are_refused():
    for row in _table()["rows"]:
        if row["role"] not in _ROLES:
            continue
        capability = lookup_capability(row["family"], row["action"])
        admitted = capability is not None and row["role"] in endpoint_roles_for(
            capability.accepts_input, capability.produces_output)
        if row["disposition"] == "registered-with-evidence":
            assert admitted, row
        elif row["disposition"] == "retired-with-rationale":
            assert not admitted, row


def test_survivor_golden_pairs_are_registered_or_a_listener_start(observed):
    rows = {_key(row): row for row in _table()["rows"]}
    for key in set(observed.goldens):
        row = rows[key]
        _producer, site, _role, family, action = key
        if site == "listener_start":
            assert row["disposition"] == "listener-entry", row
        else:
            assert lookup_capability(family, action) is not None, row
            assert row["disposition"] == "registered-with-evidence", row
    put = [golden for golden, pairs in observed.by_golden.items()
           if any(action == "put" for _family, action in pairs)]
    delete = [golden for golden, pairs in observed.by_golden.items()
              if any(action == "delete" for _family, action in pairs)]
    assert put == ["golden-000002"] and delete == [], (put, delete)


def _role_constant(node):
    return isinstance(node, ast.Constant) and node.value in _ROLES


def _builds_dynamic_endpoint(tree):
    """A ``{"kind": <param>}`` dict in a function the same module calls with a role.

    The node's role is a parameter (``sync_pipeline._binding_slots(binding, base,
    kind)``), so no literal role appears at the dict. The construction is
    recognized from the two facts that make it an endpoint: the dict's ``kind``
    is the function's own parameter, and some call of that function in the
    module passes ``"source"``/``"target"`` in that parameter's position or by
    its name.
    """
    functions = {}
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        params = [arg.arg for arg in node.args.posonlyargs + node.args.args
                  + node.args.kwonlyargs]
        kinds = {
            value.id
            for inner in ast.walk(node) if isinstance(inner, ast.Dict)
            for key, value in zip(inner.keys, inner.values)
            if isinstance(key, ast.Constant) and key.value == "kind"
            and isinstance(value, ast.Name) and value.id in params
        }
        if kinds:
            functions[node.name] = (params, kinds)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
        if name not in functions:
            continue
        params, kinds = functions[name]
        for kind in kinds:
            position = params.index(kind)
            if position < len(node.args) and _role_constant(node.args[position]):
                return True
            if any(keyword.arg == kind and _role_constant(keyword.value)
                   for keyword in node.keywords):
                return True
    return False


def _constructor_modules(base=None, relative_to=None):
    base = base or (_ROOT / "src" / "boomi_mcp")
    relative_to = relative_to or _ROOT
    found = set()
    for path in sorted(base.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        if _builds_dynamic_endpoint(tree):
            found.add(str(path.relative_to(relative_to)))
        for node in ast.walk(tree):
            if isinstance(node, ast.Dict):
                for key, value in zip(node.keys, node.values):
                    if (isinstance(key, ast.Constant) and key.value == "kind"
                            and isinstance(value, ast.Constant) and value.value in _ROLES):
                        found.add(str(path.relative_to(relative_to)))
            elif isinstance(node, ast.Call):
                name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
                if name in ("SourceEndpointV1", "TargetEndpointV1"):
                    found.add(str(path.relative_to(relative_to)))
                if name == "dict" and any(
                        keyword.arg == "kind" and isinstance(keyword.value, ast.Constant)
                        and keyword.value.value in _ROLES for keyword in node.keywords):
                    found.add(str(path.relative_to(relative_to)))
    return found


def test_every_endpoint_constructor_module_has_a_census_route():
    assert _constructor_modules() == set(_table()["constructor_modules"])


def test_unregistered_recipe_roots_stay_out_of_production_registration():
    from boomi_mcp.recipes.builtins import fanout, sync

    registry = production_registry()
    executors = {registry.executor_for(d) for d in registry.descriptors()
                 if d.entry_kind == "executable_recipe"}
    for module, name in (("sync", "_root"), ("fanout", "_root")):
        root = getattr({"sync": sync, "fanout": fanout}[module], name)
        assert root not in executors, (module, name)


# ---------------------------------------------------------------------------
# The census guard itself (non-vacuity)
# ---------------------------------------------------------------------------


def test_the_guard_fails_on_an_undispositioned_producer(observed):
    rows = _discovered_rows(_table()["rows"])
    added = set(_discovered(observed)) | {("recipe:boomi.archetype.new_recipe@1.0.0", "root",
                                           "target", "database", "send")}
    missing, _stale, _duplicate = _compare(added, rows)
    assert missing == [("recipe:boomi.archetype.new_recipe@1.0.0", "root", "target", "database", "send")]


def test_the_guard_fails_on_a_new_method_or_pair(observed):
    rows = _discovered_rows(_table()["rows"])
    producer = "recipe:boomi.archetype.database_to_api_sync@1.0.0"
    family = canonicalize_connector_metadata("rest", "GET")[0]
    added = set(_discovered(observed)) | {(producer, "root", "target", family, "options")}
    missing, _stale, _duplicate = _compare(added, rows)
    assert missing == [(producer, "root", "target", family, "options")]


def test_the_guard_fails_on_a_new_example_terminal_and_on_a_vanished_one(observed):
    rows = _discovered_rows(_table()["rows"])
    new = ("example:examples/m8/new.integration.json", "branch_leg", "target", "database", "send")
    missing, _stale, _duplicate = _compare(set(_discovered(observed)) | {new}, rows)
    assert missing == [new]
    gone = next(key for key in _discovered(observed) if key[0].startswith("example:"))
    _missing, stale, _duplicate = _compare(set(_discovered(observed)) - {gone}, rows)
    assert gone in stale


def test_the_constructor_scan_sees_every_constructor_form(tmp_path):
    """Non-vacuity of the scan: each constructor form in a new module is found."""
    forms = {
        "literal.py": 'NODE = {"kind": "target", "operation_ref": "$ref:x"}\n',
        "call.py": 'NODE = dict(kind="source", operation_ref="$ref:x")\n',
        "model.py": 'NODE = SourceEndpointV1(connection_ref="a", operation_ref="b")\n',
        "other.py": 'NODE = {"kind": "message", "text": "hi"}\n',
        "dynamic.py": ('def slot(binding, kind):\n'
                       '    return {"kind": kind, "operation_ref": binding}\n'
                       'NODE = slot("$ref:x", "target")\n'),
        "dynamic_keyword.py": ('def slot(binding, kind=None):\n'
                               '    return {"kind": kind}\n'
                               'NODE = slot("$ref:x", kind="source")\n'),
        "dynamic_other.py": ('def slot(binding, kind):\n'
                             '    return {"kind": kind}\n'
                             'NODE = slot("$ref:x", "message")\n'),
    }
    for name, text in forms.items():
        (tmp_path / name).write_text(text, encoding="utf-8")
    assert _constructor_modules(tmp_path, tmp_path) == {
        "literal.py", "call.py", "model.py", "dynamic.py", "dynamic_keyword.py"}
