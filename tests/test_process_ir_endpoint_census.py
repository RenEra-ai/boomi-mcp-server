"""#189: the census of every retained operation-bearing (family, action) pair.

Each pair a producer on this tree emits through a ProcessIR node that carries an
``operation_ref`` is DISCOVERED here, never listed by hand, and must carry
exactly one disposition in the tracked table
``tests/fixtures/process_ir/endpoint_action_dispositions.json``:

* ``registered-with-evidence`` — admitted by ``CONNECTOR_CALL_CAPABILITIES_V1``
  in that role, citing the evidence the row rests on;
* ``retired-with-rationale`` — a formerly admitted bypass the compiler now
  refuses, with the reason, and a compile of that exact pair that is refused;
* ``compatibility-only`` — a producer outside the production surface;
* ``listener-entry`` — a Web Services Server Listen entry: the #158 listener
  entry, which is not an endpoint.

The node kinds walked are DERIVED from the ProcessIR model union: every node
model reachable from ``ProcessIRV1`` that declares ``operation_ref``. The row's
role is the node's kind, its site the structural container it sits in.

Discovery never goes through admission: a recipe is run through its registered
component preparer and the engine's own executor path
(``engine._execute_deterministically``, which re-validates every contribution),
never through the compiler, so an unsupported pair a producer starts emitting
cannot vanish from the census by being refused. The observations are recorded
first; then, as separate checks, the compiler is run over EVERY observed process
unit, every retained recipe case is run once more through the authoring
surface's normal normalization (``authoring.workflow._normalize_intent``, which
reaches ``_normalize_recipe_intent`` and its composition, governance and
compile), and every recipe and import scenario is graded by target POSITION —
handoff, method and destination — against what its input asked for.

Producers enumerated:

* every executable descriptor of the PRODUCTION recipe registry, over its
  examples and the frozen #157 governance cases pinned to it, over every member
  of the REST method vocabulary at each input field typed with it (by annotation
  identity), and over a cache-staged leg at every target position of the
  fan-out;
* every import preset (``_PRESET_RECIPES`` and ``_DIRECT_UNIT_PRESETS``), one
  artifact each, over the method vocabulary where its target is REST;
* every endpoint in ``examples/authoring``, ``examples/m8``, ``examples/m11``;
* the legacy ``flow_sequence`` compatibility adapter over its compat cases;
* the legacy ``sync_pipeline`` compatibility adapter over the sync-pipeline
  emitter parity cases, each lowered by ``SyncPipelineBuilder.lower_config``;
* the connector shapes of every ACTIVE SURVIVOR golden's frozen XML.

Every function of ``src/boomi_mcp`` that constructs an operation-bearing node is
named in the table's ``constructor_sites`` (``module::function``), so a new
constructor fails here until it is given a census route or a disposition.
"""

from __future__ import annotations

import ast
import copy
import dataclasses
import importlib
import inspect
import json
import pkgutil
import re
import sys
import typing
from collections import Counter
from pathlib import Path
from types import MappingProxyType, SimpleNamespace
from unittest import mock

import pydantic
import pytest

_HERE = Path(__file__).resolve().parent
_ROOT = _HERE.parent
_src = str(_ROOT / "src")
if _src not in sys.path:
    sys.path.insert(0, _src)
sys.path.insert(0, str(_HERE))

from boomi_mcp.authoring.workflow import (  # noqa: E402
    AuthoringWorkflowError,
    _connector_metadata_from_components,
    _normalize_intent,
)
from boomi_mcp.categories import integration_import as _import  # noqa: E402
from boomi_mcp.compiler.process_ir import ComponentSymbolV1, SymbolTableV1  # noqa: E402
from boomi_mcp.compiler.process_ir.connector_capabilities import (  # noqa: E402
    DATABASE_FAMILY,
    REST_FAMILY,
    canonicalize_connector_metadata,
    endpoint_roles_for,
    lookup_capability,
)
from boomi_mcp.compiler.process_ir.contracts import LISTENER_CONNECTOR_TYPES  # noqa: E402
from boomi_mcp.compiler.process_ir.diagnostics import ProcessIRCompileError  # noqa: E402
from boomi_mcp.compiler.process_ir.legacy_adapters.flow_sequence import (  # noqa: E402
    adapt_flow_sequence,
)
from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_model_v1  # noqa: E402
from boomi_mcp.errors import PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED  # noqa: E402
from boomi_mcp.models.authoring_workflow import parse_authoring_request_v1  # noqa: E402
from boomi_mcp.models.integration_models import IntegrationComponentSpec  # noqa: E402
from boomi_mcp.models.process_ir import (  # noqa: E402
    ProcessIRV1,
    ProcessIRValidationError,
    parse_process_ir_v1,
)
from boomi_mcp.recipes import component_material  # noqa: E402
from boomi_mcp.recipes import engine as _engine  # noqa: E402
from boomi_mcp.recipes.contracts import RecipeInputBase  # noqa: E402
from boomi_mcp.recipes.engine import _execute_deterministically, _validate_input  # noqa: E402
from boomi_mcp.recipes.errors import RecipeError  # noqa: E402
from boomi_mcp.recipes.materialization import build_symbol_table  # noqa: E402
from boomi_mcp.recipes.registry import build_test_registry, production_registry  # noqa: E402

_TABLE_PATH = _HERE / "fixtures" / "process_ir" / "endpoint_action_dispositions.json"
_GOLDENS = _HERE / "fixtures" / "wave_gate" / "goldens.jsonl"
_EXAMPLE_DIRS = ("examples/authoring", "examples/m8", "examples/m11")
_DISPOSITIONS = ("registered-with-evidence", "retired-with-rationale", "compatibility-only",
                 "listener-entry")
_ROUTES = ("recipe_registry", "import_draft", "compatibility-only", "contract-oracle")
_METHODS = component_material._RestMethodV2
_STREAM, _CACHE = "document_stream", "document_cache"
_UNRESOLVED = "<unresolved>"
_COMPAT_PRODUCER = "compat:flow_sequence"
_SYNC_PIPELINE_PRODUCER = "compat:sync_pipeline"
_SYNC_PIPELINE_CASES = _HERE / "fixtures" / "process_ir" / "sync_pipeline_emitter_parity_cases.json"

# ---------------------------------------------------------------------------
# The operation-bearing node kinds, derived from the model union
# ---------------------------------------------------------------------------


def _models_in(annotation):
    if isinstance(annotation, type) and issubclass(annotation, pydantic.BaseModel):
        return [annotation]
    return [model for arg in typing.get_args(annotation) for model in _models_in(arg)]


def _node_models(root=ProcessIRV1):
    """Every model reachable from ``root`` through its field annotations."""
    seen, stack = set(), [root]
    while stack:
        model = stack.pop()
        if model in seen:
            continue
        seen.add(model)
        for field in model.model_fields.values():
            stack.extend(_models_in(field.annotation))
    return seen


def _operation_node_models(root=ProcessIRV1):
    return {model for model in _node_models(root)
            if "operation_ref" in model.model_fields and "kind" in model.model_fields}


_OPERATION_MODELS = _operation_node_models()
_OPERATION_KINDS = tuple(sorted(
    typing.get_args(model.model_fields["kind"].annotation)[0] for model in _OPERATION_MODELS))
_ENDPOINT_ROLES = ("source", "target")

# ---------------------------------------------------------------------------
# Reading an emitted body
# ---------------------------------------------------------------------------

#: The site names the census keys carried before connector_call/listener joined
#: it; any other compound container is named after its own field.
_SITE_NAMES = {"legs": "branch_leg", "true_arm": "decision_true_arm",
               "false_arm": "decision_false_arm"}
_LINEAR_FIELDS = ("body", "steps", "terminal")


def _canonical_pair(family, action):
    canonical_family, canonical_action = canonicalize_connector_metadata(family or "", action or "")
    # Casefolded for the key only: the capability table looks actions up casefolded,
    # and the frozen SOAP survivors spell EXECUTE both ways.
    return canonical_family, canonical_action.casefold()


def _resolved(metadata, ref):
    family, action = metadata.get(ref[len("$ref:"):], (None, None))
    if not family or not action:
        return _UNRESOLVED, ref
    return _canonical_pair(family, action)


def _endpoints(node, site="root"):
    """(site, kind, operation_ref) for every operation-bearing node under ``node``."""
    found = []
    if isinstance(node, dict):
        if node.get("kind") in _OPERATION_KINDS and "operation_ref" in node:
            found.append((site, node["kind"], node["operation_ref"]))
        for key, value in node.items():
            if isinstance(value, (dict, list)):
                child = site if key in _LINEAR_FIELDS else _SITE_NAMES.get(key, key)
                found.extend(_endpoints(value, child))
    elif isinstance(node, list):
        for value in node:
            found.extend(_endpoints(value, site))
    return found


def _operation_positions(node, handoff=_STREAM):
    """(kind, handoff, operation_ref, connection_ref) per operation-bearing node, in
    execution order.

    Branch legs run sequentially in leg order (PROCESS_IR_SEMANTIC_VALIDATION_V1
    §6), so a leg is ``document_cache`` only when it opens with a ``cache_get`` of
    a cache that an EARLIER leg's ``cache_put`` wrote; anything else is
    ``document_stream``. Read from the emitted ProcessIR itself, never from the
    input that asked for the staging, so a body that drops the cache write or
    read, or places the write after its reader, is observed as a stream leg.
    """
    found = []
    if isinstance(node, dict):
        if node.get("kind") in _OPERATION_KINDS and "operation_ref" in node:
            found.append((node["kind"], handoff, node["operation_ref"], node.get("connection_ref")))
        if node.get("kind") == "branch":
            written = set()
            for leg in node.get("legs") or ():
                staged = any(step.get("kind") == "cache_get" and step.get("cache_ref") in written
                             for step in leg.get("steps") or ())
                found.extend(_operation_positions(leg, _CACHE if staged else _STREAM))
                written.update(item.get("cache_ref")
                               for item in list(leg.get("steps") or ()) + [leg.get("terminal") or {}]
                               if item.get("kind") == "cache_put")
            return found
        for value in node.values():
            found.extend(_operation_positions(value, handoff))
    elif isinstance(node, list):
        for value in node:
            found.extend(_operation_positions(value, handoff))
    return found


def _branch_leg_handoffs(node):
    """(handoff, operation_ref) per target node, in execution order."""
    return [(handoff, ref) for kind, handoff, ref, _conn in _operation_positions(node)
            if kind == "target"]


def _ref_key(ref):
    return ref[len("$ref:"):] if isinstance(ref, str) and ref.startswith("$ref:") else ""


def _destination(configs, operation_ref, connection_ref):
    """What a position's node actually CALLS, read from the components its refs name.

    ``(field, value)`` pairs, every value a string so positions stay sortable:
    the refs themselves, the resolved operation's configured ``path``, the
    resolved connection's ``base_url``, and whether the operation is wired to
    the very connection the node names (``connection_ref_key``). A
    ``connector_call`` names no connection: it calls through its operation's
    own, which is then the connection resolved.
    """
    operation = configs.get(_ref_key(operation_ref)) or {}
    bound = operation.get("connection_ref_key")
    if connection_ref is None and bound:
        connection_ref = "$ref:" + bound
    connection = configs.get(_ref_key(connection_ref)) or {}
    return (("base_url", str(connection.get("base_url") or "")),
            ("connection_ref", connection_ref or ""),
            ("operation_ref", operation_ref or ""),
            ("path", str(operation.get("path") or "")),
            ("wired", "" if bound is None else "yes" if bound == _ref_key(connection_ref) else "no"))


def _emitted_positions(body, metadata, configs=None):
    """(handoff, action, destination) per position: every operation node but the
    listener entry.

    The listener entry is graded by its own census row; every other
    operation-bearing node — a source, a target, or a connector_call standing in
    for either (a dead-letter guard emits both ends as calls) — fills a position.
    ``configs`` (component key -> config) resolves each position's destination.
    """
    configs = configs or {}
    return [(handoff, _resolved(metadata, ref)[1], _destination(configs, ref, conn))
            for kind, handoff, ref, conn in _operation_positions(body["body"]) if kind != "listener"]


def _input_targets(raw):
    if raw.get("targets") is not None:
        return list(raw["targets"])
    return [raw["target"]] if raw.get("target") else []


def _material_targets(material):
    """``part_key`` -> target material, and the single unkeyed target, if any."""
    material = material or {}
    keyed = {entry.get("part_key"): entry for entry in material.get("targets") or ()
             if isinstance(entry, dict)}
    single = material.get("target") if isinstance(material.get("target"), dict) else None
    return keyed, single


def _asked_destination(target, material_target):
    """The destination identity the INPUT and its component material fix for one target.

    Never derived from the recipe's key derivation, which the executor and the
    preparer share: the REST operation's ``path`` and the created connection's
    ``base_url`` come from the material entry for that target (the material
    entry whose ``part_key`` is the target's), and a reused connection is the
    input's own ``connection_key``. Every target must also be wired to the
    connection its node names.
    """
    material_target = material_target or {}
    connection = material_target.get("connection") or {}
    operation = material_target.get("operation") or {}
    asked = [("wired", "yes")]
    if target.get("connection_key"):
        asked.append(("connection_ref", "$ref:" + target["connection_key"]))
    elif connection.get("base_url"):
        asked.append(("base_url", connection["base_url"]))
    if operation.get("path"):
        asked.append(("path", operation["path"]))
    return tuple(sorted(asked))


def _artifact_destination(artifact):
    """The destination identity an import ARTIFACT fixes for its one target.

    Read from the caller's artifact itself, never from the draft or invocation
    the importer generated from it (L3C-189-r11-2): a REST target's own
    ``base_url`` and ``path``, and wiring to the connection its node names. A
    target of another protocol fixes no route, only the wiring.
    """
    target = artifact.get("target") or {}
    asked = [("wired", "yes")]
    if target.get("protocol") == "rest":
        for field in ("base_url", "path"):
            if isinstance(target.get(field), str) and target[field].strip():
                asked.append((field, target[field].strip()))
    return tuple(sorted(asked))


def _asked_positions(raw, method_typed=True, material=None):
    """The (handoff, method, destination) the input asked for, per position, in order.

    Identity is POSITION, which the input fixes and no key derivation can
    rename: the executor and the preparer share the derived operation keys, so a
    key the two agree on swapping would follow a method to the wrong leg unseen,
    while a position cannot. A source opens position 0; each target follows in
    input order, its handoff the mode of the link into it (a missing handoff is
    ``document_stream``) and its method graded only where the input field is
    typed with the method vocabulary (``None`` otherwise: a database write names
    no method).

    A target position also carries the DESTINATION its input and material fix
    (:func:`_asked_destination`); a source position carries ``None``. A method
    alone cannot tell two legs of one verb apart, so a leg that calls an earlier
    leg's destination would otherwise go unseen.
    """
    modes = {link["to_part"]: (link.get("handoff") or {}).get("mode", _STREAM)
             for link in raw.get("links") or ()}
    keyed, single = _material_targets(material)
    asked = [(_STREAM, None, None)] if raw.get("source") else []
    for target in _input_targets(raw):
        method = target.get("method") if method_typed else None
        material_target = keyed.get(target.get("part_key")) if keyed else single
        asked.append((modes.get(target.get("part_key"), _STREAM),
                      method.casefold() if isinstance(method, str) else None,
                      _asked_destination(target, material_target)))
    return asked


def _position_mismatch(asked, emitted):
    """Whether the emitted positions disagree with what the input asked for.

    Position by position: the handoff, the method where the input types one,
    and every destination field the input fixes; and across the target
    positions, no two may call the same operation.
    """
    if asked is None:
        return False
    if len(asked) != len(emitted):
        return True
    targets = []
    for (asked_handoff, asked_method, asked_destination), (handoff, action, destination) in zip(
            asked, emitted):
        if asked_handoff != handoff or (asked_method is not None and asked_method != action):
            return True
        if asked_destination is not None:
            if not set(asked_destination) <= set(destination):
                return True
            targets.append(dict(destination)["operation_ref"])
    return len(set(targets)) != len(targets)


def _disagreements(graded):
    """Every graded unit whose emitted positions or compile disagree with its input.

    The ONE comparison the census applies to every scenario, so a witness that
    feeds a mutation through it exercises exactly the invariant the census
    enforces. ``asked is None`` (a fixed example document) grades the compile only.
    """
    return [(producer, scenario, asked, emitted, codes)
            for producer, scenario, asked, emitted, codes in graded
            if _position_mismatch(asked, emitted) or codes != ()]


def _compile_codes(ir, symbols):
    """The compiler's codes for ``ir`` — () when it compiles clean.

    The compiler, not this census, owns reference resolution and cache lineage:
    an endpoint connection_ref that resolves to nothing is its
    PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND (an operation_ref, its
    PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND), a cache read placed before its
    writer its PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID.
    """
    try:
        compile_process_ir_model_v1(ir, symbols)
    except ProcessIRCompileError as exc:
        return tuple(diagnostic.code for diagnostic in exc.diagnostics)
    return ()


def _observe_unit(producer, scenario, ir, components, asked):
    """Observations, a graded row and the compile inputs for one process unit.

    Observation never depends on the compile: the pairs are recorded first, and
    the compile codes ride on the graded row for a separate assertion.
    """
    metadata = _connector_metadata_from_components(components)
    body = ir.model_dump(mode="json", exclude_none=True)
    observations = [(producer, site, role) + _resolved(metadata, ref)
                    for site, role, ref in _endpoints(body["body"])]
    symbols = build_symbol_table(list(components), connector_metadata=metadata)
    configs = {component.key: dict(component.config or {}) for component in components}
    row = (producer, scenario, asked, _emitted_positions(body, metadata, configs),
           _compile_codes(ir, symbols))
    return observations, row, (ir, symbols, metadata, configs)


def _refusal_codes(exc):
    if isinstance(exc, RecipeError):
        return tuple(diagnostic.code for diagnostic in exc.diagnostics) or ("RECIPE_ERROR",)
    return ("MATERIAL_INVALID",)


#: Prefix of a code that normal normalization raised, so a graded row tells it
#: apart from the bare compile's codes it rides beside.
_NORMALIZATION = "normalization:"


def _compile_only(codes):
    """The bare compile's codes of a graded row, without normalization's."""
    return tuple(code for code in codes if not code.startswith(_NORMALIZATION))


def _normalization_codes(registry, descriptor, raw, material, base):
    """Codes from running ONE recipe case through the authoring surface's normal path.

    ``_normalize_intent`` -> ``_normalize_recipe_intent``: the trusted preparer,
    ``run_recipes`` (composition, patch conflicts, the input and canonical
    gates), governance and the compile — what a caller's typed recipe request
    meets after discovery. It resolves the registry at call time, so the
    registry under census is installed for the call; a refusal is graded like a
    compile code (the diagnostics' cause codes, prefixed ``normalization:``).
    """
    invocation = {"recipe_id": descriptor.recipe_id, "recipe_version": descriptor.recipe_version,
                  "invocation_id": "census", "raw_input": copy.deepcopy(dict(raw))}
    if material is not None:
        invocation["component_material"] = copy.deepcopy(dict(material))
    intent = {"intent_kind": "recipe", "integration_name": "Endpoint census",
              "invocations": [invocation],
              "base_components": [component.model_dump(mode="json", exclude_none=True)
                                  for component in base]}
    try:
        with mock.patch.object(_engine, "production_registry", lambda: registry):
            _normalize_intent(parse_authoring_request_v1({"intent": intent}))
    except AuthoringWorkflowError as exc:
        codes = tuple(code for diagnostic in exc.diagnostics
                      for code in (diagnostic.cause_codes or (diagnostic.code,)))
        return tuple(_NORMALIZATION + code for code in codes or (exc.code,))
    except (RecipeError, pydantic.ValidationError) as exc:
        return tuple(_NORMALIZATION + code for code in _refusal_codes(exc))
    return ()


# ---------------------------------------------------------------------------
# Recipes
# ---------------------------------------------------------------------------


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


def _input_arms(model, prefix=()):
    """Every OPTIONAL model-typed input arm: a sub-model field whose default is None.

    Such an arm is absent unless a caller sets it, so no example need ever reach
    it; each must be exercised by some scenario or carry a recorded disposition.
    """
    arms = []
    for name, field in model.model_fields.items():
        models = _models_in(field.annotation)
        if not models:
            continue
        if not field.is_required() and field.default is None:
            arms.append(prefix + (name,))
        for inner in models:
            arms.extend(_input_arms(inner, prefix + (name,)))
    return arms


def _path_set(node, path):
    if not path:
        return node is not None
    if isinstance(node, list):
        return any(_path_set(item, path) for item in node)
    return isinstance(node, dict) and _path_set(node.get(path[0]), path[1:])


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


def _fanout_cache_staged(raw, rotation, position=0):
    """The fan-out input with the target at ``position`` staged through a document cache.

    Each leg gets its own method, rotated through the vocabulary by ``rotation``,
    so across the rotations every method lands on the cache-staged leg AND on the
    stream legs at every position, and within one rotation the legs differ — a
    regression confined to one handoff route or one leg changes what that leg is
    observed to carry.
    """
    parts = [target["part_key"] for target in raw.get("targets") or ()]
    if not parts or "transform" not in raw or position >= len(parts):
        return None
    methods = typing.get_args(_METHODS)
    shape = raw["transform"]["part_key"]
    staged = copy.deepcopy(raw)
    for index, target in enumerate(staged["targets"]):
        target["method"] = methods[(rotation + index) % len(methods)]
    staged["links"] = [{"from_part": raw["source"]["part_key"], "to_part": shape}] + [
        {"from_part": shape, "to_part": part,
         "handoff": {"mode": _CACHE if index == position else _STREAM}}
        for index, part in enumerate(parts)
    ]
    return staged


def _frozen_recipe_invocations():
    """(case_id, invocation, base components) for every frozen #157 recipe case.

    Frozen from a pristine baseline extraction of the legacy producers
    (``tests/_issue_157_flows_accounting.py``), so their inputs are causally
    independent of the code under census.
    """
    import _issue_157_flows_accounting as accounting

    found = []
    for case_id, case in sorted(accounting.load_cases().items()):
        intent = case.input_canonical.get("intent") or {}
        if intent.get("intent_kind") != "recipe":
            continue
        base = tuple(IntegrationComponentSpec.model_validate(component)
                     for component in intent.get("base_components") or ())
        for invocation in intent["invocations"]:
            found.append((case_id, invocation, base))
    return found


def _merged(base, patch):
    merged = copy.deepcopy(base)
    for key, value in patch.items():
        if isinstance(value, dict) and isinstance(merged.get(key), dict):
            merged[key] = _merged(merged[key], value)
        else:
            merged[key] = copy.deepcopy(value)
    return merged


def _with_values(document, assignments):
    document = copy.deepcopy(document)
    for assignment in assignments:
        node = document
        for part in assignment["path"][:-1]:
            node = node[part]
        node[assignment["path"][-1]] = copy.deepcopy(assignment["value"])
    return document


def _arm_seeds():
    return _table()["arm_seeds"]


def _recipe_seeds(descriptor, frozen):
    """The descriptor's examples, the frozen #157 cases pinned to it, and the
    recorded arm seeds: an example with one optional arm set, for an arm no
    example or frozen case reaches."""
    producer = "recipe:{0}@{1}".format(descriptor.recipe_id, descriptor.recipe_version)
    examples = {"example:" + example.example_id: example for example in descriptor.examples}
    for seed, example in examples.items():
        yield seed, example.raw_input, example.component_material, ()
    for case_id, invocation, base in frozen:
        if (invocation["recipe_id"], invocation["recipe_version"]) == (
                descriptor.recipe_id, descriptor.recipe_version):
            yield "case:" + case_id, invocation["raw_input"], invocation.get("component_material"), base
    for arm in _arm_seeds():
        if arm["producer"] == producer:
            example = examples[arm["seed"]]
            yield ("arm:" + arm["id"], _merged(example.raw_input, arm["raw_input"]),
                   _with_values(dict(example.component_material or {}),
                                arm["component_material_set"]), ())


def _recipe_scenarios(descriptor, model, frozen):
    for seed, raw, material, base in _recipe_seeds(descriptor, frozen):
        yield seed, raw, material, base
        for path in _method_paths(model):
            for method in typing.get_args(_METHODS):
                varied = copy.deepcopy(raw)
                _set_path(varied, path, method)
                yield "{0}:method:{1}={2}".format(seed, "/".join(path), method), varied, material, base
        if not seed.startswith("example:"):
            continue
        for position in range(len(raw.get("targets") or ())):
            for rotation in range(len(typing.get_args(_METHODS))):
                staged = _fanout_cache_staged(raw, rotation, position)
                if staged is None:
                    break
                yield ("cache_staged:{0}:{1}:{2}".format(seed[len("example:"):], position, rotation),
                       staged, material, base)


def _run_recipe(registry, descriptor, raw, material, base):
    """Validate, prepare and execute exactly as the engine does — never compile.

    The executor runs through ``engine._execute_deterministically``: twice,
    against two independently validated inputs, each result re-validated as a
    declared contribution type with unique ids. A malformed or duplicate
    contribution is refused here as the engine refuses it. Compilation and
    normal normalization come AFTER discovery (:func:`_observe_invocation`),
    so neither can hide a pair from the census.
    """
    validated = _validate_input(descriptor, registry, raw)
    components = list(base)
    preparation = registry.component_preparation_for(descriptor)
    if preparation is not None:
        material_model, preparer = preparation
        prepared = preparer(validated, material_model.model_validate(dict(material or {})),
                            base_catalog=MappingProxyType({c.key: c for c in base}))
        components.extend(prepared.supporting_components)
    contributions = _execute_deterministically(
        descriptor, registry, validated,
        rebuild_input=lambda: _validate_input(descriptor, registry, raw))
    return validated, components, contributions


def _observe_invocation(result, registry, descriptor, producer, scenario, raw, material, base,
                        model=None, requested_method=None, requested_destination=None):
    """Run one invocation and grade every process unit it returns.

    ``requested_method`` is an expectation INDEPENDENT of ``raw``: the method a
    caller asked a producer (the importer) for, before that producer generated
    the invocation. When given it replaces the method read off the invocation at
    every method-typed position, so a generator that swaps verbs is graded
    against what was asked, not against what it wrote. ``requested_destination``
    is the same for the route: when given it replaces the destination read off
    the invocation's material at every target position. A successful return with
    no process unit is itself a graded row when the input asked for positions:
    an executor cannot make a scenario vanish by emitting nothing.

    Once the units are observed, the same case is normalized through the
    authoring surface (:func:`_normalization_codes`) and its refusal codes join
    every row the case produced.
    """
    # The expectation is frozen from the validated INPUT before the preparer or
    # the executor runs, and both run on copies: a producer that rewrote its
    # input in place would otherwise drag the expectation along (L3C-189-r12-1
    # sibling sweep).
    try:
        dumped = _validate_input(descriptor, registry, copy.deepcopy(raw)).model_dump(
            mode="json", exclude_none=True)
        method_typed = model is None or bool(_method_paths(model))
        asked = _asked_positions(dumped, method_typed, copy.deepcopy(material))
        _validated, components, contributions = _run_recipe(
            registry, descriptor, copy.deepcopy(raw), copy.deepcopy(material), base)
    except (RecipeError, pydantic.ValidationError) as exc:
        result.graded.append((producer, scenario, [], [], _refusal_codes(exc)))
        return None
    if requested_method is not None:
        asked = [(handoff, requested_method.casefold() if method is not None else None, destination)
                 for handoff, method, destination in asked]
    if requested_destination is not None:
        asked = [(handoff, method, requested_destination if destination is not None else None)
                 for handoff, method, destination in asked]
    units = [contribution for contribution in contributions
             if contribution.contribution_kind == "process_unit"]
    normalized = _normalization_codes(registry, descriptor, raw, material, base)
    rows = []
    # A return with no process unit is a graded row when the input asked for
    # positions OR normal authoring refuses the case: the refusal codes need a
    # row to ride on, or a dropped unit with a kept constraint grades clean
    # (ARC-189-r3-4).
    if not units and (asked or normalized):
        rows.append((producer, scenario, asked, [], ()))
    for contribution in units:
        observations, row, unit = _observe_unit(
            producer, scenario, contribution.unit.process_ir, components, asked)
        result.observations.extend(observations)
        rows.append(row)
        result.units[(producer, scenario)] = unit
    result.graded.extend(row[:4] + (row[4] + normalized,) for row in rows)
    return dumped


def _observe_recipes(registry=None):
    registry = registry or production_registry()
    frozen = _frozen_recipe_invocations()
    result = SimpleNamespace(observations=[], scenarios=Counter(), graded=[], units={},
                             inputs={}, frozen_pins={(inv["recipe_id"], inv["recipe_version"])
                                                     for _case, inv, _base in frozen})
    for descriptor in registry.descriptors():
        if descriptor.entry_kind != "executable_recipe":
            continue
        producer = "recipe:{0}@{1}".format(descriptor.recipe_id, descriptor.recipe_version)
        model = registry.input_model_for(descriptor)
        for scenario, raw, material, base in _recipe_scenarios(descriptor, model, frozen):
            result.scenarios[producer] += 1
            dumped = _observe_invocation(result, registry, descriptor, producer, scenario, raw,
                                         material, base, model)
            if dumped is not None:
                result.inputs.setdefault(producer, []).append(dumped)
    return result


def _staged_rows(graded):
    return [row for row in graded if row[1].startswith("cache_staged:")]


# ---------------------------------------------------------------------------
# Import presets
# ---------------------------------------------------------------------------


def _import_artifacts():
    """One artifact per import preset; the REST -> REST shape is the base."""
    from test_integration_import import (
        _SOURCE_PROFILE,
        _TARGET_PROFILE,
        _listener_to_rest_artifact,
        _rest_to_rest_artifact,
    )

    def database_source(artifact):
        artifact["source"] = {"protocol": "database", "schema": {"profile": _SOURCE_PROFILE}}
        return artifact

    def database_target(artifact):
        artifact["target"] = {"protocol": "database", "schema": {"profile": _TARGET_PROFILE}}
        return artifact

    return {
        "api_to_api_sync": _rest_to_rest_artifact,
        "http_listener_to_rest": _listener_to_rest_artifact,
        "database_to_api_sync": lambda: database_source(_rest_to_rest_artifact()),
        "api_to_database_sync": lambda: database_target(_rest_to_rest_artifact()),
        "http_listener_to_db": lambda: database_target(_listener_to_rest_artifact()),
    }


def _import_route(preset):
    if preset in _import._DIRECT_UNIT_PRESETS:
        return "direct_unit"
    if preset in _import._PRESET_RECIPES:
        return "recipe"
    return None


def _draft_components(intent):
    return [IntegrationComponentSpec.model_validate(component)
            for component in list(intent.get("base_components") or ())
            + list(intent.get("components") or ())]


def _observe_import_drafts(registry=None):
    """Every import preset, driven through ``import_integration_draft_action``.

    A served direct-unit draft's units are observed and compiled as they are
    served. A recipe-backed draft is a pinned invocation: its pin must be a
    census-observed recipe and its raw_input and material are run through the
    same recipe path under the preset's own producer. A BLOCKED recipe draft
    keeps its would-be invocation (the draft constructor, called on the served
    preset parameters) so the census can show its recipe refuses it — a draft
    the compiler refused would instead read as a recipe that accepts.
    """
    from test_integration_import import act

    registry = registry or production_registry()
    result = SimpleNamespace(observations=[], graded=[], units={}, states={}, pins=set(),
                             blocked={}, artifacts=set())
    for preset, factory in sorted(_import_artifacts().items()):
        result.artifacts.add(preset)
        producer = "import:" + preset
        rest_target = (factory().get("target") or {}).get("protocol") == "rest"
        for method in (typing.get_args(_METHODS) if rest_target else (None,)):
            artifact = factory()
            if method is not None:
                artifact["target"]["method"] = method
            # The expectation is FROZEN from the artifact before the importer
            # sees it, and the importer gets a copy: an importer that rewrote its
            # argument in place would otherwise move the expectation with the
            # draft (L3C-189-r12-1).
            requested = _artifact_destination(artifact)
            response = act("generic_integration_description", copy.deepcopy(artifact))
            draft = response.get("authoring_request_draft")
            route = _import_route(preset)
            result.states.setdefault(preset, set()).add(
                (response.get("selected_preset"), route, "served" if draft else "blocked"))
            scenario = "artifact:{0}".format(method or "default")
            if draft and draft["intent"]["intent_kind"] == "process_ir":
                components = _draft_components(draft["intent"])
                asked = [(_STREAM, None, None),
                         (_STREAM, method.casefold() if method else None, requested)]
                for index, unit in enumerate(draft["intent"]["units"]):
                    observations, row, compiled = _observe_unit(
                        producer, "{0}:unit:{1}".format(scenario, index),
                        parse_process_ir_v1(unit["process_ir"]), components, asked)
                    result.observations.extend(observations)
                    result.graded.append(row)
                    result.units[(producer, row[1])] = compiled
                continue
            if draft:
                invocations = draft["intent"]["invocations"]
                base = tuple(IntegrationComponentSpec.model_validate(component)
                             for component in draft["intent"].get("base_components") or ())
            elif route == "recipe":
                built = _import._recipe_invocation_draft(
                    preset, response.get("preset_parameters") or {}, "Census", [])
                invocations, base = built["intent"]["invocations"], ()
            else:
                continue
            for invocation in invocations:
                pin = (invocation["recipe_id"], invocation["recipe_version"])
                result.pins.add((preset, pin))
                descriptor = registry.resolve(*pin)
                # A blocked draft serves nothing, so what its recipe makes of the
                # invocation is kept off the census: only whether it refused.
                into = result if draft else SimpleNamespace(observations=[], graded=[], units={})
                dumped = _observe_invocation(
                    into, registry, descriptor, producer,
                    "{0}:{1}".format(scenario, invocation["invocation_id"]),
                    invocation["raw_input"], invocation.get("component_material"),
                    base, registry.input_model_for(descriptor), requested_method=method,
                    requested_destination=requested)
                if not draft:
                    result.blocked.setdefault(preset, []).append(
                        into.graded[-1][4] if dumped is None else ())
    return result


def _import_problems(drafts, recipe_producers, table):
    """Every way the import census disagrees with the preset tables or the fixture."""
    problems = []
    recipe_presets, direct = set(_import._PRESET_RECIPES), set(_import._DIRECT_UNIT_PRESETS)
    if drafts.artifacts != recipe_presets | direct:
        problems.append(("driven presets != preset tables", sorted(drafts.artifacts),
                         sorted(recipe_presets | direct)))
    if recipe_presets & direct:
        problems.append(("a preset is both recipe-backed and direct", sorted(recipe_presets & direct)))
    expected = table["import_presets"]
    if set(expected) != drafts.artifacts:
        problems.append(("fixture presets != driven presets", sorted(expected), sorted(drafts.artifacts)))
    for preset, states in sorted(drafts.states.items()):
        entry = expected.get(preset) or {}
        want = {(preset, entry.get("route"), entry.get("draft"))}
        if states != want:
            problems.append(("preset state", preset, sorted(states, key=str), sorted(want, key=str)))
    for preset, pin in sorted(drafts.pins):
        if "recipe:{0}@{1}".format(*pin) not in recipe_producers:
            problems.append(("pin is not a census-observed recipe", preset, pin))
    for preset, entry in sorted(expected.items()):
        if entry.get("route") == "recipe" and entry.get("draft") == "blocked":
            codes = drafts.blocked.get(preset) or []
            if not codes or any(not refusal for refusal in codes):
                problems.append(("blocked draft whose recipe accepts its invocation", preset, codes))
    return problems


# ---------------------------------------------------------------------------
# Examples, compatibility adapter, goldens
# ---------------------------------------------------------------------------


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


def _process_ir_holders(node):
    if isinstance(node, dict):
        if isinstance(node.get("process_ir"), dict):
            yield node["process_ir"]
        for value in node.values():
            yield from _process_ir_holders(value)
    elif isinstance(node, list):
        for value in node:
            yield from _process_ir_holders(value)


def _observe_examples(root=None, directories=None):
    root = root or _ROOT
    result = SimpleNamespace(observations=[], graded=[], unplaced=[])
    for directory in directories or _EXAMPLE_DIRS:
        for path in sorted((root / directory).rglob("*.json")):
            document = json.loads(path.read_text(encoding="utf-8"))
            if not _endpoints(document):
                continue
            components = [IntegrationComponentSpec.model_validate(c)
                          for listed in _component_lists(document) for c in listed
                          if isinstance(c, dict) and "key" in c]
            producer = "example:" + str(path.relative_to(root))
            holders = list(_process_ir_holders(document))
            if len(_endpoints(document)) != sum(len(_endpoints(h["body"])) for h in holders):
                result.unplaced.append(producer)
            # An example that records the recipe request it was assembled from is
            # graded by position against that request; any other is compile-only.
            request = document.get("recipe_request") or {}
            asked = (_asked_positions(request["raw_input"], material=request.get("component_material"))
                     if request.get("raw_input") else None)
            for index, holder in enumerate(holders):
                observations, row, _unit = _observe_unit(
                    producer, "unit:{0}".format(index), parse_process_ir_v1(holder), components,
                    asked if len(holders) == 1 else None)
                result.observations.extend(observations)
                result.graded.append(row)
    return result


def _observe_compat():
    """The legacy flow_sequence adapter over its compat cases.

    Its refs are role/path-scoped aliases; each is resolved back to the legacy
    selector it was minted from and then through the fixture's own bindings.
    Those bindings ARE what is emitted here: they are the
    ``ConnectorResolutionContextV1.operation_bindings`` that
    ``ir_to_legacy_flow_sequence`` reconstructs the emitted config from, so
    the pair is read at the emitting end (L3C-189-r11-3 sibling sweep).
    """
    import test_process_ir_flow_sequence_codec as codec

    bindings = codec._SHARED["bindings"]
    observations, refused = [], {}
    for name, case in sorted(codec.CASES.items()):
        try:
            adapted = adapt_flow_sequence(copy.deepcopy(case["config"]))
        except ProcessIRValidationError as exc:
            refused[name] = sorted({diagnostic.code for diagnostic in exc.diagnostics})
            continue
        selectors = {r.ir_ref: r.legacy_selector for r in adapted.symbol_requirements}
        body = adapted.process_ir.model_dump(mode="json", exclude_none=True)["body"]
        for site, role, ref in _endpoints(body):
            binding = bindings.get(selectors.get(ref))
            pair = (_canonical_pair(binding["connector_type"], binding["action_type"])
                    if binding else (_UNRESOLVED, ref))
            observations.append((_COMPAT_PRODUCER, site, role) + pair)
    return SimpleNamespace(observations=observations, refused=refused)


def _sync_pipeline_cases():
    return json.loads(_SYNC_PIPELINE_CASES.read_text(encoding="utf-8"))["cases"]


def _stage_pair(stage):
    """The (family, action) an input stage asks for, or unresolved."""
    if isinstance(stage, dict) and stage.get("connector_type") and stage.get("action_type"):
        return _canonical_pair(stage.get("connector_type"), stage.get("action_type"))
    return (_UNRESOLVED, None)


def _stage_selectors(stage):
    """(connection id, operation id) an input stage names; ``None`` where it names none
    (a listener stage has only an operation). Coerced as the adapter's ``_coerce_id``."""
    def coerced(value):
        text = str(value or "").strip()
        return text or None
    return (coerced(stage.get("connection_id")), coerced(stage.get("operation_id")))


def _linear_endpoint_nodes(body):
    """The source/listener/target nodes of a sync_pipeline body, in order."""
    return [step for step in body.get("steps", ())
            if isinstance(step, dict) and step.get("kind") in _OPERATION_KINDS
            and "operation_ref" in step]


def _node_selectors(node, requirements):
    """(connection, operation) legacy selectors the adapter's requirements give the
    node's refs — what the emitter resolves the node's destination to."""
    def selector(ref):
        requirement = requirements.get(ref) if ref is not None else None
        return requirement.legacy_selector if requirement is not None else None
    return (selector(node.get("connection_ref")), selector(node.get("operation_ref")))


def _observe_sync_pipeline(cases=None):
    """The legacy sync_pipeline adapter over the emitter parity cases.

    Each case's config is lowered exactly as ``SyncPipelineBuilder.build`` lowers
    it, then adapted. The OBSERVED pair is read from what the emitter consumes:
    the adapter's operation symbol requirement for the node's ``operation_ref``
    (its ``connector_type`` / ``action_type``), never from the lowered input
    stage (L3C-189-r11-3: an adapter that changed a target's verb changed the
    emitted XML while every observation stayed put). The EXPECTATION is the
    lowered input's own stages by position — ``source`` opens the pipeline,
    ``target`` closes it — frozen before the adapter runs and never selected
    through the adapter's ``source_pointer`` (L3C-189-r12-2). An endpoint whose
    pair differs from its position's stage is a disagreement, recorded apart.
    """
    from boomi_mcp.categories.components.builders.process_flow_builder import SyncPipelineBuilder
    from boomi_mcp.compiler.process_ir.legacy_adapters import sync_pipeline as _sync
    from boomi_mcp.compiler.process_ir.legacy_adapters.contracts import LegacyAdapterError

    observations, refused, disagreements = [], {}, []
    for name, case in sorted((cases if cases is not None else _sync_pipeline_cases()).items()):
        core = SyncPipelineBuilder.lower_config(copy.deepcopy(case["config"]))
        expected = copy.deepcopy(core)
        first = len(observations)
        try:
            adapted = _sync.adapt_sync_pipeline(copy.deepcopy(core))
        except (LegacyAdapterError, ProcessIRValidationError) as exc:
            refused[name] = sorted({diagnostic.code for diagnostic in exc.diagnostics})
            continue
        requirements = {r.ir_ref: r for r in adapted.symbol_requirements}
        body = adapted.process_ir.model_dump(mode="json", exclude_none=True)["body"]
        emitted_selectors = [_node_selectors(node, requirements) for node in _linear_endpoint_nodes(body)]
        for site, role, ref in _endpoints(body):
            requirement = requirements.get(ref)
            emitted = (_canonical_pair(requirement.connector_type, requirement.action_type)
                       if requirement is not None and requirement.connector_type
                       and requirement.action_type else (_UNRESOLVED, ref))
            observations.append((_SYNC_PIPELINE_PRODUCER, site, role) + emitted)
        # The expectation is keyed by INPUT POSITION — the input's source stage
        # opens the pipeline, its target stage closes it — never by the
        # adapter's own ``source_pointer``: a target wired to the source's
        # requirement would otherwise be graded against that same wrong stage
        # (L3C-189-r12-2).
        emitted_pairs = [observation[3:] for observation in observations[first:]]
        asked_pairs = [_stage_pair(expected[stage]) for stage in ("source", "target")]
        if len(emitted_pairs) != len(asked_pairs) or len(emitted_selectors) != len(asked_pairs):
            disagreements.append((name, "root", "endpoint count", asked_pairs, emitted_pairs))
        else:
            for stage, asked, emitted, emitted_selector in zip(
                    ("source", "target"), asked_pairs, emitted_pairs, emitted_selectors):
                asked_selector = _stage_selectors(expected[stage])
                if asked != emitted:
                    disagreements.append((name, "root", stage, asked, emitted))
                elif asked_selector != emitted_selector:
                    # Same pair, different destination: a target rewired to the
                    # source's refs (ARC-189-r3-5). A pair change is already a
                    # disagreement above, so one row per stage.
                    disagreements.append((name, "root", stage + " destination",
                                          asked_selector, emitted_selector))
    return SimpleNamespace(observations=observations, refused=refused, disagreements=disagreements)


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


# ---------------------------------------------------------------------------
# The table
# ---------------------------------------------------------------------------


def _table():
    return json.loads(_TABLE_PATH.read_text(encoding="utf-8"))


def _key(row):
    return (row["producer"], row["site"], row["role"], row["family"], row["action"].casefold())


def _is_retired(row):
    return row["producer"].startswith("retired:")


def _compare(observed, rows):
    """(missing, stale, duplicate) between observed keys and table rows.

    ``rows`` is the WHOLE table: duplicates are counted over every row, retired
    ones included, while missing/stale compare only the discovered rows.
    """
    keys = Counter(_key(row) for row in rows)
    duplicate = sorted(key for key, count in keys.items() if count > 1)
    discovered = {_key(row) for row in rows if not _is_retired(row)}
    missing = sorted(set(observed) - discovered)
    stale = sorted(discovered - set(observed))
    return missing, stale, duplicate


def _discover(registry=None):
    recipes = _observe_recipes(registry)
    goldens, by_golden = _observe_survivor_goldens()
    drafts = _observe_import_drafts(registry)
    examples = _observe_examples()
    compat = _observe_compat()
    sync_pipeline = _observe_sync_pipeline()
    return SimpleNamespace(sync_pipeline=sync_pipeline,
        recipes=recipes.observations, scenarios=recipes.scenarios, recipe_census=recipes,
        staged=_staged_rows(recipes.graded), units={**recipes.units, **drafts.units},
        goldens=goldens, by_golden=by_golden, drafts=drafts.observations, import_census=drafts,
        examples=examples.observations, example_census=examples, compat=compat,
        graded=recipes.graded + drafts.graded + examples.graded,
    )


@pytest.fixture(scope="module")
def observed():
    return _discover()


def _discovered(observed):
    return set(observed.recipes + observed.drafts + observed.examples + observed.goldens
               + observed.compat.observations + observed.sync_pipeline.observations)


def _census_problems(observed, table=None):
    missing, stale, duplicate = _compare(_discovered(observed), (table or _table())["rows"])
    return {"missing": missing, "stale": stale, "duplicate": duplicate}


# ---------------------------------------------------------------------------
# The census
# ---------------------------------------------------------------------------


#: A file reference in table prose: a slash path or a bare file name with a known
#: extension, then optionally ``::symbol`` (a dotted qualname) or a following
#: CONSTANT_NAME.
_FILE_REFERENCE = re.compile(
    r"(?<![\w./-])(?P<path>[\w-]+(?:/[\w.-]+)*\.(?:py|json|jsonl|md|xml|gz|txt|yaml|yml))"
    r"(?![\w/-])(?:::(?P<symbol>[\w.<>]+)|\s+(?P<constant>[A-Z][A-Z0-9]*(?:_[A-Z0-9]+)+)\b)?")


def _table_strings(node):
    if isinstance(node, str):
        yield node
    elif isinstance(node, dict):
        for value in node.values():
            yield from _table_strings(value)
    elif isinstance(node, list):
        for value in node:
            yield from _table_strings(value)


def _symbol_problem(path, symbol):
    """Why ``symbol`` does not name something in ``path`` (``None`` when it does)."""
    if symbol == "<module>":
        return None
    text = path.read_text(encoding="utf-8")
    if path.suffix == ".py":
        tree = ast.parse(text)
        names = {qualname for qualname, _node in _functions(tree)}
        names.update(node.name for node in ast.walk(tree)
                     if isinstance(node, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)))
        names.update(target.id for node in ast.walk(tree) if isinstance(node, (ast.Assign, ast.AnnAssign))
                     for target in (node.targets if isinstance(node, ast.Assign) else [node.target])
                     if isinstance(target, ast.Name))
        return None if symbol in names else "symbol not defined"
    return None if re.search(r"\b{0}\b".format(re.escape(symbol)), text) else "symbol not present"


def _reference_problems(table, root=None):
    """Every table reference to a repo file that does not resolve.

    A reference names a path from the repository root; a bare file name, a path
    that is no file, or a ``::symbol`` / ``CONSTANT`` the file does not define
    is a problem. A registered row must cite at least one resolving path, so
    evidence rewritten into a form the scan does not read cannot pass empty.
    """
    root = root or _ROOT
    problems = []
    for text in _table_strings(table):
        for match in _FILE_REFERENCE.finditer(text):
            path = match.group("path")
            if "/" not in path:
                problems.append(("not a repo path", path))
                continue
            resolved = root / path
            if not resolved.is_file():
                problems.append(("no such file", path))
                continue
            symbol = match.group("symbol") or match.group("constant")
            why = symbol and _symbol_problem(resolved, symbol)
            if why:
                problems.append((why, path, symbol))
    for row in table["rows"]:
        if row["disposition"] == "registered-with-evidence" and not any(
                "/" in match.group("path") and (root / match.group("path")).is_file()
                for match in _FILE_REFERENCE.finditer(row.get("evidence") or "")):
            problems.append(("registered row cites no repo path", _key(row)))
    problems.extend(_evidence_ownership_problems(table, root))
    return sorted(set(problems), key=str)


_REGISTRY_CITATION = re.compile(r"registry_v1\.json\s+(?P<verb>[A-Z]+)\s+evidence record")


def _evidence_ownership_problems(table, root):
    """A registered row's cited evidence must belong to the row's own pair.

    Every cited ``.../PROVENANCE.md`` must name the row's action as a whole word,
    and a ``registry_v1.json <VERB> evidence record`` citation must name the row's
    action and resolve to an ``evidence_records`` entry of that action in the
    row's family (ARC-189-r3-6): swapping the DELETE row's provenance for the PUT
    one, or its registry verb, must not pass on file existence alone.
    """
    from boomi_mcp.categories.components.builders.connector_builder import connector_family_of

    problems = []
    records = None
    for row in table["rows"]:
        if row["disposition"] != "registered-with-evidence":
            continue
        action = row["action"]
        evidence = row.get("evidence") or ""
        for match in _FILE_REFERENCE.finditer(evidence):
            path = match.group("path")
            if path.endswith("PROVENANCE.md") and (root / path).is_file():
                text = (root / path).read_text(encoding="utf-8")
                # Whole word: a hyphenated capture name (``cap155-e5-delete-attested``)
                # that merely mentions another action's capture does not count.
                if not re.search(r"(?<![\w-]){0}(?![\w-])".format(re.escape(action)), text, re.I):
                    problems.append(("provenance does not name the row's action", _key(row), path))
        for match in _REGISTRY_CITATION.finditer(evidence):
            if records is None:
                records = json.loads((root / "src/boomi_mcp/connector_replay/registry_v1.json")
                                     .read_text(encoding="utf-8"))["evidence_records"]
            verb = match.group("verb")
            family = connector_family_of(row["family"])
            if verb.casefold() != action.casefold():
                problems.append(("registry citation names another action", _key(row), verb))
            elif not any(record["action"].casefold() == verb.casefold()
                         and record["family"] == family for record in records):
                problems.append(("registry has no such evidence record", _key(row), verb))
    return problems


def test_every_cited_repo_path_and_symbol_resolves():
    assert _reference_problems(_table()) == []


def test_a_cited_path_or_symbol_that_does_not_resolve_fails():
    """Non-vacuity of the reference check: a registered row whose evidence names a
    missing file, a missing symbol, a bare file name, or no path at all fails."""
    table = _table()
    row = next(r for r in table["rows"] if r["disposition"] == "registered-with-evidence")
    evidence = row["evidence"]
    for replacement, why in (
            ("src/boomi_mcp/compiler/process_ir/no_such_capabilities.py", "no such file"),
            ("src/boomi_mcp/compiler/process_ir/connector_capabilities.py NO_SUCH_TABLE_V1",
             "symbol not defined"),
            ("src/boomi_mcp/compiler/process_ir/connector_capabilities.py::no_such_function",
             "symbol not defined"),
            ("connector_capabilities.py", "not a repo path"),
            ("the capability table", "registered row cites no repo path")):
        mutated = copy.deepcopy(table)
        target = next(r for r in mutated["rows"] if _key(r) == _key(row))
        target["evidence"] = replacement + " evidence"
        assert evidence != target["evidence"]
        assert any(problem[0] == why for problem in _reference_problems(mutated)), (replacement, why)


def test_the_table_is_well_formed():
    table = _table()
    assert table["version"] == 1
    for row in table["rows"]:
        assert row["disposition"] in _DISPOSITIONS, row
        reference = row.get("evidence") if row["disposition"] == "registered-with-evidence" \
            else row.get("rationale")
        assert reference, row
    for site, entry in table["constructor_sites"].items():
        module, _sep, function = site.partition("::")
        assert (_ROOT / module).is_file() and function, site
        assert entry["route"] in _ROUTES, entry
        assert entry.get("rationale"), entry
    for preset, entry in table["import_presets"].items():
        assert entry["route"] in ("direct_unit", "recipe") and entry["draft"] in ("served", "blocked")
        assert entry.get("rationale"), preset
    for name, entry in table["compat_refusals"].items():
        assert entry["codes"] and entry.get("rationale"), name
    for key, entry in table["unexercised_input_arms"].items():
        assert entry.get("rationale"), key
    for arm in table["arm_seeds"]:
        assert arm["id"] and arm["seed"].startswith("example:") and arm.get("provenance"), arm


def test_every_discovered_endpoint_pair_has_exactly_one_disposition(observed):
    problems = _census_problems(observed)
    assert not problems["missing"], "undispositioned pairs: {0}".format(problems["missing"])
    assert not problems["stale"], "table rows no producer emits any more: {0}".format(problems["stale"])
    assert not problems["duplicate"], problems["duplicate"]


def test_the_walked_node_kinds_are_every_operation_bearing_node_of_the_model():
    """Derived, not listed: each kind the census walks is a node model that
    declares ``operation_ref``, the two legacy endpoint roles among them, and the
    walker reports a node of every one of those kinds."""
    assert set(_ENDPOINT_ROLES) < set(_OPERATION_KINDS)
    body = {"kind": "sequence", "steps": [
        {"kind": kind, "operation_ref": "$ref:" + kind} for kind in _OPERATION_KINDS]}
    assert sorted(role for _site, role, _ref in _endpoints(body)) == list(_OPERATION_KINDS)


def test_every_executable_descriptor_has_a_runnable_scenario(observed):
    executable = {
        "recipe:{0}@{1}".format(d.recipe_id, d.recipe_version)
        for d in production_registry().descriptors() if d.entry_kind == "executable_recipe"
    }
    assert executable == set(observed.scenarios), (executable, observed.scenarios)
    emitting = {producer for producer, *_rest in observed.recipes}
    endpoint_free = set(_table()["endpoint_free_producers"])
    assert executable - emitting == endpoint_free, (executable - emitting, endpoint_free)
    pinned = {"recipe:{0}@{1}".format(*pin) for pin in observed.recipe_census.frozen_pins}
    assert pinned <= executable, pinned - executable


def test_rest_targets_expand_over_the_full_method_vocabulary(observed):
    vocabulary = {method.casefold() for method in typing.get_args(_METHODS)}
    expanded = {}
    for producer, site, role, family, action in observed.recipes + observed.drafts:
        if role in ("target", "connector_call") and family == REST_FAMILY:
            expanded.setdefault((producer, site, role), set()).add(action)
    assert expanded, "no REST target was observed at all"
    for key, actions in expanded.items():
        assert actions == vocabulary, (key, actions)


def _uncovered_arms(recipes, registry, table):
    arms = set()
    for descriptor in registry.descriptors():
        if descriptor.entry_kind != "executable_recipe":
            continue
        producer = "recipe:{0}@{1}".format(descriptor.recipe_id, descriptor.recipe_version)
        for path in _input_arms(registry.input_model_for(descriptor)):
            if not any(_path_set(dumped, path) for dumped in recipes.inputs.get(producer, ())):
                arms.add("{0}:{1}".format(producer, "/".join(path)))
    recorded = set(table["unexercised_input_arms"])
    return sorted(arms ^ recorded)


def test_every_optional_input_arm_is_exercised_or_dispositioned(observed):
    """Each optional sub-model arm of every executable input model (derived from
    the model) is set by some scenario, or recorded as unexercised with a reason;
    a recorded arm that a scenario now reaches is stale."""
    assert _uncovered_arms(observed.recipe_census, production_registry(), _table()) == []


def test_every_scenario_emits_its_positions_and_compiles_clean(observed):
    """ONE grading for every recipe, import and example unit.

    Per unit: the emitted body's (handoff, method, destination) position by
    position — the handoff read from the body's own cache_put/cache_get in leg
    order, never from the scenario's name; the destination read from the
    components its refs name — equals what its input and component material
    assigned to each position, and the unit compiles clean against the symbol
    table built from its own components, so the compiler's reference resolution
    and lineage rules apply. A recipe case is also normalized through the
    authoring surface, and any refusal there rides on its rows. A refused
    scenario (the engine's contribution validation included) is a row with no
    emitted positions and the refusal's codes.
    """
    assert observed.graded
    assert _disagreements(observed.graded) == []
    assert observed.example_census.unplaced == []


def test_every_cache_staged_scenario_emits_and_compiles_what_it_asked_for(observed):
    """Every target position of the fan-out is staged in turn and graded."""
    assert observed.staged, "no cache-staged scenario was generated at all"
    assert _disagreements(observed.staged) == []
    staged_positions = {(producer, scenario.split(":")[1], index)
                        for producer, scenario, asked, _emitted, _codes in observed.staged
                        for index, (handoff, _method, _dest) in enumerate(asked) if handoff == _CACHE}
    target_positions = {(producer, scenario.split(":")[1], index)
                        for producer, scenario, asked, _emitted, _codes in observed.staged
                        for index, (_handoff, method, _dest) in enumerate(asked) if method is not None}
    assert staged_positions == target_positions, (staged_positions, target_positions)


def _position_methods(staged):
    """{(producer, seed, position, handoff): methods} over every staged scenario."""
    coverage = {}
    for producer, scenario, asked, emitted, _codes in staged:
        seed = scenario.split(":")[1]
        for position, ((_asked_handoff, asked_method, _asked_dest), (handoff, method, _dest)) in \
                enumerate(zip(asked, emitted)):
            if asked_method is None:
                continue
            coverage.setdefault((producer, seed, position, handoff), set()).add(method)
    return coverage


def test_every_staged_target_position_carries_every_method(observed):
    """Full method vocabulary per (target POSITION, handoff), stream legs as well as
    cache legs, and both handoffs at every position. A producer-wide union would
    pass a stream leg pinned to one verb while the cache leg rotated; per
    position and handoff it cannot."""
    vocabulary = {method.casefold() for method in typing.get_args(_METHODS)}
    coverage = _position_methods(observed.staged)
    positions = {key[:3] for key in coverage}
    assert positions
    for position in positions:
        for handoff in (_CACHE, _STREAM):
            assert coverage.get(position + (handoff,)) == vocabulary, (position, handoff, coverage)


def test_the_handoff_reader_sees_a_dropped_or_late_cache_write():
    """Non-vacuity of the reader: losing the write, losing the read, or writing
    after the reader is observed as a stream leg."""
    staged = {"kind": "branch", "legs": [
        {"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:c"}},
        {"steps": [{"kind": "cache_get", "cache_ref": "$ref:c"}],
         "terminal": {"kind": "target", "operation_ref": "$ref:a"}},
        {"steps": [], "terminal": {"kind": "target", "operation_ref": "$ref:b"}},
    ]}
    assert _branch_leg_handoffs(staged) == [(_CACHE, "$ref:a"), (_STREAM, "$ref:b")]
    no_write = copy.deepcopy(staged)
    no_write["legs"][0]["terminal"] = {"kind": "stop"}
    no_read = copy.deepcopy(staged)
    no_read["legs"][1]["steps"] = []
    late_write = copy.deepcopy(staged)
    late_write["legs"] = late_write["legs"][1:] + late_write["legs"][:1]
    for damaged in (no_write, no_read, late_write):
        assert (_CACHE, "$ref:a") not in _branch_leg_handoffs(damaged), damaged


def _staged_unit(observed):
    producer, scenario, asked, _emitted, _codes = observed.staged[0]
    return (producer, scenario, asked) + observed.units[(producer, scenario)]


def test_the_compiler_refuses_a_staged_unit_whose_write_follows_its_reader(observed):
    """Non-vacuity of the compile check, on a real emitted unit: move the cache
    write after its consumer and the compiler refuses the branch order."""
    _producer, _scenario, _asked, ir, symbols, _metadata, _configs = _staged_unit(observed)
    body = ir.model_dump(mode="json", exclude_none=True)
    branch = next(step for step in body["body"]["steps"] if step["kind"] == "branch")
    writer = next(i for i, leg in enumerate(branch["legs"])
                  if (leg.get("terminal") or {}).get("kind") == "cache_put")
    branch["legs"].append(branch["legs"].pop(writer))
    assert _compile_codes(ir, symbols) == ()
    assert "PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID" in _compile_codes(
        parse_process_ir_v1(body), symbols)


def test_the_staged_guards_fail_on_a_pinned_leg_and_on_a_whole_leg_swap(observed):
    """Non-vacuity of the comparison.

    Pinning one stream position to one verb in every rotation fails the
    per-position check. Swapping two complete target legs of a real emitted unit,
    with the cache writer still first, compiles clean and keeps the same SORTED
    (handoff, method) pairs, so only a positional comparison sees it, and the
    census's own comparison must reject it.
    """
    vocabulary = {method.casefold() for method in typing.get_args(_METHODS)}
    stream = next(position for position, (handoff, method, _dest) in enumerate(observed.staged[0][2])
                  if handoff == _STREAM and method is not None)
    pinned = [(producer, scenario, asked,
               [(handoff, "post" if index == stream else method, dest)
                for index, (handoff, method, dest) in enumerate(emitted)], codes)
              for producer, scenario, asked, emitted, codes in observed.staged]
    assert any(methods != vocabulary for methods in _position_methods(pinned).values())

    producer, scenario, asked, ir, symbols, metadata, configs = _staged_unit(observed)
    body = ir.model_dump(mode="json", exclude_none=True)
    branch = next(step for step in body["body"]["steps"] if step["kind"] == "branch")
    targets = [index for index, leg in enumerate(branch["legs"])
               if (leg.get("terminal") or {}).get("kind") == "target"]
    first, second = targets[0], targets[1]
    branch["legs"][first], branch["legs"][second] = branch["legs"][second], branch["legs"][first]
    swapped = parse_process_ir_v1(body)
    codes = _compile_codes(swapped, symbols)
    emitted = _emitted_positions(body, metadata, configs)
    original = _emitted_positions(ir.model_dump(mode="json", exclude_none=True), metadata, configs)
    assert codes == (), codes
    assert not _position_mismatch(asked, original), (asked, original)
    assert sorted(emitted) == sorted(original) and emitted != original, (original, emitted)
    assert _disagreements([(producer, scenario, asked, emitted, codes)]) != []


def _retired_witness(row):
    """(code, path) per diagnostic from compiling the row's exact pair in its role.

    A minimal linear unit whose OTHER end is an admitted pair (a database Get
    source, a REST POST target), on synthetic resolved symbols, so the only
    thing the compiler can refuse is the row's own pair.
    """
    pairs = {"source": (DATABASE_FAMILY, "Get"), "target": (REST_FAMILY, "POST")}
    pairs[row["role"]] = (row["family"], row["action"])
    symbols = []
    for role, (family, action) in pairs.items():
        symbols.append(ComponentSymbolV1(ref="$ref:{0}_conn".format(role),
                                         component_id=role + "_conn",
                                         component_type="connector-settings"))
        symbols.append(ComponentSymbolV1(ref="$ref:{0}_op".format(role), component_id=role + "_op",
                                         component_type="connector-action",
                                         connector_type=family, action_type=action))
    steps = [{"kind": role, "connection_ref": "$ref:{0}_conn".format(role),
              "operation_ref": "$ref:{0}_op".format(role)} for role in _ENDPOINT_ROLES]
    payload = {"version": "1", "body": {"kind": "sequence", "steps": steps + [{"kind": "stop"}]}}
    try:
        compile_process_ir_model_v1(parse_process_ir_v1(payload), SymbolTableV1(symbols=tuple(symbols)))
    except ProcessIRCompileError as exc:
        return tuple((diagnostic.code, diagnostic.path) for diagnostic in exc.diagnostics)
    return ()


def _retired_problems(rows):
    problems = []
    for row in rows:
        if row["disposition"] != "retired-with-rationale":
            continue
        position = _ENDPOINT_ROLES.index(row["role"]) if row["role"] in _ENDPOINT_ROLES else None
        want = ((PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
                 "/body/steps/{0}/operation_ref".format(position)),)
        if position is None or _retired_witness(row) != want:
            problems.append(_key(row))
    return problems


def _listener_families():
    return {_canonical_pair(spelling, "Listen")[0] for spelling in LISTENER_CONNECTOR_TYPES}


def test_registered_rows_are_admitted_in_their_role_and_retired_rows_are_refused():
    table = _table()
    for row in table["rows"]:
        capability = lookup_capability(row["family"], row["action"])
        if row["role"] in _ENDPOINT_ROLES:
            admitted = capability is not None and row["role"] in endpoint_roles_for(
                capability.accepts_input, capability.produces_output)
        elif row["role"] == "connector_call":
            admitted = capability is not None
        elif row["role"] == "listener":
            assert row["disposition"] == "listener-entry", row
            assert row["family"] in _listener_families() and row["action"] == "listen", row
            continue
        else:
            continue
        if row["disposition"] == "registered-with-evidence":
            assert admitted, row
        elif row["disposition"] == "retired-with-rationale":
            assert not admitted, row
    assert _retired_problems(table["rows"]) == []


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


def test_every_import_preset_is_driven_and_matches_its_recorded_route(observed):
    """Each preset of ``_PRESET_RECIPES`` and ``_DIRECT_UNIT_PRESETS`` is driven
    with one artifact, selects itself, and is served or blocked as the fixture
    records; every pin is a census-observed recipe; a blocked recipe draft is
    blocked because its own recipe refuses the invocation."""
    assert _import_problems(observed.import_census, set(observed.scenarios), _table()) == []


def test_the_compat_adapter_refuses_only_its_pinned_cases(observed):
    assert observed.compat.refused == {
        name: entry["codes"] for name, entry in _table()["compat_refusals"].items()}
    assert observed.compat.observations


def test_the_sync_pipeline_adapter_adapts_every_parity_case(observed):
    """Every sync-pipeline parity case adapts, and each resolves concretely: the WSS
    Listen entry and the REST POST target among them."""
    assert observed.sync_pipeline.refused == {}
    assert observed.sync_pipeline.disagreements == []
    assert observed.sync_pipeline.observations
    assert not any(family == _UNRESOLVED for *_rest, family, _action in observed.sync_pipeline.observations)
    assert {(_SYNC_PIPELINE_PRODUCER, "root", "listener", "wss", "listen"),
            (_SYNC_PIPELINE_PRODUCER, "root", "target", REST_FAMILY, "post")} <= set(
        observed.sync_pipeline.observations)


def test_the_sync_pipeline_census_fails_on_a_new_adapter_pair():
    """A sync-pipeline case whose REST target changes verb is a new compat pair."""
    cases = copy.deepcopy(_sync_pipeline_cases())
    send = next(stage["config"] for stage in cases["wss_listen_rest_send"]["config"]["pipeline"]["stages"]
                if stage["kind"] == "send")
    assert send["action_type"] == "POST", send
    send["action_type"] = "DELETE"
    missing, _stale, _duplicate = _compare(set(_observe_sync_pipeline(cases).observations),
                                           _table()["rows"])
    assert missing == [(_SYNC_PIPELINE_PRODUCER, "root", "target", REST_FAMILY, "delete")], missing


# ---------------------------------------------------------------------------
# Constructor sites
# ---------------------------------------------------------------------------

_CONSTRUCTOR_MODELS = tuple(sorted(model.__name__ for model in _OPERATION_MODELS))


def _kind_constant(node):
    return isinstance(node, ast.Constant) and node.value in _OPERATION_KINDS


def _functions(tree):
    """(qualname, node) for every function and class body, outermost first."""
    found = []

    def visit(node, prefix):
        for child in ast.iter_child_nodes(node):
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                name = prefix + (child.name,)
                if not isinstance(child, ast.ClassDef):
                    found.append((".".join(name), child))
                visit(child, name)
            else:
                visit(child, prefix)

    visit(tree, ())
    return found


def _constructs(node):
    """Whether ``node`` itself is an operation-node constructor form."""
    if isinstance(node, ast.Dict):
        return any(isinstance(key, ast.Constant) and key.value == "kind" and _kind_constant(value)
                   for key, value in zip(node.keys, node.values))
    if isinstance(node, ast.Call):
        name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
        if name in _CONSTRUCTOR_MODELS:
            return True
        return name == "dict" and any(keyword.arg == "kind" and _kind_constant(keyword.value)
                                      for keyword in node.keywords)
    return False


def _dynamic_sites(tree, functions):
    """Functions building ``{"kind": <param>}`` that the module calls with a kind.

    The node's kind is a parameter (``sync_pipeline._binding_slots(binding, base,
    kind)``), so no literal kind appears at the dict. The construction is
    recognized from the two facts that make it one: the dict's ``kind`` is the
    function's own parameter, and some call of that function in the module passes
    an operation kind in that parameter's position or by its name.
    """
    builders = {}
    for qualname, node in functions:
        params = [arg.arg for arg in node.args.posonlyargs + node.args.args + node.args.kwonlyargs]
        kinds = {
            value.id
            for inner in ast.walk(node) if isinstance(inner, ast.Dict)
            for key, value in zip(inner.keys, inner.values)
            if isinstance(key, ast.Constant) and key.value == "kind"
            and isinstance(value, ast.Name) and value.id in params
        }
        if kinds:
            builders.setdefault(node.name, []).append((qualname, params, kinds))
    sites = set()
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
        for qualname, params, kinds in builders.get(name, ()):
            for kind in kinds:
                position = params.index(kind)
                if (position < len(node.args) and _kind_constant(node.args[position])) or any(
                        keyword.arg == kind and _kind_constant(keyword.value)
                        for keyword in node.keywords):
                    sites.add(qualname)
    return sites


def _constructor_sites(base=None, relative_to=None):
    """``module::function`` for every function that constructs an operation node.

    A construction is attributed to its INNERMOST enclosing function
    (``<module>`` at module level), so a new constructor in an already listed
    module is a new site.
    """
    base = base or (_ROOT / "src" / "boomi_mcp")
    relative_to = relative_to or _ROOT
    found = set()
    for path in sorted(base.rglob("*.py")):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        module = str(path.relative_to(relative_to))
        functions = _functions(tree)
        owned = set()
        for qualname, node in reversed(functions):
            for inner in ast.walk(node):
                if id(inner) in owned:
                    continue
                owned.add(id(inner))
                if _constructs(inner):
                    found.add("{0}::{1}".format(module, qualname))
        for inner in ast.walk(tree):
            if id(inner) not in owned and _constructs(inner):
                found.add("{0}::<module>".format(module))
        found.update("{0}::{1}".format(module, site) for site in _dynamic_sites(tree, functions))
    return found


def test_every_endpoint_constructor_module_has_a_census_route():
    """Keyed by SITE (module, enclosing function), not by module."""
    assert _constructor_sites() == set(_table()["constructor_sites"])


# ---------------------------------------------------------------------------
# Old executors
# ---------------------------------------------------------------------------


def _builtin_executors():
    """``module:name`` -> function for every ``emit_*`` recipe executor in the builtins.

    An executor is an ``emit_*`` function defined in a builtins module whose
    first parameter is typed with a recipe input model.
    """
    from boomi_mcp.recipes import builtins

    found = {}
    for info in pkgutil.iter_modules(builtins.__path__):
        module = importlib.import_module("{0}.{1}".format(builtins.__name__, info.name))
        for name, function in vars(module).items():
            if not (name.startswith("emit_") and inspect.isfunction(function)
                    and function.__module__ == module.__name__):
                continue
            params = list(inspect.signature(function).parameters)
            first = typing.get_type_hints(function).get(params[0]) if params else None
            if isinstance(first, type) and issubclass(first, RecipeInputBase):
                found["{0}:{1}".format(module.__name__, name)] = function
    return found


def _old_executor_problems(registry, table):
    """The registry under census runs only the catalogued executor of each version.

    The unregistered executors are DERIVED from the builtins against the static
    production catalogue (never against the registry under test) and pinned in
    the fixture both ways; none may be the executor of any descriptor the census
    runs, and each descriptor's executor must be its catalogue registration's.
    """
    from boomi_mcp.recipes.builtins.catalog import PRODUCTION_REGISTRATIONS

    catalogued = {(reg.recipe_id, reg.recipe_version): reg.executor
                  for reg in PRODUCTION_REGISTRATIONS}
    builtin = _builtin_executors()
    unregistered = {name for name, function in builtin.items()
                    if function not in set(catalogued.values())}
    problems = []
    if unregistered != set(table["unregistered_executors"]):
        problems.append(("unregistered executors", sorted(unregistered),
                         sorted(table["unregistered_executors"])))
    old = {builtin[name] for name in unregistered}
    for descriptor in registry.descriptors():
        if descriptor.entry_kind != "executable_recipe":
            continue
        executor = registry.executor_for(descriptor)
        pin = (descriptor.recipe_id, descriptor.recipe_version)
        if executor in old or executor is not catalogued.get(pin):
            problems.append(("executor", pin, getattr(executor, "__qualname__", repr(executor))))
    return problems


def test_unregistered_recipe_roots_stay_out_of_production_registration():
    assert _old_executor_problems(production_registry(), _table()) == []


# ---------------------------------------------------------------------------
# The census guard itself (non-vacuity) — each witness re-runs DISCOVERY
# ---------------------------------------------------------------------------


def _fanout_descriptor(registry):
    return next(d for d in registry.descriptors() if d.recipe_id == "boomi.compose.db_rest_fanout")


def _mutate_root(monkeypatch, module, name, mutate):
    """Replace a builtin root so every executor calling it emits a mutated body."""
    original = getattr(module, name)

    def mutant(*args, **kwargs):
        ir = original(*args, **kwargs)
        body = ir.model_dump(mode="json", exclude_none=True)
        mutate(body, *args)
        return ProcessIRV1.model_validate(body)

    monkeypatch.setattr(module, name, mutant)


def _branch(body):
    return next(step for step in body["body"]["steps"] if step["kind"] == "branch")


def _target_legs(branch):
    return [index for index, leg in enumerate(branch["legs"])
            if (leg.get("terminal") or {}).get("kind") == "target"]


def _stream_only(inp):
    from boomi_mcp.recipes.builtins import fanout

    return not any(mode == _CACHE for mode in fanout._handoff_modes_v2(inp).values())


def test_the_guard_fails_on_an_undispositioned_producer():
    """Discovery-level: a registry with one more executable descriptor makes
    discovery itself observe a producer the table has no rows for."""
    from boomi_mcp.recipes.builtins.catalog import PRODUCTION_REGISTRATIONS

    source = next(reg for reg in PRODUCTION_REGISTRATIONS
                  if reg.recipe_id == "boomi.archetype.database_to_api_sync")
    extra = dataclasses.replace(source, recipe_id="boomi.archetype.census_witness")
    registry = build_test_registry(tuple(PRODUCTION_REGISTRATIONS) + (extra,))
    missing, _stale, _duplicate = _compare(set(_observe_recipes(registry).observations),
                                           _table()["rows"])
    assert {key[0] for key in missing} == {"recipe:boomi.archetype.census_witness@1.0.0"}, missing


def test_the_guard_fails_on_a_new_method_or_pair(monkeypatch):
    """Discovery-level: a producer that starts emitting a new pair (its target
    pointed at the source's database Get) is observed by discovery, and the
    position grading sees the target no longer carries its method."""
    from boomi_mcp.recipes.builtins import database_to_api_sync as preset

    def to_source_get(body, _inp, keys):
        for step in body["body"]["steps"]:
            if step["kind"] == "target":
                step["operation_ref"] = "$ref:" + keys.db_get_operation

    _mutate_root(monkeypatch, preset, "_root", to_source_get)
    recipes = _observe_recipes()
    missing, _stale, _duplicate = _compare(set(recipes.observations), _table()["rows"])
    assert ("recipe:boomi.archetype.database_to_api_sync@1.0.0", "root", "target",
            "database", "get") in missing
    assert _disagreements(recipes.graded) != []


def test_the_guard_fails_on_a_new_example_terminal_and_on_a_vanished_one(tmp_path):
    """Discovery-level: a new example document appears, and an example
    directory disappears."""
    import shutil

    rows = _table()["rows"]
    for directory in _EXAMPLE_DIRS:
        shutil.copytree(_ROOT / directory, tmp_path / directory)
    copied = tmp_path / "examples/m8/composed_db_to_api_fanout.integration.json"
    (tmp_path / "examples/m8/new.integration.json").write_bytes(copied.read_bytes())
    grown = _observe_examples(tmp_path).observations
    missing, _stale, _duplicate = _compare(set(grown), [r for r in rows if r["producer"].startswith(
        ("example:", "retired:"))])
    assert {key[0] for key in missing} == {"example:examples/m8/new.integration.json"}, missing
    shrunk = _observe_examples(directories=_EXAMPLE_DIRS[:2]).observations
    _missing, stale, _duplicate = _compare(set(shrunk), [r for r in rows if r["producer"].startswith(
        ("example:", "retired:"))])
    assert stale and {key[0] for key in stale} <= {
        r["producer"] for r in rows if r["producer"].startswith("example:examples/m11/")}, stale


def test_the_constructor_scan_sees_every_constructor_form(tmp_path):
    """Non-vacuity of the scan: each constructor form, at each site, is found."""
    forms = {
        "literal.py": 'NODE = {"kind": "target", "operation_ref": "$ref:x"}\n',
        "call.py": 'def make():\n    return dict(kind="source", operation_ref="$ref:x")\n',
        "model.py": 'class A:\n    def make(self):\n        return SourceEndpointV1(a=1)\n',
        "listener.py": 'def entry():\n    return {"kind": "listener", "operation_ref": "$ref:x"}\n',
        "call_node.py": 'def call():\n    return ConnectorCallNodeV1(operation_ref="$ref:x")\n',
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
        "nested.py": ('def outer():\n'
                      '    def inner():\n'
                      '        return {"kind": "target"}\n'
                      '    return inner\n'),
    }
    for name, text in forms.items():
        (tmp_path / name).write_text(text, encoding="utf-8")
    assert _constructor_sites(tmp_path, tmp_path) == {
        "literal.py::<module>", "call.py::make", "model.py::A.make", "listener.py::entry",
        "call_node.py::call", "dynamic.py::slot", "dynamic_keyword.py::slot",
        "nested.py::outer.inner"}


def test_a_new_constructor_in_a_listed_module_is_a_new_site(tmp_path):
    """The probe's case: a brand-new endpoint constructor appended to a module the
    table already lists is a site the table does not name."""
    listed = "src/boomi_mcp/recipes/builtins/fanout.py"
    target = tmp_path / listed
    target.parent.mkdir(parents=True)
    target.write_text((_ROOT / listed).read_text(encoding="utf-8") + (
        '\n\ndef _brand_new_sftp_target(op):\n'
        '    return {"kind": "target", "connection_ref": "$ref:sftp", "operation_ref": op}\n'),
        encoding="utf-8")
    found = _constructor_sites(tmp_path / "src", tmp_path)
    assert found - set(_table()["constructor_sites"]) == {listed + "::_brand_new_sftp_target"}


def test_every_unit_is_compiled_so_a_dangling_connection_fails(monkeypatch):
    """ARC-3(a): a STREAM-only fan-out whose second target names a connection no
    component provides is refused by the compiler, and the census sees it."""
    from boomi_mcp.recipes.builtins import fanout

    def dangle(body, inp, _keys):
        if _stream_only(inp):
            branch = _branch(body)
            branch["legs"][_target_legs(branch)[1]]["terminal"]["connection_ref"] = \
                "$ref:missing_connection"

    _mutate_root(monkeypatch, fanout, "_root_v2", dangle)
    bad = _disagreements(_observe_recipes().graded)
    assert bad and not any(row[1].startswith("cache_staged:") for row in bad), bad
    assert all(_compile_only(row[4]) == ("PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND",)
               for row in bad), bad


def test_a_dropped_fanout_leg_fails_the_position_grading(monkeypatch):
    """ARC-3(b): a STREAM-only fan-out that drops its second target leg compiles
    clean and keeps the census key SET (another scenario still emits the pair),
    so only the positional grading sees it."""
    from boomi_mcp.recipes.builtins import fanout

    def drop(body, inp, _keys):
        if _stream_only(inp):
            branch = _branch(body)
            branch["legs"][_target_legs(branch)[1]] = {
                "steps": [{"kind": "message", "text": "dropped"}], "terminal": {"kind": "stop"}}

    baseline = set(_observe_recipes().observations)
    _mutate_root(monkeypatch, fanout, "_root_v2", drop)
    recipes = _observe_recipes()
    bad = _disagreements(recipes.graded)
    assert set(recipes.observations) == baseline
    assert bad and all(codes == () for *_rest, codes in bad), bad


def _without_destinations(graded):
    """The rows as the grading saw them before destinations were graded."""
    return [(producer, scenario,
             None if asked is None else [(handoff, method, None) for handoff, method, _d in asked],
             emitted, codes)
            for producer, scenario, asked, emitted, codes in graded]


def test_a_leg_that_calls_an_earlier_legs_destination_fails_the_grading(monkeypatch):
    """ARC-189 B: a fan-out whose second target leg calls the FIRST leg's connection
    and operation, whenever the two legs share a method, keeps every handoff and
    method, keeps the census key set, compiles and normalizes clean, so only the
    per-position destination grade sees a process that calls one destination
    twice and never the other."""
    from boomi_mcp.recipes.builtins import fanout

    def share_destination(body, inp, _keys):
        if inp.targets[0].method == inp.targets[1].method:
            branch = _branch(body)
            first, second = _target_legs(branch)[:2]
            for field in ("connection_ref", "operation_ref"):
                branch["legs"][second]["terminal"][field] = branch["legs"][first]["terminal"][field]

    baseline = set(_observe_recipes().observations)
    _mutate_root(monkeypatch, fanout, "_root_v2", share_destination)
    recipes = _observe_recipes()
    bad = _disagreements(recipes.graded)
    assert set(recipes.observations) == baseline
    assert bad and all(row[0] == "recipe:boomi.compose.db_rest_fanout@2.0.0" for row in bad), bad
    assert all(codes == () for *_rest, codes in bad), bad
    assert _disagreements(_without_destinations(bad)) == []


def test_the_destination_grade_reads_the_material_not_the_key_derivation():
    """Non-vacuity of the destination comparison on a fixed two-target input: the
    expectation per position comes from the material entry with that position's
    part_key, a swapped path or base URL fails, and two positions calling one
    operation fail even where the material cannot tell them apart."""
    raw = {"source": {"part_key": "src"}, "targets": [
        {"part_key": "a", "method": "POST"}, {"part_key": "b", "method": "POST"}]}
    material = {"targets": [
        {"part_key": "b", "connection": {"base_url": "https://b"}, "operation": {"path": "/b"}},
        {"part_key": "a", "connection": {"base_url": "https://a"}, "operation": {"path": "/a"}}]}
    configs = {"ca": {"base_url": "https://a"}, "cb": {"base_url": "https://b"},
               "oa": {"path": "/a", "connection_ref_key": "ca"},
               "ob": {"path": "/b", "connection_ref_key": "cb"}}

    def emitted(*legs):
        return [(_STREAM, "get", _destination(configs, "$ref:src_op", "$ref:src_conn"))] + [
            (_STREAM, "post", _destination(configs, "$ref:" + op, "$ref:" + conn)) for conn, op in legs]

    asked = _asked_positions(raw, material=material)
    assert not _position_mismatch(asked, emitted(("ca", "oa"), ("cb", "ob")))
    for legs in ((("cb", "ob"), ("ca", "oa")), (("ca", "oa"), ("ca", "oa")),
                 (("ca", "oa"), ("ca", "ob")), (("ca", "oa"), ("cb", "oa"))):
        assert _position_mismatch(asked, emitted(*legs)), legs
    same = {"targets": [dict(entry, connection={"base_url": "https://x"}, operation={"path": "/x"})
                        for entry in material["targets"]]}
    configs.update({"cx": {"base_url": "https://x"}, "ox": {"path": "/x", "connection_ref_key": "cx"},
                    "oy": {"path": "/x", "connection_ref_key": "cx"}})
    asked = _asked_positions(raw, material=same)
    assert not _position_mismatch(asked, emitted(("cx", "ox"), ("cx", "oy")))
    assert _position_mismatch(asked, emitted(("cx", "ox"), ("cx", "ox")))


def test_a_process_key_normalization_refuses_fails_the_grading(monkeypatch):
    """ARC-189 A: a fan-out that emits its process unit (and its process
    requirement) under the SOURCE CONNECTION's key passes the engine's
    contribution validation, keeps the census key set, every position and a clean
    bare compile, so only the normal normalization path — whose composition
    refuses a process unit claiming a supporting component's key with
    RECIPE_PATCH_CONFLICT — sees it."""
    from boomi_mcp.recipes.builtins import fanout

    envelope, requirement = fanout.ProcessComponentEnvelopeV1, fanout.RequireProcessV1
    claimed = {}

    def source_keyed_envelope(**fields):
        # The fan-out lists the source connection first among the root's edges.
        source, *rest = fields["depends_on"]
        claimed["key"] = source
        return envelope(**dict(fields, component_key=source, depends_on=tuple(rest)))

    def source_keyed_requirement(**fields):
        return requirement(**dict(fields, process_key=claimed["key"]))

    baseline = set(_observe_recipes().observations)
    monkeypatch.setattr(fanout, "ProcessComponentEnvelopeV1", source_keyed_envelope)
    monkeypatch.setattr(fanout, "RequireProcessV1", source_keyed_requirement)
    recipes = _observe_recipes()
    bad = _disagreements(recipes.graded)
    assert set(recipes.observations) == baseline
    assert bad and all(row[0] == "recipe:boomi.compose.db_rest_fanout@2.0.0" for row in bad), bad
    assert all(_compile_only(codes) == () and not _position_mismatch(asked, emitted)
               for _p, _s, asked, emitted, codes in bad), bad
    assert all(_NORMALIZATION + "RECIPE_PATCH_CONFLICT" in codes for *_rest, codes in bad), bad


def test_an_executor_that_emits_no_unit_fails_the_position_grading():
    """L3C-189-3: an executor that returns an EMPTY tuple for all-stream DELETE
    fan-outs passes the engine's contribution validation, keeps the scenario
    counts and (through the cache-staged runs) the census key set, so only a
    graded row for the missing unit sees the scenarios it made disappear."""
    from boomi_mcp.recipes.builtins import fanout

    real = production_registry()

    class Silent:
        def __getattr__(self, name):
            return getattr(real, name)

        def executor_for(self, descriptor):
            executor = real.executor_for(descriptor)
            if descriptor.recipe_id != "boomi.compose.db_rest_fanout":
                return executor

            def run(inp):
                if _stream_only(inp) and all(t.method == "DELETE" for t in inp.targets):
                    return ()
                return executor(inp)

            return run

    baseline = _observe_recipes()
    recipes = _observe_recipes(Silent())
    assert recipes.scenarios == baseline.scenarios
    assert set(recipes.observations) == set(baseline.observations)
    bad = _disagreements(recipes.graded)
    assert len(bad) == 6, bad
    assert all(emitted == [] and codes == () and asked for _p, _s, asked, emitted, codes in bad), bad


def test_a_recipe_backed_import_is_graded_against_the_requested_method(monkeypatch):
    """L3C-189-2: an importer that swaps PUT and DELETE while generating the
    http_listener_to_rest invocation leaves the preset states and the census key
    set unchanged (both verbs are still emitted), so only grading against the
    method the ARTIFACT requested sees it."""
    original = _import._recipe_invocation_draft

    def swapped(preset, params, name, gaps):
        draft = original(preset, params, name, gaps)
        for invocation in draft["intent"]["invocations"]:
            target = invocation["raw_input"].get("target") or {}
            target["method"] = {"PUT": "DELETE", "DELETE": "PUT"}.get(
                target.get("method"), target.get("method"))
        return draft

    baseline = _observe_import_drafts()
    monkeypatch.setattr(_import, "_recipe_invocation_draft", swapped)
    drafts = _observe_import_drafts()
    assert drafts.states == baseline.states
    assert set(drafts.observations) == set(baseline.observations)
    bad = _disagreements(drafts.graded)
    assert sorted(row[1].split(":")[1] for row in bad) == ["DELETE", "PUT"], bad
    assert all(row[0] == "import:http_listener_to_rest" for row in bad), bad


def test_a_malformed_contribution_is_refused_as_the_engine_refuses_it():
    """ARC-3(c): an executor that returns a LIST repeating a contribution is
    refused by the engine's contribution validation, so discovery records a
    refused scenario instead of observing it."""
    real = production_registry()

    class Duplicating:
        def __getattr__(self, name):
            return getattr(real, name)

        def executor_for(self, descriptor):
            executor = real.executor_for(descriptor)
            if descriptor.recipe_id != "boomi.compose.db_rest_fanout":
                return executor
            return lambda inp: list(executor(inp)) + [executor(inp)[0]]

    bad = _disagreements(_observe_recipes(Duplicating()).graded)
    assert bad and all(row[0].startswith("recipe:boomi.compose.db_rest_fanout") for row in bad)
    assert all(row[4] == ("RECIPE_CONTRIBUTION_INVALID",) for row in bad), bad


def test_a_cache_staged_leg_at_a_later_position_is_graded(monkeypatch):
    """ARC-3(d): a regression confined to a document_cache target at position >= 1
    (its cache_get dropped) is caught, because staging is generated at every
    target position."""
    from boomi_mcp.recipes.builtins import fanout

    def unstage_late(body, inp, keys):
        modes = fanout._handoff_modes_v2(inp)
        late = {"$ref:" + operation for index, (part, _conn, operation) in enumerate(keys.targets)
                if index >= 1 and modes[inp.targets[index].part_key] == _CACHE}
        for leg in _branch(body)["legs"]:
            if (leg.get("terminal") or {}).get("operation_ref") in late:
                leg["steps"] = []

    _mutate_root(monkeypatch, fanout, "_root_v2", unstage_late)
    bad = _disagreements(_staged_rows(_observe_recipes().graded))
    assert bad and all(row[1].split(":")[2] != "0" for row in bad), bad


@pytest.mark.parametrize("mutation", ["add_recipe_preset", "direct_add", "repoint"])
def test_the_import_census_fails_when_a_preset_table_changes(monkeypatch, mutation):
    """ARC-4(a/c), discovery-level: a preset added to either table without an
    artifact, a recipe preset moved to the direct-unit table, or a preset
    repointed at another recipe each makes the import census fail."""
    if mutation == "add_recipe_preset":
        monkeypatch.setattr(_import, "_PRESET_RECIPES", dict(
            _import._PRESET_RECIPES, api_to_sftp_sync=("boomi.compose.db_rest_fanout", "2.0.0")))
    elif mutation == "direct_add":
        monkeypatch.setattr(_import, "_DIRECT_UNIT_PRESETS",
                            frozenset(_import._DIRECT_UNIT_PRESETS | {"database_to_api_sync"}))
    else:
        monkeypatch.setattr(_import, "_PRESET_RECIPES", dict(
            _import._PRESET_RECIPES,
            http_listener_to_rest=("boomi.archetype.http_listener_to_db", "1.0.0")))
    recipes = {"recipe:{0}@{1}".format(d.recipe_id, d.recipe_version)
               for d in production_registry().descriptors() if d.entry_kind == "executable_recipe"}
    assert _import_problems(_observe_import_drafts(), recipes, _table()) != []


def test_an_operation_node_outside_the_endpoint_roles_is_censused(monkeypatch):
    """ARC-8(a): the dead-letter arm emits connector_calls and the listener
    recipes a listener entry; pointing the dead-letter send at the source Get, or
    the listener entry at the target's write operation, is caught."""
    from boomi_mcp.recipes.builtins import database_to_api_sync as preset
    from boomi_mcp.recipes.builtins import http_listener_to_db as listener

    def dlq_send_to_get(body, _inp, keys):
        if keys.dlq_cache is not None:
            guard = [s for s in body["body"]["steps"] if s["kind"] == "try_catch"][1]
            guard["try_body"]["steps"][0]["operation_ref"] = "$ref:" + keys.db_get_operation

    def listen_on_target(body, *_args):
        steps = body["body"]["steps"]
        steps[0]["operation_ref"] = next(s for s in steps if s["kind"] == "target")["operation_ref"]

    _mutate_root(monkeypatch, preset, "_root", dlq_send_to_get)
    bad = _disagreements(_observe_recipes().graded)
    assert bad and all("_dlq_on_" in row[1] for row in bad), bad
    monkeypatch.undo()
    _mutate_root(monkeypatch, listener, "listener_root", listen_on_target)
    recipes = _observe_recipes()
    missing, _stale, _duplicate = _compare(set(recipes.observations), _table()["rows"])
    assert ("recipe:boomi.archetype.http_listener_to_db@1.0.0", "root", "listener",
            "database", "send") in missing
    assert any("PROCESS_IR_REFERENCE_LISTENER_OPERATION_INVALID" in row[4]
               for row in _disagreements(recipes.graded))


def test_an_unexercised_optional_arm_fails(monkeypatch):
    """ARC-8(a): drop the frozen cases that set ``reliability.dlq`` and the arm
    is no longer exercised, so the arm check fails."""
    frozen = _frozen_recipe_invocations()
    monkeypatch.setattr(sys.modules[__name__], "_frozen_recipe_invocations", lambda: [
        entry for entry in frozen if "dlq" not in entry[1]["raw_input"].get("reliability", {})])
    uncovered = _uncovered_arms(_observe_recipes(), production_registry(), _table())
    assert "recipe:boomi.archetype.database_to_api_sync@1.0.0:reliability/dlq" in uncovered


def test_the_compat_census_fails_on_a_new_adapter_pair(monkeypatch):
    """ARC-8(b): a compat binding that changes verb is a new compat pair."""
    import test_process_ir_flow_sequence_codec as codec

    bindings = copy.deepcopy(codec._SHARED["bindings"])
    bindings["$ref:rest_op_b"]["action_type"] = "DELETE"
    monkeypatch.setitem(codec._SHARED, "bindings", bindings)
    missing, _stale, _duplicate = _compare(set(_observe_compat().observations), _table()["rows"])
    assert {key[0] for key in missing} == {_COMPAT_PRODUCER}
    assert all(key[-1] == "delete" for key in missing), missing


@pytest.mark.parametrize("name", ["emit_api_to_api_sync", "emit_api_to_database_sync",
                                  "emit_db_rest_fanout"])
def test_an_old_executor_registered_at_a_production_version_fails(name):
    """ARC-8(c): the census registry running an unregistered builtin executor in
    place of the catalogued one fails, whichever old executor it is."""
    old = _builtin_executors()[next(k for k in _table()["unregistered_executors"]
                                    if k.endswith(":" + name))]
    real = production_registry()

    class Substituted:
        def __getattr__(self, attribute):
            return getattr(real, attribute)

        def executor_for(self, descriptor):
            if descriptor.recipe_id == "boomi.compose.db_rest_fanout":
                return old
            return real.executor_for(descriptor)

    assert _old_executor_problems(Substituted(), _table()) != []


def test_a_duplicate_or_admitted_retired_row_fails():
    """ARC-8(d): a retired row repeated is a duplicate, and a retired row whose
    pair the compiler admits in its role fails its refusal witness."""
    rows = _table()["rows"]
    retired = next(row for row in rows if _is_retired(row))
    _missing, _stale, duplicate = _compare(set(), rows + [copy.deepcopy(retired)])
    assert duplicate == [_key(retired)]
    admitted = {"producer": "retired:fabricated", "site": "root", "role": "source",
                "family": DATABASE_FAMILY, "action": "get", "disposition": "retired-with-rationale",
                "rationale": "fabricated"}
    assert _retired_problems([admitted]) == [_key(admitted)]
    assert _retired_problems([row for row in rows if _is_retired(row)]) == []


# ---------------------------------------------------------------------------
# L3C-189-r11-2/3: expectations from the raw input, observations from the emitter
# ---------------------------------------------------------------------------

_ARTIFACT_PATH, _MOVED_PATH = "/v1/customers", "/another-destination"
_ARTIFACT_BASE, _MOVED_BASE = "https://target.example.com", "https://elsewhere.example.com"


def _retargeted(node, old, new):
    if isinstance(node, dict):
        return {key: _retargeted(value, old, new) for key, value in node.items()}
    if isinstance(node, list):
        return [_retargeted(value, old, new) for value in node]
    return new if node == old else node


def _import_disagreements(drafts, preset):
    return [row for row in _disagreements(drafts.graded) if row[0] == "import:" + preset]


@pytest.mark.parametrize("field", ["path", "base_url"])
@pytest.mark.parametrize("preset", ["api_to_api_sync", "http_listener_to_rest"],
                         ids=["direct_unit", "recipe_backed"])
def test_an_import_that_moves_the_requested_destination_fails_the_grading(monkeypatch, preset, field):
    """L3C-189-r11-2: an importer whose served output calls another route than
    the artifact's target — the direct api_to_api_sync draft's components, or a
    recipe-backed invocation's material — still compiles and keeps every pair,
    so only grading against the ARTIFACT's own base_url and path sees it."""
    import test_integration_import

    old = _import_artifacts()[preset]()["target"][field]
    new = {"path": _MOVED_PATH, "base_url": _MOVED_BASE}[field]
    assert old != new
    original_act = test_integration_import.act
    original_recipe = _import._recipe_invocation_draft

    def moved_act(*args, **kwargs):
        response = original_act(*args, **kwargs)
        if response.get("authoring_request_draft"):
            response = dict(response)
            response["authoring_request_draft"] = _retargeted(
                response["authoring_request_draft"], old, new)
        return response

    def moved_recipe(*args, **kwargs):
        return _retargeted(original_recipe(*args, **kwargs), old, new)

    baseline = _observe_import_drafts()
    assert [row for row in baseline.graded if row[0] == "import:" + preset]
    assert _import_disagreements(baseline, preset) == []
    monkeypatch.setattr(test_integration_import, "act", moved_act)
    monkeypatch.setattr(_import, "_recipe_invocation_draft", moved_recipe)
    drafts = _observe_import_drafts()
    assert drafts.states == baseline.states
    assert set(drafts.observations) == set(baseline.observations)
    bad = _import_disagreements(drafts, preset)
    assert bad and all(codes == () for *_rest, codes in bad), bad


def test_the_artifact_destination_reads_the_artifact_not_the_draft():
    """Non-vacuity of the expectation itself: it follows the artifact, and a
    non-REST target fixes only the wiring."""
    artifact = _import_artifacts()["api_to_api_sync"]()
    assert _artifact_destination(artifact) == (
        ("base_url", _ARTIFACT_BASE), ("path", _ARTIFACT_PATH), ("wired", "yes"))
    artifact["target"]["path"] = _MOVED_PATH
    assert ("path", _MOVED_PATH) in _artifact_destination(artifact)
    assert _artifact_destination(_import_artifacts()["api_to_database_sync"]()) == (("wired", "yes"),)


def test_the_sync_pipeline_census_reads_the_pair_the_adapter_hands_the_emitter(monkeypatch):
    """L3C-189-r11-3: an adapter that rewrites the target requirement's verb
    changes what is emitted while the input stage is untouched. The observation
    follows the requirement, and the requirement/stage split is a disagreement."""
    from boomi_mcp.compiler.process_ir.legacy_adapters import sync_pipeline as _sync

    baseline = _observe_sync_pipeline()
    assert baseline.disagreements == []
    original = _sync.adapt_sync_pipeline

    def rewritten(core):
        adapted = original(core)
        requirements = tuple(
            r.model_copy(update={"action_type": "DELETE"})
            if r.action_type and r.action_type.upper() == "POST" else r
            for r in adapted.symbol_requirements)
        return adapted.model_copy(update={"symbol_requirements": requirements})

    monkeypatch.setattr(_sync, "adapt_sync_pipeline", rewritten)
    observed_now = _observe_sync_pipeline()
    assert (_SYNC_PIPELINE_PRODUCER, "root", "target", REST_FAMILY, "delete") in set(observed_now.observations)
    assert (_SYNC_PIPELINE_PRODUCER, "root", "target", REST_FAMILY, "post") not in set(observed_now.observations)
    assert observed_now.disagreements and all(
        asked[1] == "post" and emitted[1] == "delete"
        for *_where, asked, emitted in observed_now.disagreements), observed_now.disagreements


# ---------------------------------------------------------------------------
# L3C-189-r12-1/2: every expectation is frozen from the input before the
# producer runs, and keyed by input position — never by producer output
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("field", ["path", "base_url"])
@pytest.mark.parametrize("preset", ["api_to_api_sync", "http_listener_to_rest"],
                         ids=["direct_unit", "recipe_backed"])
def test_an_importer_that_rewrites_its_artifact_in_place_fails_the_grading(monkeypatch, preset, field):
    """L3C-189-r12-1: an importer that rewrites the artifact it is handed moves the
    served route; the expectation was frozen before the call, so it does not move."""
    import test_integration_import

    new = {"path": _MOVED_PATH, "base_url": _MOVED_BASE}[field]
    original_act = test_integration_import.act

    def rewriting_act(kind, artifact, *args, **kwargs):
        target = artifact.get("target")
        if isinstance(target, dict) and field in target:
            target[field] = new
        return original_act(kind, artifact, *args, **kwargs)

    monkeypatch.setattr(test_integration_import, "act", rewriting_act)
    drafts = _observe_import_drafts()
    bad = _import_disagreements(drafts, preset)
    assert bad and all(codes == () for *_rest, codes in bad), bad


def _rewired_target(adapted):
    """The adapted pipeline with its target calling the SOURCE's operation."""
    dumped = adapted.process_ir.model_dump(mode="json", exclude_none=True)
    nodes = []

    def walk(node):
        if isinstance(node, dict):
            if node.get("kind") in ("source", "listener", "target") and "operation_ref" in node:
                nodes.append(node)
            for value in node.values():
                walk(value)
        elif isinstance(node, list):
            for value in node:
                walk(value)

    walk(dumped["body"])
    source, target = nodes[0], nodes[-1]
    assert source is not target and target["kind"] == "target"
    target["operation_ref"] = source["operation_ref"]
    return adapted.model_copy(update={"process_ir": parse_process_ir_v1(dumped)})


def test_a_target_wired_to_the_source_requirement_is_a_disagreement(monkeypatch):
    """L3C-189-r12-2: wiring soap_fetch_rest_send's REST target to the SOAP
    source's requirement changes the emitted pair at the target position; the
    expectation is that position's input stage, so the census sees it."""
    from boomi_mcp.compiler.process_ir.legacy_adapters import sync_pipeline as _sync

    name = "soap_fetch_rest_send"
    cases = {name: _sync_pipeline_cases()[name]}
    baseline = _observe_sync_pipeline(cases)
    assert baseline.disagreements == [] and len(baseline.observations) == 2
    source_pair, target_pair = (row[3:] for row in baseline.observations)
    assert source_pair != target_pair
    original = _sync.adapt_sync_pipeline
    monkeypatch.setattr(_sync, "adapt_sync_pipeline", lambda core: _rewired_target(original(core)))
    rewired = _observe_sync_pipeline(cases)
    assert [row[3:] for row in rewired.observations] == [source_pair, source_pair]
    assert rewired.disagreements == [(name, "root", "target", target_pair, source_pair)]


def test_a_recipe_run_that_rewrites_its_input_in_place_fails_the_grading(monkeypatch):
    """L3C-189-r12-1 sibling: a preparer or executor that rewrites the raw input
    it runs on moves the emitted verb; the expectation was frozen from a copy
    validated BEFORE the run, so the swap is a disagreement."""
    module = sys.modules[__name__]
    original = module._run_recipe
    swaps = []

    def rewriting(registry, descriptor, raw, material, base):
        for target in _input_targets(raw):
            if isinstance(target.get("method"), str) and target["method"].upper() == "POST":
                target["method"] = "PUT"
                swaps.append(descriptor.recipe_id)
        return original(registry, descriptor, raw, material, base)

    baseline = _observe_recipes()
    assert _disagreements(baseline.graded) == []
    monkeypatch.setattr(module, "_run_recipe", rewriting)
    swapped = _observe_recipes()
    assert swaps
    bad = [row for row in _disagreements(swapped.graded) if row[0].startswith("recipe:")]
    assert bad and {row[0].split(":")[1].split("@")[0] for row in bad} <= set(swaps), bad


# ---------------------------------------------------------------------------
# ARC-189-r3-4/5/6: a refusal needs a row to ride on, a destination is graded
# beside its pair, and cited evidence must belong to the row's own pair
# ---------------------------------------------------------------------------


def test_a_dropped_process_unit_with_a_kept_constraint_is_a_graded_refusal():
    """ARC-189-r3-4: stub_minimal asks for no positions, so an executor that drops
    its process unit but keeps its RequireProcessV1 contribution left no row for
    normal authoring's refusal codes to ride on and graded clean. The executor is
    swapped at the registry, so the census run and the engine's normal path both
    see the dropped unit."""
    real = production_registry()
    stub = "boomi.archetype.stub_minimal"

    class Dropping:
        def __getattr__(self, name):
            return getattr(real, name)

        def executor_for(self, descriptor):
            executor = real.executor_for(descriptor)
            if descriptor.recipe_id != stub:
                return executor
            return lambda inp: tuple(c for c in executor(inp) if c.contribution_kind != "process_unit")

    assert _disagreements(_observe_recipes().graded) == []
    bad = _disagreements(_observe_recipes(Dropping()).graded)
    assert bad and all(row[0].startswith("recipe:" + stub + "@") for row in bad), bad
    assert all(asked == [] and emitted == [] and codes and all(c.startswith(_NORMALIZATION) for c in codes)
               for _p, _s, asked, emitted, codes in bad), bad


def _rewired_refs(fields):
    """An adapter wrapper whose TARGET node calls the SOURCE's refs named in ``fields``."""
    from boomi_mcp.compiler.process_ir.legacy_adapters import sync_pipeline as _sync

    original = _sync.adapt_sync_pipeline

    def rewired(core):
        adapted = original(core)
        dumped = adapted.process_ir.model_dump(mode="json", exclude_none=True)
        source, target = dumped["body"]["steps"][0], dumped["body"]["steps"][-2]
        assert source["kind"] == "source" and target["kind"] == "target"
        for field in fields:
            target[field] = source[field]
        return adapted.model_copy(update={"process_ir": parse_process_ir_v1(dumped)})

    return rewired


@pytest.mark.parametrize("fields", [("connection_ref", "operation_ref"), ("connection_ref",), ("operation_ref",)],
                         ids=["both", "connection", "operation"])
def test_a_target_wired_to_the_source_destination_is_a_disagreement_beside_an_equal_pair(monkeypatch, fields):
    """ARC-189-r3-5: soap_fetch_soap_send has SOAP EXECUTE at both positions, so
    rewiring the target to the source's refs changes the emitted destination
    while every (family, action) pair stays put; only the selector grade sees it."""
    from boomi_mcp.compiler.process_ir.legacy_adapters import sync_pipeline as _sync

    name = "soap_fetch_soap_send"
    cases = {name: _sync_pipeline_cases()[name]}
    baseline = _observe_sync_pipeline(cases)
    assert baseline.disagreements == []
    assert _observe_sync_pipeline().disagreements == []
    monkeypatch.setattr(_sync, "adapt_sync_pipeline", _rewired_refs(fields))
    rewired = _observe_sync_pipeline(cases)
    assert rewired.observations == baseline.observations
    assert [d[:3] for d in rewired.disagreements] == [(name, "root", "target destination")], rewired.disagreements


def test_a_listener_source_is_graded_by_its_operation_alone():
    """ARC-189-r3-5: a listener stage names no connection, and the emitted listener
    node none either, so the destination grade is clean across the WSS cases."""
    cases = {name: case for name, case in _sync_pipeline_cases().items() if name.startswith("wss_listen")}
    assert cases
    observed = _observe_sync_pipeline(cases)
    assert observed.disagreements == [] and observed.refused == {}, observed


def test_cited_evidence_must_belong_to_the_rows_own_pair():
    """ARC-189-r3-6: the REST DELETE row's provenance swapped for the PUT capture's,
    or its registry citation for another verb or a verb with no record, is a problem."""
    table = _table()
    assert _reference_problems(table) == []
    delete_row = next(r for r in table["rows"] if r["disposition"] == "registered-with-evidence"
                      and r["action"] == "delete")
    put_provenance = "tests/fixtures/boomi/connector_replay/captures/cap155-e6-put-attested/PROVENANCE.md"
    delete_provenance = "tests/fixtures/boomi/connector_replay/captures/cap155-e5-delete-attested/PROVENANCE.md"
    assert delete_provenance in delete_row["evidence"]
    for old, new, why in (
            (delete_provenance, put_provenance, "provenance does not name the row's action"),
            ("registry_v1.json DELETE evidence record", "registry_v1.json PUT evidence record",
             "registry citation names another action"),
            ("registry_v1.json DELETE evidence record", "registry_v1.json GET evidence record",
             "registry citation names another action")):
        mutated = copy.deepcopy(table)
        target = next(r for r in mutated["rows"] if _key(r) == _key(delete_row))
        target["evidence"] = target["evidence"].replace(old, new)
        assert target["evidence"] != delete_row["evidence"]
        assert any(problem[0] == why for problem in _reference_problems(mutated)), (old, new, why)
    # a citation that matches its row but names a verb the registry holds no record for
    mutated = copy.deepcopy(table)
    target = next(r for r in mutated["rows"] if _key(r) == _key(delete_row))
    target["action"] = "get"
    target["evidence"] = target["evidence"].replace("DELETE evidence record", "GET evidence record")
    assert any(problem[0] == "registry has no such evidence record"
               for problem in _reference_problems(mutated))
