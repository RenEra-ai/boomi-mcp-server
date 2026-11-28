"""#184: which references name ONE component, on the route a caller reaches.

QA round r3 (QA-184-s1-r3-01, report `agents/reports/2026-09-13-issue-184-stage2-r3.md`)
measured that two component-plan specs binding one existing document cache validated
as two caches through `build_integration`: the plan-time symbol table gives every key
its own placeholder id, and the canonical cache spelling grouped by that id. The request
shapes below are that round's probes, authored from the served request and component
templates. Expected codes and pointers are the ones the report states, never this
implementation's output.

The binding authority is the builder's own (`reused_keys_for_components`, the one
`_will_reuse_at_apply` predicate), read from declared bindings only.
"""

from __future__ import annotations

import ast
import copy
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest

_HERE = Path(__file__).resolve().parent
_ROOT = _HERE.parent
for _p in (str(_ROOT), str(_ROOT / "src"), str(_HERE)):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from boomi_mcp.authoring import process_ir_effects  # noqa: E402
from boomi_mcp.authoring.process_ir_effects import (  # noqa: E402
    INERT_REUSED,
    derive_subprocess_effect,
    resolve_process_ir_effect_declarations,
    subprocess_inert_reasons,
)
from boomi_mcp.authoring.workflow import plan_authoring_request_v1  # noqa: E402
from boomi_mcp.categories import integration_builder  # noqa: E402
from boomi_mcp.categories.components import _shared  # noqa: E402
from boomi_mcp.categories.integration_builder import (  # noqa: E402
    ComponentWriteConflictError,
    build_integration_action,
    canonical_roots_reused_at_apply,
    declared_bindings_for_components,
)
from boomi_mcp.compiler.process_ir.contracts import component_identity  # noqa: E402
from boomi_mcp.compiler.process_ir.semantic_validation.context import (  # noqa: E402
    canonical_cache_refs,
)
from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import (  # noqa: E402
    validate_process_ir,
)
from boomi_mcp.errors import (  # noqa: E402
    PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE,
    PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
)
from boomi_mcp.models.authoring_workflow import (  # noqa: E402
    AuthoringRequestV1,
    ProcessIRStateEffectDeclarationV1,
    ProcessIRStateReferenceV1,
    ProcessIRSubprocessEffectDeclarationV1,
)
from boomi_mcp.models.integration_models import IntegrationComponentSpec  # noqa: E402
from boomi_mcp.models.process_ir import parse_process_ir_v1  # noqa: E402
from boomi_mcp.recipes.materialization import build_symbol_table  # noqa: E402

# The #158 deployment suite's two autouse fixtures, imported so they apply here too: the build
# registry is restored after each test, and the metadata pager is stubbed, because unstubbed
# over a MagicMock client it never terminates (the wave-review witnesses at the end of this
# module drive the public dispatcher).
from test_issue_158_listener_deployment import (  # noqa: E402,F401
    _PROFILE,
    _ApplyBoundary,
    _no_live_metadata_queries,
    _registry_restored,
    _request,
    _typed_build,
    _unit,
)
from test_issue_184_child_entries import _symbols  # noqa: E402
from test_issue_184_child_state_transfer import (  # noqa: E402
    _SETS_K,
    _WAITS_AND_ABORTS,
    _call_then_read,
)

_MISMATCH = "PROCESS_IR_SEMANTIC_PROFILE_MISMATCH"
_WRITER_MISSING = "PROCESS_IR_SEMANTIC_LINEAGE_CACHE_WRITER_MISSING"
#: The existing document cache the QA round named (created and executed green in round e0).
_CACHE_ID = "0370d8d8-2c63-42d7-ae11-9aa5bbf64262"


# ---------------------------------------------------------------------------
# The QA round's alias probes, through the typed plan entry
# ---------------------------------------------------------------------------


def _profile(key, field):
    return {"key": key, "type": "profile.json", "name": key, "action": "create", "config": {
        "component_type": "profile.json", "profile_type": "json.generated", "component_name": key,
        "root": {"name": "Root", "kind": "object", "children": [
            {"name": field, "kind": "simple", "data_type": "character", "required": False}]}}}


def _get(key, client):
    return {"key": key, "type": "connector-action", "name": key, "action": "create",
            "depends_on": ["conn", "p_client"], "config": {
                "component_type": "connector-action", "connector_type": "rest",
                "operation_mode": "execute", "component_name": key, "connection_ref_key": "conn",
                "method": "GET", "path": "/admin/cdscm/api/v1/clients/" + client,
                "return_application_errors": True, "track_response": True,
                "response_profile_id": "$ref:p_client", "response_profile_type": "json"}}


def _map(key, source, target, source_field, target_field):
    return {"key": key, "type": "transform.map", "name": key, "action": "create",
            "depends_on": [source, target], "config": {
                "component_type": "transform.map", "map_type": "direct", "component_name": key,
                "source_profile_id": "$ref:" + source, "source_profile_type": "profile.json",
                "target_profile_id": "$ref:" + target, "target_profile_type": "profile.json",
                "field_mappings": [{"source_path": "Root/" + source_field,
                                    "target_path": "Root/" + target_field}]}}


def _cache(key, profile, field, binding):
    spec = {"key": key, "type": "documentcache", "name": key, "action": "create",
            "depends_on": [profile], "config": {
                "component_type": "documentcache", "component_name": key,
                "profile_type": "profile.json", "profile_id": "$ref:" + profile,
                "enforce_single_lucene": True,
                "indexes": [{"index_id": 1, "index_name": "by " + field, "keys": [
                    {"id": 1, "element_key": "3", "name": field + " (Root/Object/" + field + ")"}]}]}}
    if binding == "create_by_id":
        spec["component_id"] = _CACHE_ID
    elif binding == "create_by_padded_id":
        spec["component_id"] = " " + _CACHE_ID + " "
    elif binding == "reference_only":
        spec["config"].update(reference_only=True, component_id=_CACHE_ID)
    return spec


def _step(kind, **fields):
    return dict({"kind": kind}, **fields)


_B2 = _step("set_ddp", name="DDP_S3F1", source_values=[
    {"value_type": "static", "value": "x"},
    {"value_type": "profile", "element_id": "3", "element_name": "b2 (Root/Object/b2)",
     "profile_ref": "$ref:p_b", "profile_type": "profile.json"}])
_READ_A = {"steps": [_step("cache_get", cache_ref="$ref:c_a"), _step("map_ref", map_ref="$ref:m2"), _B2],
           "terminal": _step("stop")}
#: F1a: P1 staged through `c_a`, client documents through `c_alias`, read back through `c_a`.
_MIXED = {"version": "1", "body": {"kind": "sequence", "steps": [_step("branch", legs=[
    {"steps": [_step("connector_call", operation_ref="$ref:op_get1"), _step("map_ref", map_ref="$ref:m1")],
     "terminal": _step("cache_put", cache_ref="$ref:c_a")},
    {"steps": [_step("connector_call", operation_ref="$ref:op_get2")],
     "terminal": _step("cache_put", cache_ref="$ref:c_alias")},
    _READ_A])]}}
#: F1b: P1 staged through `c_alias` alone, read back through `c_a`.
_THROUGH_ALIAS = {"version": "1", "body": {"kind": "sequence", "steps": [_step("branch", legs=[
    {"steps": [_step("connector_call", operation_ref="$ref:op_get1"), _step("map_ref", map_ref="$ref:m1")],
     "terminal": _step("cache_put", cache_ref="$ref:c_alias")},
    _READ_A])]}}


def _plan_errors(ir, binding, alias_profile, alias_field, policy="reuse"):
    components = [
        {"key": "conn", "type": "connector-settings", "name": "Sandbox CDS Mock REST (no-auth)",
         "component_id": "2fe488e4-3169-4529-9515-d854570c8ffc", "action": "create",
         "config": {"connector_type": "rest", "component_name": "Sandbox CDS Mock REST (no-auth)",
                    "base_url": "http://host.docker.internal:8081", "auth": "NONE"}},
        _profile("p_client", "key"),
        _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a"),
        _get("op_get2", "97ef6619-0f72-41bf-9b29-dba25de5f9da"),
        _profile("p_a", "a1"),
        _profile("p_b", "b2"),
        _map("m1", "p_client", "p_a", "key", "a1"),
        _map("m2", "p_a", "p_b", "a1", "b2"),
        _cache("c_a", "p_a", "a1", binding),
        _cache("c_alias", alias_profile, alias_field, binding),
    ]
    request = AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
        "intent_kind": "process_ir", "integration_name": "identity",
        "units": [{"envelope": {"component_key": "root", "name": "root", "action": "create",
                                "depends_on": [spec["key"] for spec in components]},
                   "process_ir": ir}],
        "components": components, "conflict_policy": policy}})
    result = plan_authoring_request_v1(request, profile="qa_profile", account_id="qa_account")[0]
    return sorted((code, error.path) for error in result.errors for code in error.cause_codes)


@pytest.mark.parametrize("binding", ["create_by_id", "reference_only"])
def test_two_specs_binding_one_cache_are_one_cache_on_the_typed_plan_route(binding):
    """F1a and F1b, both spellings: a client write through the alias makes the other
    spelling's P1 read unproved, and a P1 write through the alias alone establishes it."""
    mixed = _plan_errors(_MIXED, binding, "p_client", "key")
    assert (_MISMATCH, "/body/steps/0/legs/2/steps/1/map_ref") in mixed, mixed
    assert _plan_errors(_THROUGH_ALIAS, binding, "p_a", "a1") == []


def test_two_new_caches_stay_two_caches_on_the_typed_plan_route():
    """Controls F1ad and F1bd: nothing binds the specs to one component."""
    assert _plan_errors(_MIXED, "new", "p_client", "key") == []
    codes = {code for code, _path in _plan_errors(_THROUGH_ALIAS, "new", "p_a", "a1")}
    assert _WRITER_MISSING in codes, codes


def test_a_create_the_clone_policy_copies_is_its_own_cache():
    """Under `clone` a create that names an id is written as a new component, so the
    binding the reuse policy would share does not exist."""
    codes = {code for code, _path in _plan_errors(_THROUGH_ALIAS, "create_by_id", "p_a", "a1", policy="clone")}
    assert _WRITER_MISSING in codes, codes


# ---------------------------------------------------------------------------
# The binding authority and every identity consumer
# ---------------------------------------------------------------------------


def _spec(key, component_type, action="create", component_id=None, **config):
    return IntegrationComponentSpec(
        key=key, type=component_type, action=action, name=key, component_id=component_id, config=config)


def test_declared_bindings_follow_the_apply_reuse_predicate():
    components = [
        _spec("created", "documentcache"),
        _spec("create_by_id", "documentcache", component_id="C-1"),
        _spec("reference", "documentcache", component_id="C-1", reference_only=True),
        _spec("reference_by_config", "documentcache", reference_only=True, component_id="C-3"),
        _spec("updated", "documentcache", action="update", component_id="C-2"),
    ]
    assert declared_bindings_for_components(components, "reuse") == {
        "create_by_id": "C-1", "reference": "C-1", "reference_by_config": "C-3", "updated": "C-2"}
    # `clone` and `fail` write a create's config, so only the references and the update bind.
    for policy in ("clone", "fail"):
        assert declared_bindings_for_components(components, policy) == {
            "reference": "C-1", "reference_by_config": "C-3", "updated": "C-2"}, policy
    symbols = {symbol.ref: symbol for symbol in build_symbol_table(components).symbols}
    assert component_identity(symbols["$ref:create_by_id"]) == component_identity(symbols["$ref:reference"]) == "C-1"
    assert component_identity(symbols["$ref:created"]) == symbols["$ref:created"].component_id


def test_a_reused_create_contributes_no_profile_facts():
    """SELF-184-01: apply keeps the existing component, so the create's config is discarded."""
    components = [
        _spec("p1", "profile.json"),
        _spec("reused", "documentcache", component_id="C-1", profile_id="$ref:p1"),
        _spec("written", "documentcache", action="update", component_id="C-2", profile_id="$ref:p1"),
    ]

    def fact(policy, ref):
        table = build_symbol_table(components, conflict_policy=policy)
        return next(symbol for symbol in table.symbols if symbol.ref == ref).cache_profile_ref

    assert fact("reuse", "$ref:reused") is None
    assert fact("clone", "$ref:reused") == "$ref:p1"   # CONTROL: clone writes this config
    assert fact("reuse", "$ref:written") == "$ref:p1"  # an update writes its config


def test_a_profile_is_compared_by_the_component_its_references_bind():
    """The sibling identity rule: two profile references bound to one component are one
    profile to a map's input check."""
    components = [
        _spec("p_x", "profile.json", reference_only=True, component_id="PROFILE-1"),
        _spec("p_y", "profile.json", reference_only=True, component_id="PROFILE-1"),
        _spec("p_z", "profile.json", reference_only=True, component_id="PROFILE-2"),
        _spec("m_x", "transform.map", source_profile_id="$ref:p_x", target_profile_id="$ref:p_x"),
        _spec("m_y", "transform.map", source_profile_id="$ref:p_y", target_profile_id="$ref:p_y"),
        _spec("m_z", "transform.map", source_profile_id="$ref:p_z", target_profile_id="$ref:p_z"),
    ]
    symbols = build_symbol_table(components)

    def errors(second):
        ir = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
            {"kind": "passthrough"}, {"kind": "map_ref", "map_ref": "$ref:m_x"},
            {"kind": "map_ref", "map_ref": second}, {"kind": "stop"}]}})
        return [(item.code, item.path) for item in validate_process_ir(ir, symbols).errors]

    assert errors("$ref:m_y") == []
    assert (_MISMATCH, "/body/steps/2/map_ref") in errors("$ref:m_z")


def test_the_effect_resolver_binds_and_seeds_by_component_identity():
    components = [
        _spec("p_x", "profile.json", reference_only=True, component_id="PROFILE-1"),
        _spec("p_y", "profile.json", reference_only=True, component_id="PROFILE-1"),
        _spec("p_z", "profile.json", reference_only=True, component_id="PROFILE-2"),
        _spec("c_a", "documentcache", reference_only=True, component_id="CACHE-1"),
        _spec("c_b", "documentcache", reference_only=True, component_id="CACHE-1"),
        _spec("c_new", "documentcache"),
    ]
    symbols = build_symbol_table(components)
    assert process_ir_effects._aliases(symbols, "$ref:c_a") == frozenset({"$ref:c_a", "$ref:c_b"})
    assert process_ir_effects._aliases(symbols, "$ref:c_new") == frozenset({"$ref:c_new"})
    assert process_ir_effects._caller_cache_seeds(
        [("$ref:c_a", "$ref:p_x"), ("$ref:c_a", "$ref:p_y")], symbols) == (("$ref:c_a", "$ref:p_x"),)
    # CONTROL: two profiles that are two components seed nothing.
    assert process_ir_effects._caller_cache_seeds(
        [("$ref:c_a", "$ref:p_x"), ("$ref:c_a", "$ref:p_z")], symbols) == ()


def test_every_production_symbol_table_names_its_conflict_policy():
    """Sibling sweep, derived from the source: which declared bindings apply keeps is a
    fact of the request's policy, so no production construction may fall back to one."""
    source = _ROOT / "src" / "boomi_mcp"
    sites = {"build_symbol_table": [], "_build_canonical_symbols": []}
    for path in sorted(source.rglob("*.py")):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            name = getattr(node.func, "id", None) or getattr(node.func, "attr", None)
            if name in sites:
                sites[name].append((path.relative_to(source).as_posix(), node.lineno,
                                    {keyword.arg for keyword in node.keywords}))
    # Non-vacuity: the workflow, the recipe engine, the raw route's builder and the
    # revision oracle build tables; the raw route's builder has three callers.
    assert len(sites["build_symbol_table"]) >= 4, sites
    assert len(sites["_build_canonical_symbols"]) == 3, sites
    missing = [site for calls in sites.values() for site in calls if "conflict_policy" not in site[2]]
    assert missing == [], missing


# ---------------------------------------------------------------------------
# Pre-commit adversarial verification of correction batch 3
# ---------------------------------------------------------------------------


def test_a_padded_declared_id_binds_like_its_stripped_spelling():
    """SELF-184-02: the create and update paths hand the declared id back as authored,
    and the symbol field refuses surrounding whitespace, so the plan route raised."""
    components = [
        _spec("c_create", "documentcache", component_id=" C-1 "),
        _spec("c_ref", "documentcache", component_id="C-1", reference_only=True),
        _spec("c_update", "documentcache", action="update", component_id="C-2 "),
    ]
    symbols = {symbol.ref: symbol for symbol in build_symbol_table(components).symbols}
    assert component_identity(symbols["$ref:c_create"]) == component_identity(symbols["$ref:c_ref"]) == "C-1"
    assert symbols["$ref:c_update"].bound_component_id == "C-2"
    # The typed plan route reports; it does not raise.
    assert _plan_errors(_THROUGH_ALIAS, "create_by_padded_id", "p_a", "a1") == []


def test_a_declared_id_spelled_like_a_plan_placeholder_binds_nothing():
    """SELF-184-04: `id-<key>` is this plan's own placeholder spelling, not an account
    component, so it must not merge the reference with the key it stands for."""
    components = [
        _spec("p2", "profile.json"),
        _spec("foo", "documentcache", profile_id="$ref:p2"),
        _spec("bar", "documentcache", component_id="id-foo", reference_only=True),
    ]
    table = build_symbol_table(components)
    symbols = {symbol.ref: symbol for symbol in table.symbols}
    assert symbols["$ref:bar"].bound_component_id is None
    assert canonical_cache_refs(table) == {"$ref:bar": "$ref:bar", "$ref:foo": "$ref:foo"}
    # CONTROL: a real declared id still binds.
    real = build_symbol_table(components[:2] + [_spec("bar", "documentcache", component_id="C-9", reference_only=True)])
    assert {symbol.ref: symbol.bound_component_id for symbol in real.symbols}["$ref:bar"] == "C-9"


# ---------------------------------------------------------------------------
# Stage-2 review round r3 (`cdx-review.0m4OoB`), correction batch 4
# ---------------------------------------------------------------------------

from test_process_ir_effect_declarations import (  # noqa: E402
    _accepted,
    _components,
    _effect,
    _join,
    _map_component,
    _symbols as _effect_symbols,
    _valid_map_config,
)

from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1  # noqa: E402
from boomi_mcp.compiler.process_ir.semantic_validation.contracts import (  # noqa: E402
    DEFAULT_VALIDATION_CAPABILITIES,
)
from boomi_mcp.models.authoring_workflow import (  # noqa: E402
    ProcessIREffectDeclarationsV1,
    ProcessIRMapEffectDeclarationV1,
)


def _declared_map_verdict(alias_key=None, extra=(), policy="reuse"):
    """A map the request UPDATES, an optional `reference_only` alias of the same component, and a
    declaration of the map's effect: `(finding reasons, inert declarations, validation errors)`."""
    written = _map_component(
        [_accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})],
        action="update", component_id="M-1")
    aliases = () if alias_key is None else (IntegrationComponentSpec(
        key=alias_key, type="transform.map", name=alias_key,
        config={"reference_only": True, "component_id": "M-1"}),)
    components = _components(written, *aliases, *extra)
    built = build_symbol_table(components, conflict_policy=policy)
    symbols = SymbolTableV1(symbols=tuple(built.symbols) + tuple(
        symbol for symbol in _effect_symbols().symbols if symbol.ref in ("$ref:CONN", "$ref:GETOP")))
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "set_dpp", "name": "Y", "source_values": [{"value_type": "dpp", "property_name": "OUT"}]},
        {"kind": "return_documents"},
    ]}})
    declarations = ProcessIREffectDeclarationsV1(map_effects=(ProcessIRMapEffectDeclarationV1(
        map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))
    resolution = process_ir_effects.resolve_process_ir_effect_declarations(
        [("p", root)], declarations, symbols, components, conflict_policy=policy)
    context = resolution.capabilities_by_root.get("p") or DEFAULT_VALIDATION_CAPABILITIES
    report = validate_process_ir(root, symbols, capabilities=context)
    return (
        tuple(finding.reason for finding in resolution.findings),
        resolution.inert,
        [(item.code, item.path) for item in report.errors],
    )


@pytest.mark.parametrize("policy", ["reuse", "fail"])
@pytest.mark.parametrize("alias_key", ["A_REF", "Z_REF"])
def test_a_map_declaration_derives_from_the_config_apply_writes(alias_key, policy):
    """CDX-184-r3-01, under correction batch 9: the map the request updates derives its declared effect
    from the config apply writes, so the declaration binds and the later read passes. An alias naming the
    same component beside it is refused as a written component named twice, whichever spelling sorts first."""
    assert _declared_map_verdict(policy=policy) == ((), (), [])
    with pytest.raises(ComponentWriteConflictError) as refused:
        _declared_map_verdict(alias_key, policy=policy)
    assert refused.value.conflicts == {"M-1": tuple(sorted((alias_key, "MAP")))}


@pytest.mark.parametrize("property_name, over", [("OTHER", {}), ("OUT", {"name": "another component name"})])
def test_two_writes_of_one_map_refuse_the_request(property_name, over):
    """CDX-184-r4-02 and CDX-184-r5-01: two updates of one map leave which configuration executes
    undecided, whether their effects differ or only their metadata does. The request is refused
    before any fact or effect is derived, so nothing is judged against either configuration."""
    other = _map_component(
        [_accepted("dynamic_process_property_set", parameters={"property_name": property_name})],
        key="MAP_TWO", action="update", component_id="M-1", **over)
    with pytest.raises(ComponentWriteConflictError) as refused:
        _declared_map_verdict(extra=(other,))
    assert (refused.value.code, refused.value.keys) == (
        "INTEGRATION_COMPONENT_WRITE_CONFLICT", ("MAP", "MAP_TWO"))


def test_a_written_component_is_named_by_its_writer_only():
    """Stage-2 review round r8 and QA round r9 (correction batch 9): a component the request writes is named
    by that one spec. A `reference_only` spec or a reused create naming it beside the writer is refused,
    whichever spelling sorts first. Specs naming a component nothing in the request writes are unaffected,
    and each describes itself."""
    written = _spec("b_map", "transform.map", action="update", component_id="MAP-1",
                    source_profile_id="$ref:p1", target_profile_id="$ref:p2")
    base = [_spec("p1", "profile.json"), _spec("p2", "profile.json"),
            _spec("m12", "transform.map", source_profile_id="$ref:p1", target_profile_id="$ref:p2")]
    for other in (_spec("a_map", "transform.map", component_id="MAP-1", reference_only=True),
                  _spec("a_map", "transform.map", component_id="MAP-1")):
        with pytest.raises(ComponentWriteConflictError) as refused:
            build_symbol_table(base + [other, written])
        assert refused.value.conflicts == {"MAP-1": ("a_map", "b_map")}
    symbols = build_symbol_table(base + [
        written,
        _spec("r_one", "transform.map", component_id="MAP-2", reference_only=True),
        _spec("r_two", "transform.map", component_id="MAP-2", source_profile_id="$ref:p1", target_profile_id="$ref:p1"),
    ])
    facts = {symbol.ref: (symbol.input_profile_ref, symbol.output_profile_ref) for symbol in symbols.symbols}
    assert facts["$ref:b_map"] == ("$ref:p1", "$ref:p2")
    assert facts["$ref:r_one"] == facts["$ref:r_two"] == (None, None)  # nothing in the request writes MAP-2
    ir = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "passthrough"}, {"kind": "map_ref", "map_ref": "$ref:m12"},
        {"kind": "map_ref", "map_ref": "$ref:b_map"}, {"kind": "stop"}]}})
    errors = [(item.code, item.path) for item in validate_process_ir(ir, symbols).errors]
    assert (_MISMATCH, "/body/steps/2/map_ref") in errors, errors


# ---------------------------------------------------------------------------
# Stage-2 review round r4 (`cdx-review.JxcQ6s`), correction batch 5
# ---------------------------------------------------------------------------


_CONFLICT = "INTEGRATION_COMPONENT_WRITE_CONFLICT"


@pytest.mark.parametrize("second_id", ["C-1", " C-1 "])
def test_two_updates_of_one_cache_are_refused_on_every_route(second_id):
    """CDX-184-r4-01 and CDX-184-r5-01: two updates of one existing cache leave which declaration
    the cache keeps undecided, so the request is refused, with the same code, on the typed plan,
    in the recipe engine and in the raw route's pre-write pass. A padded id is the same id."""
    import types

    from boomi_mcp.authoring.connector_resolution_snapshot import build_connector_resolution_snapshot
    from boomi_mcp.categories import integration_builder
    from boomi_mcp.recipes import engine
    from boomi_mcp.recipes.errors import RecipeError

    components = [
        _spec("p1", "profile.json"),
        _spec("p2", "profile.json"),
        _spec("u1", "documentcache", action="update", component_id="C-1", profile_id="$ref:p1"),
        _spec("u2", "documentcache", action="update", component_id=second_id, profile_id="$ref:p2"),
    ]
    with pytest.raises(ComponentWriteConflictError) as refused:
        build_symbol_table(components)
    assert (refused.value.code, refused.value.conflicts) == (_CONFLICT, {"C-1": ("u1", "u2")})

    # The raw route: its one symbol builder raises, and its pre-write refusal serves the code.
    with pytest.raises(ComponentWriteConflictError) as raw:
        integration_builder._build_canonical_symbols(
            spec=types.SimpleNamespace(components=components, processes=()),
            resolution=build_connector_resolution_snapshot(components, declared={}),
            conflict_policy="reuse",
            existing_ids={},
        )
    envelope = integration_builder._pre_write_refusal(raw.value, failed_step="root")
    assert envelope["error_code"] == _CONFLICT
    assert "the one spec that writes it" in envelope["hint"]

    # The recipe engine: one recipe diagnostic per writing spec.
    with pytest.raises(RecipeError) as recipe:
        engine._compile_processes(composed=type("C", (), {"process_roots": (), "process_units": ()})(),
                                  components=components, connector_metadata={}, resolver=None)
    assert [(item.target, item.cause_codes) for item in recipe.value.diagnostics] == [
        ("u1", (_CONFLICT,)), ("u2", (_CONFLICT,))]

    # The typed plan, from the served request shape: reported, one error per writing spec.
    typed = [_profile("p_a", "a1"), _cache("u1", "p_a", "a1", "create_by_id"),
             _cache("u2", "p_a", "a1", "create_by_id")]
    for item in typed[1:]:
        item["action"] = "update"
    typed[2]["component_id"] = _CACHE_ID if second_id == "C-1" else " " + _CACHE_ID + " "
    request = AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
        "intent_kind": "process_ir", "integration_name": "identity",
        "units": [{"envelope": {"component_key": "root", "name": "root", "action": "create",
                                "depends_on": [spec["key"] for spec in typed]},
                   "process_ir": {"version": "1", "body": {"kind": "sequence", "steps": [
                       {"kind": "passthrough"}, {"kind": "stop"}]}}}],
        "components": typed, "conflict_policy": "reuse"}})
    result = plan_authoring_request_v1(request, profile="qa_profile", account_id="qa_account")[0]
    assert sorted((error.code, error.subject_id) for error in result.errors) == [
        (_CONFLICT, "u1"), (_CONFLICT, "u2")]


_PROFILE_CONFIG = {"component_type": "profile.json", "profile_type": "json.generated", "root": {
    "name": "Root", "kind": "object", "children": [{"name": "a", "kind": "simple", "data_type": "character"}]}}
#: Every branch apply takes for a spec naming an existing id: the create-by-id reuse, clone and
#: refusal; the planner's `reference_only` create; an update, with `reference_only` in every
#: spelling; the connector update apply binds because it authors only metadata, and one it writes.
_APPLY_KINDS = {
    "create_by_id": ("profile.json", "create", _PROFILE_CONFIG),
    "create_reference_only": ("profile.json", "create", {"reference_only": True}),
    "update": ("profile.json", "update", _PROFILE_CONFIG),
    "update_reference_only": ("profile.json", "update", dict(_PROFILE_CONFIG, reference_only=True)),
    "update_reference_only_false_string": ("profile.json", "update", dict(_PROFILE_CONFIG, reference_only="false")),
    "update_reference_only_one": ("profile.json", "update", dict(_PROFILE_CONFIG, reference_only=1)),
    "connector_metadata_update": ("connector-action", "update", {"connector_type": "rest"}),
    "connector_renaming_update": ("connector-action", "update", {"connector_type": "rest", "component_name": "renamed"}),
}


def _apply_component(key, kind):
    component_type, action, config = _APPLY_KINDS[kind]
    return {"key": key, "type": component_type, "name": key, "action": action, "component_id": "X-1",
            "config": dict(config)}


_OUTCOMES = {}


def _apply_outcome(kind, policy):
    """What apply DOES with one spec of this kind naming the existing id `X-1`: `refused`, or the
    status it records (`reused`, `created`, `updated`). Offline: only execution is replaced."""
    import copy
    from unittest import mock

    from boomi_mcp.categories import integration_builder

    if (kind, policy) in _OUTCOMES:
        return _OUTCOMES[kind, policy]
    config = {"dry_run": False, "conflict_policy": policy,
              "integration_spec": {"name": "outcome", "components": [_apply_component("a", kind)]}}

    def execute(*args, **kwargs):
        target = kwargs.get("target_id")
        return {"_success": True, "component_id": target or "NEW", "status": "updated" if target else "created"}

    with mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []), \
            mock.patch.object(integration_builder, "_execute_component", side_effect=execute):
        result = integration_builder._apply_plan(mock.MagicMock(), "outcome_profile", copy.deepcopy(config))
    row = (result.get("results") or {}).get("a") or {}
    outcome = row.get("status") if result.get("_success") else "refused"
    if outcome == "updated" and kind == "create_by_id":
        outcome = "created"  # the clone branch hands the executor the id it copies
    _OUTCOMES[kind, policy] = outcome
    return outcome


@pytest.mark.parametrize("policy", ["reuse", "clone", "fail"])
@pytest.mark.parametrize("kind", sorted(_APPLY_KINDS))
def test_the_write_predicates_agree_with_what_apply_does(kind, policy):
    """Pre-commit verification of correction batch 6: the predicates are checked against apply's
    own run, not against a statement of it. A `reference_only` update is WRITTEN."""
    from boomi_mcp.categories.integration_builder import (
        apply_writes_component_config,
        component_writes_existing,
    )

    outcome = _apply_outcome(kind, policy)
    assert outcome in ("refused", "reused", "created", "updated"), outcome
    spec = IntegrationComponentSpec(**_apply_component("a", kind))
    if outcome != "refused":
        assert apply_writes_component_config(spec, policy) is (outcome in ("created", "updated")), outcome
    assert component_writes_existing(spec) is (outcome == "updated"), outcome


def test_the_apply_outcomes_cover_every_branch():
    """Non-vacuity: the kinds above reach every outcome apply records for an existing id."""
    seen = {_apply_outcome(kind, policy) for kind in _APPLY_KINDS for policy in ("reuse", "clone", "fail")}
    assert seen == {"refused", "reused", "created", "updated"}, seen
    assert _apply_outcome("update_reference_only", "reuse") == "updated"
    assert _apply_outcome("connector_metadata_update", "reuse") == "reused"


@pytest.mark.parametrize("policy", ["reuse", "clone", "fail"])
@pytest.mark.parametrize("first", sorted(_APPLY_KINDS))
@pytest.mark.parametrize("second", sorted(_APPLY_KINDS))
def test_a_write_conflict_is_a_written_component_named_twice(first, second, policy):
    """The coverage claim, derived from apply (correction batch 9): a request is refused exactly when apply
    binds or writes the one existing component from both specs and writes it from at least one."""
    outcomes = (_apply_outcome(first, policy), _apply_outcome(second, policy))
    expected = all(outcome in ("updated", "reused") for outcome in outcomes) and "updated" in outcomes
    components = [IntegrationComponentSpec(**_apply_component("a", first)),
                  IntegrationComponentSpec(**_apply_component("b", second))]
    try:
        build_symbol_table(components, conflict_policy=policy)
        refused = False
    except ComponentWriteConflictError:
        refused = True
    assert refused is expected, outcomes


def test_a_reference_only_update_is_described_by_its_own_config():
    """Pre-commit verification of correction batch 6: a `reference_only` update is written, so it
    keeps its own facts, its map effect is derivable, and a second update of the same id is a
    write conflict whatever spelling the flag takes."""
    from boomi_mcp.authoring.process_ir_effects import _may_be_substituted

    alone = build_symbol_table([
        _spec("p2", "profile.json"),
        _spec("c", "documentcache", action="update", component_id="C-1", profile_id="$ref:p2", reference_only=True),
    ])
    assert {symbol.ref: symbol.cache_profile_ref for symbol in alone.symbols}["$ref:c"] == "$ref:p2"
    written_map = _spec("m", "transform.map", action="update", component_id="M-1", reference_only=True)
    assert _may_be_substituted(written_map, "reuse") is False
    assert _may_be_substituted(_spec("r", "transform.map", component_id="M-1", reference_only=True), "clone") is True
    for flag in (True, "false", 1):
        with pytest.raises(ComponentWriteConflictError):
            build_symbol_table([
                _spec("p1", "profile.json"), _spec("p2", "profile.json"),
                _spec("w", "documentcache", action="update", component_id="C-1", profile_id="$ref:p1"),
                _spec("c", "documentcache", action="update", component_id="C-1", profile_id="$ref:p2",
                      reference_only=flag),
            ])


def test_a_write_conflict_keeps_every_check_that_needs_no_symbol_table():
    """Pre-commit verification of correction batch 6: the typed plan still hands a caller
    everything wrong at once. A literal extension-binding connection id is refused beside the
    write conflict, and the control without the conflict reports the same relocatability error."""
    literal = "35813b90-1f42-4dcb-98f5-82d8f96be61d"
    conn = {"key": "conn", "type": "connector-settings", "name": "conn", "action": "create",
            "config": {"connector_type": "rest", "component_name": "conn",
                       "base_url": "https://orders.example.invalid", "auth": "NONE"}}
    op = {"key": "op", "type": "connector-action", "name": "op", "action": "create", "depends_on": ["conn"],
          "config": {"connector_type": "rest", "operation_mode": "execute", "component_name": "op",
                     "connection_ref_key": "conn", "method": "GET", "path": "/v1/things"}}
    updates = [_profile("p_a", "a1"), _cache("u1", "p_a", "a1", "create_by_id"),
               _cache("u2", "p_a", "a1", "create_by_id")]
    for item in updates[1:]:
        item["action"] = "update"

    def errors(components):
        request = AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
            "intent_kind": "process_ir", "integration_name": "report_all",
            "units": [{"envelope": {"component_key": "proc", "name": "proc", "action": "create",
                                    "depends_on": ["conn", "op"], "process_extensions": {"connections": [{
                                        "connection_id": literal, "connector_type": "rest",
                                        "fields": [{"id": "url", "label": "x"}]}]}},
                       "process_ir": {"version": "1", "body": {"kind": "sequence", "steps": [
                           {"kind": "source", "connection_ref": "$ref:conn", "operation_ref": "$ref:op"},
                           {"kind": "message", "text": "hello"}, {"kind": "return_documents"}]}}}],
            "components": components, "conflict_policy": "reuse"}})
        result = plan_authoring_request_v1(request, profile="qa_profile", account_id="qa_account")[0]
        return sorted((error.code, error.subject_id, error.path) for error in result.errors)

    relocatable = ("PROCESS_MATERIALIZATION_REFERENCE_NOT_RELOCATABLE", "proc", "/process_extensions/connections/0/connection_id")
    assert relocatable in errors([conn, op])
    with_conflict = errors([conn, op] + updates)
    assert relocatable in with_conflict, with_conflict
    assert (_CONFLICT, "u1", "") in with_conflict and (_CONFLICT, "u2", "") in with_conflict, with_conflict


def test_a_write_conflict_does_not_judge_effect_declarations_without_a_symbol_table():
    """Second pre-commit verification of correction batch 6: with no symbol table, a correct map and
    subprocess declaration cannot be judged, so the plan reports the conflict and no declaration
    mismatch. The control without the conflict admits the same declarations."""
    def request(conflict):
        components = [_profile("p_a", "a1"), _profile("p_b", "b2"), _map("m1", "p_a", "p_b", "a1", "b2")]
        if conflict:
            updates = [_cache("u1", "p_a", "a1", "create_by_id"), _cache("u2", "p_a", "a1", "create_by_id")]
            for item in updates:
                item["action"] = "update"
            components += updates
        root = {"version": "1", "body": {"kind": "sequence", "steps": [
            {"kind": "passthrough"}, {"kind": "branch", "legs": [
                {"steps": [{"kind": "map_ref", "map_ref": "$ref:m1"}], "terminal": {"kind": "stop"}},
                {"steps": [{"kind": "message", "text": "m"}],
                 "terminal": {"kind": "process_call", "process_ref": "$ref:child"}}]}]}}
        child = {"version": "1", "body": {"kind": "sequence", "steps": [
            {"kind": "passthrough"}, {"kind": "message", "text": "m"}, {"kind": "return_documents"}]}}
        return AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
            "intent_kind": "process_ir", "integration_name": "declared",
            "units": [
                {"envelope": {"component_key": "child", "name": "child", "action": "create"}, "process_ir": child},
                {"envelope": {"component_key": "root", "name": "root", "action": "create",
                              "depends_on": [item["key"] for item in components] + ["child"]}, "process_ir": root},
            ],
            "components": components, "conflict_policy": "reuse"},
            "effect_declarations": {
                "map_effects": [{"map_ref": "$ref:m1", "effect": {"writes": [{"scope": "dpp", "name": "OUT"}],
                                                                  "replay_safe": True}}],
                "subprocess_effects": [{"process_ref": "$ref:child", "effect": {"replay_safe": True}}]}})

    def errors(conflict):
        result = plan_authoring_request_v1(request(conflict), profile="qa_profile", account_id="qa_account")[0]
        return sorted((error.code, error.subject_id, error.path) for error in result.errors)

    assert errors(False) == []
    assert errors(True) == [(_CONFLICT, "u1", ""), (_CONFLICT, "u2", "")]


def test_a_child_summary_keys_its_caches_by_component():
    """Pre-commit verification of correction batch 6 (the child-summary sibling of CDX-184-r5-02):
    a child writing a cache through one reference and reading it back through another requires
    nothing of its caller, so the truthful declaration binds and an over-read is a mismatch."""
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1
    from boomi_mcp.models.authoring_workflow import ProcessIRSubprocessEffectDeclarationV1

    def sym(ref, component_id, component_type):
        return ComponentSymbolV1(ref="$ref:" + ref, component_id=component_id, component_type=component_type)

    symbols = SymbolTableV1(symbols=(sym("CACHE", "C-1", "documentcache"), sym("CACHE_ALIAS", "C-1", "documentcache"),
                                     sym("PARENT", "P-1", "process"), sym("CHILD", "P-2", "process")))
    entry = {"kind": "passthrough", "label": "Receive"}
    message = {"kind": "message", "text": "m"}
    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [entry, {"kind": "branch", "legs": [
        {"steps": [message], "terminal": {"kind": "cache_put", "cache_ref": "$ref:CACHE"}},
        {"steps": [{"kind": "cache_get", "cache_ref": "$ref:CACHE_ALIAS"}, message], "terminal": {"kind": "stop"}},
    ]}]}})
    parent = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        entry, {"kind": "process_call", "process_ref": "$ref:CHILD"}]}})
    assert derive_subprocess_effect(child, symbols=symbols).effect[0] == ()
    # CONTROL: against no table the aliases are two caches, which is what the resolver used to ask.
    assert derive_subprocess_effect(child).effect[0] == (("cache", "$ref:CACHE_ALIAS"),)

    def findings(declared):
        roots = [("PARENT", parent), ("CHILD", child)]
        resolution = process_ir_effects.resolve_process_ir_effect_declarations(
            roots, ProcessIREffectDeclarationsV1(subprocess_effects=(
                ProcessIRSubprocessEffectDeclarationV1(process_ref="$ref:CHILD", effect=declared),)),
            symbols, [], child_roots={"$ref:" + key: ir for key, ir in roots})
        return [finding.reason for finding in resolution.findings]

    assert findings(_effect(writes=[("cache", "$ref:CACHE")])) == []
    assert findings(_effect(writes=[("cache", "$ref:CACHE_ALIAS")])) == []
    assert findings(_effect(reads=[("cache", "$ref:CACHE")], writes=[("cache", "$ref:CACHE")])) == ["content-mismatch"]


def test_the_write_conflict_reads_the_bind_predicate_apply_runs():
    """The non-body connector update apply binds instead of writing (QA-157-r2-01) is decided by ONE
    predicate, and both apply's bind step and the write predicate call it. A metadata-only update alone
    binds and is admitted; beside a write of the same operation it is a second spec naming a written
    component, and so is a second write (correction batch 9)."""
    import ast

    from boomi_mcp.categories import integration_builder

    tree = ast.parse(Path(integration_builder.__file__).read_text(encoding="utf-8"))
    callers = set()
    rules = []
    for function in (node for node in ast.walk(tree) if isinstance(node, ast.FunctionDef)):
        for node in ast.walk(function):
            if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "_binds_as_metadata_only_connector_update":
                callers.add(function.name)
            if isinstance(node, ast.BoolOp):
                called = {getattr(item.func, "id", None) for item in ast.walk(node) if isinstance(item, ast.Call)}
                if {"_is_metadata_only_update", "smart_merge_would_change"} <= called:
                    rules.append(function.name)
    # Apply's bind step and the one "apply writes this config" predicate every plan-time
    # check asks (`component_writes_existing` through it).
    assert {"_apply_plan", "apply_writes_component_config"} <= callers, callers
    assert set(rules) == {"_binds_as_metadata_only_connector_update"}, rules

    def op(key, **config):
        return _spec(key, "connector-action", action="update", component_id="OP-1", connector_type="rest", **config)

    build_symbol_table([op("alias"), _spec("p1", "profile.json")])
    for second in (op("alias"), op("other", response_profile_id="$ref:p1")):
        with pytest.raises(ComponentWriteConflictError):
            build_symbol_table([op("op", response_profile_id="$ref:p1"), second, _spec("p1", "profile.json")])


def _joined_map_findings(join_ref, declared_ref, alias_id="C-7"):
    """A map the request updates, joining one existing cache through `join_ref`, with a
    declaration naming the cache through `declared_ref`: the resolver's finding reasons."""
    indexes = [{"index_id": 1, "keys": [{"id": 1, "name": "a (Root/a)"}]}]

    def cache(key, component_id):
        return IntegrationComponentSpec(key=key, type="documentcache", action="create", name=key,
                                        component_id=component_id, config={
                                            "component_name": key, "reference_only": True,
                                            "component_id": component_id, "indexes": indexes})

    config = _valid_map_config("function", document_cache_joins=[_join(document_cache_id=join_ref)],
                               function_mappings=[_accepted("dynamic_process_property_set")])
    written = IntegrationComponentSpec(key="MAP", type="transform.map", action="update", component_id="M-7",
                                       name="MAP", depends_on=["SP", "TP", join_ref[len("$ref:"):]], config=config)
    components = _components(written, cache("CACHE", "C-7"), cache("CACHE_ALIAS", alias_id))
    built = build_symbol_table(components)
    symbols = SymbolTableV1(symbols=tuple(built.symbols) + tuple(
        symbol for symbol in _effect_symbols().symbols if symbol.ref in ("$ref:CONN", "$ref:GETOP")))
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"}, {"kind": "return_documents"}]}})
    declarations = ProcessIREffectDeclarationsV1(map_effects=(ProcessIRMapEffectDeclarationV1(
        map_ref="$ref:MAP", effect=_effect(reads=[("cache", declared_ref)], writes=[("dpp", "OUT")],
                                           replay_safe=True)),))
    resolution = process_ir_effects.resolve_process_ir_effect_declarations(
        [("p", root)], declarations, symbols, components)
    return tuple(finding.reason for finding in resolution.findings), resolution.inert


def test_a_declared_cache_read_is_compared_by_component_not_spelling():
    """CDX-184-r5-02 and its single-writer sibling: a map joining a cache through one reference
    and a declaration naming it through another describe one read, so the declaration binds.
    The control names a different cache and stays a mismatch."""
    assert _joined_map_findings("$ref:CACHE_ALIAS", "$ref:CACHE") == ((), ())
    assert _joined_map_findings("$ref:CACHE", "$ref:CACHE_ALIAS") == ((), ())
    assert _joined_map_findings("$ref:CACHE_ALIAS", "$ref:CACHE", alias_id="C-8") == (("content-mismatch",), ())


def test_every_declared_effect_is_compared_in_canonical_cache_spelling():
    """The sibling sweep for CDX-184-r5-02, read from the resolver's source: every declared effect
    (map, script and subprocess) reaches its comparison only through `_canonical_effect`."""
    import ast

    tree = ast.parse(Path(process_ir_effects.__file__).read_text(encoding="utf-8"))
    parents = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            parents[child] = node
    declared = [node for node in ast.walk(tree)
                if isinstance(node, ast.Call) and getattr(node.func, "id", None) == "_declared"]
    # Non-vacuity: the three declaration kinds each compare one.
    assert len(declared) == 3, len(declared)
    for call in declared:
        parent = parents[call]
        assert isinstance(parent, ast.Call) and getattr(parent.func, "id", None) == "_canonical_effect", call.lineno


def test_a_metadata_only_alias_beside_the_operation_update_is_refused():
    """CDX-184-r4-03 and QA-184-s1-r7-02, under correction batch 9: an update alias naming only the connector
    type binds the operation the structured update writes, so the pair is a written component named twice and
    is refused. The structured update alone admits a GET feeding a map of its profile; the alias alone states
    no action, so a call through it is still refused."""
    from boomi_mcp.compiler.process_ir import connector_capabilities

    rest = connector_capabilities.REST_FAMILY
    base = [_spec("p1", "profile.json"), _spec("p2", "profile.json"),
            _spec("conn", "connector-settings", connector_type="rest"),
            _spec("m12", "transform.map", source_profile_id="$ref:p1", target_profile_id="$ref:p2")]
    op = _spec("op", "connector-action", action="update", component_id="OP-1", connector_type="rest",
               connection_ref_key="conn", response_profile_id="$ref:p1")
    alias = _spec("op_alias", "connector-action", action="update", component_id="OP-1", connector_type="rest")
    metadata = {"conn": (rest, None), "op": (rest, "GET")}
    with pytest.raises(ComponentWriteConflictError) as refused:
        build_symbol_table(base + [op, alias], connector_metadata=metadata)
    assert refused.value.conflicts == {"OP-1": ("op", "op_alias")}

    def errors(components, operation_ref):
        ir = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
            {"kind": "connector_call", "operation_ref": operation_ref},
            {"kind": "map_ref", "map_ref": "$ref:m12"}, {"kind": "stop"}]}})
        table = build_symbol_table(components, connector_metadata=metadata)
        return [(item.code, item.path) for item in validate_process_ir(ir, table).errors]

    assert errors(base + [op], "$ref:op") == []
    assert errors(base + [alias], "$ref:op_alias") != []


def test_the_served_profile_mismatch_text_names_every_reporting_site():
    """QA-184-s1-r5-01: the served message, remediation and taxonomy summary for the profile-
    mismatch code name every kind of site that reports it. The sites are read from the two
    reporting modules' own source, so a new site fails here until the served text names it."""
    import re

    from boomi_mcp.compiler.process_ir.diagnostics import compiler_diagnostic_specs
    from boomi_mcp.errors import ERROR_TAXONOMY

    code = "PROCESS_IR_SEMANTIC_PROFILE_MISMATCH"
    compiler = _ROOT / "src" / "boomi_mcp" / "compiler" / "process_ir"
    sites = set()
    for module in (compiler / "semantic_validation" / "lineage.py", compiler / "connector_resolution.py"):
        lines = module.read_text(encoding="utf-8").splitlines()
        for index, line in enumerate(lines):
            if code in line or "mismatch(" in line or "_profile_failure(" in line:
                window = "\n".join(lines[max(0, index - 8): index + 8])
                sites.update(
                    (module.name, tail)
                    for tail in re.findall(r'"(?:\{0\})?(/[a-z_]+(?:/\{0\}/[a-z_]+)?)"', window))
    # Keyed by module (ARCH-184-r1-02): lineage's cache-fed declared-input call reports at
    # `/operation_ref`, a tail connector resolution already reported at, so a set of tails alone
    # could not see that a new rule had started raising the code.
    keywords = {
        ("lineage.py", "/map_ref"): "map",
        ("lineage.py", "/cache_ref"): "cache write",
        ("lineage.py", "/process_ref"): "call",
        ("lineage.py", "/source_values/{0}/profile_ref"): "profile source",
        ("lineage.py", "/operation_ref"): "declared input",
        ("connector_resolution.py", "/map_ref"): "map",
        ("connector_resolution.py", "/operation_ref"): "operation",
    }
    # Both directions: every reporting site is one this pin knows, and every word it requires
    # still stands for a site in the source.
    assert sites == set(keywords), sorted(sites)
    served = next(row for row in compiler_diagnostic_specs() if row["code"] == code)
    # Each served text on its own (QA-184-s1-r6-01): joined, a site named only by the
    # remediation passed for a message that omitted it.
    texts = {"message": served["message"], "remediation": served["remediation"],
             "summary": ERROR_TAXONOMY[code].summary}
    missing = sorted((name, site) for name, text in texts.items()
                     for site, word in keywords.items() if word not in text.lower())
    assert missing == [], missing
    assert "named only by reference" in served["remediation"]


def _rest_operation(key, method, response=None, request=None):
    """A REST operation spec authored like `_get`'s, declaring only the profiles it is given."""
    config = {"component_type": "connector-action", "connector_type": "rest",
              "operation_mode": "execute", "component_name": key, "connection_ref_key": "conn",
              "method": method, "path": "/admin/cdscm/api/v1/clients/1bdb1503-2807-4771-b1b7-8689be8f8e0a",
              "return_application_errors": True, "track_response": True}
    depends_on = ["conn"]
    if response is not None:
        config.update(response_profile_id="$ref:" + response, response_profile_type="json")
        depends_on.append(response)
    if request is not None:
        config.update(request_profile_id="$ref:" + request, request_profile_type="json")
        depends_on.append(request)
    return {"key": key, "type": "connector-action", "name": key, "action": "create",
            "depends_on": depends_on, "config": config}


def test_the_typed_route_judges_cache_content_at_every_typed_consumer():
    """ARCH-184-r1-01 and ARCH-184-r1-02, on the route a caller reaches.

    One leg stages documents in `c_p1`, which declares p1, and the next reads them back. A PATCH
    declaring input p2, after a map that wrote p1, is refused at its own `/operation_ref`. A profile
    source naming p1, after an undeclared GET's write, is refused at `/source_values/0/profile_ref`:
    the cache's declaration is not its content. Control: the same source after a GET that declares
    p1 compiles and is bound to a revision."""
    from unittest import mock

    from boomi_mcp.authoring.workflow import compile_authoring_request_v1
    from boomi_mcp.categories import integration_builder

    components = [
        {"key": "conn", "type": "connector-settings", "name": "Sandbox CDS Mock REST (no-auth)",
         "action": "create",
         "config": {"connector_type": "rest", "component_name": "Sandbox CDS Mock REST (no-auth)",
                    "base_url": "http://host.docker.internal:8081", "auth": "NONE"}},
        _profile("p1", "key"),
        _profile("p2", "other"),
        _rest_operation("op_get", "GET", response="p1"),
        _rest_operation("op_undeclared", "GET"),
        _rest_operation("op_patch", "PATCH", request="p2"),
        _map("m11", "p1", "p1", "key", "key"),
        _cache("c_p1", "p1", "key", "new"),
    ]
    get = _step("connector_call", operation_ref="$ref:op_get")
    source = _step("set_ddp", name="X", source_values=[
        {"value_type": "profile", "element_id": "3", "element_name": "key (Root/Object/key)",
         "profile_ref": "$ref:p1", "profile_type": "profile.json"}])

    def staged(stage_steps, consumer):
        legs = [{"steps": list(stage_steps), "terminal": _step("cache_put", cache_ref="$ref:c_p1")},
                {"steps": [_step("cache_get", cache_ref="$ref:c_p1"), consumer], "terminal": _step("stop")}]
        return AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
            "intent_kind": "process_ir", "integration_name": "cache_content",
            "units": [{"envelope": {"component_key": "root", "name": "root", "action": "create",
                                    "depends_on": [spec["key"] for spec in components]},
                       "process_ir": {"version": "1", "body": {"kind": "sequence", "steps": [
                           _step("branch", legs=legs)]}}}],
            "components": components, "conflict_policy": "reuse"}})

    def compiled(request):
        with mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []):
            return compile_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa",
                                                account_id="qa_account")[0]

    def blocked_at(diagnostics, pointer):
        return any(item.code == "AUTHORING_COMPILE_BLOCKED" and item.path == pointer
                   and _MISMATCH in item.cause_codes for item in diagnostics)

    refused = (
        (staged([get, _step("map_ref", map_ref="$ref:m11")], _step("connector_call", operation_ref="$ref:op_patch")),
         "/body/steps/0/legs/1/steps/1/operation_ref"),
        (staged([_step("connector_call", operation_ref="$ref:op_undeclared")], source),
         "/body/steps/0/legs/1/steps/1/source_values/0/profile_ref"),
    )
    for request, pointer in refused:
        planned = plan_authoring_request_v1(request, profile="qa_profile", account_id="qa_account")[0]
        assert blocked_at(planned.errors, pointer), planned.errors
        with pytest.raises(Exception) as blocked:
            compiled(request)
        assert blocked_at(getattr(blocked.value, "diagnostics", ()), pointer), blocked.value
    assert compiled(staged([get], source)).revision_binding is not None


# ---------------------------------------------------------------------------
# QA round r7 (`agents/reports/2026-09-13-issue-184-stage2-r7.md`), correction batch 7
# ---------------------------------------------------------------------------


def test_a_component_id_has_one_canonical_spelling():
    """QA-184-s1-r7-01: the platform returns a component GUID in lowercase and reads it in any case,
    so a GUID is compared and sent lowercase; whitespace is not part of an id (SELF-184-02), and a
    blank value names nothing. Any other value is kept as written."""
    from boomi_mcp.categories.integration_builder import canonical_component_id

    upper = "675C81CF-41C8-4CDA-B650-537966A67A6E"
    assert canonical_component_id(" " + upper + " ") == upper.lower()
    assert canonical_component_id(upper.lower()) == upper.lower()
    assert canonical_component_id(" C-1 ") == "C-1"
    assert canonical_component_id("Not-A-Guid") == "Not-A-Guid"
    assert canonical_component_id("   ") is None
    assert canonical_component_id(None) is None
    assert canonical_component_id(5) is None


_GUID = "675c81cf-41c8-4cda-b650-537966a67a6e"


@pytest.mark.parametrize("family", ["map", "cache", "operation"])
def test_ids_differing_only_in_guid_case_name_one_component(family):
    """QA-184-s1-r7-01: two updates naming one existing component through two spellings of its GUID
    are two writes of ONE component, in every family the refusal covers; different GUIDs are not."""
    def update(key, component_id):
        if family == "map":
            return _spec(key, "transform.map", action="update", component_id=component_id,
                         source_profile_id="$ref:p1", target_profile_id="$ref:p1")
        if family == "cache":
            return _spec(key, "documentcache", action="update", component_id=component_id, profile_id="$ref:p1")
        return _spec(key, "connector-action", action="update", component_id=component_id, connector_type="rest",
                     operation_mode="execute", method="GET", response_profile_id="$ref:p1")

    with pytest.raises(ComponentWriteConflictError) as refused:
        build_symbol_table([_spec("p1", "profile.json"), update("a", _GUID), update("b", " " + _GUID.upper() + " ")])
    assert refused.value.conflicts == {_GUID: ("a", "b")}
    # CONTROL: a different GUID is a different component.
    build_symbol_table([_spec("p1", "profile.json"), update("a", _GUID),
                        update("b", "0370D8D8-2C63-42D7-AE11-9AA5BBF64262")])


def test_guid_case_spellings_are_refused_on_the_typed_plan_and_the_raw_route():
    """QA-184-s1-r7-01, on the routes a caller reaches: the typed plan reports the write conflict, and
    the raw route's pre-write refusal serves it, so nothing is written."""
    import types

    from boomi_mcp.authoring.connector_resolution_snapshot import build_connector_resolution_snapshot
    from boomi_mcp.categories import integration_builder

    typed = [_profile("p_a", "a1"), _cache("u1", "p_a", "a1", "create_by_id"), _cache("u2", "p_a", "a1", "create_by_id")]
    for item in typed[1:]:
        item["action"] = "update"
    typed[2]["component_id"] = _CACHE_ID.upper()
    request = AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
        "intent_kind": "process_ir", "integration_name": "guid_case",
        "units": [{"envelope": {"component_key": "root", "name": "root", "action": "create",
                                "depends_on": [spec["key"] for spec in typed]},
                   "process_ir": {"version": "1", "body": {"kind": "sequence", "steps": [
                       {"kind": "passthrough"}, {"kind": "stop"}]}}}],
        "components": typed, "conflict_policy": "reuse"}})
    result = plan_authoring_request_v1(request, profile="qa_profile", account_id="qa_account")[0]
    assert sorted((error.code, error.subject_id) for error in result.errors) == [(_CONFLICT, "u1"), (_CONFLICT, "u2")]

    components = [_spec("p1", "profile.json"),
                  _spec("u1", "documentcache", action="update", component_id=_GUID, profile_id="$ref:p1"),
                  _spec("u2", "documentcache", action="update", component_id=_GUID.upper(), profile_id="$ref:p1")]
    with pytest.raises(ComponentWriteConflictError) as raw:
        integration_builder._build_canonical_symbols(
            spec=types.SimpleNamespace(components=components, processes=()),
            resolution=build_connector_resolution_snapshot(components, declared={}),
            conflict_policy="reuse",
            existing_ids={},
        )
    assert integration_builder._pre_write_refusal(raw.value, failed_step="root")["error_code"] == _CONFLICT


def test_apply_sends_an_update_to_the_canonical_component_id():
    """QA-184-s1-r7-01: the platform refuses an update whose URL id differs in case from the
    component's own, so apply sends the update to the canonical id (measured by running apply
    offline; only execution is replaced)."""
    import copy
    from unittest import mock

    from boomi_mcp.categories import integration_builder

    config = {"dry_run": False, "conflict_policy": "reuse", "integration_spec": {"name": "canonical", "components": [
        {"key": "a", "type": "profile.json", "name": "a", "action": "update",
         "component_id": " " + _GUID.upper() + " ", "config": dict(_PROFILE_CONFIG)}]}}
    targets = []

    def execute(*args, **kwargs):
        targets.append(kwargs.get("target_id"))
        return {"_success": True, "component_id": kwargs.get("target_id"), "status": "updated"}

    with mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []), \
            mock.patch.object(integration_builder, "_execute_component", side_effect=execute):
        result = integration_builder._apply_plan(mock.MagicMock(), "canonical_profile", copy.deepcopy(config))
    assert result.get("_success"), result
    assert targets == [_GUID]
    assert result["results"]["a"]["component_id"] == _GUID


def test_every_declared_component_id_reaches_the_builder_through_the_canonical_authority():
    """QA-184-s1-r7-01, the sibling sweep read from the builder's source: every place a spec's or a
    process envelope's declared id is bound, compared or sent goes through `canonical_component_id`.
    The one other use echoes what the author wrote into the served plan step."""
    import ast

    from boomi_mcp.categories import integration_builder

    tree = ast.parse(Path(integration_builder.__file__).read_text(encoding="utf-8"))
    parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
    uses = []
    for node in ast.walk(tree):
        if not (isinstance(node, ast.Attribute) and node.attr == "component_id"
                and isinstance(node.value, ast.Name) and node.value.id in ("comp", "envelope")):
            continue
        parent = parents[node]
        if isinstance(parent, ast.Call) and getattr(parent.func, "id", None) == "_first_nonblank_str":
            parent = parents[parent]
        if isinstance(parent, ast.Call) and getattr(parent.func, "id", None) == "canonical_component_id":
            uses.append("canonical")
        elif isinstance(parent, ast.Dict):
            uses.append("echo")
        else:
            uses.append("raw line {0}".format(node.lineno))
    # Non-vacuity: the planner binding (both branches), the plan's update-target check, the apply
    # target, and a canonical root's plan and execute targets.
    assert sorted(uses) == ["canonical"] * 6 + ["echo"], uses


def test_every_symbol_is_described_by_its_own_spec():
    """Correction batch 9, as an invariant over the symbol model: every field of each symbol equals the same
    field with that spec alone in the table, so no spec's configuration describes another. Three references
    naming one operation nothing in the request writes keep their own facts, including the connection each
    names and the path-binding requirement the snapshot reads for each. The fields are read from the model,
    so a fact added later is covered."""
    from types import SimpleNamespace

    from boomi_mcp.authoring.workflow import _connector_metadata_from_components
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1

    operation_id = "66ff8c9e-9c83-48d7-8ec8-921783ced17a"
    base = [_spec("p1", "profile.json"), _spec("conn_a", "connector-settings", connector_type="rest"),
            _spec("conn_b", "connector-settings", connector_type="rest")]
    references = [
        _spec("op_get", "connector-action", component_id=operation_id, reference_only=True, connector_type="rest",
              operation_mode="execute", method="GET", connection_ref_key="conn_a", response_profile_id="$ref:p1"),
        _spec("op_alias", "connector-action", action="update", component_id=operation_id.upper(), connector_type="rest"),
        _spec("op_other", "connector-action", component_id=operation_id, reference_only=True, connector_type="rest",
              operation_mode="execute", method="POST", connection_ref_key="conn_b"),
    ]
    routes = {"op_get": "dynamic", "op_other": "static"}

    def lookup(key):
        if key not in routes:
            return None
        return SimpleNamespace(component_key=key, route_state=routes[key], family="rest",
                               listener_input_type=None, listener_request_profile=None)

    snapshot = SimpleNamespace(lookup=lookup)
    fields = sorted(set(ComponentSymbolV1.model_fields) - {"ref", "component_id"})

    def table(components):
        return {symbol.ref: symbol for symbol in build_symbol_table(
            components, connector_metadata=_connector_metadata_from_components(components),
            connector_resolution_snapshot=snapshot).symbols}

    combined = table(base + references)
    for reference in references:
        alone = table(base + [reference])["$ref:" + reference.key]
        assert {name: getattr(combined["$ref:" + reference.key], name) for name in fields} == {
            name: getattr(alone, name) for name in fields}, reference.key
    keys = ("op_get", "op_alias", "op_other")
    # Non-vacuity: the three name one component and still differ in their own facts.
    assert len({combined["$ref:" + key].bound_component_id for key in keys}) == 1
    assert [combined["$ref:" + key].action_type for key in keys] == ["GET", None, "POST"]
    assert [combined["$ref:" + key].connection_ref for key in ("op_get", "op_other")] == ["$ref:conn_a", "$ref:conn_b"]
    assert [combined["$ref:" + key].requires_path_binding for key in ("op_get", "op_other")] == [True, False]


def test_a_reference_names_its_own_connection():
    """Pre-commit verification of correction batch 7, under correction batch 9: the operation->connection edge
    is a fact of the STEP. The builder emits identical operation XML whichever connection is named, so each
    reference keeps the connection it names, and an operation the request writes is named by its writer alone."""
    from boomi_mcp.authoring.workflow import _connector_metadata_from_components
    from boomi_mcp.categories.components.builders.connector_builder import RestClientOperationBuilder

    config = {"component_type": "connector-action", "connector_type": "rest", "operation_mode": "execute",
              "component_name": "op", "method": "GET", "path": "/v1/things",
              "response_profile_id": "profile-guid-1", "response_profile_type": "json"}
    # The authority: what apply writes into the operation does not depend on the connection.
    assert (RestClientOperationBuilder().build(**dict(config, connection_ref_key="conn_a"))
            == RestClientOperationBuilder().build(**dict(config, connection_ref_key="conn_b")))

    operation_id = "66ff8c9e-9c83-48d7-8ec8-921783ced17a"
    base = [_spec("conn_a", "connector-settings", connector_type="rest"),
            _spec("conn_b", "connector-settings", connector_type="rest")]
    references = [
        _spec("op_a", "connector-action", component_id=operation_id, reference_only=True, connector_type="rest",
              operation_mode="execute", method="GET", connection_ref_key="conn_a"),
        _spec("op_b", "connector-action", component_id=operation_id.upper(), reference_only=True, connector_type="rest",
              operation_mode="execute", method="GET", connection_ref_key="conn_b"),
    ]
    symbols = {symbol.ref: symbol for symbol in build_symbol_table(
        base + references, connector_metadata=_connector_metadata_from_components(base + references)).symbols}
    assert [symbols["$ref:op_a"].connection_ref, symbols["$ref:op_b"].connection_ref] == ["$ref:conn_a", "$ref:conn_b"]
    writer = _spec("op", "connector-action", action="update", component_id=operation_id, connector_type="rest",
                   operation_mode="execute", method="GET", connection_ref_key="conn_a")
    with pytest.raises(ComponentWriteConflictError):
        build_symbol_table(base + references + [writer])


def test_a_listener_named_beside_its_writer_is_refused():
    """Stage-2 review round r8 (the cleared listener profile), under correction batch 9: a WSS listener update
    that omits its request profile clears it at apply, and no other spec may name that listener beside it,
    whichever case its GUID is spelled in."""
    listener_id = "66ff8c9e-9c83-48d7-8ec8-921783ced17a"
    writer = _spec("op", "connector-action", action="update", component_id=listener_id, connector_type="wss",
                   operation_mode="listen", input_type="singlejson")
    reference = _spec("op_ref", "connector-action", component_id=listener_id.upper(), reference_only=True,
                      connector_type="wss")
    with pytest.raises(ComponentWriteConflictError) as refused:
        build_symbol_table([writer, reference])
    assert refused.value.conflicts == {listener_id: ("op", "op_ref")}


def test_a_reference_only_spec_spelling_a_guid_in_upper_case_binds_the_component():
    """Pre-commit verification of correction batch 7, under correction batch 9: the planner binding's
    reference_only branch reads the canonical id. A reference_only update or create spelling the GUID in upper
    case, at the top level or in its config, beside an update of it names the written component twice. Two
    reference_only spellings of a component nothing in the request writes bind it once and are admitted."""
    upper = _GUID.upper()
    writer = _spec("w", "documentcache", action="update", component_id=_GUID, profile_id="$ref:p1")
    for reference in (
        _spec("r", "documentcache", action="update", component_id=upper, reference_only=True),
        _spec("r", "documentcache", component_id=upper, reference_only=True),
        IntegrationComponentSpec(key="r", type="documentcache", name="r",
                                 config={"reference_only": True, "component_id": upper}),
    ):
        with pytest.raises(ComponentWriteConflictError) as refused:
            build_symbol_table([_spec("p1", "profile.json"), writer, reference])
        assert refused.value.conflicts == {_GUID: ("r", "w")}
    symbols = {symbol.ref: symbol for symbol in build_symbol_table([
        _spec("r", "documentcache", component_id=upper, reference_only=True),
        IntegrationComponentSpec(key="s", type="documentcache", name="s",
                                 config={"reference_only": True, "component_id": _GUID}),
    ]).symbols}
    assert symbols["$ref:r"].bound_component_id == symbols["$ref:s"].bound_component_id == _GUID


def test_a_blank_update_id_names_nothing_at_plan_and_at_apply():
    """Pre-commit verification of correction batch 7: a blank top-level id names nothing, so an update
    naming no resolvable target plans `error_missing_target` and apply executes nothing (measured by
    running the plan and apply offline)."""
    import copy
    from unittest import mock

    from boomi_mcp.categories import integration_builder

    config = {"dry_run": False, "conflict_policy": "reuse", "integration_spec": {"name": "blank", "components": [
        {"key": "a", "type": "profile.json", "name": "a", "action": "update", "component_id": "   ",
         "config": dict(_PROFILE_CONFIG)}]}}
    calls = []
    with mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []), \
            mock.patch.object(integration_builder, "_execute_component",
                              side_effect=lambda *a, **k: calls.append(k) or {"_success": True}):
        plan = integration_builder._build_plan(mock.MagicMock(), copy.deepcopy(config))
        result = integration_builder._apply_plan(mock.MagicMock(), "blank_profile", copy.deepcopy(config))
    assert [(step.get("key"), step.get("planned_action")) for step in plan.get("steps") or []] == [("a", "error_missing_target")]
    assert result.get("_success") is False and calls == []


def test_a_canonical_root_update_reads_its_target_by_the_canonical_id():
    """Pre-commit verification of correction batch 7: a canonical process root updated by an upper-case
    GUID reads and writes its live target by the canonical id, through the public dispatcher with only
    the network boundary faked (the #153 end-to-end harness). The live read is made to fail, so nothing
    is written."""
    from unittest.mock import MagicMock, patch

    import test_issue_153_canonical_apply_e2e as e2e
    from _m12_11_support import appliable_process_unit
    from boomi_mcp.categories.integration_builder import build_integration_action

    unit = appliable_process_unit(component_id=_GUID.upper())
    unit = unit.model_copy(update={"envelope": unit.envelope.model_copy(update={"action": "update"})})
    with patch(e2e._PAGINATE) as paginate:
        paginate.return_value = []
        payload = e2e._bound_payload(e2e.process_ir_request(units=(unit,)))
    reads = []

    def get_xml(_client, component_id, *_args, **_kwargs):
        reads.append(component_id)
        if isinstance(component_id, str) and component_id.strip().lower() == _GUID:
            raise RuntimeError("the live component cannot be read")
        return {"type": "connector-settings", "xml": e2e._LIVE_COMPONENT_XML}

    with patch(e2e._PAGINATE) as paginate, patch(e2e._EXECUTE) as execute, patch(e2e._GET_XML) as read:
        paginate.return_value = []
        execute.side_effect = lambda *a, **k: {"_success": True, "component_id": "cid-1"}
        read.side_effect = get_xml
        build_integration_action(MagicMock(), e2e._PROFILE, "apply", config={"authoring_request": payload, "dry_run": False})
    target_reads = [value for value in reads if isinstance(value, str) and value.strip().lower() == _GUID]
    assert target_reads and set(target_reads) == {_GUID}, reads


def test_a_connection_binding_spelling_one_guid_two_ways_names_one_component():
    """Pre-commit verification of correction batch 7 (the governance sibling): a connection binding's
    top-level and config ids are compared in canonical spelling, so two spellings of one GUID are one
    component. Two different ids are still a binding conflict. Asked of the governance check itself,
    which the typed plan runs before anything else about the binding."""
    from boomi_mcp.authoring.governance import _refuse_contradictory_identity
    from boomi_mcp.errors import GOVERNANCE_CONNECTION_BINDING_CONFLICT

    def binding(top_level, in_config):
        config = {"connector_type": "rest", "base_url": "https://x.invalid", "component_id": in_config}
        return IntegrationComponentSpec(key="conn", type="connector-settings", name="conn",
                                        component_id=top_level, config=config), config

    component, config = binding(_GUID, " " + _GUID.upper() + " ")
    _refuse_contradictory_identity(component, config, "conn")
    component, config = binding(_GUID, "0370D8D8-2C63-42D7-AE11-9AA5BBF64262")
    with pytest.raises(Exception) as refused:
        _refuse_contradictory_identity(component, config, "conn")
    assert getattr(refused.value, "code", None) == GOVERNANCE_CONNECTION_BINDING_CONFLICT


# ---------------------------------------------------------------------------
# Stage-2 review round r7 (`cdx-review.7pic9D`), correction batch 8
# ---------------------------------------------------------------------------


def test_the_round_r8_shapes_are_refused_before_any_fact_is_read():
    """Stage-2 review rounds r7 and r8 and QA round r9 (correction batch 9). Each shape named one existing
    component through a writer and a reference, and every rule for which spec describes it was wrong for one
    of them. The request is now refused before any fact is read:
    - a rename-only operation update beside a reference_only spec of the same operation;
    - a raw-XML operation update beside a reference declaring GET;
    - a listener update that clears its request profile beside a reference of the old listener.
    Alone, the reference keeps its own declared action, and a call through it is not refused as an
    unsupported action."""
    from boomi_mcp.authoring.workflow import _connector_metadata_from_components

    operation_id = "66ff8c9e-9c83-48d7-8ec8-921783ced17a"
    conn = _spec("conn", "connector-settings", connector_type="rest")
    reference = _spec("op_ref", "connector-action", component_id=operation_id, reference_only=True,
                      connector_type="rest", operation_mode="execute", method="GET", connection_ref_key="conn")
    writers = (
        _spec("op", "connector-action", action="update", component_id=operation_id, connector_type="rest",
              component_name="renamed"),
        _spec("op", "connector-action", action="update", component_id=operation_id, connector_type="rest",
              xml="<submitted/>"),
        _spec("op", "connector-action", action="update", component_id=operation_id, connector_type="wss",
              operation_mode="listen", input_type="singlejson"),
    )
    for writer in writers:
        with pytest.raises(ComponentWriteConflictError) as refused:
            build_symbol_table([conn, writer, reference])
        assert refused.value.conflicts == {operation_id: ("op", "op_ref")}
    alone = build_symbol_table([conn, reference], connector_metadata=_connector_metadata_from_components([conn, reference]))
    call = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "connector_call", "operation_ref": "$ref:op_ref"}, {"kind": "stop"}]}})
    codes = [item.code for item in validate_process_ir(call, alone).errors]
    assert "PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED" not in codes, codes


# ---------------------------------------------------------------------------
# Correction batch 10: a spec bound by NAME (QA-184-s1-r10-01)
# ---------------------------------------------------------------------------

_STORED = "stored cache"


def _named_candidates(name_to_id):
    """`_resolve_existing_components` answering by exact name, as the account does, recording each read."""
    calls = []

    def resolve(_client, comp):
        calls.append(comp.key)
        component_id = name_to_id.get(comp.name)
        return [{"component_id": component_id, "name": comp.name}] if component_id else []

    return resolve, calls


def _by_name_components():
    return [
        _spec("p1", "profile.json"),
        _spec("writer", "documentcache", action="update", component_id=_CACHE_ID, profile_id="$ref:p1"),
        IntegrationComponentSpec(key="by_name", type="documentcache", action="create", name=_STORED,
                                 config={"profile_id": "$ref:p1"}),
        IntegrationComponentSpec(key="reference_by_name", type="documentcache", action="create", name=_STORED,
                                 config={"reference_only": True}),
    ]


def _by_name_request_components():
    typed = [_profile("p_a", "a1"), _cache("u1", "p_a", "a1", "create_by_id"), _cache("u2", "p_a", "a1", "new")]
    typed[1]["action"] = "update"
    typed[2]["name"] = typed[2]["config"]["component_name"] = _STORED
    return typed


def test_a_name_bound_spec_beside_its_writer_is_refused_on_the_typed_plan():
    """QA-184-s1-r10-01 on the route a caller reaches: with the account, a cache named by name beside the update of
    that cache reports the write conflict for both specs; a name the account does not hold binds nothing."""
    from unittest import mock

    from boomi_mcp.categories import integration_builder

    typed = _by_name_request_components()
    request = AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
        "intent_kind": "process_ir", "integration_name": "by_name",
        "units": [{"envelope": {"component_key": "root", "name": "root", "action": "create",
                                "depends_on": [spec["key"] for spec in typed]},
                   "process_ir": {"version": "1", "body": {"kind": "sequence", "steps": [
                       {"kind": "passthrough"}, {"kind": "stop"}]}}}],
        "components": typed, "conflict_policy": "reuse"}})

    def conflicts(name_to_id):
        resolve, _calls = _named_candidates(name_to_id)
        with mock.patch.object(integration_builder, "_resolve_existing_components", resolve), \
                mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []):
            result = plan_authoring_request_v1(
                request, boomi_client=mock.MagicMock(), profile="qa_profile", account_id="qa_account")[0]
        return sorted((error.code, error.subject_id) for error in result.errors if error.code == _CONFLICT)

    assert conflicts({_STORED: _CACHE_ID}) == [(_CONFLICT, "u1"), (_CONFLICT, "u2")]
    assert conflicts({}) == []


def test_apply_binds_a_name_bound_spec_to_the_written_component_before_any_write():
    """QA-184-s1-r10-01 at apply: `_build_plan` resolves every spec with the account, and the canonical symbol table
    built from that plan, as `_apply_plan` builds it before its first write, refuses the conflict with its code."""
    import types
    from unittest import mock

    from boomi_mcp.authoring.connector_resolution_snapshot import build_connector_resolution_snapshot
    from boomi_mcp.categories import integration_builder

    raw = _by_name_request_components()
    config = {"conflict_policy": "reuse", "integration_spec": {"name": "by_name", "components": raw}}
    rows = [{"component_id": _CACHE_ID, "name": _STORED, "type": "documentcache"}]
    with mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: [dict(row) for row in rows]):
        planned = integration_builder._build_plan(mock.MagicMock(), config)
    assert planned.get("_success"), planned
    existing_ids = {step["key"]: step["existing_component_id"] for step in planned["steps"]}
    assert existing_ids["u2"] == _CACHE_ID, existing_ids
    components = [IntegrationComponentSpec(**spec) for spec in raw]
    spec = types.SimpleNamespace(components=components, processes=())
    with pytest.raises(ComponentWriteConflictError) as refused:
        integration_builder._build_canonical_symbols(
            spec=spec, resolution=build_connector_resolution_snapshot(components, declared={}),
            conflict_policy="reuse", existing_ids=existing_ids)
    assert refused.value.conflicts == {_CACHE_ID: ("u1", "u2")}
    assert integration_builder._pre_write_refusal(refused.value, failed_step="root")["error_code"] == _CONFLICT
    # CONTROL: the same symbol table from apply's plan when the name matches nothing.
    with mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []):
        unmatched = integration_builder._build_plan(mock.MagicMock(), config)
    integration_builder._build_canonical_symbols(
        spec=spec, resolution=build_connector_resolution_snapshot(components, declared={}),
        conflict_policy="reuse", existing_ids={step["key"]: step["existing_component_id"] for step in unmatched["steps"]})


def test_a_binding_the_account_answers_decides_identity_conflicts_and_the_written_configuration():
    """QA-184-s1-r10-01 and the pre-commit verification of correction batch 10. The route's binding map, as
    apply's component plan answers it, decides three things. The first is which component a spec bound by
    name is, which makes a write conflict beside the writer. The second is that a create reused by name
    contributes nothing from its discarded configuration. The third is that an update bound only by name
    writes that component. Without the map, only declared ids bind."""
    from boomi_mcp.categories import integration_builder

    components = _by_name_components()
    account = {"by_name": _CACHE_ID.upper(), "reference_by_name": _CACHE_ID}
    with pytest.raises(ComponentWriteConflictError) as refused:
        build_symbol_table(components, existing_ids=account)
    assert refused.value.conflicts == {_CACHE_ID: ("by_name", "reference_by_name", "writer")}
    with pytest.raises(ComponentWriteConflictError) as cloned:
        build_symbol_table(components, conflict_policy="clone", existing_ids=account)
    assert cloned.value.conflicts == {_CACHE_ID: ("reference_by_name", "writer")}
    build_symbol_table(components)  # the request alone cannot see a name match

    writerless = [component for component in components if component.key != "writer"]
    symbols = {symbol.ref: symbol for symbol in build_symbol_table(writerless, existing_ids=account).symbols}
    assert (symbols["$ref:by_name"].bound_component_id, symbols["$ref:by_name"].cache_profile_ref) == (_CACHE_ID, None)
    assert symbols["$ref:reference_by_name"].bound_component_id == _CACHE_ID
    by_name = next(component for component in components if component.key == "by_name")
    assert integration_builder.apply_writes_component_config(by_name, "reuse") is True
    assert integration_builder.apply_writes_component_config(by_name, "reuse", existing_ids=account) is False
    assert integration_builder.apply_writes_component_config(by_name, "clone", existing_ids=account) is True
    unmatched = build_symbol_table(writerless, existing_ids={"by_name": None, "reference_by_name": None}).symbols
    assert {symbol.ref: symbol.cache_profile_ref for symbol in unmatched}["$ref:by_name"] == "$ref:p1"

    update_by_name = IntegrationComponentSpec(key="update_by_name", type="documentcache", action="update",
                                              name=_STORED, config={"profile_id": "$ref:p1"})
    assert integration_builder.component_writes_existing(update_by_name) is False
    assert integration_builder.component_writes_existing(update_by_name, existing_ids={"update_by_name": _CACHE_ID})
    reference = _spec("reference", "documentcache", component_id=_CACHE_ID, reference_only=True)
    with pytest.raises(ComponentWriteConflictError) as by_name_writer:
        build_symbol_table([_spec("p1", "profile.json"), update_by_name, reference],
                           existing_ids={"update_by_name": _CACHE_ID})
    assert by_name_writer.value.conflicts == {_CACHE_ID: ("reference", "update_by_name")}


_CONN = {"key": "conn", "type": "connector-settings", "name": "probe conn", "action": "create",
         "config": {"connector_type": "rest", "component_name": "probe conn",
                    "base_url": "http://host.docker.internal:8081", "auth": "NONE"}}


def _named(spec, name=_STORED):
    spec["name"] = name
    spec["config"]["component_name"] = name.strip()
    return spec


def _route_request(components, ir=None):
    ir = ir or {"version": "1", "body": {"kind": "sequence", "steps": [{"kind": "passthrough"}, {"kind": "stop"}]}}
    return AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
        "intent_kind": "process_ir", "integration_name": "routes",
        "units": [{"envelope": {"component_key": "root", "name": "root", "action": "create",
                                "depends_on": [spec["key"] for spec in components]},
                   "process_ir": ir}],
        "components": components, "conflict_policy": "reuse"}})


def _writer_beside(second):
    writer = _cache("u1", "p_a", "a1", "create_by_id")
    writer["action"] = "update"
    return [_profile("p_a", "a1"), writer, second]


def _route_cases():
    padded = _named(_cache("u2", "p_a", "a1", "new"), " " + _STORED + " ")
    typecase = _named(_cache("u2", "p_a", "a1", "new"))
    typecase["type"] = "DocumentCache"
    wrapper = {"key": "u2", "type": "component", "name": _STORED, "action": "create",
               "config": {"type": "documentcache", "reference_only": True}}
    writer_by_name = _named(_cache("u1", "p_a", "a1", "new"))
    writer_by_name["action"] = "update"
    through_alias = [_CONN, _profile("p_client", "key"), _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a"),
                     _profile("p_a", "a1"), _profile("p_b", "b2"), _map("m1", "p_client", "p_a", "key", "a1"),
                     _map("m2", "p_a", "p_b", "a1", "b2"),
                     _named(_cache("c_a", "p_a", "a1", "new")), _named(_cache("c_alias", "p_a", "a1", "new"))]
    mixed = [_CONN, _profile("p_client", "key"), _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a"),
             _get("op_get2", "97ef6619-0f72-41bf-9b29-dba25de5f9da"), _profile("p_a", "a1"), _profile("p_b", "b2"),
             _map("m1", "p_client", "p_a", "key", "a1"), _map("m2", "p_a", "p_b", "a1", "b2"),
             _named(_cache("c_a", "p_a", "a1", "new")), _cache("c_alias", "p_client", "key", "reference_only")]
    return {
        "exact_name": (_route_request(_writer_beside(_named(_cache("u2", "p_a", "a1", "new")))), _CONFLICT),
        "padded_name": (_route_request(_writer_beside(padded)), _CONFLICT),
        "type_case": (_route_request(_writer_beside(typecase)), _CONFLICT),
        "wrapper": (_route_request(_writer_beside(wrapper)), _CONFLICT),
        "writer_by_name": (_route_request([_profile("p_a", "a1"), writer_by_name,
                                           _cache("c_ref", "p_a", "a1", "reference_only")]), _CONFLICT),
        "name_matches_nothing": (_route_request(_writer_beside(_named(_cache("u2", "p_a", "a1", "new"), "another"))),
                                 None),
        # #186 (SELF-184-78): both caches are bound to the stored cache, so apply writes neither and
        # their P1 configuration describes nothing. The stored cache cannot declare P1 — a profile this
        # request creates — so writing P1 into it is refused on every route, before any write; here the
        # offline account answers no stored bytes, an unknown profile, which matches nothing either.
        "writerless_through_alias": (_route_request(through_alias, _THROUGH_ALIAS), _MISMATCH),
        "writerless_mixed": (_route_request(mixed, _MIXED), _MISMATCH),
    }


@pytest.mark.parametrize("case", sorted(_route_cases()))
def test_plan_compile_and_apply_judge_one_binding(case):
    """Pre-commit verification of correction batch 10: the typed plan, compile, the raw apply and the typed
    apply read the one component plan apply builds with the account, so they agree on every spelling of a
    name binding the verification confirmed. The spellings are a padded name, a type in another case, a
    wrapper spec, an update bound by name, and requests with no writer at all. A refusal happens before any
    component is written. An admitted request passes the pre-write pass and reaches its writes. Offline: only
    the account's metadata listing and component execution are replaced."""
    import copy
    from unittest import mock

    from boomi_mcp.authoring.workflow import _normalize_intent, compile_authoring_request_v1
    from boomi_mcp.categories import integration_builder

    request, refusal = _route_cases()[case]
    rows = [{"component_id": _CACHE_ID, "name": _STORED, "type": "documentcache", "folder_name": "f"}]
    writes = []

    def execute(*args, **kwargs):
        comp = kwargs.get("comp") or (args[1] if len(args) > 1 else None)
        writes.append(getattr(comp, "key", None))
        target = kwargs.get("target_id")
        return {"_success": True, "component_id": target or "NEW-" + str(len(writes)),
                "status": "updated" if target else "created"}

    def account():
        return (mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: [dict(r) for r in rows]),
                mock.patch.object(integration_builder, "_execute_component", side_effect=execute))

    def applied(config):
        del writes[:]
        listing, executor = account()
        with listing, executor:
            try:
                result = integration_builder._apply_plan(mock.MagicMock(), "qa", copy.deepcopy(config))
            except Exception:  # noqa: BLE001 - past the pre-write pass the offline harness cannot create a process
                result = {"_success": False, "error_code": None}
        return ("refused", result.get("error_code")) if not writes else ("wrote",)

    listing, executor = account()
    with listing, executor:
        planned = plan_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa",
                                            account_id="qa_account")[0]
    plan_codes = {code for error in planned.errors for code in (error.code, *error.cause_codes)}
    raw = applied({"dry_run": False, "conflict_policy": "reuse",
                   "integration_spec": _normalize_intent(request).integration_spec.model_dump(mode="json")})
    if refusal is None:
        assert not planned.errors, plan_codes
        assert raw == ("wrote",), raw
        client = mock.MagicMock()
        listing, executor = account()
        with listing, executor:
            compiled = compile_authoring_request_v1(request, boomi_client=client, profile="qa",
                                                    account_id=integration_builder._client_account_id(client))[0]
        payload = request.model_dump(mode="json")
        payload["expected_capability_revision"] = compiled.revision_binding.capability_revision
        payload["expected_compile_hash"] = compiled.revision_binding.compile_hash
        assert applied({"dry_run": False, "authoring_request": payload}) == ("wrote",)
    else:
        assert refusal in plan_codes, plan_codes
        assert raw == ("refused", refusal), raw
        listing, executor = account()
        with listing, executor, pytest.raises(Exception) as blocked:
            compile_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa",
                                         account_id="qa_account")
        assert refusal in {code for diagnostic in getattr(blocked.value, "diagnostics", ())
                           for code in (diagnostic.code, *diagnostic.cause_codes)}, blocked.value


def test_every_identity_reading_takes_the_bindings_its_route_resolved():
    """Correction batch 10, the sibling sweep read from the source.

    - Every call of an identity reading passes the route's bindings (`existing_ids`): the binding itself, the
      reuse set, the declared bindings, whether an update writes an existing component, the write-conflict
      check, whether apply writes a spec's configuration, and the symbol table.
    - The exceptions are three modules. The recipe engine and the revision oracle touch no account by contract,
      and effect derivation holds no plan: for a create under `reuse` it already answers "may be substituted",
      whatever the binding.
    - The declared-only planner binding is read for its id by `_bound_existing_id` and, since #159 S3, by flat
      process admission (`flat_process_refusal_field`: an explicit declared id or nothing).
    - `apply_writes_component_config` reads only its `reference_only` flag.
    - Canonical safe-edit admission and its dependency read use declared ids only (a name binding is refused), so they pass no bindings.
    - Flat process admission (#159 S3) binds only by an explicit declared id on every route, so it passes none either.
    - Both account-holding routes build the map from their component plan."""
    import ast

    from boomi_mcp.categories import integration_builder

    src = Path(integration_builder.__file__).resolve().parents[1]
    readings = {"_bound_existing_id", "reused_keys_for_components", "declared_bindings_for_components",
                "component_writes_existing", "component_write_conflicts", "apply_writes_component_config",
                "build_symbol_table"}
    exempt = {"recipes/engine.py", "authoring/contract.py", "authoring/process_ir_effects.py"}
    # Canonical safe-edit admission is account-less and resolves nothing by name: it reads only
    # DECLARED ids (a name binding is refused as COMPONENT_EDIT_BINDING_REQUIRED), so it holds no
    # route bindings to pass; `_verified_dependencies` then reads exactly those declared ids from the
    # account. Exempt by (module, function), not by module.
    declared_only_owners = {
        ("categories/components/safe_edit_component.py", "_admit_canonical_request"),
        ("categories/components/safe_edit_component.py", "_verified_dependencies"),
        # #159 S3 (step-4 decision 4): flat process admission binds ONLY by an explicit
        # declared id, deliberately account-independent — a name-only row refuses even
        # when the account holds a match — so it reads the DECLARED binding, never the
        # route's resolved one.
        ("authoring/process_admission.py", "flat_process_refusal_field"),
    }

    def calls(path):
        tree = ast.parse(path.read_text(encoding="utf-8"))
        parents = {child: node for node in ast.walk(tree) for child in ast.iter_child_nodes(node)}
        for node in ast.walk(tree):
            if not isinstance(node, ast.Call):
                continue
            called = node.func.id if isinstance(node.func, ast.Name) else getattr(node.func, "attr", None)
            owner = node
            while owner in parents and not isinstance(owner, (ast.FunctionDef, ast.AsyncFunctionDef)):
                owner = parents[owner]
            yield called, (owner.name if isinstance(owner, ast.FunctionDef) else "<module>"), node, parents.get(node)

    unbound, declared, planned, seen = [], set(), set(), 0
    for path in sorted(src.rglob("*.py")):
        rel = path.relative_to(src).as_posix()
        for called, owner, call, parent in calls(path):
            if called in readings:
                seen += 1
                passes = any(keyword.arg == "existing_ids" for keyword in call.keywords) or (
                    called == "_bound_existing_id" and len(call.args) >= 2)
                if not passes and rel not in exempt and (rel, owner) not in declared_only_owners:
                    unbound.append("{0}:{1}:{2}".format(rel, owner, called))
            if called == "resolve_planner_binding" and any(k.arg == "declared_only" for k in call.keywords):
                declared.add((owner, parent.attr if isinstance(parent, ast.Attribute) else None))
            if called == "planned_existing_ids":
                planned.add(owner)
    assert unbound == [], unbound
    assert declared == {("_bound_existing_id", "existing_id"), ("apply_writes_component_config", "reference_only"),
                        ("flat_process_refusal_field", "existing_id")}, declared
    assert planned >= {"_apply_plan", "plan_authoring_request_v1"}, planned
    assert seen > 20, seen


def test_an_unbuildable_component_plan_is_served_as_unjudged():
    """QA-184-s1-r11-01, QA-184-s1-r12-01 and the owner decision of 2026-09-14.

    With an account in hand, the component plan could not be built because the name listing failed. The owner's
    decision is that plan and compile keep working while the account is unreadable. So nothing blocks, and the
    plan serves one advisory naming every verdict that plan decides and nobody judged. That covers a single create
    under `fail`, whose collision only the account decides, as well as a writer beside a name.
    - The binding compiled then is compiled again at apply against the readable account, which refuses it with no
      write, because the account decides the name conflict the degraded plan could not see.
    - Without a client the plan says only that the lint did not run.
    - A working account serves neither advisory.
    Offline: only the name listing fails, and a lookup by id answers empty."""
    import copy
    from unittest import mock

    from boomi_mcp.authoring.workflow import compile_authoring_request_v1
    from boomi_mcp.categories import integration_builder

    def request(components, policy="reuse"):
        return AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
            "intent_kind": "process_ir", "integration_name": "unjudged",
            "units": [{"envelope": {"component_key": "root", "name": "root", "action": "create",
                                    "depends_on": [spec["key"] for spec in components]},
                       "process_ir": {"version": "1", "body": {"kind": "sequence", "steps": [
                           {"kind": "passthrough"}, {"kind": "stop"}]}}}],
            "components": components, "conflict_policy": policy}})

    writer = _cache("u1", "p_a", "a1", "create_by_id")
    writer["action"] = "update"
    beside_writer = request([_profile("p_a", "a1"), writer, _named(_cache("u2", "p_a", "a1", "new"))])
    single_under_fail = request([_profile("p_a", "a1"), _named(_cache("c_a", "p_a", "a1", "new"))], policy="fail")

    def unreadable(_client, _comp):
        raise ConnectionError("the component metadata listing failed")

    def component_plan(diagnostics):
        return [d for d in diagnostics if d.code == "AUTHORING_COMPILE_BLOCKED" and d.subject_kind == "component_plan"]

    def listing(resolver):
        return (mock.patch.object(integration_builder, "_resolve_existing_components", resolver),
                mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []))

    def planned(req, client=True, resolver=unreadable):
        names, by_id = listing(resolver)
        with names, by_id:
            return plan_authoring_request_v1(req, boomi_client=mock.MagicMock() if client else None,
                                             profile="qa", account_id="qa_account")[0]

    for req in (beside_writer, single_under_fail):
        served = planned(req)
        assert not component_plan(served.errors), served.errors
        (advisory,) = component_plan(served.warnings)
        assert advisory.severity == "advisory"
        for verdict in ("could not be built from the account", "which existing component each spec names",
                        "write conflicts", "ambiguous or colliding names", "profile facts",
                        "apply refuses a binding the account decides differently"):
            assert verdict in advisory.message, (verdict, advisory.message)

    # Without a client the lint simply did not run; a working account serves no component-plan advisory at all.
    (offline,) = component_plan(planned(beside_writer, client=False).warnings)
    assert "did not run" in offline.message and "could not be built" not in offline.message
    # (Its component-plan lint ran, so its own warnings may be served; what must be absent is the unjudged advisory.)
    assert not [d for d in component_plan(planned(beside_writer, resolver=lambda _client, _comp: []).warnings)
                if d.severity == "advisory"]

    # The guard the advisory names: the binding compiled while the listing failed is refused at apply once the
    # account answers, before any write.
    names, by_id = listing(unreadable)
    with names, by_id:
        compiled = compile_authoring_request_v1(beside_writer, boomi_client=mock.MagicMock(), profile="qa",
                                                account_id="qa_account")[0]
    payload = beside_writer.model_dump(mode="json")
    payload["expected_capability_revision"] = compiled.revision_binding.capability_revision
    payload["expected_compile_hash"] = compiled.revision_binding.compile_hash
    rows = [{"component_id": _CACHE_ID, "name": _STORED, "type": "documentcache", "folder_name": "f"}]
    writes = []
    with mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: [dict(r) for r in rows]), \
            mock.patch.object(integration_builder, "_execute_component",
                              side_effect=lambda *a, **k: writes.append(k.get("target_id")) or {"_success": True}):
        applied = integration_builder._apply_plan(
            mock.MagicMock(), "qa", copy.deepcopy({"dry_run": False, "authoring_request": payload}))
    assert applied.get("_success") is False, applied
    assert writes == [], writes


def test_apply_refuses_a_binding_it_could_not_confirm_against_the_account():
    """QA-184-s1-r13-01. A typed apply confirms its binding by compiling again. By the owner decision of 2026-09-14
    that compile degrades when the component plan cannot be built from the account. So when the name listing failed
    only inside apply's own recompile, the recompile reproduced a hash compiled while the account was unreadable,
    and the write loop then bound from the account that answered again.
    - Now the recompile's unbuilt component plan refuses the apply before any binding is compared, with nothing
      written.
    - CONTROL: the same binding with a listing that never fails inside the recompile, and a healthy compile applied
      to a healthy account, both reach their writes.
    Offline: only the name listing, the metadata listing and component execution are replaced."""
    import copy
    import json
    from unittest import mock

    from boomi_mcp.authoring.workflow import compile_authoring_request_v1
    from boomi_mcp.categories import integration_builder

    request = _route_request([_profile("p_a", "a1"), _named(_cache("c_a", "p_a", "a1", "new"))])
    rows = [{"component_id": _CACHE_ID, "name": _STORED, "type": "documentcache", "folder_name": "f"}]
    real = integration_builder._resolve_existing_components
    client = mock.MagicMock()
    account_id = integration_builder._client_account_id(client)

    def in_recompile():
        frame = sys._getframe()
        while frame is not None:
            if frame.f_code.co_name == "preflight_typed_apply_v1":
                return True
            frame = frame.f_back
        return False

    def unreadable(_client, _comp):
        raise ConnectionError("the component metadata listing failed")

    def split(listed_client, comp):
        if in_recompile():
            raise ConnectionError("the component metadata listing failed during apply's recompile")
        return real(listed_client, comp)

    def listing(resolver):
        return (mock.patch.object(integration_builder, "_resolve_existing_components", resolver),
                mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: [dict(r) for r in rows]))

    def compiled_with(resolver):
        names, metadata = listing(resolver)
        with names, metadata:
            return compile_authoring_request_v1(request, boomi_client=client, profile="qa", account_id=account_id)[0]

    def applied_with(binding, resolver):
        payload = request.model_dump(mode="json")
        payload["expected_capability_revision"] = binding.revision_binding.capability_revision
        payload["expected_compile_hash"] = binding.revision_binding.compile_hash
        writes = []

        def execute(*args, **kwargs):
            comp = kwargs.get("comp") or (args[1] if len(args) > 1 else None)
            writes.append(getattr(comp, "key", None))
            target = kwargs.get("target_id")
            return {"_success": True, "component_id": target or "NEW-" + str(len(writes)),
                    "status": "updated" if target else "created"}

        names, metadata = listing(resolver)
        with names, metadata, mock.patch.object(integration_builder, "_execute_component", side_effect=execute):
            try:
                result = integration_builder._apply_plan(
                    mock.MagicMock(), "qa", copy.deepcopy({"dry_run": False, "authoring_request": payload}))
            except Exception:  # noqa: BLE001 - past the pre-write pass the offline harness cannot create a process
                result = {"_success": False, "error_code": None}
        return result, writes

    degraded = compiled_with(unreadable)
    healthy = compiled_with(real)
    assert degraded.revision_binding.compile_hash != healthy.revision_binding.compile_hash, (
        "the unreadable account must compile a different binding, or the split window proves nothing")

    refused, writes = applied_with(degraded, split)
    assert writes == [], writes
    assert refused.get("error_code") == "AUTHORING_APPLY_VALIDATION_REQUIRED", refused
    assert "could not build the component plan from the account" in json.dumps(refused), refused

    # CONTROL: the binding and account the refusal needs are real. A healthy compile applied to the healthy account
    # writes, so the refusal above is the unbuilt component plan and not the harness.
    assert applied_with(healthy, real)[1], "a healthy apply of a healthy binding must reach its writes"


def test_every_identity_decision_of_the_plan_route_moves_the_compiler_revision():
    """CDX-184-r11-01, the structural half. The revision oracle and its perturbations were hand-listed, and each
    batch that added an identity reading to the typed plan's route left it uncovered: the served compiler revision
    stayed identical while plan and compile acceptance changed (SELF-184-28, then CDX-184-r11-01).

    The set is now derived from the source: every function the validation route imports from the builder, in
    `build_symbol_table`, `_validate_processes` and `plan_authoring_request_v1`. Each must be reached by the
    revision oracle, called directly or through `build_symbol_table`, and perturbed in
    `test_the_revision_moves_with_component_identity_and_forwarding_behaviour`, which asserts that every
    perturbation moves the revision. The exceptions are the error class and `_client_account_id`, which names the
    account a resolution describes and decides no verdict."""
    import ast

    from boomi_mcp.categories import integration_builder

    src = Path(integration_builder.__file__).resolve().parents[1]
    route = {"authoring/workflow.py": {"_validate_processes", "plan_authoring_request_v1"},
             "recipes/materialization.py": {"build_symbol_table"}}
    exempt = {"ComponentWriteConflictError", "_client_account_id"}

    def functions(path):
        return {node.name: node for node in ast.walk(ast.parse(path.read_text(encoding="utf-8")))
                if isinstance(node, ast.FunctionDef)}

    def builder_imports(node):
        return {alias.name for inner in ast.walk(node) if isinstance(inner, ast.ImportFrom)
                and (inner.module or "").endswith("integration_builder") for alias in inner.names}

    decisions = set()
    for path, names in route.items():
        defined = functions(src / path)
        for name in names:
            decisions |= builder_imports(defined[name])
    decisions -= exempt

    oracle = functions(src / "authoring" / "contract.py")["_component_identity_behaviour_oracle"]
    called = {inner.func.id for inner in ast.walk(oracle)
              if isinstance(inner, ast.Call) and isinstance(inner.func, ast.Name)}
    reached = builder_imports(oracle) & called
    if "build_symbol_table" in called:
        reached |= builder_imports(functions(src / "recipes" / "materialization.py")["build_symbol_table"])
    # Closed over the builder's own calls: a reading reached only through another builder function (the reuse
    # set, through the declared bindings) is still exercised by the oracle.
    builder = functions(src / "categories" / "integration_builder.py")
    frontier = set(reached)
    while frontier:
        name = frontier.pop()
        for inner in ast.walk(builder[name]) if name in builder else ():
            if isinstance(inner, ast.Call) and isinstance(inner.func, ast.Name) and inner.func.id in builder \
                    and inner.func.id not in reached:
                reached.add(inner.func.id)
                frontier.add(inner.func.id)
    assert decisions - reached == set(), sorted(decisions - reached)

    revision_test = functions(src.parents[1] / "tests" / "test_issue_184_child_entries.py")[
        "test_the_revision_moves_with_component_identity_and_forwarding_behaviour"]
    perturbed = {
        element.elts[1].value
        for element in ast.walk(revision_test)
        if isinstance(element, ast.Tuple) and len(element.elts) == 3
        and isinstance(element.elts[0], ast.Name) and element.elts[0].id == "integration_builder"
        and isinstance(element.elts[1], ast.Constant)
    }
    assert decisions - perturbed == set(), sorted(decisions - perturbed)
    # Non-vacuity: the derivation sees the reading batch 10 added, and the perturbation parse sees its rows.
    assert {"planned_existing_ids", "reused_keys_for_components"} <= decisions, decisions
    assert len(perturbed) >= 8, perturbed


# ---------------------------------------------------------------------------
# #184 wave-level integration review (correction batch 31): two P2 findings
# ---------------------------------------------------------------------------
# #184 wave-level integration review (``--base cbab28f`` up to ``c894120``): two P2 findings.
#
# A. ``Exclude reused process bodies from child-contract derivation``. Under
#    ``conflict_policy='reuse'`` a canonical root that names an existing process, by id or by
#    an exact name match, is BOUND, and ``_execute_canonical_process`` returns before its
#    submitted body is compiled. The shared resolver still derived that body's entry
#    contract, so a waited, abort-on-error call to a reused child whose submitted body sets
#    process property ``K`` proved ``K`` for a later Branch leg the stored child need not
#    establish. A reused root now contributes no derived contract, asked of apply's own
#    predicate (``_will_reuse_at_apply``, through ``canonical_roots_reused_at_apply``), and a
#    call to it is a call to an unknown child. The #154 declaration channel had the same hole
#    (pre-existing at ``cbab28f``): a declared subprocess summary is inert for a reused child.
#
# B. ``Ignore structured profile facts when raw XML is authoritative``. A component whose
#    config carries ``xml`` is written verbatim by every write route and its structured
#    fields are never read, yet ``_profile_facts`` published them as compiler facts. A map
#    whose submitted XML names other profiles compiled because its ignored
#    ``source_profile_id``/``target_profile_id`` matched the calls around it. The facts now
#    come from ``submits_raw_component_xml``, the one predicate every write route asks, and
#    a raw-XML component states no profile.
#
# The expected verdicts are the review's own statement of each defect and the strict
# outcome a call to a child nothing derives already receives (`cap184-dpp-both-ways`'s
# ``no_abort`` row, `PROPERTY_READ_BEFORE_WRITE` at the later leg), and the map pair check's
# own rule that an absent map profile is a mismatch (``_check_map_pair``). Never this
# implementation's output.

_READ_BEFORE_WRITE = PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE
#: The later Branch leg's read of K (`_call_then_read`'s second leg).
_LATER_READ = "/body/steps/0/legs/1/steps/0"
_EXISTING = "0b31a0b3-1a0b-31a0-b31a-0b31a0b31a0b"


def _renamed(document, old, new):
    import json

    return json.loads(json.dumps(document).replace("$ref:" + old, "$ref:" + new))


#: The review's parent: a waited, abort-on-error call to `child`, then a sibling leg reading K.
_PARENT = _renamed(_call_then_read(**_WAITS_AND_ABORTS), "WRITER", "child")
#: The child whose SUBMITTED body sets K on every path.
_CHILD = _SETS_K


def _by_name(_client, participant, *_args, **_kwargs):
    """The account read apply binds a name by: the child's name matches one existing process."""
    if getattr(participant, "name", None) == "B31 child":
        return [{"component_id": _EXISTING, "name": "B31 child", "folder_name": "f"}]
    return []


def _nothing(*_args, **_kwargs):
    return []


#: ``(envelope fields, account read, conflict_policy)`` for each way apply binds the child.
_REUSED = {
    "by_declared_id": ({"component_id": _EXISTING}, _nothing, "reuse"),
    "by_name_match": ({}, _by_name, "reuse"),
}
#: Controls: apply WRITES the submitted child, so its contract is the executed one.
_WRITTEN = {
    "new_component": ({}, _nothing, "reuse"),
    "clone_of_a_declared_id": ({"component_id": _EXISTING}, _nothing, "clone"),
}


def _raw_spec(child_extra):
    return {"name": "B31 wave review", "components": [], "processes": [
        _unit(_PARENT, ("child",), key="root", name="B31 root").model_dump(mode="json"),
        _unit(_CHILD, (), key="child", name="B31 child", **child_extra).model_dump(mode="json")]}


def _raw_apply(child_extra, existing, policy):
    boundary = _ApplyBoundary(root_ids=("b31-child-cid", "b31-root-cid"))
    spec = _raw_spec(child_extra)
    with boundary.installed(existing):
        planned = build_integration_action(MagicMock(), _PROFILE, "plan", config={
            "integration_spec": copy.deepcopy(spec), "conflict_policy": policy})
        applied = build_integration_action(MagicMock(), _PROFILE, "apply", config={
            "integration_spec": copy.deepcopy(spec), "conflict_policy": policy, "dry_run": False})
    return planned, applied, boundary


def _typed_request(child_extra, policy, declarations=None):
    request = _request([_unit(_PARENT, ("child",), key="root", name="B31 root"),
                        _unit(_CHILD, (), key="child", name="B31 child", **child_extra)], [],
                       conflict_policy=policy)
    raw = request.model_dump(mode="json")
    if declarations is not None:
        raw["effect_declarations"] = declarations
    return request, raw


def _typed_plan(child_extra, existing, policy, declarations=None):
    _request_model, raw = _typed_request(child_extra, policy, declarations)
    with _ApplyBoundary().installed(existing):
        return build_integration_action(MagicMock(), _PROFILE, "plan", config={"authoring_request": raw})


def _wr_plan_errors(planned):
    return sorted((code, error["path"]) for error in planned["authoring_result"]["errors"]
                  for code in error.get("cause_codes") or ())


# ---------------------------------------------------------------------------
# A: a reused child's submitted body derives nothing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("binding", sorted(_REUSED))
def test_the_raw_route_derives_no_contract_from_a_reused_childs_submitted_body(binding):
    """The review's repro: a raw apply bound the child and admitted the later read of K on
    the strength of a body it discarded. It is refused before any write now, as a call to a
    child nothing derives is."""
    child_extra, existing, policy = _REUSED[binding]
    planned, applied, boundary = _raw_apply(child_extra, existing, policy)
    steps = {step["key"]: step["planned_action"] for step in planned["steps"]}
    assert steps == {"child": "reuse", "root": "create"}, steps
    assert applied["_success"] is False, applied
    assert (applied["error_code"], applied["failed_step"]) == (_READ_BEFORE_WRITE, "root"), applied
    assert "Offending path: {0}.".format(_LATER_READ) in applied["hint"], applied["hint"]
    assert boundary.created == [] and boundary.executed == {}, (boundary.created, boundary.executed)


@pytest.mark.parametrize("binding", sorted(_REUSED))
def test_the_typed_route_derives_no_contract_from_a_reused_childs_submitted_body(binding):
    child_extra, existing, policy = _REUSED[binding]
    planned = _typed_plan(child_extra, existing, policy)
    assert planned["authoring_result"]["validation_report"]["is_valid"] is False
    assert (_READ_BEFORE_WRITE, _LATER_READ) in _wr_plan_errors(planned), _wr_plan_errors(planned)


@pytest.mark.parametrize("binding", sorted(_WRITTEN))
def test_a_child_apply_writes_keeps_its_derived_contract_on_both_routes(binding):
    """Controls: a new child and a clone are WRITTEN, so the body that sets K is the one
    that runs, and the later read stays admitted (`cap184-dpp-both-ways`)."""
    child_extra, existing, policy = _WRITTEN[binding]
    _planned, applied, boundary = _raw_apply(child_extra, existing, policy)
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))
    assert boundary.created == ["b31-child-cid", "b31-root-cid"], boundary.created
    request, _raw = _typed_request(child_extra, policy)
    _typed_build(request, _ApplyBoundary(root_ids=("b31-child-cid", "b31-root-cid")), existing=existing)


def test_the_reuse_answer_is_apply_s_own_predicate(monkeypatch):
    """`canonical_roots_reused_at_apply` asks `_will_reuse_at_apply`, the predicate
    `_execute_canonical_process`'s reuse branch asks. One mutation of it flips BOTH: the
    derivation stops treating the child as reused and apply writes the child, so the
    request's verdict and what apply executes cannot come apart."""
    from boomi_mcp.models.integration_models import IntegrationSpecV1

    spec = IntegrationSpecV1(**_raw_spec({"component_id": _EXISTING}))
    assert canonical_roots_reused_at_apply(spec.processes, "reuse") == {"child"}
    assert canonical_roots_reused_at_apply(spec.processes, "clone") == frozenset()
    # Apply's binding answers the keys it carries, including an answer that binds nothing.
    assert canonical_roots_reused_at_apply(spec.processes, "reuse", existing_ids={"child": None}) == frozenset()
    by_name = IntegrationSpecV1(**_raw_spec({}))
    assert canonical_roots_reused_at_apply(by_name.processes, "reuse") == frozenset()
    assert canonical_roots_reused_at_apply(by_name.processes, "reuse", existing_ids={"child": _EXISTING}) == {"child"}

    # With the predicate answering "never reused", apply no longer binds the child: it goes
    # on to WRITE the existing component the child names (an update, which this boundary's
    # non-process readback then refuses AT the child), and the derivation no longer refuses the
    # request before the first write.
    monkeypatch.setattr(integration_builder, "_will_reuse_at_apply", lambda **_kwargs: False)
    planned, applied, _boundary = _raw_apply({"component_id": _EXISTING}, _nothing, "reuse")
    assert {step["key"]: step["planned_action"] for step in planned["steps"]}["child"] == "reuse"
    assert applied["_success"] is False and applied["failed_step"] == "child", applied
    assert applied["error_code"] != _READ_BEFORE_WRITE, applied


def _without_the_reuse_answer(monkeypatch):
    """The source mutant: the derivation's reuse answer emptied, apply left alone."""
    monkeypatch.setattr(integration_builder, "canonical_roots_reused_at_apply",
                        lambda *_args, **_kwargs: frozenset())
    return _REUSED["by_declared_id"]


def test_the_opaque_reused_root_is_load_bearing_on_the_raw_route(monkeypatch):
    """Non-vacuity: with the mutant the review's request applies again — so the refusal above
    is the reused root's opacity and nothing else."""
    child_extra, existing, policy = _without_the_reuse_answer(monkeypatch)
    _planned, applied, boundary = _raw_apply(child_extra, existing, policy)
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))
    assert boundary.created == ["b31-child-cid"], boundary.created  # the root only; the child is bound


def test_the_opaque_reused_root_is_load_bearing_on_the_typed_route(monkeypatch):
    child_extra, existing, policy = _without_the_reuse_answer(monkeypatch)
    planned = _typed_plan(child_extra, existing, policy)
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _wr_plan_errors(planned)


def _parsed_roots():
    """The same request in the child-entries symbol table's keys: PARENT calls WRITER."""
    return [("PARENT", parse_process_ir_v1(_call_then_read(**_WAITS_AND_ABORTS))),
            ("WRITER", parse_process_ir_v1(_CHILD))]


def test_the_resolver_binds_no_row_for_an_opaque_child_and_keeps_its_own_facts():
    roots = _parsed_roots()
    child_roots = {"$ref:" + key: ir for key, ir in roots}
    derived = resolve_process_ir_effect_declarations(roots, None, _symbols(), [], child_roots=child_roots)
    assert derived.capabilities_by_root["PARENT"].child_entry_contract("$ref:WRITER").guaranteed_state == (
        ("dpp", "K"),)
    opaque = resolve_process_ir_effect_declarations(
        roots, None, _symbols(), [], child_roots=child_roots, opaque_roots=frozenset({"WRITER"}))
    parent = opaque.capabilities_by_root["PARENT"]
    assert parent is None or parent.child_entry_contract("$ref:WRITER") is None, parent
    # The reused root's own context is what it was: only its callers stop reading it.
    assert opaque.capabilities_by_root["WRITER"] == derived.capabilities_by_root["WRITER"]


def _declared_child_summary():
    reads, writes, replay_safe = derive_subprocess_effect(parse_process_ir_v1(_CHILD)).effect
    return ProcessIREffectDeclarationsV1(subprocess_effects=(ProcessIRSubprocessEffectDeclarationV1(
        process_ref="$ref:WRITER", effect=ProcessIRStateEffectDeclarationV1(
            reads=tuple(ProcessIRStateReferenceV1(scope=s, name=n) for s, n in reads),
            writes=tuple(ProcessIRStateReferenceV1(scope=s, name=n) for s, n in writes),
            replay_safe=replay_safe)),))


def test_a_declared_summary_of_a_reused_child_is_inert_and_its_reason_is_served():
    """The #154 channel's sibling, pre-existing at `cbab28f`: a matching declaration bound a
    summary derived from the reused child's submitted body. It is inert for the served
    reason, and binds for a written child (control)."""
    roots = _parsed_roots()
    child_roots = {"$ref:" + key: ir for key, ir in roots}
    declarations = _declared_child_summary()
    written = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), [], child_roots=child_roots)
    assert written.inert == () and written.capabilities_by_root["PARENT"].subprocess_summaries, written
    reused = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), [], child_roots=child_roots, opaque_roots=frozenset({"WRITER"}))
    assert reused.inert == ("/effect_declarations/subprocess_effects/0",), reused
    assert reused.capabilities_by_root["PARENT"].subprocess_summaries == ()
    assert INERT_REUSED in dict(subprocess_inert_reasons())


@pytest.mark.parametrize("binding", sorted(_REUSED))
def test_the_typed_route_refuses_a_declared_summary_of_a_reused_child(binding):
    child_extra, existing, policy = _REUSED[binding]
    declarations = _declared_child_summary().model_dump(mode="json")
    declarations["subprocess_effects"][0]["process_ref"] = "$ref:child"
    admitted = _typed_plan({}, _nothing, "reuse", declarations=declarations)
    assert admitted["authoring_result"]["validation_report"]["is_valid"] is True, _wr_plan_errors(admitted)
    refused = _typed_plan(child_extra, existing, policy, declarations=declarations)
    assert (_READ_BEFORE_WRITE, _LATER_READ) in _wr_plan_errors(refused), _wr_plan_errors(refused)


# ---------------------------------------------------------------------------
# B: a raw-XML component states no structured profile fact
# ---------------------------------------------------------------------------


def _component(key, component_type, **config):
    return IntegrationComponentSpec(key=key, type=component_type, config=config)


_XML = "<bns:Component xmlns:bns='http://api.platform.boomi.com/' type='x'/>"
#: ``(type, config)`` for every component `_profile_facts` reads, and the facts it states.
_FACT_SOURCES = {
    "map": ("transform.map", {"source_profile_id": "$ref:p1", "target_profile_id": "$ref:p2"},
            ("$ref:p1", "$ref:p2", None)),
    "cache": ("documentcache", {"profile_id": "$ref:p1"}, (None, None, "$ref:p1")),
    "rest_operation": ("connector-action", {"request_profile_id": "$ref:p1", "response_profile_id": "$ref:p2"},
                       ("$ref:p1", "$ref:p2", None)),
    "database_operation": ("connector-action", {"write_profile_id": "$ref:p1", "read_profile_id": "$ref:p2"},
                           ("$ref:p1", "$ref:p2", None)),
}


def _facts(component_type, config):
    table = build_symbol_table([_component("p1", "profile.json"), _component("p2", "profile.json"),
                                _component("c", component_type, **config)])
    symbol = {item.ref: item for item in table.symbols}["$ref:c"]
    return symbol.input_profile_ref, symbol.output_profile_ref, symbol.cache_profile_ref


@pytest.mark.parametrize("source", sorted(_FACT_SOURCES))
def test_a_raw_xml_component_states_no_profile_fact(source):
    component_type, config, stated = _FACT_SOURCES[source]
    assert _facts(component_type, config) == stated  # control: structured, the builder reads them
    assert _facts(component_type, dict(config, xml=_XML)) == (None, None, None)


def test_a_raw_xml_listener_operation_states_no_inbound_fact_without_the_snapshot():
    """The sibling the listener facts carried: without a snapshot reading of the submitted
    bytes, the structured fields beside the XML stated the inbound contract."""
    config = {"connector_type": "wss", "operation_mode": "listen", "input_type": "singlejson",
              "request_profile": "$ref:p1"}
    def listener(**extra):
        symbol = {item.ref: item for item in build_symbol_table(
            [_component("op", "connector-action", **dict(config, **extra))]).symbols}["$ref:op"]
        return symbol.input_document_type, symbol.input_profile_ref
    assert listener() == ("singlejson", "$ref:p1")
    assert listener(xml=_XML) == (None, None)


_MAP_XML = (
    '<bns:Component xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance" '
    'xmlns:bns="http://api.platform.boomi.com/" type="transform.map" name="m">'
    '<bns:encryptedValues/><bns:description></bns:description><bns:object>'
    '<Map xmlns="" fromProfile="aaaaaaaa-0000-0000-0000-000000000001" '
    'toProfile="aaaaaaaa-0000-0000-0000-000000000002"><Mappings/></Map>'
    '</bns:object></bns:Component>')


def _plan_profile(key, field):
    return {"key": key, "type": "profile.json", "name": key, "action": "create", "config": {
        "component_type": "profile.json", "profile_type": "json.generated", "component_name": key,
        "root": {"name": "Root", "kind": "object", "children": [
            {"name": field, "kind": "simple", "data_type": "character", "required": False}]}}}


def _wr_map_components(map_arm):
    config = {"component_type": "transform.map", "component_name": "m",
              "source_profile_id": "$ref:p_client", "source_profile_type": "profile.json",
              "target_profile_id": "$ref:p_a", "target_profile_type": "profile.json"}
    if map_arm == "structured":
        config.update(map_type="direct", field_mappings=[{"source_path": "Root/key", "target_path": "Root/a1"}])
    else:
        config.update(xml=_MAP_XML)
    return [
        {"key": "conn", "type": "connector-settings", "name": "Sandbox CDS Mock REST (no-auth)",
         "component_id": "2fe488e4-3169-4529-9515-d854570c8ffc", "action": "create",
         "config": {"connector_type": "rest", "component_name": "Sandbox CDS Mock REST (no-auth)",
                    "base_url": "http://host.docker.internal:8081", "auth": "NONE"}},
        _plan_profile("p_client", "key"),
        _plan_profile("p_a", "a1"),
        {"key": "op_get", "type": "connector-action", "name": "op_get", "action": "create",
         "depends_on": ["conn", "p_client"], "config": {
             "component_type": "connector-action", "connector_type": "rest", "operation_mode": "execute",
             "component_name": "op_get", "connection_ref_key": "conn", "method": "GET",
             "path": "/admin/cdscm/api/v1/clients/1", "return_application_errors": True,
             "track_response": True, "response_profile_id": "$ref:p_client", "response_profile_type": "json"}},
        {"key": "m", "type": "transform.map", "name": "m", "action": "create",
         "depends_on": ["p_client", "p_a"], "config": config},
    ]


#: A call hands on its response profile, then the map: compared with the stream it reads.
_MAP_DOC = {"version": "1", "body": {"kind": "sequence", "steps": [
    {"kind": "connector_call", "operation_ref": "$ref:op_get"},
    {"kind": "map_ref", "map_ref": "$ref:m"},
    {"kind": "stop"}]}}
_MAP_PATH = "/body/steps/1/map_ref"


def _map_unit(map_arm):
    return {"envelope": {"component_key": "root", "name": "B31 map root", "action": "create",
                         "depends_on": [spec["key"] for spec in _wr_map_components(map_arm)]},
            "process_ir": _MAP_DOC}


def _raw_map_apply(map_arm):
    boundary = _ApplyBoundary(root_ids=("b31-root-cid",))
    spec = {"name": "B31 raw map", "components": _wr_map_components(map_arm), "processes": [_map_unit(map_arm)]}
    with boundary.installed():
        applied = build_integration_action(MagicMock(), _PROFILE, "apply", config={
            "integration_spec": copy.deepcopy(spec), "dry_run": False})
    return applied, boundary


def _typed_map_plan(map_arm):
    raw = {"contract_version": "2", "intent": {
        "intent_kind": "process_ir", "integration_name": "B31 map", "units": [_map_unit(map_arm)],
        "components": _wr_map_components(map_arm), "conflict_policy": "reuse"}}
    with _ApplyBoundary().installed():
        return build_integration_action(MagicMock(), _PROFILE, "plan", config={"authoring_request": raw})


def test_a_raw_xml_map_is_judged_without_the_profiles_its_write_ignores():
    """The review's repro, both routes: the map's submitted XML names other profiles while
    its ignored structured fields match the call before it. With no profile stated the map
    pair check refuses it, the rule for a map whose profile is absent."""
    applied, boundary = _raw_map_apply("xml")
    assert applied["_success"] is False, applied
    assert applied["error_code"] == PROCESS_IR_SEMANTIC_PROFILE_MISMATCH, applied
    assert "Offending path: {0}.".format(_MAP_PATH) in applied["hint"], applied["hint"]
    assert boundary.created == [] and boundary.executed == {}, (boundary.created, boundary.executed)
    planned = _typed_map_plan("xml")
    assert (PROCESS_IR_SEMANTIC_PROFILE_MISMATCH, _MAP_PATH) in _wr_plan_errors(planned), _wr_plan_errors(planned)


def test_a_structured_map_keeps_its_profile_facts_on_both_routes():
    applied, boundary = _raw_map_apply("structured")
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))
    assert "xml" not in boundary.executed["m"]
    planned = _typed_map_plan("structured")
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _wr_plan_errors(planned)


def test_the_raw_xml_map_refusal_is_the_predicate(monkeypatch):
    """Non-vacuity: with the predicate answering False the facts are read off the ignored
    fields again and the review's request applies, submitting the conflicting XML."""
    monkeypatch.setattr(_shared, "submits_raw_component_xml", lambda _config: False)
    applied, boundary = _raw_map_apply("xml")
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))
    assert boundary.executed["m"]["xml"] == _MAP_XML


@pytest.mark.parametrize("xml", [None, "", "<x/>", "  "], ids=["absent", "empty", "document", "blank"])
@pytest.mark.parametrize("component_type", ["transform.map", "documentcache"])
def test_the_write_route_and_the_facts_ask_one_predicate(component_type, xml):
    """Bidirectional pin: `_execute_component` submits the caller's bytes exactly when
    `submits_raw_component_xml` says so, and exactly then the component states no fact."""
    config = dict(_FACT_SOURCES["map" if component_type == "transform.map" else "cache"][1])
    if xml is not None:
        config["xml"] = xml
    submitted = []
    built = []

    def create(_client, _profile, payload, **_kwargs):
        (submitted if payload.get("xml") == config.get("xml") and config.get("xml") else built).append(payload)
        return {"_success": True, "component_id": "x"}

    comp = IntegrationComponentSpec(key="c", type=component_type, name="c", action="create", config=config)
    with patch.object(integration_builder, "create_component", side_effect=create):
        integration_builder._execute_component(MagicMock(), _PROFILE, comp, dict(config))
    raw = _shared.submits_raw_component_xml(config)
    assert bool(submitted) is raw, (submitted, built)
    stated = _facts(component_type, config)
    assert (stated == (None, None, None)) is raw, stated


# ---------------------------------------------------------------------------
# #184 wave-level integration review, evaluation 3 (correction batch 32)
# ---------------------------------------------------------------------------
# The wave review over ``cbab28f..c4a711e`` found two more instances of the class batch 31
# fixed (``reuse-decided-off-the-apply-predicate``): a fact derived from a canonical root's
# SUBMITTED body where the process that runs is a different one.
#
# C. ``CDX-184-w3-01 Include canonical roots in the component write-conflict check``. Two
#    roots updating one existing process both write it; apply writes them in its order and
#    the LAST write is the stored process, byte for byte (measured below). A parent calling
#    the first writer was admitted on that writer's discarded body. The roots now join the
#    write-conflict check: two specs, roots or components, naming one existing component one
#    of them writes are refused (`INTEGRATION_COMPONENT_WRITE_CONFLICT`), as supporting specs are.
# D. ``CDX-184-w3-02 Withhold standalone-entry facts for reused process bodies``. A typed build
#    compiles a plan for a root apply reuses, and its standalone-entry record described the
#    submitted body (``derived: true``), so `orchestrate_deploy` permitted a direct run of a
#    stored process that may need K. A root whose submitted body does not run is recorded
#    ``derived: False, submitted_body_runs: False``; a submitted passthrough body is refused as
#    unrecorded in both runs, any other is judged in the real run by the STORED start.
# E. The sibling the sweep found: a call a reused root MAKES seeded its callee's entry state,
#    so a written passthrough child reading K was admitted on a discarded caller's call.
#
# One authority answers all three, `canonical_roots_not_run_as_submitted`; the source sweep
# at the end pins every consumer to it. Expected verdicts are the review's statements, the
# component conflict's served code and text, the strict outcome of a child no call reaches
# (the request without the caller), and live-captured stored processes (`cap184-dpp-both-ways`,
# executed green at the pre-#184 branch point). Never this implementation's output.

import json  # noqa: E402

from boomi_mcp.categories.deployment import orchestration  # noqa: E402
from boomi_mcp.errors import INTEGRATION_COMPONENT_WRITE_CONFLICT  # noqa: E402
from boomi_mcp.models.process_component import (  # noqa: E402
    ProcessAuthoringUnitV1,
    ProcessComponentEnvelopeV1,
)
from boomi_mcp.recipes import materialization  # noqa: E402
from test_issue_158_listener_deployment import (  # noqa: E402
    _AccountSurface,
    _cause_codes,
    _deploy,
    _error_codes,
)

_ENTRY_CONTEXT = "PROCESS_IR_CAPABILITY_ENTRY_CONTEXT_UNSUPPORTED"
_CAPTURES = _ROOT / "tests" / "fixtures" / "boomi" / "process_ir" / "issue184" / "captures" / "cap184-dpp-both-ways"


def _captured_stored(name):
    """A live-captured STORED process, its two redacted attribute values made parseable again."""
    text = (_CAPTURES / "components" / (name + ".stored.xml")).read_text(encoding="utf-8")
    assert text.count('="<redacted>"') == 2, name
    return text.replace('="<redacted>"', '="redacted"')


#: Live-captured STORED processes (`cap184-dpp-both-ways`, executed green at `cbab28f`): one
#: starting as Data Passthrough, one as No Data.
_STORED_PASSTHROUGH = _captured_stored("ch_dpp_pt")
_STORED_NO_DATA = _captured_stored("ch_dpp_nd")
_W3_X = "0b32a0b3-2a0b-32a0-b32a-0b32a0b32a0b"
_W3_Y = "0b32a0b3-2a0b-32a0-b32a-0b32a0b3ffff"
#: The review's OTHER: the same shape as WRITER, setting Z instead of K.
_SETS_Z = json.loads(json.dumps(_SETS_K).replace('"name": "K"', '"name": "Z"'))
_W3_PARENT = _renamed(_call_then_read(**_WAITS_AND_ABORTS), "WRITER", "writer")


def _w3_unit(document, depends_on, *, key, name, action="create", **envelope):
    return ProcessAuthoringUnitV1(
        envelope=ProcessComponentEnvelopeV1(
            component_key=key, name=name, action=action, depends_on=tuple(depends_on), **envelope),
        process_ir=parse_process_ir_v1(document))


def _w3_units(other_id):
    """The review's request: WRITER updates X, OTHER updates ``other_id`` after it, PARENT calls WRITER."""
    units = [_w3_unit(_W3_PARENT, ("writer",), key="root", name="B32 root"),
             _w3_unit(_SETS_K, (), key="writer", name="B32 writer", action="update", component_id=_W3_X)]
    if other_id is not None:
        units.append(_w3_unit(_SETS_Z, ("writer",), key="other", name="B32 other", action="update",
                              component_id=other_id))
    return units


def _w3_client(boundary):
    """The update push, recorded into the boundary's account."""
    client = MagicMock()
    pushed = []

    def push(component_id, xml):
        pushed.append(component_id)
        boundary.stored[component_id] = xml

    client.component.update_component_raw.side_effect = push
    return client, pushed


def _w3_raw_apply(units):
    boundary = _ApplyBoundary(root_ids=("b32-root-cid",), stored={_W3_X: _STORED_NO_DATA, _W3_Y: _STORED_NO_DATA})
    client, pushed = _w3_client(boundary)
    spec = {"name": "B32 raw", "components": [], "processes": [unit.model_dump(mode="json") for unit in units]}
    with boundary.installed(_nothing):
        applied = build_integration_action(client, _PROFILE, "apply", config={
            "integration_spec": copy.deepcopy(spec), "dry_run": False})
    return applied, boundary, pushed


def _w3_typed_plan(units):
    raw = _request(units, []).model_dump(mode="json")
    with _ApplyBoundary().installed(_nothing):
        return build_integration_action(MagicMock(), _PROFILE, "plan", config={"authoring_request": raw})


def _conflict_rows(planned):
    return sorted((error["code"], error.get("subject_id")) for error in planned["authoring_result"]["errors"]
                  if error["code"] == INTEGRATION_COMPONENT_WRITE_CONFLICT)


# ---------------------------------------------------------------------------
# C: canonical roots in the write-conflict check
# ---------------------------------------------------------------------------


def test_two_roots_writing_one_process_are_refused_before_any_write_on_both_routes():
    """The review's repro: at `c4a711e` both routes admitted it and apply pushed X twice."""
    applied, boundary, pushed = _w3_raw_apply(_w3_units(_W3_X))
    assert applied["_success"] is False, applied
    assert applied["error_code"] == INTEGRATION_COMPONENT_WRITE_CONFLICT, applied
    # The supporting specs' served text, naming the two roots.
    assert applied["error"] == ("component specs other, writer name an existing component that one of "
                                "them writes; name it through the writing spec only"), applied["error"]
    assert pushed == [] and boundary.created == [], (pushed, boundary.created)
    planned = _w3_typed_plan(_w3_units(_W3_X))
    assert planned["authoring_result"]["validation_report"]["is_valid"] is False
    assert _conflict_rows(planned) == [(INTEGRATION_COMPONENT_WRITE_CONFLICT, "other"),
                                       (INTEGRATION_COMPONENT_WRITE_CONFLICT, "writer")], _conflict_rows(planned)


@pytest.mark.parametrize("other_id", [None, _W3_Y], ids=["written_once", "two_processes"])
def test_a_root_written_once_keeps_its_contract(other_id):
    """Controls: one root writing X, and two roots writing two processes, apply as before and the
    caller's later read of K stays admitted on WRITER's contract."""
    applied, boundary, pushed = _w3_raw_apply(_w3_units(other_id))
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))
    assert pushed == [_W3_X] + ([other_id] if other_id else []), pushed
    planned = _w3_typed_plan(_w3_units(other_id))
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _conflict_rows(planned)


def _without_roots_in_the_conflict_check(monkeypatch):
    """The source mutant: `build_symbol_table` checks the supporting specs only, as at `c4a711e`."""
    source = Path(materialization.__file__).read_text(encoding="utf-8")
    old = "list(components) + list(canonical_root_participants(processes))"
    assert source.count(old) == 1
    namespace = {"__name__": materialization.__name__, "__package__": materialization.__package__,
                 "__file__": materialization.__file__}
    exec(compile(source.replace(old, "list(components)"), materialization.__file__, "exec"), namespace)  # noqa: S102
    monkeypatch.setattr(materialization, "build_symbol_table", namespace["build_symbol_table"])


def test_apply_s_last_write_is_the_process_that_runs(monkeypatch):
    """The measurement the refusal rests on, and the fix's non-vacuity. Without the roots in
    the conflict question (the symbol table's check and the authority's) the review's request
    applies again, X is pushed twice, and what X stores is the LATER writer's body byte for
    byte — the same bytes a request carrying only OTHER stores. So WRITER's contract, which
    admitted the caller's read of K, described a discarded body."""
    monkeypatch.setattr(integration_builder, "canonical_root_participants", lambda processes: ())
    applied, boundary, pushed = _w3_raw_apply(_w3_units(_W3_X))
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))
    assert pushed == [_W3_X, _W3_X], pushed
    assert list(applied["results"])[:2] == ["writer", "other"], list(applied["results"])
    alone, _alone_boundary, _ = _w3_raw_apply([
        _w3_unit(_SETS_Z, (), key="other", name="B32 other", action="update", component_id=_W3_X)])
    assert alone["_success"] is True
    assert boundary.stored[_W3_X] == _alone_boundary.stored[_W3_X]
    assert "process.Z" in boundary.stored[_W3_X] and "process.K" not in boundary.stored[_W3_X]
    planned = _w3_typed_plan(_w3_units(_W3_X))
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True


def test_the_authority_alone_keeps_the_review_s_request_out(monkeypatch):
    """Each half refuses on its own. With only the symbol table's root check removed (the
    source mutant), the authority still answers both writers as roots whose submitted body does
    not run, so the parent's later read of K is refused as a call to an unknown child would be."""
    _without_roots_in_the_conflict_check(monkeypatch)
    applied, boundary, pushed = _w3_raw_apply(_w3_units(_W3_X))
    assert (applied["_success"], applied["error_code"], applied["failed_step"]) == (
        False, _READ_BEFORE_WRITE, "root"), applied
    assert pushed == [] and boundary.created == [], (pushed, boundary.created)


@pytest.mark.parametrize("participant", ["reference_only_component", "reused_root"])
def test_a_root_update_beside_another_spec_naming_its_process_is_one_conflict(participant):
    """A root and a supporting spec are one namespace: a reference-only process component, or a
    root apply reuses, naming the process another root updates, is refused as two components are."""
    units = _w3_units(None)
    components = []
    if participant == "reference_only_component":
        components = [IntegrationComponentSpec(key="named", type="process", name="B32 named", action="create",
                                               config={"reference_only": True, "component_id": _W3_X})]
    else:
        units.append(_w3_unit(_SETS_Z, (), key="named", name="B32 named", component_id=_W3_X))
    with pytest.raises(ComponentWriteConflictError) as refused:
        build_symbol_table(components, process_keys=[unit.envelope.component_key for unit in units],
                           processes=units, conflict_policy="reuse")
    assert refused.value.keys == ("named", "writer"), refused.value.keys
    assert refused.value.code == INTEGRATION_COMPONENT_WRITE_CONFLICT


# ---------------------------------------------------------------------------
# D: a reused root records no standalone-entry contract
# ---------------------------------------------------------------------------

#: The review's body: ``[passthrough, message, stop]``.
_W3_PASSTHROUGH = {"version": "1", "body": {"kind": "sequence", "steps": [
    {"kind": "passthrough", "label": "Receive"}, {"kind": "message", "text": "m"}, {"kind": "stop"}]}}
_W3_STANDALONE = "B32 standalone"
_W3_SCHEDULE = {"mode": "scheduled", "cron": "0 * * * *", "enabled": True, "max_retry": 0}


def _w3_named_existing(_client, participant, *_args, **_kwargs):
    if getattr(participant, "name", None) == _W3_STANDALONE:
        return [{"component_id": _W3_X, "name": _W3_STANDALONE, "folder_name": "f"}]
    return []


_W3_REUSED = {"by_declared_id": ({"component_id": _W3_X}, _nothing), "by_name_match": ({}, _w3_named_existing)}


def _w3_standalone_build(route, envelope, existing, document=_W3_PASSTHROUGH):
    unit = _unit(document, (), key="root", name=_W3_STANDALONE, **envelope)
    if route == "typed":
        applied, _boundary = _typed_build(_request([unit], []), _ApplyBoundary(root_ids=("b32-root",)),
                                          existing=existing)
        return applied, integration_builder._BUILD_REGISTRY[applied["build_id"]]["authoring"]
    spec = {"name": "B32 raw", "components": [], "processes": [unit.model_dump(mode="json")]}
    with _ApplyBoundary(root_ids=("b32-root",)).installed(existing):
        applied = build_integration_action(MagicMock(), _PROFILE, "apply", config={
            "integration_spec": copy.deepcopy(spec), "dry_run": False})
    assert applied["_success"] is True, applied
    return applied, integration_builder._BUILD_REGISTRY[applied["build_id"]]


def _requirements(result):
    return [(error["code"], error.get("details", {}).get("requirements")) for error in result.get("errors") or ()]


_UNRECORDED = [(_ENTRY_CONTEXT, ["entry_contract_not_recorded"])]


@pytest.mark.parametrize("route", ["typed", "raw"])
@pytest.mark.parametrize("binding", sorted(_W3_REUSED))
def test_a_reused_root_records_no_standalone_contract_and_its_direct_run_is_refused(binding, route):
    """The review's repro (typed): the record said `derived: true` with no required property,
    and a direct test run and a schedule were permitted. The raw route already refused it at
    `c894120`, because its pre-write pass compiles no reused root; it records the same now."""
    envelope, existing = _W3_REUSED[binding]
    applied, holder = _w3_standalone_build(route, envelope, existing)
    assert applied["results"]["root"]["status"] == "reused"
    assert holder["standalone_entry"] == {"root": {"derived": False, "submitted_body_runs": False}}
    build_id = applied["build_id"]
    assert _requirements(_deploy(build_id, dry_run=True, run_test=True)) == _UNRECORDED
    assert _requirements(_deploy(build_id, dry_run=True, schedule_override=_W3_SCHEDULE)) == _UNRECORDED
    # A reused root nothing runs directly is deployed as before: nothing reads its facts.
    assert _error_codes(_deploy(build_id, dry_run=True)) == []


@pytest.mark.parametrize("route", ["typed", "raw"])
def test_a_written_passthrough_root_keeps_its_recorded_contract(route):
    applied, holder = _w3_standalone_build(route, {}, _nothing)
    assert applied["results"]["root"]["status"] == "created"
    assert holder["standalone_entry"]["root"]["derived"] is True
    assert _error_codes(_deploy(applied["build_id"], dry_run=True, run_test=True)) == []


def test_the_reused_root_s_record_is_load_bearing(monkeypatch):
    """Source mutant: `_standalone_entry_records_of` ignores the authority's roots, as at
    `c4a711e`. The typed reused build records `derived: true` again and the direct run is permitted."""
    source = Path(integration_builder.__file__).read_text(encoding="utf-8")
    old = "    for key in sorted(opaque_roots):\n        records[key] = dict(_NOT_RUN_AS_SUBMITTED_RECORD)\n"
    assert source.count(old) == 1
    namespace = dict(vars(integration_builder))
    exec(compile(source.replace(old, ""), integration_builder.__file__, "exec"), namespace)  # noqa: S102
    monkeypatch.setattr(integration_builder, "_standalone_entry_records_of", namespace["_standalone_entry_records_of"])
    envelope, existing = _W3_REUSED["by_declared_id"]
    applied, holder = _w3_standalone_build("typed", envelope, existing)
    assert holder["standalone_entry"]["root"]["derived"] is True
    assert _error_codes(_deploy(applied["build_id"], dry_run=True, run_test=True)) == []


def _w3_real_run_of_a_reused_no_data_root(stored, monkeypatch):
    """A typed build reusing X for a root whose SUBMITTED body is No Data (`_SETS_Z`), run for real
    with a test run against an account storing ``stored`` at X (``None``: unreadable)."""
    envelope, existing = _W3_REUSED["by_declared_id"]
    applied, _holder = _w3_standalone_build("typed", envelope, existing, document=_SETS_Z)
    build_id = applied["build_id"]
    # The dry run reads nothing and plans.
    assert _error_codes(_deploy(build_id, dry_run=True, run_test=True)) == []
    surface = _AccountSurface(stored={_W3_X: stored} if stored is not None else {}).install(monkeypatch)
    monkeypatch.setattr(orchestration, "execute_process_action",
                        lambda **_kwargs: {"_success": False, "error": "not run in this witness"})
    return _deploy(build_id, dry_run=False, run_test=True), surface


@pytest.mark.parametrize("stored", [_STORED_PASSTHROUGH, None], ids=["stored_passthrough", "unreadable"])
def test_a_reused_root_whose_stored_start_is_passthrough_or_unknown_is_refused_before_package(stored, monkeypatch):
    """The submitted body of a reused root is not passthrough, so the recorded ProcessIR does
    not decide how the stored process enters. The real run reads the stored start before
    anything is packaged and refuses a passthrough or unreadable one."""
    real, surface = _w3_real_run_of_a_reused_no_data_root(stored, monkeypatch)
    assert surface.reads[:1] == [_W3_X], surface.reads
    assert _requirements(real) == _UNRECORDED, real
    assert surface.package_boundary == [], surface.package_boundary


def test_a_reused_root_whose_stored_start_is_no_data_proceeds_to_package(monkeypatch):
    real, surface = _w3_real_run_of_a_reused_no_data_root(_STORED_NO_DATA, monkeypatch)
    assert surface.reads[:1] == [_W3_X], surface.reads
    assert _ENTRY_CONTEXT not in _error_codes(real), real
    assert surface.package_boundary, real


def test_the_stored_start_reading_is_load_bearing(monkeypatch):
    """Source mutant: the stored-start check never finds a passthrough start."""
    envelope, existing = _W3_REUSED["by_declared_id"]
    applied, _holder = _w3_standalone_build("typed", envelope, existing, document=_SETS_Z)
    surface = _AccountSurface(stored={_W3_X: _STORED_PASSTHROUGH}).install(monkeypatch)
    monkeypatch.setattr(orchestration, "execute_process_action",
                        lambda **_kwargs: {"_success": False, "error": "not run in this witness"})
    # Executed AFTER the account surface is installed, so the mutant reads the faked account.
    source = Path(orchestration.__file__).read_text(encoding="utf-8")
    old = 'shape.find("./configuration/passthroughaction") is not None'
    assert source.count(old) == 1
    namespace = dict(vars(orchestration))
    exec(compile(source.replace(old, "False"), orchestration.__file__, "exec"), namespace)  # noqa: S102
    monkeypatch.setattr(orchestration, "_unrun_root_stored_entry_refusal",
                        namespace["_unrun_root_stored_entry_refusal"])
    namespace["component_get_xml"] = orchestration.component_get_xml
    real = _deploy(applied["build_id"], dry_run=False, run_test=True)
    assert _ENTRY_CONTEXT not in _error_codes(real) and surface.package_boundary, real


# ---------------------------------------------------------------------------
# E: a call a reused root makes discharges nothing
# ---------------------------------------------------------------------------

_W3_READS_K = {"kind": "set_dpp", "name": "OUT", "source_values": [{"value_type": "dpp", "property_name": "K"}]}
_W3_SET_K = {"kind": "set_dpp", "name": "K", "source_values": [{"value_type": "static", "value": "v"}]}
#: A passthrough child that reads K at entry, on both arms: K is required of its caller.
_W3_READER = {"version": "1", "body": {"kind": "sequence", "steps": [
    {"kind": "passthrough", "label": "Receive"}, {
        "kind": "decision", "comparison": "equals",
        "left": {"value_type": "static", "static_value": "a"}, "right": {"value_type": "static", "static_value": "a"},
        "true_arm": {"steps": [_W3_READS_K], "terminal": {"kind": "stop"}},
        "false_arm": {"steps": [_W3_READS_K], "terminal": {"kind": "stop"}}}]}}
#: Its caller sets K and then calls it, waited and abort-on-error.
_W3_CALLER = {"version": "1", "body": {"kind": "sequence", "steps": [{"kind": "branch", "legs": [
    {"steps": [_W3_SET_K], "terminal": {"kind": "process_call", "process_ref": "$ref:child", "wait": True,
                                        "abort_on_error": True}},
    {"steps": [_W3_SET_K], "terminal": {"kind": "stop"}}]}]}}
_W3_CHILD_READS = sorted((_READ_BEFORE_WRITE, "/body/steps/1/{0}_arm/steps/0".format(arm)) for arm in ("false", "true"))


def _w3_caller_units(caller):
    units = [_unit(_W3_READER, (), key="child", name="B32 child")]
    if caller is not None:
        units.insert(0, _unit(_W3_CALLER, ("child",), key="root", name="B32 root", **caller))
    return units


def _w3_child_errors(caller):
    raw = _request(_w3_caller_units(caller), []).model_dump(mode="json")
    with _ApplyBoundary().installed(_nothing):
        planned = build_integration_action(MagicMock(), _PROFILE, "plan", config={"authoring_request": raw})
    return sorted((code, error["path"]) for error in planned["authoring_result"]["errors"]
                  if error.get("subject_id") == "child" for code in error.get("cause_codes") or ())


def _w3_raw_caller_apply(caller):
    spec = {"name": "B32 raw", "components": [],
            "processes": [unit.model_dump(mode="json") for unit in _w3_caller_units(caller)]}
    boundary = _ApplyBoundary(root_ids=("b32-child-cid", "b32-root-cid"))
    with boundary.installed(_nothing):
        applied = build_integration_action(MagicMock(), _PROFILE, "apply", config={
            "integration_spec": copy.deepcopy(spec), "dry_run": False})
    return applied, boundary


def test_a_reused_caller_s_call_seeds_nothing_in_its_callee():
    """At `c4a711e` the child was admitted beside a reused caller, on that caller's discarded
    call; without the caller it is refused. It is refused beside a reused caller now too."""
    assert _w3_child_errors(None) == _W3_CHILD_READS
    assert _w3_child_errors({}) == []  # control: a written caller's call discharges K
    assert _w3_child_errors({"component_id": _W3_X}) == _W3_CHILD_READS
    applied, boundary = _w3_raw_caller_apply({"component_id": _W3_X})
    assert (applied["_success"], applied["error_code"], applied["failed_step"]) == (
        False, _READ_BEFORE_WRITE, "child"), applied
    assert boundary.created == [], boundary.created
    written, _boundary = _w3_raw_caller_apply({})
    assert written["_success"] is True, (written.get("error_code"), written.get("hint"))


def _with_effects_source(monkeypatch, name, old, new):
    """Rebind one resolver function to a copy of its module's source with one edit."""
    source = Path(process_ir_effects.__file__).read_text(encoding="utf-8")
    assert source.count(old) == 1, old
    namespace = dict(vars(process_ir_effects))
    exec(compile(source.replace(old, new), process_ir_effects.__file__, "exec"), namespace)  # noqa: S102
    monkeypatch.setattr(process_ir_effects, name, namespace[name])


def test_the_opaque_caller_filter_is_load_bearing(monkeypatch):
    _with_effects_source(monkeypatch, "_entry_contract_bindings",
                         "        if caller not in opaque\n", "")
    assert _w3_child_errors({"component_id": _W3_X}) == []


def test_a_declared_summary_bound_only_in_a_reused_caller_seeds_nothing():
    """The #154 channel's half of E: the child's entry state was seeded from a declaration bound
    in an opaque caller alone. Measured at the resolver, with a written caller as the control."""
    roots = [("PARENT", parse_process_ir_v1(_renamed(_W3_CALLER, "child", "CHILD"))),
             ("CHILD", parse_process_ir_v1(_W3_READER))]
    reads, writes, replay_safe = derive_subprocess_effect(roots[1][1]).effect
    declarations = ProcessIREffectDeclarationsV1(subprocess_effects=(ProcessIRSubprocessEffectDeclarationV1(
        process_ref="$ref:CHILD", effect=ProcessIRStateEffectDeclarationV1(
            reads=tuple(ProcessIRStateReferenceV1(scope=s, name=n) for s, n in reads),
            writes=tuple(ProcessIRStateReferenceV1(scope=s, name=n) for s, n in writes),
            replay_safe=replay_safe)),))
    child_roots = {"$ref:" + key: ir for key, ir in roots}

    def child_seed(opaque):
        # Through the module, so the source mutant below replaces what this reads.
        resolved = process_ir_effects.resolve_process_ir_effect_declarations(
            roots, declarations, _symbols(), [], child_roots=child_roots, opaque_roots=frozenset(opaque))
        return resolved.capabilities_by_root["CHILD"].established_at_entry

    assert ("dpp", "K") in child_seed(())
    assert ("dpp", "K") not in child_seed({"PARENT"})


def test_the_declared_seed_filter_is_load_bearing(monkeypatch):
    _with_effects_source(
        monkeypatch, "resolve_process_ir_effect_declarations",
        "if derived[0] and any(key not in opaque_roots for key, _spelling in bound):", "if derived[0]:")
    with pytest.raises(AssertionError):
        test_a_declared_summary_bound_only_in_a_reused_caller_seeds_nothing()


# ---------------------------------------------------------------------------
# The authority, and every consumer of a fact derived from a submitted body
# ---------------------------------------------------------------------------


def test_the_authority_is_apply_s_reuse_answer_and_its_write_conflicts():
    from boomi_mcp.categories.integration_builder import canonical_roots_not_run_as_submitted

    reused = [_w3_unit(_SETS_K, (), key="child", name="c", component_id=_W3_X)]
    assert canonical_roots_not_run_as_submitted(reused, "reuse") == {"child"}
    assert canonical_roots_not_run_as_submitted(reused, "clone") == frozenset()
    assert canonical_roots_not_run_as_submitted(reused, "reuse", existing_ids={"child": None}) == frozenset()
    named = [_w3_unit(_SETS_K, (), key="child", name="c")]
    assert canonical_roots_not_run_as_submitted(named, "reuse", existing_ids={"child": _W3_X}) == {"child"}
    # The conflict half, for a consumer reached without a symbol table: both roots writing X.
    assert canonical_roots_not_run_as_submitted(_w3_units(_W3_X), "reuse") == {"other", "writer"}
    assert canonical_roots_not_run_as_submitted(_w3_units(_W3_Y), "reuse") == frozenset()
    # A written root beside a supporting spec writing its process.
    beside = [IntegrationComponentSpec(key="spec", type="process", name="s", action="update", component_id=_W3_X)]
    assert canonical_roots_not_run_as_submitted(_w3_units(None), "reuse", components=beside) == {"writer"}


#: Each function that takes the roots whose submitted body does not run, and its keyword.
_W3_SINKS = {
    "resolve_process_ir_effect_declarations": "opaque_roots",
    "resolve_root_context": "opaque_roots",
    "derive_root_capabilities": "opaque_roots",
    "_entry_contract_bindings": "opaque",
    "_standalone_entry_records_of": "opaque_roots",
    "_standalone_entry_records": "opaque_roots",
    "_authoring_build_provenance": "opaque_roots",
}
_W3_AUTHORITY = "canonical_roots_not_run_as_submitted"
#: What a fact derived from a root's submitted body is read through: the trusted context the
#: resolver builds (and the keywords that construct one), a plan's recorded context, and the
#: build's standalone-entry record.
_W3_FACT_NAMES = {"effect_capabilities", "entry_contract", "child_entry_contracts", "child_entry_contract",
                  "subprocess_summaries", "capabilities_by_root",
                  # #187: the replayable child programs and the calls that bind them.
                  "child_lineage_calls", "child_lineage_programs", "child_lineage_program"}
_W3_RECORD_KEYS = {"standalone_entry", "submitted_body_runs"}

#: EVERY site in `src/boomi_mcp` that reads, constructs, records or routes such a fact, and why it
#: is sound. Derived from the source by `_w3_consumer_sites`; a site missing here fails the sweep.
_W3_DISPOSITIONS = {
    # -- the authority and the routes that hand it over
    ("categories/integration_builder.py", "canonical_roots_not_run_as_submitted"):
        "THE authority: apply's reuse predicate plus the write conflicts over components and roots",
    ("categories/integration_builder.py", "_build_canonical_plan"):
        "raw route: derives every root's context with the authority's roots opaque",
    ("authoring/workflow.py", "_validate_processes"):
        "typed plan and compile: derives every root's context with the authority's roots opaque",
    ("authoring/workflow.py", "resolve_root_context"): "forwards its required opaque_roots to the resolver",
    ("authoring/workflow.py", "derive_root_capabilities"): "forwards its required opaque_roots",
    ("categories/integration_builder.py", "_finalize_apply_success"):
        "records each build's standalone entries with the authority's roots, over apply's own binding",
    ("categories/integration_builder.py", "_authoring_build_provenance"):
        "forwards its required opaque_roots to the typed record",
    ("categories/integration_builder.py", "_standalone_entry_records"): "forwards its required opaque_roots",
    ("categories/integration_builder.py", "<module>"):
        "the not-run record, `derived: False, submitted_body_runs: False`",
    # -- the resolver, which builds every trusted context
    ("authoring/process_ir_effects.py", "resolve_process_ir_effect_declarations"):
        "forwards opaque_roots; an opaque child's declared summary is inert; an opaque caller seeds nothing",
    ("authoring/process_ir_effects.py", "_entry_contract_bindings"):
        "no row for a call to an opaque root; no seed from a call an opaque root makes",
    ("authoring/process_ir_effects.py", "_with_entry_contracts"): "assembles the bindings above, unchanged",
    ("authoring/process_ir_effects.py", "derive_child_entry_facts"):
        "a root's OWN facts from the rows it is handed (opaque children excluded upstream)",
    ("authoring/process_ir_effects.py", "EffectResolutionV1.__init__"): "the resolver's result container",
    # -- the compiler, which reads only the context it is handed
    ("compiler/process_ir/semantic_validation/context.py", "canonical_cache_capabilities"):
        "re-spells a handed context's cache refs; derives nothing",
    ("compiler/process_ir/semantic_validation/contracts.py", "ProcessIRValidationCapabilitiesV1.child_entry_contract"):
        "lookup in a handed context",
    # -- #187: the replayable child programs, built by `_entry_contract_bindings` (a routed sink: no opaque root is a
    #    program, and a call to one binds none) and only served by `_with_lineage_programs`
    ("compiler/process_ir/semantic_validation/contracts.py", "ProcessIRValidationCapabilitiesV1.child_lineage_program"):
        "lookup in a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_ReplaySession.__init__"):
        "indexes a handed context's programs; derives nothing",
    ("compiler/process_ir/semantic_validation/lineage.py", "_replay_session"):
        "opens a replay session over a handed context's programs (validation and derivation alike)",
    ("authoring/process_ir_effects.py", "_entry_contract_bindings._own"):
        "a root's own derivation context: rows from the ordered loop above, programs only for non-opaque roots",
    ("compiler/process_ir/semantic_validation/lineage.py", "_walk_lineage._replay_call"):
        "replays a call's program from a handed context; a call that binds none keeps its contract",
    ("authoring/process_materialization.py",
     "ProcessComponentMaterializationPlanV1._slots_agree_with_the_references_they_inventory"):
        "inventories a recorded context's program references for late binding; derives nothing",
    ("compiler/process_ir/semantic_validation/contracts.py", "ProcessIRValidationCapabilitiesV1.subprocess_effect"):
        "lookup in a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_established_anywhere"): "reads a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_keys_written_anywhere"): "reads a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_leg_write_index"): "reads a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_opaque_reason"): "reads a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_walk_lineage"): "reads a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_walk_lineage._advance_stream"): "reads a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_walk_lineage._discharge_child_contract"):
        "reads a handed context",
    ("compiler/process_ir/semantic_validation/lineage.py", "_walk_lineage._transfer"): "reads a handed context",
    ("compiler/process_ir/semantic_validation/pipeline.py", "_collect_capability_findings"):
        "checks a handed context's rows bind; derives nothing",
    # -- plans: what compile certified, never a claim about a reused root's stored process
    ("authoring/workflow.py", "plan_authoring_request_v1"): "carries the context `_validate_processes` built",
    ("authoring/workflow.py", "compile_authoring_request_v1"):
        "compiles each root under it; a reused root's plan fingerprints its submitted artifact, never executed",
    ("authoring/process_materialization.py", "build_materialization_plan"): "records the context in the plan",
    ("categories/components/canonical_process_apply.py", "materialize_canonical_process_xml"):
        "recompiles a plan apply WRITES: `_execute_canonical_process` returns before it for a reused root, "
        "and a conflicting root is refused before any write",
    # -- deployment, which reads only what apply recorded
    ("categories/deployment/orchestration.py", "_recorded_standalone_entries"): "reads the record apply wrote",
    ("categories/deployment/orchestration.py", "_standalone_entry_refusal"):
        "an unrecorded (`derived: False`) passthrough root is refused in both runs",
    ("categories/deployment/orchestration.py", "_recorded_unrun_root"):
        "reads `submitted_body_runs: False`, so a reused root's entry is read from the stored process",
    # -- revision oracles over fixed fixtures, and the recipe engine
    ("authoring/contract.py", "_component_identity_behaviour_oracle"):
        "revision oracle: its reused and opaque-caller verdicts route through the authority",
    ("authoring/contract.py", "_cache_content_consumer_oracle"): "revision oracle: a fixed context",
    ("authoring/contract.py", "_child_call_state_oracle"): "revision oracle: fixed envelope-less roots",
    ("authoring/contract.py", "_child_call_state_oracle.verdicts_of"): "revision oracle: fixed envelope-less roots",
    ("authoring/contract.py", "_child_entry_behaviour_oracle"): "revision oracle: fixed envelope-less roots",
    ("authoring/contract.py", "_child_forwarding_behaviour_oracle"): "revision oracle: fixed envelope-less roots",
    ("recipes/engine.py", "_compile_processes"):
        "recipe roots carry no envelope and the engine touches no account: apply binds none of them from "
        "this request, so the authority's answer is empty; apply derives again through the authority",
}
#: The sink calls that pass no authority answer, and why (a subset of the sites above).
_W3_UNROUTED = {
    ("authoring/contract.py", "_component_identity_behaviour_oracle"),
    ("authoring/contract.py", "_child_call_state_oracle.verdicts_of"),
    ("authoring/contract.py", "_child_entry_behaviour_oracle"),
    ("authoring/contract.py", "_child_forwarding_behaviour_oracle"),
    ("recipes/engine.py", "_compile_processes"),
}


def _w3_consumer_sites(sources):
    """``(sites, routing)`` from ``{relative path: source text}``.

    ``sites`` maps each ``(path, qualified function)`` to what it touches; ``routing`` lists,
    per sink call, where its roots come from: the authority, a parameter its enclosing sink
    forwards, or neither.
    """
    sites, routing = {}, []

    def name_of(func):
        return func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None

    def calls_authority(node):
        return isinstance(node, ast.Call) and name_of(node.func) == _W3_AUTHORITY

    for path, text in sorted(sources.items()):
        def visit(node, scope, function):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                scope = scope + (node.name,)
                if not isinstance(node, ast.ClassDef):
                    function = node
            where = (path, ".".join(scope) or "<module>")
            hit = None
            if isinstance(node, ast.Attribute) and node.attr in _W3_FACT_NAMES:
                hit = "reads " + node.attr
            elif isinstance(node, ast.keyword) and node.arg in _W3_FACT_NAMES:
                hit = "constructs " + node.arg
            elif isinstance(node, ast.Constant) and isinstance(node.value, str) and node.value in _W3_RECORD_KEYS:
                hit = "record " + node.value
            elif isinstance(node, ast.Call) and name_of(node.func) in set(_W3_SINKS) | {
                    # the authority, the reuse predicate only it may read, and the deploy record's reader
                    _W3_AUTHORITY, "canonical_roots_reused_at_apply", "_recorded_standalone_entries"}:
                hit = "calls " + name_of(node.func)
                sink = name_of(node.func)
                if sink in _W3_SINKS:
                    value = next((kw.value for kw in node.keywords if kw.arg == _W3_SINKS[sink]), None)
                    if isinstance(value, ast.Call) and name_of(value.func) == "frozenset" and value.args:
                        value = value.args[0]
                    params = {arg.arg for arg in function.args.args + function.args.kwonlyargs} if function else set()
                    assigned = {
                        target.id
                        for inner in ast.walk(function) if function and isinstance(inner, ast.Assign)
                        and calls_authority(inner.value)
                        for target in inner.targets if isinstance(target, ast.Name)
                    } if function else set()
                    if value is None:
                        verdict = "absent"
                    elif calls_authority(value) or (isinstance(value, ast.Name) and value.id in assigned):
                        verdict = "authority"
                    elif isinstance(value, ast.Name) and value.id in params and function.name in _W3_SINKS:
                        verdict = "forwarded"
                    else:
                        verdict = "other"
                    routing.append((where, sink, verdict))
            if hit:
                sites.setdefault(where, set()).add(hit)
            for child in ast.iter_child_nodes(node):
                visit(child, scope, function)

        visit(ast.parse(text), (), None)
    return sites, routing


def _w3_sources():
    src = Path(integration_builder.__file__).resolve().parents[1]
    return {str(path.relative_to(src)): path.read_text(encoding="utf-8") for path in sorted(src.rglob("*.py"))}


def _w3_violations(sources):
    sites, routing = _w3_consumer_sites(sources)
    unexplained = sorted(set(sites) - set(_W3_DISPOSITIONS))
    stale = sorted(set(_W3_DISPOSITIONS) - set(sites))
    unrouted = sorted({(where, sink, verdict) for where, sink, verdict in routing
                       if verdict not in ("authority", "forwarded") and where not in _W3_UNROUTED})
    return unexplained, stale, unrouted


def test_every_consumer_of_a_submitted_body_fact_reads_it_through_the_authority():
    """The enumeration, derived from the source: every site that reads, builds, records or routes a
    fact derived from a canonical root's submitted body has a disposition, and every call handing
    roots to a consumer hands the authority's answer, forwards its own, or is a named exception."""
    sites, routing = _w3_consumer_sites(_w3_sources())
    assert _w3_violations(_w3_sources()) == ([], [], [])
    # Non-vacuity: the derivation sees the routes this batch fixed and the deploy reader.
    assert {(where[1], verdict) for where, _sink, verdict in routing} >= {
        ("_build_canonical_plan", "authority"), ("_validate_processes", "authority"),
        ("_finalize_apply_success", "authority"), ("resolve_root_context", "forwarded")}
    assert ("categories/deployment/orchestration.py", "_recorded_unrun_root") in sites


@pytest.mark.parametrize("path, old, new, expected", [
    pytest.param(  # a route hands over a set of its own instead of the authority's answer
        "categories/integration_builder.py",
        "        opaque_roots=canonical_roots_not_run_as_submitted(\n            spec.processes, conflict_policy,",
        "        opaque_roots=canonical_roots_reused_at_apply(\n            spec.processes, conflict_policy,",
        "unrouted", id="route_bypasses_the_authority"),
    pytest.param(  # a route stops handing roots over at all
        "authoring/workflow.py",
        "        opaque_roots=frozenset(opaque_roots),\n",
        "", "unrouted", id="forwarding_dropped"),
    pytest.param(  # a new reader of a recorded context
        "categories/deployment/orchestration.py",
        "def _recorded_unrun_root(",
        "def _a_new_reader(plan):\n    return plan.effect_capabilities\n\n\ndef _recorded_unrun_root(",
        "unexplained", id="new_consumer"),
])
def test_the_consumer_sweep_refuses_a_bypass(path, old, new, expected):
    sources = _w3_sources()
    assert sources[path].count(old) == 1, old
    sources[path] = sources[path].replace(old, new)
    unexplained, _stale, unrouted = _w3_violations(sources)
    assert {"unexplained": unexplained, "unrouted": unrouted}[expected], (unexplained, unrouted)


# ---------------------------------------------------------------------------
# QA round r32 (QA-184-w-r32-02): a raw-XML component's profile is UNKNOWN, not absent
# ---------------------------------------------------------------------------
# Batch 31 made a component submitted as raw ``config.xml`` state no profile, and the
# cache-write check runs only where the cache states one, so a `cache_put` into a raw-XML
# cache was admitted with no check at `c4a711e` (refused at `c894120`, where the ignored
# structured fields happened to disagree; admitted there too where they agreed). The symbol
# now carries the distinction from the one predicate (`ComponentSymbolV1.profiles_unknown`,
# set by `_profile_facts` from `submits_raw_component_xml`), and every profile consumer
# treats an unknown profile as one that matches nothing, the rule a map with an absent
# profile already gets. A structured cache declaring no profile is absent, not unknown, and
# keeps its verdict. Expected verdicts: QA's own (`PROFILE_MISMATCH` at the write's
# `/cache_ref`, as at `c894120`), and the map's absent-profile rule; never this
# implementation's output.

from test_issue_184_child_state_transfer import _lineage_with_source  # noqa: E402

from boomi_mcp.compiler.process_ir.diagnostics import compiler_diagnostic_specs  # noqa: E402
from boomi_mcp.errors import ERROR_TAXONOMY  # noqa: E402

_R32_XML = "<bns:Component xmlns:bns='http://api.platform.boomi.com/' type='documentcache'/>"
#: QA's shape: GET (response p_client), map p_client -> p_a, Branch [cache_put | set_ddp -> stop].
_R32_WRITE = {"version": "1", "body": {"kind": "sequence", "steps": [
    {"kind": "connector_call", "operation_ref": "$ref:op_get"}, {"kind": "map_ref", "map_ref": "$ref:m"},
    {"kind": "branch", "legs": [
        {"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:cache"}},
        {"steps": [{"kind": "set_ddp", "name": "DDP_R32_LEG", "source_values": [
            {"value_type": "static", "value": "x"}]}], "terminal": {"kind": "stop"}}]}]}}
_R32_WRITE_PATH = "/body/steps/2/legs/0/terminal/cache_ref"


def _r32_raw(spec):
    spec = copy.deepcopy(spec)
    spec["config"]["xml"] = _R32_XML
    return spec


#: #189 (L3C-189-7): a submitted operation's bytes must name its family, so the raw-XML
#: OPERATION arm submits a packaged REST PATCH capture (proven-operable, cap159-s3) rather
#: than the document-cache placeholder, with the spec's declared route aligned to it.
_R32_PATCH_CAPTURE = (Path(__file__).resolve().parent / "fixtures" / "boomi" / "replay_identity"
                      / "cap159-s3-bound-profiles" / "op-patch-db9108fc.xml")
_R32_PATCH_CAPTURE_PATH = "/admin/refdata/api/v1/rdcds/currency/QA_currency_E0D9B5299C"


def _r32_raw_operation(spec):
    spec = copy.deepcopy(spec)
    spec["config"]["xml"] = _R32_PATCH_CAPTURE.read_text(encoding="utf-8")
    spec["config"]["path"] = _R32_PATCH_CAPTURE_PATH
    return spec


def _r32_without_profile(spec):
    spec = copy.deepcopy(spec)
    del spec["config"]["profile_id"]
    return spec


#: The cache the map's p_a documents are written into, per arm.
_R32_CACHES = {
    "raw_xml_mismatching_fields": _r32_raw(_cache("cache", "p_client", "key", "new")),  # QA's request
    "raw_xml_matching_fields": _r32_raw(_cache("cache", "p_a", "a1", "new")),
    "structured_matching": _cache("cache", "p_a", "a1", "new"),
    "structured_without_profile": _r32_without_profile(_cache("cache", "p_a", "a1", "new")),
}


def _r32_both_routes(document, components):
    unit = {"envelope": {"component_key": "root", "name": "R32 root", "action": "create",
                         "depends_on": [spec["key"] for spec in components]}, "process_ir": document}
    raw = {"contract_version": "2", "intent": {"intent_kind": "process_ir", "integration_name": "R32",
                                               "units": [unit], "components": components, "conflict_policy": "reuse"}}
    with _ApplyBoundary().installed(_nothing):
        planned = build_integration_action(MagicMock(), _PROFILE, "plan", config={"authoring_request": raw})
    boundary = _ApplyBoundary(root_ids=("r32-root-cid",))
    with boundary.installed(_nothing):
        applied = build_integration_action(MagicMock(), _PROFILE, "apply", config={
            "integration_spec": copy.deepcopy({"name": "R32", "components": components, "processes": [unit]}),
            "dry_run": False})
    return planned, applied, boundary


def _r32_write(arm):
    return _r32_both_routes(_R32_WRITE, _wr_map_components("structured") + [_R32_CACHES[arm]])


@pytest.mark.parametrize("arm", ["raw_xml_mismatching_fields", "raw_xml_matching_fields"])
def test_a_write_into_a_raw_xml_cache_is_refused_on_both_routes(arm):
    """QA's repro (`mismatching`) and its fail-open twin at the parent (`matching`): both routes
    admitted both at `c4a711e`. Refused before any write, at the write."""
    planned, applied, boundary = _r32_write(arm)
    assert _wr_plan_errors(planned) == [(_MISMATCH, _R32_WRITE_PATH)], _wr_plan_errors(planned)
    assert (applied["_success"], applied["error_code"]) == (False, _MISMATCH), applied
    assert "Offending path: {0}.".format(_R32_WRITE_PATH) in applied["hint"], applied["hint"]
    assert boundary.created == [] and boundary.executed == {}, (boundary.created, boundary.executed)


def test_a_structured_cache_keeps_its_verdicts():
    """Controls. A matching structured cache is admitted on both routes; one declaring no profile
    is absent, not unknown: no profile check at the write, and its verdict is the one it had at
    `c4a711e` (the builder's own lint refuses it, the stream proof says nothing)."""
    planned, applied, _boundary = _r32_write("structured_matching")
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _wr_plan_errors(planned)
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))
    planned, applied, _boundary = _r32_write("structured_without_profile")
    assert _wr_plan_errors(planned) == [("DOCUMENT_CACHE_PROFILE_REQUIRED", "/components/cache"),
                                        ("error_generated_profile_validation", "/components/cache")]
    assert applied["_success"] is False and applied.get("error_code") != _MISMATCH, applied


def _r32_symbol(component_type, **config):
    table = build_symbol_table([_component("p1", "profile.json"), _component("c", component_type, **config)])
    return {item.ref: item for item in table.symbols}["$ref:c"]


@pytest.mark.parametrize("source", sorted(_FACT_SOURCES))
def test_a_raw_xml_component_s_profiles_are_unknown_not_absent(source):
    """The fact model: from the one predicate, a raw-XML map, cache or operation states its
    profiles UNKNOWN; the same structured component, or one declaring nothing, does not."""
    component_type, config, _stated = _FACT_SOURCES[source]
    assert _r32_symbol(component_type, **dict(config, xml=_XML)).profiles_unknown is True
    assert _r32_symbol(component_type, **config).profiles_unknown is None
    assert _r32_symbol(component_type).profiles_unknown is None
    # A component apply does not write states nothing, unknown or not: its stored bytes are not in hand.
    reused = IntegrationComponentSpec(key="c", type=component_type, component_id=_CACHE_ID,
                                      config=dict(config, xml=_XML, reference_only=True))
    table = build_symbol_table([_component("p1", "profile.json"), _component("p2", "profile.json"), reused])
    assert {item.ref: item for item in table.symbols}["$ref:c"].profiles_unknown is None


def test_a_raw_xml_listener_operation_s_inbound_profile_is_unknown():
    config = {"connector_type": "wss", "operation_mode": "listen", "input_type": "singlejson",
              "request_profile": "$ref:p1"}
    assert _r32_symbol("connector-action", **config).profiles_unknown is None
    raw = _r32_symbol("connector-action", **dict(config, xml=_XML))
    assert (raw.profiles_unknown, raw.input_profile_ref, raw.input_document_type) == (True, None, None)


# The read: p2 documents staged in a cache and read back into a PATCH (the cache-content rule's own
# fixtures, `test_the_typed_route_judges_cache_content_at_every_typed_consumer`).
_R32_CONN = {"key": "conn", "type": "connector-settings", "name": "Sandbox CDS Mock REST (no-auth)",
             "action": "create", "config": {"connector_type": "rest", "component_name": "Sandbox CDS Mock REST (no-auth)",
                                            "base_url": "http://host.docker.internal:8081", "auth": "NONE"}}
_R32_READ = {"version": "1", "body": {"kind": "sequence", "steps": [{"kind": "branch", "legs": [
    {"steps": [{"kind": "connector_call", "operation_ref": "$ref:op_get"}, {"kind": "map_ref", "map_ref": "$ref:m12"}],
     "terminal": {"kind": "cache_put", "cache_ref": "$ref:c"}},
    {"steps": [{"kind": "cache_get", "cache_ref": "$ref:c"}, {"kind": "connector_call", "operation_ref": "$ref:op_patch"}],
     "terminal": {"kind": "stop"}}]}]}}
_R32_PATCH_PATH = "/body/steps/0/legs/1/steps/1/operation_ref"
_R32_PUT_PATH = "/body/steps/0/legs/0/terminal/cache_ref"
_R32_READ_ARMS = {
    # (cache, PATCH, refusals)
    "structured": (_cache("c", "p2", "other", "new"), _rest_operation("op_patch", "PATCH", request="p2"), []),
    "patch_declares_another": (_cache("c", "p2", "other", "new"), _rest_operation("op_patch", "PATCH", request="p1"),
                               [(_MISMATCH, _R32_PATCH_PATH)]),
    "patch_declares_none": (_cache("c", "p2", "other", "new"), _rest_operation("op_patch", "PATCH"), []),
    "patch_raw_xml": (_cache("c", "p2", "other", "new"), _r32_raw_operation(_rest_operation("op_patch", "PATCH", request="p2")),
                      [(_MISMATCH, _R32_PATCH_PATH)]),
    "cache_raw_xml": (_r32_raw(_cache("c", "p2", "other", "new")), _rest_operation("op_patch", "PATCH", request="p2"),
                      [(_MISMATCH, _R32_PUT_PATH)]),
}


def _r32_read(arm):
    cache, patch, _refusals = _R32_READ_ARMS[arm]
    return _r32_both_routes(_R32_READ, [
        _R32_CONN, _profile("p1", "key"), _profile("p2", "other"), _rest_operation("op_get", "GET", response="p1"),
        patch, _map("m12", "p1", "p2", "key", "other"), cache])


@pytest.mark.parametrize("arm", sorted(arm for arm, (_c, _p, refusals) in _R32_READ_ARMS.items() if refusals))
def test_a_cache_read_fed_to_a_typed_consumer_fails_closed_on_an_unknown_profile(arm):
    """A raw-XML PATCH reading cached documents is refused at its own operation, as one declaring
    another profile is (the raw-XML arms were admitted at `c4a711e`); a raw-XML cache read back
    into a declared PATCH is refused at the write that filled it."""
    _cache_spec, _patch, refusals = _R32_READ_ARMS[arm]
    planned, applied, boundary = _r32_read(arm)
    assert _wr_plan_errors(planned) == refusals, _wr_plan_errors(planned)
    assert (applied["_success"], applied["error_code"]) == (False, _MISMATCH), applied
    assert "Offending path: {0}.".format(refusals[0][1]) in applied["hint"], applied["hint"]
    assert boundary.created == [], boundary.created


@pytest.mark.parametrize("arm", sorted(arm for arm, (_c, _p, refusals) in _R32_READ_ARMS.items() if not refusals))
def test_a_cache_read_fed_to_a_structured_consumer_keeps_its_verdict(arm):
    """Controls: a structured matching PATCH, and one declaring no input, which states nothing to
    compare (D2), are admitted on both routes."""
    planned, applied, _boundary = _r32_read(arm)
    assert _wr_plan_errors(planned) == [], _wr_plan_errors(planned)
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))


# Source mutants, one per consumer this batch changed and one at the producer.


def test_the_unknown_cache_write_check_is_load_bearing(monkeypatch):
    _lineage_with_source(monkeypatch, "(semantic.cache_ref in unknown_caches or any(\n                _identity(declared_ref)",
                         "(False or any(\n                _identity(declared_ref)")
    planned, applied, _boundary = _r32_write("raw_xml_mismatching_fields")
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _wr_plan_errors(planned)
    assert applied["_success"] is True, (applied.get("error_code"), applied.get("hint"))


def test_the_unknown_input_judgement_is_load_bearing(monkeypatch):
    _lineage_with_source(monkeypatch, "if checked and (binding.input_profile_ref is not None or input_unknown):",
                         "if checked and binding.input_profile_ref is not None:")
    planned, _applied, _boundary = _r32_read("patch_raw_xml")
    assert _wr_plan_errors(planned) == [], _wr_plan_errors(planned)


def test_the_unknown_fact_is_load_bearing(monkeypatch):
    """Producer mutant: `_profile_facts` reports a raw-XML component as stating nothing, as at
    `c4a711e`. Both refusals vanish."""
    source = Path(materialization.__file__).read_text(encoding="utf-8")
    old = "unknown=component_type in _PROFILE_STATING_TYPES"
    assert source.count(old) == 1
    namespace = {"__name__": materialization.__name__, "__package__": materialization.__package__,
                 "__file__": materialization.__file__}
    exec(compile(source.replace(old, "unknown=False"), materialization.__file__, "exec"), namespace)  # noqa: S102
    monkeypatch.setattr(materialization, "build_symbol_table", namespace["build_symbol_table"])
    planned, _applied, _boundary = _r32_write("raw_xml_mismatching_fields")
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _wr_plan_errors(planned)
    planned, _applied, _boundary = _r32_read("patch_raw_xml")
    assert _wr_plan_errors(planned) == [], _wr_plan_errors(planned)


def test_the_served_mismatch_text_names_the_raw_xml_cause():
    """QA O5: the code's served remediation and summary say a raw-XML component states no profile,
    so a profile-checked step beside it is refused. Unconditional: a finding does not carry its cause."""
    served = next(row for row in compiler_diagnostic_specs() if row["code"] == _MISMATCH)
    assert "submitted as raw config.xml states no profile" in served["remediation"], served["remediation"]
    assert "raw config.xml" in served["message"] and "raw config.xml" in ERROR_TAXONOMY[_MISMATCH].summary


#: EVERY site in `src/boomi_mcp` that reads, sets or routes a component's profile fact, and how an
#: UNKNOWN profile reaches it. Derived from the source by `_r32_profile_sites`.
_R32_DISPOSITIONS = {
    ("recipes/materialization.py", "build_symbol_table"):
        "producer: sets `profiles_unknown` from `_profile_facts`, which asks `submits_raw_component_xml`",
    ("compiler/process_ir/semantic_validation/context.py", "canonical_cache_profiles"):
        "declared cache profiles; an unknown one is carried by `canonical_unknown_profile_caches`",
    ("compiler/process_ir/semantic_validation/context.py", "canonical_unknown_profile_caches"):
        "the caches whose profile is unknown, by canonical ref, read through `profiles_unknown`",
    ("compiler/process_ir/semantic_validation/lineage.py", "_walk_lineage"):
        "reads both cache readings; the proof's stand-down skips refs only a declared profile can carry",
    ("compiler/process_ir/semantic_validation/lineage.py", "_walk_lineage._advance_stream"):
        "cache write (both branches) and connector input read the unknown fact; a map and a listener "
        "fail closed on the absent ref an unknown component carries; an unknown output is an unknown stream",
    ("compiler/process_ir/connector_resolution.py", "_check_map_pair"):
        "an absent map or call profile is a mismatch, so an unknown one is too",
    ("compiler/process_ir/connector_resolution.py", "resolve_connector_call_bindings"):
        "copies the operation's refs onto the binding; the unknown fact is read off the operation symbol",
    ("compiler/process_ir/connector_resolution.py", "validate_connector_call_semantics"):
        "checks a DECLARED ref names a profile; an unknown component declares none, and equality is lineage's",
    ("compiler/process_ir/connector_resolution.py", "validate_listener_entry"):
        "a profile_bound listener needs a resolvable request profile; an unknown one is refused",
    ("compiler/process_ir/contracts.py", "profiles_unknown"): "THE reading of the fact",
    ("authoring/contract.py", "_component_identity_behaviour_oracle"):
        "revision oracle: the raw-XML symbol facts, unknown flag included, and each consumer beside an unknown profile",
    ("authoring/contract.py", "_component_identity_behaviour_oracle.bound"): "revision oracle: fixed fixtures",
    ("authoring/contract.py", "_component_identity_behaviour_oracle.unknown_symbols"):
        "revision oracle: the unknown-profile fixtures",
    ("authoring/contract.py", "_cache_content_consumer_oracle"): "revision oracle: fixed declared fixtures",
    ("authoring/contract.py", "_child_call_state_oracle"): "revision oracle: fixed declared fixtures",
    ("authoring/contract.py", "_child_entry_behaviour_oracle"): "revision oracle: fixed declared fixtures",
    ("authoring/contract.py", "_child_forwarding_behaviour_oracle"): "revision oracle: fixed declared fixtures",
    ("authoring/contract.py", "_listener_inbound_behaviour_oracle"): "revision oracle: fixed declared fixtures",
}
_R32_PROFILE_FACTS = {"input_profile_ref", "output_profile_ref", "cache_profile_ref", "profiles_unknown"}
_R32_PROFILE_CALLS = {"canonical_cache_profiles", "canonical_unknown_profile_caches", "profiles_unknown",
                      "_profile_facts", "_listener_inbound_facts"}


def _r32_profile_sites(sources):
    """``{(path, qualified function): touches}`` for every attribute read, ``getattr`` by name,
    keyword or call that reaches a component's profile fact."""
    sites = {}
    for path, text in sorted(sources.items()):
        def visit(node, scope):
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                scope = scope + (node.name,)
            hit = None
            if isinstance(node, ast.Attribute) and node.attr in _R32_PROFILE_FACTS:
                hit = "reads " + node.attr
            elif isinstance(node, ast.keyword) and node.arg in _R32_PROFILE_FACTS:
                hit = "sets " + node.arg
            elif isinstance(node, ast.Call):
                func = node.func
                name = func.id if isinstance(func, ast.Name) else func.attr if isinstance(func, ast.Attribute) else None
                if name in _R32_PROFILE_CALLS:
                    hit = "calls " + name
                elif name == "getattr" and len(node.args) > 1 and isinstance(node.args[1], ast.Constant) \
                        and node.args[1].value in _R32_PROFILE_FACTS:
                    hit = "reads " + node.args[1].value
            if hit:
                sites.setdefault((path, ".".join(scope) or "<module>"), set()).add(hit)
            for child in ast.iter_child_nodes(node):
                visit(child, scope)

        visit(ast.parse(text), ())
    return sites


def test_every_profile_consumer_has_an_unknown_disposition():
    """The enumeration, from the source: every site touching a component's profile fact is one this
    pin knows and says how an UNKNOWN profile reaches it, in both directions."""
    sites = _r32_profile_sites(_w3_sources())
    assert sorted(set(sites) - set(_R32_DISPOSITIONS)) == [] and sorted(set(_R32_DISPOSITIONS) - set(sites)) == []
    # Non-vacuity: the consumers this batch changed read the fact.
    assert "calls profiles_unknown" in sites[("compiler/process_ir/semantic_validation/lineage.py",
                                             "_walk_lineage._advance_stream")]
    assert "sets profiles_unknown" in sites[("recipes/materialization.py", "build_symbol_table")]


def test_the_profile_sweep_refuses_a_new_consumer():
    sources = _w3_sources()
    path = "compiler/process_ir/semantic_validation/context.py"
    sources[path] += "\n\ndef _a_new_reader(symbol):\n    return getattr(symbol, 'cache_profile_ref', None)\n"
    assert set(_r32_profile_sites(sources)) - set(_R32_DISPOSITIONS) == {(path, "_a_new_reader")}


# ---------------------------------------------------------------------------
# #186: the dispositions its new sites need, added here so no earlier line moves
# ---------------------------------------------------------------------------
# The establishing-writer set the "an establishing writer exists" rule now reads off
# (SELF-184-74), and the producer of a stored cache profile (SELF-184-78), which the profile sweep
# reaches by name: it sets the cache's profile fact through `_ProfileFacts._replace`, which no
# attribute or keyword scan names.
_W3_DISPOSITIONS[("compiler/process_ir/semantic_validation/lineage.py", "_keys_established_anywhere")] = (
    "reads a handed context")
# `_established_anywhere` now asks that set instead of reading the context itself.
del _W3_DISPOSITIONS[("compiler/process_ir/semantic_validation/lineage.py", "_established_anywhere")]
_R32_PROFILE_CALLS.add("_stored_cache_profile_facts")
_R32_DISPOSITIONS[("recipes/materialization.py", "build_symbol_table")] = (
    "producer: sets `profiles_unknown` from `_profile_facts`, which asks `submits_raw_component_xml`, and, "
    "for a cache apply does not write, from `_stored_cache_profile_facts` — a known stored profile mints "
    "the internal symbol, an unknown one on a route that read sets the fact, absent and a route that read "
    "nothing state none")


def test_the_profile_sweep_sees_the_stored_profile_producer():
    """Non-vacuity of the #186 registration: the profile sweep reaches the stored-profile producer."""
    sites = _r32_profile_sites(_w3_sources())
    assert "calls _stored_cache_profile_facts" in sites[("recipes/materialization.py", "build_symbol_table")]


# ===========================================================================
# #186 item 3 (SELF-184-78): the stored profile of a document cache apply does not write
# ===========================================================================
# A cache apply reuses (by declared id, or by a name the component plan binds under `reuse`) or names
# only by reference is described by what the ACCOUNT stores, never by the discarded request
# configuration. Every route that holds the account reads it: the typed plan and compile (the component
# plan's binding) and the raw apply's pre-write pass (fresh, whatever a compiled bundle read). Expected
# verdicts: the twin of a write into a cache the request itself writes with that profile — the rule #184
# already applies — and the stored bytes, causally independent of this code, follow the live capture
# `tests/fixtures/live_xml/m11/documentcache_profile_key_component.xml`.

_B186_P_STORED = "11111111-2222-4333-8444-555555555555"
_B186_P_OTHER = "99999999-2222-4333-8444-555555555555"


def _b186_stored_xml(profile_id, profile_type="profile.json", component_type="documentcache", configs=1):
    attrs = ("" if profile_id is None else ' profile="%s"' % profile_id) + (
        "" if profile_type is None else ' profileType="%s"' % profile_type)
    return ('<?xml version="1.0" encoding="UTF-8"?><bns:Component xmlns:bns="http://api.platform.boomi.com/" '
            'componentId="%s" type="%s" name="stored cache"><bns:object>%s</bns:object></bns:Component>' % (
                _CACHE_ID, component_type, '<DocumentCache xmlns=""%s></DocumentCache>' % attrs * configs))


def test_the_stored_cache_reader_classifies_known_absent_and_unknown():
    from boomi_mcp.authoring.connector_resolution_snapshot import stored_document_cache_profile

    def state(xml):
        reading = stored_document_cache_profile("c", xml, "cache-id")
        return reading.profile_state, reading.profile_component_id, reading.profile_component_type

    captured = (_ROOT / "tests" / "fixtures" / "live_xml" / "m11" / "documentcache_profile_key_component.xml").read_text(
        encoding="utf-8")
    assert state(captured) == ("known", "a8471eb5-adc7-4311-95c8-f27c2ea31808", "profile.json")
    assert state(_b186_stored_xml(_B186_P_STORED.upper())) == ("known", _B186_P_STORED, "profile.json")
    assert state(_b186_stored_xml(None, "profile.none")) == ("absent", None, None)
    for unknown in (_b186_stored_xml(None, None), _b186_stored_xml(_B186_P_STORED, None),
                    _b186_stored_xml(None, "profile.json"), _b186_stored_xml(_B186_P_STORED, "profile.mystery"),
                    _b186_stored_xml(_B186_P_STORED, component_type="transform.map"),
                    _b186_stored_xml(_B186_P_STORED, configs=2), "<bns:Component", "", None,
                    '<!DOCTYPE x [<!ENTITY e "y">]>' + _b186_stored_xml(_B186_P_STORED)):
        assert state(unknown) == ("unknown", None, None), unknown


def test_an_unwritten_cache_is_read_once_per_component_whatever_its_aliases():
    from unittest import mock

    from boomi_mcp.authoring.connector_resolution_snapshot import live_cache_profiles_for_unwritten_caches
    from boomi_mcp.categories.components import _shared
    from boomi_mcp.models.integration_models import IntegrationComponentSpec

    specs = [IntegrationComponentSpec.model_validate(_cache(key, "p_a", "a1", "reference_only")) for key in ("c1", "c2")]
    specs.append(IntegrationComponentSpec.model_validate(_cache("c3", "p_a", "a1", "new")))
    reads = []
    with mock.patch.object(_shared, "component_get_xml",
                           side_effect=lambda _client, cid, *a, **k: reads.append(cid) or {"xml": _b186_stored_xml(_B186_P_STORED)}):
        readings = live_cache_profiles_for_unwritten_caches(mock.MagicMock(), specs, "reuse")
    assert reads == [_CACHE_ID]
    assert [(item.component_key, item.profile_state) for item in readings] == [("c1", "known"), ("c2", "known")]
    assert live_cache_profiles_for_unwritten_caches(None, specs, "reuse") is None


def _b186_route(binding, p_a_reused, xml, read_fails=False):
    """``{plan, compile, apply}`` for a typed GET (response p_a) whose documents are written into cache
    ``c`` that apply does not write, against an offline account storing ``xml`` for that cache."""
    import copy
    from unittest import mock

    from boomi_mcp.authoring.workflow import _normalize_intent, compile_authoring_request_v1
    from boomi_mcp.categories import integration_builder
    from boomi_mcp.categories.components import _shared

    p_a = _profile("p_a", "a1")
    if p_a_reused:
        p_a["component_id"] = _B186_P_STORED
    op = _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a")
    op["depends_on"], op["config"]["response_profile_id"] = ["conn", "p_a"], "$ref:p_a"
    cache = _named(_cache("c", "p_a", "a1", "new")) if binding == "by_name" else _cache("c", "p_a", "a1", binding)
    ir = {"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "connector_call", "operation_ref": "$ref:op_get1"},
        {"kind": "branch", "legs": [{"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:c"}},
                                    {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}}]}]}}
    request = _route_request([_CONN, op, p_a, cache], ir)
    rows = [{"component_id": _CACHE_ID, "name": _STORED, "type": "documentcache", "folder_name": "f"}]
    writes = []

    def get_xml(_client, component_id, *a, **k):
        if read_fails:
            raise RuntimeError("read failed")
        return {"xml": xml, "component_id": component_id, "version": 1}

    def execute(*args, **kwargs):
        comp = kwargs.get("comp") or (args[1] if len(args) > 1 else None)
        writes.append(getattr(comp, "key", None))
        target = kwargs.get("target_id")
        return {"_success": True, "component_id": target or "NEW-" + str(len(writes)),
                "status": "updated" if target else "created"}

    def account():
        return (mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: [dict(r) for r in rows]),
                mock.patch.object(integration_builder, "_execute_component", side_effect=execute),
                mock.patch.object(_shared, "component_get_xml", side_effect=get_xml))

    out = {}
    first, second, third = account()
    with first, second, third:
        planned = plan_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa", account_id="qa_account")[0]
    out["plan"] = sorted({(code, error.path) for error in planned.errors for code in error.cause_codes})
    first, second, third = account()
    with first, second, third:
        try:
            compile_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa", account_id="qa_account")
            out["compile"] = "compiled"
        except Exception as exc:  # noqa: BLE001 - the typed compile refuses by raising its blocked envelope
            out["compile"] = sorted({(code, d.path) for d in getattr(exc, "diagnostics", ())
                                     for code in (d.code, *getattr(d, "cause_codes", ()))})
    del writes[:]
    first, second, third = account()
    with first, second, third:
        try:
            result = integration_builder._apply_plan(mock.MagicMock(), "qa", {
                "dry_run": False, "conflict_policy": "reuse",
                "integration_spec": _normalize_intent(request).integration_spec.model_dump(mode="json")})
        except Exception:  # noqa: BLE001 - past the pre-write pass the offline harness cannot create a process
            result = {"_success": False, "error_code": None}
    out["apply"] = ("refused", result.get("error_code")) if not writes else ("wrote",)
    return out


_B186_AT_THE_WRITE = "/body/steps/1/legs/0/terminal/cache_ref"


@pytest.mark.parametrize("binding", ["create_by_id", "reference_only", "by_name"])
def test_a_write_into_an_unwritten_cache_is_judged_against_its_stored_profile_on_every_route(binding):
    """SELF-184-78's acceptance: a stored profile other than the documents' is refused on every route that
    holds the account, before any write; a matching one, and an unprofiled cache, stay admitted; a stored
    profile nothing could read is UNKNOWN and matches nothing. At `e22b8fa` every row wrote."""
    refused = {"plan": [(_MISMATCH, _B186_AT_THE_WRITE)], "apply": ("refused", _MISMATCH)}
    admitted = {"plan": [], "compile": "compiled", "apply": ("wrote",)}
    cases = {
        "matching_stored_profile": (True, _b186_stored_xml(_B186_P_STORED), False, admitted),
        "unprofiled_cache": (True, _b186_stored_xml(None, "profile.none"), False, admitted),
        "another_stored_profile": (True, _b186_stored_xml(_B186_P_OTHER), False, refused),
        "a_profile_the_request_creates": (False, _b186_stored_xml(_B186_P_STORED), False, refused),
        "attributes_missing": (True, _b186_stored_xml(None, None), False, refused),
        "unreadable_bytes": (True, "<bns:Component", False, refused),
        "the_read_failed": (True, None, True, refused),
    }
    for label, (reused, xml, fails, expected) in sorted(cases.items()):
        got = _b186_route(binding, reused, xml, fails)
        for route, verdict in expected.items():
            assert got[route] == verdict, (label, route, got)
        if expected is refused:
            assert (_MISMATCH, _B186_AT_THE_WRITE) in got["compile"] or any(
                code == _MISMATCH for code, _path in got["compile"]), (label, got)


def test_with_no_account_an_unwritten_cache_states_no_profile_as_its_served_rule_says():
    """The no-account limit, stated in the served rule: a route that read nothing (no client) describes a
    reused cache by no profile at all, and apply — which holds the account — judges it before any write."""
    from boomi_mcp.authoring.connector_resolution_snapshot import TrustedConnectorResolutionSnapshotV1
    from boomi_mcp.models.integration_models import IntegrationComponentSpec
    from boomi_mcp.recipes.materialization import build_symbol_table

    specs = [IntegrationComponentSpec.model_validate(_profile("p_a", "a1")),
             IntegrationComponentSpec.model_validate(_cache("c", "p_a", "a1", "reference_only"))]
    for snapshot in (None, TrustedConnectorResolutionSnapshotV1()):
        cache = next(symbol for symbol in build_symbol_table(specs, connector_resolution_snapshot=snapshot).symbols
                     if symbol.ref == "$ref:c")
        assert (cache.cache_profile_ref, cache.profiles_unknown) == (None, None)
    read = TrustedConnectorResolutionSnapshotV1(cache_profiles_read=True)
    cache = next(symbol for symbol in build_symbol_table(specs, connector_resolution_snapshot=read).symbols
                 if symbol.ref == "$ref:c")
    assert (cache.cache_profile_ref, cache.profiles_unknown) == (None, True)


def test_the_stored_profile_selection_is_load_bearing(monkeypatch):
    """Non-vacuity: with the stored reading ignored, the write the account's profile refuses is admitted."""
    from boomi_mcp.recipes import materialization

    assert _b186_route("reference_only", True, _b186_stored_xml(_B186_P_OTHER))["plan"] == [(_MISMATCH, _B186_AT_THE_WRITE)]
    monkeypatch.setattr(materialization, "_stored_cache_profile_facts", lambda component, snapshot, facts: (facts, None))
    assert _b186_route("reference_only", True, _b186_stored_xml(_B186_P_OTHER))["plan"] == []


def _b186_unknown_cache_symbols():
    from test_issue_184_child_entries import _symbols as entry_symbols

    from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1

    return SymbolTableV1(symbols=tuple(
        symbol.model_copy(update={"profiles_unknown": True}) if symbol.ref == "$ref:CACHE" else symbol
        for symbol in entry_symbols().symbols))


def _b186_codes(roots, key, symbols):
    from boomi_mcp.authoring.process_ir_effects import resolve_process_ir_effect_declarations
    from boomi_mcp.compiler.process_ir.semantic_validation.contracts import DEFAULT_VALIDATION_CAPABILITIES
    from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import validate_process_ir
    from boomi_mcp.models.process_ir import parse_process_ir_v1

    parsed = [(name, parse_process_ir_v1(document)) for name, document in roots]
    resolution = resolve_process_ir_effect_declarations(
        parsed, None, symbols, [], child_roots={"$ref:" + name: ir for name, ir in parsed})
    capabilities = resolution.capabilities_by_root[key] or DEFAULT_VALIDATION_CAPABILITIES
    return sorted({(item.code, item.path) for item in validate_process_ir(
        dict(parsed)[key], symbols, capabilities=capabilities).errors})


def _b186_staging(caller_steps):
    """A Data Passthrough PARENT hands its documents — through ``caller_steps`` — to a passthrough child that
    stages them into CACHE, whose profile is UNKNOWN; and its twin, the same leg writing CACHE directly."""
    entry = {"kind": "passthrough", "label": "Receive"}
    stop, message = {"kind": "stop"}, {"kind": "message", "text": "m"}
    put = {"kind": "cache_put", "cache_ref": "$ref:CACHE"}

    def root(*steps):
        return {"version": "1", "body": {"kind": "sequence", "steps": list(steps)}}

    child = root(entry, {"kind": "branch", "legs": [{"steps": [], "terminal": put}, {"steps": [message], "terminal": stop}]})
    call = {"kind": "process_call", "process_ref": "$ref:CHILD", "wait": True, "abort_on_error": True}
    parent = root(entry, {"kind": "branch", "legs": [{"steps": list(caller_steps), "terminal": call},
                                                     {"steps": [message], "terminal": stop}]})
    twin = root(entry, {"kind": "branch", "legs": [{"steps": list(caller_steps), "terminal": put},
                                                   {"steps": [message], "terminal": stop}]})
    return [("PARENT", parent), ("CHILD", child)], twin


def test_documents_a_caller_proves_staged_into_an_unknown_cache_are_refused_at_the_call():
    """The caller-entry bypass: a passthrough child staging its caller's documents into an UNKNOWN cache
    states a requirement every proved profile contradicts. A caller whose documents a map proves to be P2
    is refused PROFILE_MISMATCH at its call, as the twin's Add to Cache is (and, because that requirement
    states no profile, the map before the call is refused the attested hand-off too). A caller handing on
    documents whose profile nothing proves passes the requirement on, admitted as its twin is."""
    symbols = _b186_unknown_cache_symbols()
    roots, twin = _b186_staging([{"kind": "map_ref", "map_ref": "$ref:M12"}])
    assert (_MISMATCH, "/body/steps/1/legs/0/terminal/process_ref") in _b186_codes(roots, "PARENT", symbols)
    assert _b186_codes(roots, "CHILD", symbols) == []
    assert [code for code, _path in _b186_codes([("PARENT", twin)], "PARENT", symbols)] == [_MISMATCH]
    roots, twin = _b186_staging([])
    assert _b186_codes(roots, "PARENT", symbols) == [] == _b186_codes([("PARENT", twin)], "PARENT", symbols)


def test_the_unknown_requirement_spelled_as_none_re_admits_the_caller(monkeypatch):
    """Non-vacuity of the token: spelled as None — a consumption nothing states, which every call skips —
    the caller whose documents a map proves is no longer refused the profile its twin is refused."""
    from test_issue_184_child_state_transfer import _lineage_with_source as with_source

    from boomi_mcp.authoring import process_ir_effects

    # #187: the staging arm this token lives in decides only for a call no replay covers (a covered call's child
    # receives the arriving documents), so the mutant is measured there.
    monkeypatch.setattr(process_ir_effects, "_awaited_refs", lambda roots: {key: set() for key, _ir in roots})
    symbols = _b186_unknown_cache_symbols()
    roots, _twin = _b186_staging([{"kind": "map_ref", "map_ref": "$ref:M12"}])
    with_source(monkeypatch, "            _requires(stream, declared, UNKNOWN_PROFILE_REQUIREMENT if unknown else (\n",
                "            _requires(stream, declared, None if unknown else (\n")
    # Only the hand-off refusal an unstated consumption draws is left: the profile refusal is gone.
    assert [code for code, _path in _b186_codes(roots, "PARENT", symbols)] == [
        "PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED"]


def test_the_unknown_requirement_is_judged_against_the_arriving_documents_in_either_leg_order():
    """CDX-186-r1-01. A passthrough child whose one leg maps the caller's documents (requiring P1) and whose
    other leg stages them into an UNKNOWN cache exports both requirements. A caller handing documents whose
    profile nothing proves is admitted whichever leg comes first, as the child and the flattened twin are:
    the twin's Branch hands every leg the arriving documents, so the map's requirement on one leg proves no
    profile to the cache write on the other. Before the fix the map's leg, listed first, narrowed the stream
    the token was then judged against, and the caller was refused in one order only."""
    symbols = _b186_unknown_cache_symbols()
    entry, stop = {"kind": "passthrough", "label": "Receive"}, {"kind": "stop"}
    message, put = {"kind": "message", "text": "m"}, {"kind": "cache_put", "cache_ref": "$ref:CACHE"}
    maps = {"steps": [{"kind": "map_ref", "map_ref": "$ref:M12"}], "terminal": stop}
    stages = {"steps": [], "terminal": put}

    def root(*steps):
        return {"version": "1", "body": {"kind": "sequence", "steps": list(steps)}}

    call = {"kind": "process_call", "process_ref": "$ref:CHILD", "wait": True, "abort_on_error": True}
    parent = root(entry, {"kind": "branch", "legs": [{"steps": [], "terminal": call}, {"steps": [message], "terminal": stop}]})
    for legs in ([maps, stages], [stages, maps]):
        roots = [("PARENT", parent), ("CHILD", root(entry, {"kind": "branch", "legs": legs}))]
        twin = root(entry, {"kind": "branch", "legs": legs + [{"steps": [message], "terminal": stop}]})
        assert _b186_codes(roots, "PARENT", symbols) == [] == _b186_codes(roots, "CHILD", symbols), legs
        assert _b186_codes([("PARENT", twin)], "PARENT", symbols) == [], legs


# --- #186 architect evaluation 1: the stored-cache reader and an unjudged binding -----------------------------
def test_a_malformed_stored_profile_id_is_unknown_and_matches_no_placeholder():
    """ARCH-186-e1-03. A stored profile attribute that is not a component id names nothing the request can match;
    spelled like the placeholder of a profile the request creates, trusting it would admit that new profile's
    documents into the stored cache. It is unknown, and the write is refused on every route."""
    from boomi_mcp.authoring.connector_resolution_snapshot import stored_document_cache_profile

    for malformed in ("id-p_a", "not a guid", "$ref:p_a"):
        assert stored_document_cache_profile("c", _b186_stored_xml(malformed), "cache").profile_state == "unknown"
    got = _b186_route("reference_only", False, _b186_stored_xml("id-p_a"))
    assert got["plan"] == [(_MISMATCH, _B186_AT_THE_WRITE)] and got["apply"] == ("refused", _MISMATCH), got


def test_an_unjudged_name_binding_leaves_a_reusable_caches_profile_unknown():
    """ARCH-186-e1-02. With the account held but its name listing failed, a name-only cache create under `reuse` may
    still be bound to an existing cache at apply, so the configuration it requests describes nothing known: a typed
    write into it is refused PROFILE_MISMATCH on the degraded plan. With the listing answering (no such name) the
    cache is a create the request writes, and its requested profile admits the write; with no client at all the
    no-account limit applies and it is admitted too."""
    from unittest import mock

    from boomi_mcp.categories import integration_builder

    op = _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a")
    op["depends_on"], op["config"]["response_profile_id"] = ["conn", "p_a"], "$ref:p_a"
    ir = {"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "connector_call", "operation_ref": "$ref:op_get1"},
        {"kind": "branch", "legs": [{"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:c"}},
                                    {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}}]}]}}
    request = _route_request([_CONN, op, _profile("p_a", "a1"), _named(_cache("c", "p_a", "a1", "new"))], ir)

    def unreadable(_client, _comp):
        raise ConnectionError("the component metadata listing failed")

    def planned(resolver, client=True):
        with mock.patch.object(integration_builder, "_resolve_existing_components", resolver), \
                mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: []):
            served = plan_authoring_request_v1(request, boomi_client=mock.MagicMock() if client else None,
                                               profile="qa", account_id="qa_account")[0]
        return sorted({(code, error.path) for error in served.errors for code in error.cause_codes})

    assert planned(unreadable) == [(_MISMATCH, _B186_AT_THE_WRITE)]
    assert planned(lambda _client, _comp: []) == []
    assert planned(unreadable, client=False) == []


def _b186_account(xml_of, rows_extra=()):
    """The offline account: name listing (the stored cache, plus ``rows_extra``), component execution recording
    writes, and the stored component read answering ``xml_of()`` at call time."""
    from unittest import mock

    from boomi_mcp.categories import integration_builder
    from boomi_mcp.categories.components import _shared

    rows = [{"component_id": _CACHE_ID, "name": _STORED, "type": "documentcache", "folder_name": "f"}] + list(rows_extra)
    writes = []

    def execute(*args, **kwargs):
        comp = kwargs.get("comp") or (args[1] if len(args) > 1 else None)
        writes.append(getattr(comp, "key", None))
        target = kwargs.get("target_id")
        return {"_success": True, "component_id": target or "NEW-" + str(len(writes)),
                "status": "updated" if target else "created"}

    def patches():
        return (mock.patch.object(integration_builder, "paginate_metadata", lambda *a, **k: [dict(r) for r in rows]),
                mock.patch.object(integration_builder, "_execute_component", side_effect=execute),
                mock.patch.object(_shared, "component_get_xml",
                                  side_effect=lambda _c, cid, *a, **k: {"xml": xml_of(), "component_id": cid, "version": 1}))
    return patches, writes


def _b186_units(components, units):
    return AuthoringRequestV1.model_validate({"contract_version": "2", "intent": {
        "intent_kind": "process_ir", "integration_name": "routes",
        "units": [{"envelope": {"component_key": key, "name": key, "action": "create",
                                "depends_on": [spec["key"] for spec in components] + [
                                    other for other, _ir in units if '"$ref:' + other + '"' in json.dumps(ir)]},
                   "process_ir": ir}
                  for key, ir in units],
        "components": components, "conflict_policy": "reuse"}})


def _b186_plan_codes(request, patches):
    from unittest import mock

    first, second, third = patches()
    with first, second, third:
        served = plan_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa", account_id="qa_account")[0]
    return sorted({code for error in served.errors for code in error.cause_codes})


@pytest.mark.parametrize("binding", ["reference_only", "reference_only_by_name"])
@pytest.mark.parametrize("depth", ["child", "grandchild"])
def test_a_child_restaging_what_its_caller_cached_into_a_reused_cache_is_judged_on_the_stored_profile(binding, depth):
    """ARCH-186-e1-07: the inherited write. PARENT stores GET documents of profile P (p_a, reused by id) in a cache
    it writes, then calls a No Data child — directly, or through a forwarding middle — that retrieves them and
    writes them into the reused cache `c`. A stored profile other than P refuses the composition on the typed plan;
    the stored profile P admits it. Bound by a declared reference-only id, and by name."""
    op = _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a")
    op["depends_on"], op["config"]["response_profile_id"] = ["conn", "p_a"], "$ref:p_a"
    p_a = _profile("p_a", "a1")
    p_a["component_id"] = _B186_P_STORED
    if binding == "reference_only":
        cache = _cache("c", "p_a", "a1", "reference_only")
    else:
        cache = _named(_cache("c", "p_a", "a1", "new"))
        cache["config"]["reference_only"] = True
    stage = _cache("stage", "p_a", "a1", "new")
    put = lambda ref: {"kind": "cache_put", "cache_ref": ref}  # noqa: E731
    stop, msg = {"kind": "stop"}, {"kind": "message", "text": "m"}

    def legs(*items):
        return {"version": "1", "body": {"kind": "sequence", "steps": [{"kind": "branch", "legs": list(items)}]}}

    call = lambda key: {"kind": "process_call", "process_ref": "$ref:" + key, "wait": True, "abort_on_error": True}  # noqa: E731
    child = legs({"steps": [{"kind": "cache_get", "cache_ref": "$ref:stage"}], "terminal": put("$ref:c")},
                 {"steps": [msg], "terminal": stop})
    first = "middle" if depth == "grandchild" else "child"
    parent = legs({"steps": [{"kind": "connector_call", "operation_ref": "$ref:op_get1"}], "terminal": put("$ref:stage")},
                  {"steps": [], "terminal": call(first)})
    units = [("parent", parent), ("child", child)]
    if depth == "grandchild":
        units.append(("middle", legs({"steps": [], "terminal": call("child")}, {"steps": [msg], "terminal": stop})))
    request = _b186_units([_CONN, op, p_a, stage, cache], units)
    rows = [{"component_id": _B186_P_STORED, "name": "p_a", "type": "profile.json", "folder_name": "f"}]
    for stored, expected in ((_B186_P_OTHER, [_MISMATCH]), (_B186_P_STORED, [])):
        patches, _writes = _b186_account(lambda stored=stored: _b186_stored_xml(stored), rows)
        assert _b186_plan_codes(request, patches) == expected, (binding, depth, stored)


def test_a_stored_profile_of_the_same_id_and_another_type_is_another_profile():
    """ARCH-186-e1-07: identity is the component AND its profile type, as the profile identity rule reads it."""
    got = _b186_route("reference_only", True, _b186_stored_xml(_B186_P_STORED, "profile.xml"))
    assert got["plan"] == [(_MISMATCH, _B186_AT_THE_WRITE)] and got["apply"] == ("refused", _MISMATCH), got


def test_typed_apply_judges_the_stored_profile_it_reads_not_the_one_compile_read():
    """ARCH-186-e1-07: typed apply revalidation. Compile admits profile-P documents written into a reference-only
    cache the account stores with profile P; the stored cache then changes to another profile. Typed apply reads
    it again in its pre-write pass and refuses before any write; with the stored profile unchanged it writes."""
    import copy
    from unittest import mock

    from boomi_mcp.authoring.workflow import compile_authoring_request_v1
    from boomi_mcp.categories import integration_builder

    op = _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a")
    op["depends_on"], op["config"]["response_profile_id"] = ["conn", "p_a"], "$ref:p_a"
    p_a = _profile("p_a", "a1")
    p_a["component_id"] = _B186_P_STORED
    ir = {"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "connector_call", "operation_ref": "$ref:op_get1"},
        {"kind": "branch", "legs": [{"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:c"}},
                                    {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}}]}]}}
    request = _route_request([_CONN, op, p_a, _cache("c", "p_a", "a1", "reference_only")], ir)
    rows = [{"component_id": _B186_P_STORED, "name": "p_a", "type": "profile.json", "folder_name": "f"}]
    for later, expected in ((_B186_P_OTHER, "refused"), (_B186_P_STORED, "wrote")):
        stored = {"profile": _B186_P_STORED}
        patches, writes = _b186_account(lambda: _b186_stored_xml(stored["profile"]), rows)
        client = mock.MagicMock()
        first, second, third = patches()
        with first, second, third:
            compiled = compile_authoring_request_v1(request, boomi_client=client, profile="qa",
                                                    account_id=integration_builder._client_account_id(client))[0]
        payload = request.model_dump(mode="json")
        payload["expected_capability_revision"] = compiled.revision_binding.capability_revision
        payload["expected_compile_hash"] = compiled.revision_binding.compile_hash
        stored["profile"] = later
        del writes[:]
        first, second, third = patches()
        with first, second, third:
            try:
                result = integration_builder._apply_plan(client, "qa", copy.deepcopy(
                    {"dry_run": False, "authoring_request": payload}))
            except Exception:  # noqa: BLE001 - past the pre-write pass the offline harness cannot create a process
                result = {"_success": False, "error_code": None}
        verdict = "wrote" if writes else "refused"
        assert verdict == expected, (later, result, writes)
        if expected == "refused":
            assert _MISMATCH in json.dumps(result), result


def _b186_passthrough_route(depth, stored_xml):
    """``{plan, compile, apply}`` for PARENT's GET documents (profile P, p_a reused by id), staged in `stage` and
    retrieved on the call leg (an attested prefix), handed to a Data Passthrough child — directly, or through a
    passthrough middle — that writes them into the reference-only cache `c`, against an offline account storing
    ``stored_xml`` for `c`; and the flattened twin's plan codes."""
    import copy
    from unittest import mock

    from boomi_mcp.authoring.workflow import _normalize_intent, compile_authoring_request_v1
    from boomi_mcp.categories import integration_builder

    op = _get("op_get1", "1bdb1503-2807-4771-b1b7-8689be8f8e0a")
    op["depends_on"], op["config"]["response_profile_id"] = ["conn", "p_a"], "$ref:p_a"
    p_a = _profile("p_a", "a1")
    p_a["component_id"] = _B186_P_STORED
    cache = _cache("c", "p_a", "a1", "reference_only")
    stage = _cache("stage", "p_a", "a1", "new")
    staging = {"steps": [{"kind": "connector_call", "operation_ref": "$ref:op_get1"}],
               "terminal": {"kind": "cache_put", "cache_ref": "$ref:stage"}}
    retrieve = {"kind": "cache_get", "cache_ref": "$ref:stage"}
    entry, stop, msg = {"kind": "passthrough", "label": "Receive"}, {"kind": "stop"}, {"kind": "message", "text": "m"}
    call = lambda key: {"kind": "process_call", "process_ref": "$ref:" + key, "wait": True, "abort_on_error": True}  # noqa: E731
    writes_c = [{"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:c"}}, {"steps": [msg], "terminal": stop}]
    first = "middle" if depth == "grandchild" else "child"
    parent = {"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "branch", "legs": [staging, {"steps": [retrieve], "terminal": call(first)}]}]}}
    units = [("parent", parent), ("child", {"version": "1", "body": {"kind": "sequence", "steps": [
        entry, {"kind": "branch", "legs": copy.deepcopy(writes_c)}]}})]
    if depth == "grandchild":
        units.append(("middle", {"version": "1", "body": {"kind": "sequence", "steps": [entry, call("child")]}}))
    twin = {"version": "1", "body": {"kind": "sequence", "steps": [{"kind": "branch", "legs": [staging] + [
        dict(leg, steps=[retrieve] + leg["steps"]) for leg in copy.deepcopy(writes_c)]}]}}
    components = [_CONN, op, p_a, stage, cache]
    rows = [{"component_id": _B186_P_STORED, "name": "p_a", "type": "profile.json", "folder_name": "f"}]
    out = {}
    for label, request in (("composed", _b186_units(components, units)), ("twin", _b186_units(components, [("parent", twin)]))):
        patches, writes = _b186_account(lambda: stored_xml, rows)
        first_patch, second_patch, third_patch = patches()
        with first_patch, second_patch, third_patch:
            served = plan_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa", account_id="qa_account")[0]
        out[label + "_plan"] = sorted({(code, error.path) for error in served.errors for code in error.cause_codes})
        if label == "twin":
            continue
        first_patch, second_patch, third_patch = patches()
        with first_patch, second_patch, third_patch:
            try:
                compile_authoring_request_v1(request, boomi_client=mock.MagicMock(), profile="qa", account_id="qa_account")
                out["compile"] = "compiled"
            except Exception as exc:  # noqa: BLE001 - the typed compile refuses by raising its blocked envelope
                out["compile"] = sorted({(code, d.path) for d in getattr(exc, "diagnostics", ())
                                         for code in (d.code, *getattr(d, "cause_codes", ()))})
        del writes[:]
        first_patch, second_patch, third_patch = patches()
        with first_patch, second_patch, third_patch:
            try:
                result = integration_builder._apply_plan(mock.MagicMock(), "qa", {
                    "dry_run": False, "conflict_policy": "reuse",
                    "integration_spec": _normalize_intent(request).integration_spec.model_dump(mode="json")})
            except Exception:  # noqa: BLE001 - past the pre-write pass the offline harness cannot create a process
                result = {"_success": False, "error_code": None}
        out["apply"] = ("refused", result.get("error_code")) if not writes else ("wrote",)
    return out


@pytest.mark.parametrize("depth", ["child", "grandchild"])
def test_a_passthrough_child_writing_its_callers_documents_into_a_stored_cache_is_judged_at_the_call(depth):
    """ARCH-186-e1-07 (architect evaluation 2): the stored-profile passthrough route. PARENT's GET documents of profile
    P reach a Data Passthrough child — directly, or through a passthrough middle — that writes them into the
    reference-only cache `c`. Stored profile P: plan, compile and raw apply admit, as the flattened twin does. Another
    stored profile, or one nothing could read (UNKNOWN): plan and compile refuse PROFILE_MISMATCH at PARENT's call,
    the twin refuses at its write, and raw apply refuses before any write. The UNKNOWN cell's call also draws the
    #184 placement refusal, its actual extra refusal recorded here: a call behind a prefix is admitted only into a
    child that states everything it consumes, and a write into a cache of unknown profile states no profile —
    a capability rule the twin, having no call, cannot share."""
    placement = "PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED"
    call_at = "/body/steps/0/legs/1/terminal/process_ref"
    twin_at = "/body/steps/0/legs/1/terminal/cache_ref"
    for label, xml, extra in (("matching", _b186_stored_xml(_B186_P_STORED), None),
                              ("another", _b186_stored_xml(_B186_P_OTHER), []),
                              ("unknown", _b186_stored_xml(None, None), [(placement, call_at[:-len("/process_ref")])])):
        got = _b186_passthrough_route(depth, xml)
        if extra is None:
            assert got["composed_plan"] == [] == got["twin_plan"], (label, got)
            assert got["compile"] == "compiled" and got["apply"] == ("wrote",), (label, got)
        else:
            assert got["composed_plan"] == sorted(extra + [(_MISMATCH, call_at)]), (label, got)
            assert got["twin_plan"] == [(_MISMATCH, twin_at)], (label, got)
            assert any(code == _MISMATCH for code, _path in got["compile"]), (label, got)
            assert got["apply"][0] == "refused" and got["apply"][1] in (_MISMATCH, placement), (label, got)


# ---------------------------------------------------------------------------
# #159 S3 (lane S3b): the stored profile links of maps and REST operations the request does not write.
# ---------------------------------------------------------------------------
#
# Fixtures: `replay_identity/cap159-s3-bound-profiles/` (proven operable: executed green, its
# PROVENANCE.md) for the profiled map and operations, served VERBATIM; the cap155 GET/PATCH
# operations (`connector_replay/captures/cap155-e3b-patch-canonical/`), which store NO profile, are
# the negative controls. Helpers come from `test_component_safe_edit`'s "#159 S3" section.


class _S3bReads:
    """The REAL phase budget (``workflow.BudgetedComponentReads``) over the canonical fake account,
    whose transport records every platform GET (``fetched``)."""

    def __init__(self, store):
        import test_component_safe_edit as cap
        from boomi_mcp.authoring.workflow import BudgetedComponentReads

        self.account = cap.CanonicalAccount(store)
        self.budget = BudgetedComponentReads(self.account)

    @property
    def fetched(self):
        return list(self.account.component.reads)

    def fetch(self, component_id, *, refetch=False):
        return self.budget.fetch(component_id, refetch=refetch)


def _s3b_specs(rows):
    from boomi_mcp.models.integration_models import IntegrationComponentSpec

    return [IntegrationComponentSpec.model_validate(row) for row in rows]


def _s3b_captured():
    import test_component_safe_edit as cap

    rows = cap.captured_bound_profiles_patch()["authoring_request"]["intent"]["components"]
    return cap, rows, cap.captured_bound_profiles_store()


def _s3b_read(rows, store):
    from boomi_mcp.authoring.stored_profile_bindings import (
        stored_profile_bindings_for_unwritten_components,
    )

    reads = _S3bReads(store)
    readings = stored_profile_bindings_for_unwritten_components(object(), _s3b_specs(rows), reads=reads)
    return {reading.component_key: reading for reading in readings}, reads


def _s3b_sides(reading):
    return tuple((side.state, side.profile_component_id, side.profile_component_type)
                 for side in (reading.input, reading.output))


def test_stored_profile_bindings_read_the_captured_map_and_operations_once_each():
    cap, rows, store = _s3b_captured()
    readings, reads = _s3b_read(rows, store)
    get_out, patch_in = cap.CAPTURED_GET_RESPONSE_PROFILE, cap.CAPTURED_PATCH_REQUEST_PROFILE
    assert set(readings) == {"MAP", "ROP", "OP"}
    assert _s3b_sides(readings["MAP"]) == (("known", get_out, "profile.json"), ("known", patch_in, "profile.json"))
    assert _s3b_sides(readings["ROP"]) == (("absent", None, None), ("known", get_out, "profile.json"))
    assert _s3b_sides(readings["OP"]) == (("known", patch_in, "profile.json"), ("absent", None, None))
    # Deduplicated by resolved id: a profile two components link is read once — and the
    # bound connections and profiles themselves are never read by this reader.
    assert sorted(reads.fetched) == sorted({cap.CAPTURED_MAP, cap.CAPTURED_GET_OP, cap.CAPTURED_PATCH_OP,
                                            get_out, patch_in})


def test_stored_profile_bindings_of_the_unprofiled_cap155_operations_are_absent_not_unknown():
    """NEGATIVE control: the cap155 operations store no profile attribute at all."""
    import test_component_safe_edit as cap

    rows = cap.canonical_patch()["authoring_request"]["intent"]["components"]
    readings, _reads = _s3b_read(rows, cap.canonical_account_store())
    assert set(readings) == {"ROP", "OP"}
    for key in ("ROP", "OP"):
        assert _s3b_sides(readings[key]) == (("absent", None, None), ("absent", None, None)), key


@pytest.mark.parametrize("fault", [
    "profile_unreadable", "profile_envelope_names_another_id", "profile_is_not_a_profile",
    "malformed_stored_id", "map_unreadable", "map_declares_an_entity",
    # #159 ARCH-r1 #3: the expected id and type on a root that is no ComponentGet envelope.
    "profile_root_is_not_a_component",
])
def test_a_stored_profile_link_that_cannot_be_verified_is_unknown(fault):
    cap, rows, store = _s3b_captured()
    patch_in = cap.CAPTURED_PATCH_REQUEST_PROFILE
    if fault == "profile_root_is_not_a_component":
        import re as _re3

        renamed = _re3.sub(r"<bns:Component\b", "<NotAComponent", store[patch_in], count=1)
        store[patch_in] = renamed.replace("</bns:Component>", "</NotAComponent>")
        assert f'componentId="{patch_in}"' in store[patch_in] and 'type="profile.json"' in store[patch_in]
    if fault == "profile_unreadable":
        del store[patch_in]
    elif fault == "profile_envelope_names_another_id":
        store[patch_in] = store[cap.CAPTURED_GET_RESPONSE_PROFILE]
    elif fault == "profile_is_not_a_profile":
        store[patch_in] = store[cap.CAPTURED_GET_OP]
    elif fault == "malformed_stored_id":
        store[cap.CAPTURED_MAP] = store[cap.CAPTURED_MAP].replace(
            f'toProfile="{patch_in}"', 'toProfile="PROFILE-REQUEST"')
    elif fault == "map_unreadable":
        del store[cap.CAPTURED_MAP]
    elif fault == "map_declares_an_entity":
        store[cap.CAPTURED_MAP] = store[cap.CAPTURED_MAP].replace(
            "?>", '?><!DOCTYPE x [<!ENTITY e "e">]>', 1)
    readings, _reads = _s3b_read(rows, store)
    assert readings["MAP"].output.state == "unknown", (fault, readings["MAP"])
    if fault.startswith("profile_"):
        # The same profile id serves the PATCH operation's request side, read once.
        assert readings["OP"].input.state == "unknown", (fault, readings["OP"])


def test_a_route_with_no_account_reads_no_stored_profile_links():
    from boomi_mcp.authoring.stored_profile_bindings import (
        stored_profile_bindings_for_unwritten_components,
    )

    _cap, rows, _store = _s3b_captured()
    assert stored_profile_bindings_for_unwritten_components(None, _s3b_specs(rows)) is None


def _s3b_symbols(rows, readings):
    from boomi_mcp.authoring.connector_resolution_snapshot import TrustedConnectorResolutionSnapshotV1
    from boomi_mcp.recipes.materialization import build_symbol_table

    snapshot = TrustedConnectorResolutionSnapshotV1(
        profile_bindings=tuple(readings), profile_bindings_read=readings is not None) \
        if readings is not None else TrustedConnectorResolutionSnapshotV1()
    table = build_symbol_table(_s3b_specs(rows), connector_resolution_snapshot=snapshot)
    return {symbol.ref: symbol for symbol in table.symbols}, table


def test_stored_profile_links_project_to_the_identity_of_the_bound_plan_profile():
    """The stored link and the plan's bound profile row are ONE profile to the compiler; a profile the
    request CREATES never is; and a route that read nothing states exactly what it stated before."""
    from boomi_mcp.compiler.process_ir.connector_resolution import _profile_identity

    cap, rows, store = _s3b_captured()
    readings, _reads = _s3b_read(rows, store)
    symbols, table = _s3b_symbols(rows, tuple(readings.values()))
    index = table.build_index()
    pread, preq = _profile_identity(index, "$ref:PREAD"), _profile_identity(index, "$ref:PREQ")
    assert pread == (cap.CAPTURED_GET_RESPONSE_PROFILE, "profile.json")
    assert preq == (cap.CAPTURED_PATCH_REQUEST_PROFILE, "profile.json")
    assert _profile_identity(index, symbols["$ref:MAP"].input_profile_ref) == pread
    assert _profile_identity(index, symbols["$ref:MAP"].output_profile_ref) == preq
    assert _profile_identity(index, symbols["$ref:ROP"].output_profile_ref) == pread
    assert _profile_identity(index, symbols["$ref:OP"].input_profile_ref) == preq
    assert (symbols["$ref:ROP"].input_profile_ref, symbols["$ref:OP"].output_profile_ref) == (None, None)
    assert all(symbols[ref].profiles_unknown is None for ref in ("$ref:MAP", "$ref:ROP", "$ref:OP"))

    # A profile the request CREATES is not the stored one, even under the same key.
    created = [dict(row, component_id=None, config={"component_name": row["key"]})
               if row["key"] == "PREQ" else row for row in rows]
    created_symbols, created_table = _s3b_symbols(created, tuple(readings.values()))
    created_index = created_table.build_index()
    assert _profile_identity(created_index, "$ref:PREQ") != _profile_identity(
        created_index, created_symbols["$ref:MAP"].output_profile_ref)

    # Not read (no account, or no snapshot): unchanged — an unwritten map or operation states no profile.
    from boomi_mcp.recipes.materialization import build_symbol_table

    for plain_snapshot in (None,):
        plain = {symbol.ref: symbol for symbol in build_symbol_table(
            _s3b_specs(rows), connector_resolution_snapshot=plain_snapshot).symbols}
        for ref in ("$ref:MAP", "$ref:ROP", "$ref:OP"):
            assert (plain[ref].input_profile_ref, plain[ref].output_profile_ref,
                    plain[ref].profiles_unknown) == (None, None, None), ref
    unread, _table = _s3b_symbols(rows, None)
    for ref in ("$ref:MAP", "$ref:ROP", "$ref:OP"):
        assert (unread[ref].input_profile_ref, unread[ref].output_profile_ref,
                unread[ref].profiles_unknown) == (None, None, None), ref


def test_an_unknown_stored_profile_link_marks_the_symbols_profiles_unknown():
    """Only an unknown INPUT side marks ``profiles_unknown`` — it is read as what the component
    accepts (CDX-159-S3-r1-02). An unknown OUTPUT side states no profile and fails closed without
    it (the map's absent target: ``test_component_safe_edit``'s ``unreadable_profile`` control)."""
    cap, rows, store = _s3b_captured()
    del store[cap.CAPTURED_PATCH_REQUEST_PROFILE]
    readings, _reads = _s3b_read(rows, store)
    symbols, _table = _s3b_symbols(rows, tuple(readings.values()))
    # The map's TARGET (output) is unknown: no profile, and its input still verified.
    assert symbols["$ref:MAP"].output_profile_ref is None and symbols["$ref:MAP"].input_profile_ref
    assert symbols["$ref:MAP"].profiles_unknown is None
    assert symbols["$ref:OP"].input_profile_ref is None and symbols["$ref:OP"].profiles_unknown is True
    # The GET operation's links all verified: untouched.
    assert symbols["$ref:ROP"].profiles_unknown is None and symbols["$ref:ROP"].output_profile_ref


def test_an_unknown_response_profile_does_not_make_a_call_s_input_unknown():
    """CDX-159-S3-r1-02: the GET operation declares NO request profile; its response profile cannot
    be read. Its input stays absent — not unknown — so a call fed by a document cache is not refused
    for a response it never consumes; the map that reads that response still sees an unknown source.
    An unknown output side is otherwise read like an absent one (not fail-closed): #201."""
    cap, rows, store = _s3b_captured()
    del store[cap.CAPTURED_GET_RESPONSE_PROFILE]
    readings, _reads = _s3b_read(rows, store)
    assert _s3b_sides(readings["ROP"]) == (("absent", None, None), ("unknown", None, None))
    symbols, _table = _s3b_symbols(rows, tuple(readings.values()))
    assert (symbols["$ref:ROP"].input_profile_ref, symbols["$ref:ROP"].output_profile_ref,
            symbols["$ref:ROP"].profiles_unknown) == (None, None, None)
    assert symbols["$ref:MAP"].input_profile_ref is None and symbols["$ref:MAP"].profiles_unknown is True


@pytest.mark.parametrize("bound", ["map", "operation"])
def test_a_bound_component_whose_stored_envelope_names_another_id_is_unknown(bound):
    """CDX-159-S3-r1-01: the bytes the account answered must be the BOUND component's own. A map or
    REST operation whose envelope names another id (same type) proves no link: every side unknown."""
    cap, rows, store = _s3b_captured()
    if bound == "map":
        stored = store[cap.CAPTURED_MAP]
        assert f'componentId="{cap.CAPTURED_MAP}"' in stored
        store[cap.CAPTURED_MAP] = stored.replace(
            f'componentId="{cap.CAPTURED_MAP}"', f'componentId="{cap.CAPTURED_GET_OP}"', 1)
        key = "MAP"
    else:
        # The PATCH operation's id answers with the GET operation's bytes: same type, other id.
        store[cap.CAPTURED_PATCH_OP] = store[cap.CAPTURED_GET_OP]
        key = "OP"
    readings, _reads = _s3b_read(rows, store)
    assert (readings[key].input.state, readings[key].output.state) == ("unknown", "unknown"), readings[key]


def test_a_mismatched_rest_operation_known_only_by_its_bytes_is_still_unknown():
    """CDX-159-S3-r2-01: the reused PATCH operation omits ``connector_type``, so only its stored
    bytes say it is REST; those bytes name another id. It must still be recorded UNKNOWN (fail
    closed), never dropped — a dropped reading leaves its input undeclared and unchecked."""
    cap, rows, store = _s3b_captured()
    rows = [dict(row, config={k: v for k, v in row["config"].items() if k != "connector_type"})
            if row["key"] == "OP" else row for row in rows]
    assert "connector_type" not in next(row for row in rows if row["key"] == "OP")["config"]
    store[cap.CAPTURED_PATCH_OP] = store[cap.CAPTURED_GET_OP]
    readings, _reads = _s3b_read(rows, store)
    assert "OP" in readings, readings
    assert (readings["OP"].input.state, readings["OP"].output.state) == ("unknown", "unknown")


def test_an_unjudged_name_binding_leaves_a_created_map_or_rest_operation_its_own_facts():
    """Pins a deliberate DIFFERENCE from caches (ARCH-186-e1-02): on a route that holds an account
    whose component plan could not bind the request's names, a map or REST operation the request
    CREATES keeps the profiles its own configuration declares, so the degraded plan/compile keeps
    compiling the create control (measured: marking them unknown refused it at the map). Typed apply
    refuses an unjudged binding before any write. Nothing is read for them."""
    from boomi_mcp.authoring.stored_profile_bindings import (
        stored_profile_bindings_for_unwritten_components,
    )

    created = [
        {"key": "MAP", "type": "transform.map", "name": "MAP", "action": "create", "config": {
            "source_profile_id": "$ref:PREAD", "target_profile_id": "$ref:PREQ"}},
        {"key": "OP", "type": "connector-action", "name": "OP", "action": "create", "config": {
            "connector_type": "rest", "method": "PATCH", "request_profile_id": "$ref:PREQ"}},
        {"key": "PREAD", "type": "profile.json", "name": "PREAD", "action": "create", "config": {}},
        {"key": "PREQ", "type": "profile.json", "name": "PREQ", "action": "create", "config": {}},
    ]
    # Unjudged (no component plan: no existing_ids) and judged (every name bound to nothing).
    for existing_ids in (None, {row["key"]: None for row in created}):
        reads = _S3bReads({})
        readings = stored_profile_bindings_for_unwritten_components(
            object(), _s3b_specs(created), existing_ids=existing_ids, reads=reads)
        assert readings == () and reads.fetched == [], existing_ids
        symbols, _table = _s3b_symbols(created, readings)
        assert (symbols["$ref:MAP"].input_profile_ref, symbols["$ref:MAP"].output_profile_ref,
                symbols["$ref:MAP"].profiles_unknown) == ("$ref:PREAD", "$ref:PREQ", None)
        assert (symbols["$ref:OP"].input_profile_ref, symbols["$ref:OP"].profiles_unknown) == ("$ref:PREQ", None)


def _s3b_without_subtype(stored_xml):
    import re as _re3

    text, count = _re3.subn(r'\s+subType="[^"]*"', "", stored_xml, count=1)
    assert count == 1
    return text


@pytest.mark.parametrize("declared", ["rest", "undeclared"])
def test_a_stored_operation_stating_no_subtype_is_unknown_not_dropped(declared):
    """#159 ARCH-r1 #3: the stored PATCH operation's envelope states no ``subType``, so its bytes
    settle no family. Before the fix it fell into "another family" and was DROPPED — its input then
    undeclared, so a call fed by a cache skipped the input-profile check. It is in scope unless the
    request declares another family: recorded UNKNOWN on both sides."""
    cap, rows, store = _s3b_captured()
    store[cap.CAPTURED_PATCH_OP] = _s3b_without_subtype(store[cap.CAPTURED_PATCH_OP])
    if declared == "undeclared":
        rows = [dict(row, config={k: v for k, v in row["config"].items() if k != "connector_type"})
                if row["key"] == "OP" else row for row in rows]
    readings, _reads = _s3b_read(rows, store)
    assert "OP" in readings, readings
    assert (readings["OP"].input.state, readings["OP"].output.state) == ("unknown", "unknown")
    symbols, _table = _s3b_symbols(rows, tuple(readings.values()))
    assert symbols["$ref:OP"].input_profile_ref is None and symbols["$ref:OP"].profiles_unknown is True


@pytest.mark.parametrize("variant", ["unmodelled_subtype", "declared_another_family"])
def test_a_stored_operation_of_a_settled_or_declared_other_family_stays_unrecorded(variant):
    """Control for the rule above: an envelope whose ``subType`` names a family this repository does
    not model IS settled (another family, out of scope), and a request declaring another family keeps
    an unsettled operation out of scope — neither is recorded, exactly as before."""
    cap, rows, store = _s3b_captured()
    op = store[cap.CAPTURED_PATCH_OP]
    if variant == "unmodelled_subtype":
        store[cap.CAPTURED_PATCH_OP] = op.replace('subType="officialboomi-X3979C-rest-prod"', 'subType="sftp"', 1)
        assert 'subType="sftp"' in store[cap.CAPTURED_PATCH_OP]
        rows = [dict(row, config={k: v for k, v in row["config"].items() if k != "connector_type"})
                if row["key"] == "OP" else row for row in rows]
    else:
        store[cap.CAPTURED_PATCH_OP] = _s3b_without_subtype(op)
        rows = [dict(row, config=dict(row["config"], connector_type="database"))
                if row["key"] == "OP" else row for row in rows]
    readings, _reads = _s3b_read(rows, store)
    assert "OP" not in readings, readings
