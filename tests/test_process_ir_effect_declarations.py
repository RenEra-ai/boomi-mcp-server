"""Issue #154 (M12.16) items 7-8 — the effect-declaration trust boundary.

The property under test throughout: a caller declaration supplies IDENTITY and
never CONTENT. Every acceptance case here shows the server deriving the effect
itself; every adversarial case shows a declaration that cannot establish state.
"""

from __future__ import annotations

import sys
from pathlib import Path

import pytest

_HERE = Path(__file__).resolve().parent
if str(_HERE) not in sys.path:
    sys.path.insert(0, str(_HERE))
_SRC = str(_HERE.parent / "src")
if _SRC not in sys.path:
    sys.path.insert(0, _SRC)

from boomi_mcp.authoring.process_ir_effects import (  # noqa: E402
    derive_map_effect,
    derive_subprocess_effect,
    resolve_process_ir_effect_declarations,
)
from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1, SymbolTableV1  # noqa: E402
from boomi_mcp.models.authoring_workflow import (  # noqa: E402
    ProcessIREffectDeclarationsV1,
    ProcessIRExternalWriterDeclarationV1,
    ProcessIRMapEffectDeclarationV1,
    ProcessIRScriptEffectDeclarationV1,
    ProcessIRStateEffectDeclarationV1,
    ProcessIRStateReferenceV1,
)
from boomi_mcp.models.integration_models import IntegrationComponentSpec  # noqa: E402
from boomi_mcp.models.process_ir import parse_process_ir_v1  # noqa: E402
from boomi_mcp.authoring.vetted_scripts import (  # noqa: E402
    VettedScriptContractV1,
    script_digest,
    vetted_script_registry_for_tests,
)

_SCRIPT = "def out = 1\n"


import pathlib as _pathlib


def io_read(path):
    """Read a repo-relative fixture as text."""
    import io as _io
    import os as _os

    root = _os.path.dirname(_os.path.dirname(_os.path.abspath(__file__)))
    return _io.open(_os.path.join(root, path), encoding="utf-8").read()


def _symbols():
    return SymbolTableV1(symbols=(
        ComponentSymbolV1(ref="$ref:MAP", component_id="m-1", component_type="transform.map"),
        ComponentSymbolV1(ref="$ref:CACHE", component_id="c-1", component_type="documentcache"),
        ComponentSymbolV1(ref="$ref:CHILD", component_id="p-1", component_type="process"),
        ComponentSymbolV1(ref="$ref:CONN", component_id="cn-1",
                          component_type="connector-settings", connector_type="rest"),
        ComponentSymbolV1(ref="$ref:GETOP", component_id="op-1",
                          component_type="connector-action", connector_type="rest",
                          action_type="GET", connection_ref="$ref:CONN"),
    ))


#: A map config the BUILDER accepts. Effect derivation asks the builder whether
#: it would build this config at all, so a fixture the builder refuses is opaque
#: for a reason that has nothing to do with the effect under test — which is
#: exactly how a test starts passing for the wrong reason.
#: A profile component the plan can INDEX. `validate_transform_map` resolves a
#: `$ref` profile through the generated-profile builder, so a stub with a bare
#: field list is not indexable and every map referencing it is refused for a
#: reason that has nothing to do with effects.
def _profile_component(key):
    return IntegrationComponentSpec(
        key=key, type="profile.json", action="create", name=key,
        config={
            "component_type": "profile.json",
            "profile_type": "json.generated",
            "component_name": key,
            "root": {"name": "root", "kind": "object", "children": [
                {"name": "a", "kind": "simple", "data_type": "character"}]},
        },
    )


def _plan_context():
    """``(depends_on, components_by_key)`` — the plan inputs the gate needs.

    Derivation asks `validate_transform_map`, which is what the PLAN asks, and
    that needs the referenced profile components to resolve a field index. A
    fixture without them is refused with a profile-index error, so a test built
    on one proves nothing about effects.
    """
    profiles = {key: _profile_component(key) for key in ("SP", "TP")}
    return ["SP", "TP"], profiles


def _derive(config, **kwargs):
    """`derive_map_effect` with the plan context supplied.

    Derivation asks the plan's own authority, which needs the referenced profile
    components; a bare call is refused for a profile-index reason and would make
    every assertion below pass for the wrong reason.
    """
    depends_on, components_by_key = _plan_context()
    kwargs.setdefault("depends_on", depends_on)
    kwargs.setdefault("components_by_key", components_by_key)
    return derive_map_effect(config, **kwargs)


def _valid_map_config(map_type="direct", **overrides):
    config = {
        "component_name": "M12.16 map",
        "map_type": map_type,
        "source_profile_id": "$ref:SP",
        "source_profile_type": "profile.json",
        "target_profile_id": "$ref:TP",
        "target_profile_type": "profile.json",
    }
    if map_type in ("direct",):
        config["field_mappings"] = [{"source_path": "root/a", "target_path": "root/a"}]
    config.update(overrides)
    return config


#: A function mapping the builder accepts and whose effect is empty. The
#: earlier fixtures used `function_mappings=[]`, which the builder refuses
#: outright ("must be a non-empty list") — so with derivation now gated on
#: builder acceptance those fixtures tested nothing.
def _accepted(function_type, **over):
    """A function mapping the BUILDER accepts for `function_type`.

    Each family has its own arity and parameter rules, and derivation is gated on
    builder acceptance — so a fixture refused for an unrelated shape reason tests
    nothing at all.
    """
    shapes = {
        "dynamic_process_property_set": {"inputs": ["root/a"], "parameters": {"property_name": "OUT"}},
        "dynamic_process_property_get": {"target_path": "root/a", "parameters": {"property_name": "P"}},
        "document_property_set": {"inputs": ["root/a"], "parameters": {"document_property_name": "D"}},
        "document_property_get": {"target_path": "root/a", "parameters": {"document_property_name": "D"}},
        "defined_process_property_get": {
            "target_path": "root/a",
            "parameters": {"process_property_component_id": "$ref:X",
                           "process_property_component_name": "P",
                           "process_property_key": "K"}},
        "defined_process_property_set": {
            "inputs": ["root/a"],
            "parameters": {"process_property_component_id": "$ref:X",
                           "process_property_component_name": "P",
                           "process_property_key": "K"}},
        "sequential_value": {"target_path": "root/a", "parameters": {"key_name": "K"}},
        "uppercase": {"inputs": ["root/a"], "target_path": "root/a", "parameters": {}},
    }
    mapping = {"function_type": function_type}
    mapping.update(shapes.get(function_type, {"inputs": ["root/a"], "target_path": "root/a", "parameters": {}}))
    for key, value in over.items():
        if key == "parameters":
            mapping["parameters"] = {**mapping.get("parameters", {}), **value}
        else:
            mapping[key] = value
    return mapping


def _noop_mapping():
    return _accepted("dynamic_process_property_get",
                     parameters={"property_name": "IGNORED", "default_value": "d"})


def _fn(function_type, parameters=None, **extra):
    """One function mapping the builder accepts for `function_type`."""
    mapping = {"function_type": function_type, "parameters": dict(parameters or {})}
    mapping.update(extra)
    return mapping


def _map_component(function_mappings, **over):
    """The map spec, declaring the profiles the plan must resolve."""
    kwargs = dict(
        key="MAP", type="transform.map", depends_on=["SP", "TP"],
        config=_valid_map_config("function", function_mappings=function_mappings),
    )
    kwargs.update(over)
    return IntegrationComponentSpec(**kwargs)


def _components(*specs):
    """A spec list the resolver can resolve — the map plus its profiles.

    The resolver builds its `components_by_key` from this list, and the plan
    authority needs the referenced profiles to resolve a field index. Omitting
    them makes every map inert for a profile reason.
    """
    return [*specs, *_plan_context()[1].values()]


def _effect(reads=(), writes=(), replay_safe=False):
    return ProcessIRStateEffectDeclarationV1(
        reads=tuple(ProcessIRStateReferenceV1(scope=s, name=n) for s, n in reads),
        writes=tuple(ProcessIRStateReferenceV1(scope=s, name=n) for s, n in writes),
        replay_safe=replay_safe,
    )


def _root_with_map():
    return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "return_documents"},
    ]}})


def _root_with_script():
    return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "data_process", "steps": [
            {"operation": "custom_scripting", "language": "groovy2", "script": _SCRIPT}]},
        {"kind": "return_documents"},
    ]}})


def _root_with_external_cache_read():
    return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "cache_get", "cache_ref": "$ref:CACHE", "external_writer": True},
        {"kind": "return_documents"},
    ]}})


# ---------------------------------------------------------------------------
# omitted declarations are the pre-#154 path exactly
# ---------------------------------------------------------------------------


def test_omitted_declarations_yield_no_capabilities_at_all():
    roots = [("p", _root_with_map())]
    resolution = resolve_process_ir_effect_declarations(roots, None, _symbols(), [])
    assert resolution.ok
    assert resolution.capabilities_by_root == {"p": None}


def test_an_empty_envelope_normalises_to_omitted_on_the_request():
    from boomi_mcp.models.authoring_workflow import AuthoringRequestV1
    assert ProcessIREffectDeclarationsV1().is_empty()
    # and the request-level validator turns that into None, so no key can enter
    # the normalised payload and rotate an existing plan hash.
    assert "effect_declarations" in AuthoringRequestV1.model_fields


# ---------------------------------------------------------------------------
# map: content comes from inspecting the component, never from the declaration
# ---------------------------------------------------------------------------


def test_map_effect_is_derived_from_the_function_registry():
    derived = _derive(_valid_map_config("function", function_mappings=[
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"}),
        _accepted("uppercase"),
    ]))
    assert derived == ((), (("dpp", "OUT"),), True)


def test_a_map_with_one_unannotated_function_is_wholly_opaque():
    """Partial knowledge is never promoted to a complete effect."""
    derived = _derive(_valid_map_config("function", function_mappings=[
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"}),
        _accepted("defined_process_property_get", parameters={"process_property_component_id": "$ref:X", "property_name": "P"}),
    ]))
    assert derived is None


def test_an_unknown_function_family_makes_the_map_opaque():
    assert _derive(_valid_map_config(
        "function", function_mappings=[_accepted("not_a_real_family")])) is None


def test_a_sequential_value_map_is_derivable_but_not_replay_safe():
    reads, writes, replay_safe = _derive(_valid_map_config(
        "function",
        function_mappings=[_accepted("sequential_value", parameters={"key_name": "K"})]))
    assert (reads, writes) == ((), ())
    assert replay_safe is False


def test_a_matching_map_declaration_is_accepted_and_bound_to_its_root():
    roots = [("p", _root_with_map())]
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),
    ))
    components = _components(_map_component([
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})]))
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="fail")
    assert resolution.ok, resolution.findings
    capabilities = resolution.capabilities_by_root["p"]
    assert capabilities.map_effect("$ref:MAP").writes == (("dpp", "OUT"),)


def test_a_forged_map_declaration_is_rejected_rather_than_believed():
    """The caller claims a write the component does not make."""
    roots = [("p", _root_with_map())]
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "SOMETHING_ELSE")], replay_safe=True)),
    ))
    components = _components(_map_component([
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})]))
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="fail")
    assert not resolution.ok
    assert resolution.findings[0].reason == "content-mismatch"
    assert resolution.capabilities_by_root["p"] is None


def test_a_map_declaration_naming_an_unmentioned_ref_is_unbound():
    roots = [("p", _root_with_script())]  # no map anywhere
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(map_ref="$ref:MAP", effect=_effect()),))
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), [_map_component([])])
    assert [f.reason for f in resolution.findings] == ["unbound"]


def test_a_map_declaration_naming_a_non_map_component_is_rejected():
    roots = [("p", _root_with_map())]
    symbols = SymbolTableV1(symbols=(
        ComponentSymbolV1(ref="$ref:MAP", component_id="x", component_type="documentcache"),))
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(map_ref="$ref:MAP", effect=_effect()),))
    resolution = resolve_process_ir_effect_declarations(roots, declarations, symbols, [])
    assert [f.reason for f in resolution.findings] == ["unresolved-or-wrong-type"]


# ---------------------------------------------------------------------------
# script: the registry is the only content authority
# ---------------------------------------------------------------------------


def test_a_registry_backed_script_is_accepted():
    registry = vetted_script_registry_for_tests(VettedScriptContractV1(
        "groovy2", _SCRIPT, writes=(("dpp", "OUT"),), replay_safe=True,
        rationale="test fixture"))
    declarations = ProcessIREffectDeclarationsV1(script_effects=(
        ProcessIRScriptEffectDeclarationV1(
            language="groovy2", source_sha256="sha256:" + script_digest(_SCRIPT),
            effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", _root_with_script())], declarations, _symbols(), [], script_registry=registry)
    assert resolution.ok, resolution.findings
    capabilities = resolution.capabilities_by_root["p"]
    assert capabilities.script_effect("groovy2", _SCRIPT).writes == (("dpp", "OUT"),)


def test_an_exact_but_UNREGISTERED_script_is_inert_not_trusted():
    """The adversarial case the acceptance criteria name explicitly.

    The digest matches, so the server knows exactly which script this is — and
    still has no authority for what it does. Nothing is established and nothing
    is rejected.
    """
    declarations = ProcessIREffectDeclarationsV1(script_effects=(
        ProcessIRScriptEffectDeclarationV1(
            language="groovy2", source_sha256="sha256:" + script_digest(_SCRIPT),
            effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", _root_with_script())], declarations, _symbols(), [],
        script_registry=vetted_script_registry_for_tests())
    assert resolution.ok, resolution.findings
    assert resolution.inert == ("/effect_declarations/script_effects/0",)
    assert resolution.capabilities_by_root["p"].script_effects == ()
    assert resolution.capabilities_by_root["p"].script_effect("groovy2", _SCRIPT) is None


def test_a_mismatched_digest_cannot_bind():
    other = "def out = 2\n"
    assert script_digest(other) != script_digest(_SCRIPT)
    declarations = ProcessIREffectDeclarationsV1(script_effects=(
        ProcessIRScriptEffectDeclarationV1(
            language="groovy2", source_sha256="sha256:" + script_digest(other),
            effect=_effect()),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", _root_with_script())], declarations, _symbols(), [])
    assert [f.reason for f in resolution.findings] == ["unbound-or-digest-mismatch"]


def test_the_registry_key_is_recomputed_not_taken_from_the_caller():
    """One byte of source changes the key, so an old declaration cannot bind."""
    registry = vetted_script_registry_for_tests(
        VettedScriptContractV1("groovy2", _SCRIPT, writes=(("dpp", "OUT"),), replay_safe=True))
    mutated = _SCRIPT + " \n"
    assert script_digest(mutated) != script_digest(_SCRIPT)
    from boomi_mcp.authoring.vetted_scripts import lookup_vetted_script
    assert lookup_vetted_script("groovy2", _SCRIPT, registry) is not None
    assert lookup_vetted_script("groovy2", mutated, registry) is None


# ---------------------------------------------------------------------------
# external writer: an assertion that can never establish state
# ---------------------------------------------------------------------------


def test_an_external_writer_contract_carries_no_effect_payload_at_all():
    assert set(ProcessIRExternalWriterDeclarationV1.model_fields) == {"cache_ref"}


def test_the_external_writer_flag_governs_the_EFFECT_not_the_IDENTITY():
    """The four-case truth table, as the design plan states it.

    Identity is "a cache_get in this root names this cache". The authored flag
    decides whether the missing-writer error may downgrade — not whether the
    declaration is about a real thing.

    The first implementation gated IDENTITY on the flag, so an unflagged but
    matching declaration was rejected as unbound. That is a different answer from
    the design's: such a declaration is VALID and simply establishes nothing.
    Turning "this proves nothing" into "your payload is invalid" is the same
    overreach as trusting an unverified claim, pointed the other way — and the
    delta-scoped gate could not see it, because it confirmed the implementation
    against itself rather than against the plan.
    """
    declarations = ProcessIREffectDeclarationsV1(external_writers=(
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:CACHE"),))

    # (1) flag authored + declaration -> the contract binds
    flagged = resolve_process_ir_effect_declarations(
        [("p", _root_with_external_cache_read())], declarations, _symbols(), [])
    assert flagged.ok, flagged.findings
    assert flagged.capabilities_by_root["p"].external_writers[0].cache_ref == "$ref:CACHE"
    assert flagged.inert == ()

    # (2) cache_get present but UNFLAGGED -> valid, and INERT rather than rejected
    unflagged = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "cache_get", "cache_ref": "$ref:CACHE"},
        {"kind": "return_documents"}]}})
    inert = resolve_process_ir_effect_declarations(
        [("p", unflagged)], declarations, _symbols(), [])
    assert inert.ok, inert.findings
    assert inert.inert == ("/effect_declarations/external_writers/0",)
    assert inert.capabilities_by_root["p"].external_writers == ()

    # (3) flag authored, NO declaration -> nothing established
    none_supplied = resolve_process_ir_effect_declarations(
        [("p", _root_with_external_cache_read())], None, _symbols(), [])
    assert none_supplied.capabilities_by_root["p"] is None

    # (4) no cache_get names this cache at all -> genuinely unbound
    no_read = resolve_process_ir_effect_declarations(
        [("p", _root_with_map())], declarations, _symbols(), [])
    assert [f.reason for f in no_read.findings] == ["unbound"]


def test_an_external_writer_never_adds_a_cache_write_to_state():
    declarations = ProcessIREffectDeclarationsV1(external_writers=(
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:CACHE"),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", _root_with_external_cache_read())], declarations, _symbols(), [])
    capabilities = resolution.capabilities_by_root["p"]
    assert capabilities.map_effects == ()
    assert capabilities.script_effects == ()
    assert capabilities.subprocess_summaries == ()
    # it registers ONLY as the assumption flag
    assert capabilities.writes_cache_externally("$ref:CACHE") is True


# ---------------------------------------------------------------------------
# per-root partitioning and the no-forwarding boundary
# ---------------------------------------------------------------------------


def test_capabilities_are_partitioned_per_root():
    """A declaration binds only the roots that actually mention it."""
    roots = [("with_map", _root_with_map()), ("without_map", _root_with_external_cache_read())]
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))
    components = _components(_map_component([
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})]))
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="fail")
    assert resolution.ok, resolution.findings
    assert len(resolution.capabilities_by_root["with_map"].map_effects) == 1
    assert resolution.capabilities_by_root["without_map"].map_effects == ()


def test_the_public_declaration_object_never_becomes_the_compiler_context():
    """Type-level proof that nothing is forwarded verbatim.

    This is why the public models do NOT share the compiler's class names: if
    they did, an isinstance check here would pass for either object and the
    assertion would be vacuous.
    """
    from boomi_mcp.compiler.process_ir.semantic_validation.contracts import (
        MapEffectContractV1 as InternalMap,
        ProcessIRValidationCapabilitiesV1,
    )
    roots = [("p", _root_with_map())]
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))
    components = _components(_map_component([
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})]))
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="fail")
    capabilities = resolution.capabilities_by_root["p"]
    assert isinstance(capabilities, ProcessIRValidationCapabilitiesV1)
    assert InternalMap is not ProcessIRMapEffectDeclarationV1
    for row in capabilities.map_effects:
        assert isinstance(row, InternalMap)
        assert not isinstance(row, ProcessIRMapEffectDeclarationV1)
        assert row is not declarations.map_effects[0]


def test_one_bad_declaration_withholds_the_whole_context():
    """No partially trusted context: its contents would depend on which
    declaration happened to fail."""
    roots = [("p", _root_with_map())]
    declarations = ProcessIREffectDeclarationsV1(
        map_effects=(ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),),
        external_writers=(ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:CACHE"),),
    )
    components = _components(_map_component([
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})]))
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="fail")
    assert not resolution.ok
    assert resolution.capabilities_by_root["p"] is None


# ---------------------------------------------------------------------------
# findings carry no authored values
# ---------------------------------------------------------------------------


def test_findings_are_value_free():
    """A planted canary must not survive into any finding."""
    canary = "CANARY-sk_live_154"
    roots = [("p", _root_with_map())]
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", canary)])),))
    components = _components(_map_component([
        _accepted("dynamic_process_property_set", parameters={"property_name": canary})]))
    # force a mismatch so a finding is produced at all
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OTHER")])),))
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="fail")
    assert resolution.findings
    blob = " ".join(f.code + f.path + f.reason for f in resolution.findings)
    assert canary not in blob, blob


# ---------------------------------------------------------------------------
# subprocess derivation
# ---------------------------------------------------------------------------


def test_subprocess_must_writes_exclude_a_branch_local_write():
    """A write inside one Decision arm is not a write on every normal exit."""
    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "set_dpp", "name": "SPINE",
         "source_values": [{"value_type": "static", "value": "v"}]},
        {"kind": "decision", "label": "d", "comparison": "equals",
         "left": {"value_type": "static", "static_value": "a"},
         "right": {"value_type": "static", "static_value": "b"},
         "true_arm": {"steps": [
             {"kind": "set_dpp", "name": "ARM_ONLY",
              "source_values": [{"value_type": "static", "value": "v"}]}],
             "terminal": {"kind": "stop"}},
         "false_arm": {"steps": [], "terminal": {"kind": "stop"}}},
    ]}})
    reads, must_writes, _replay = derive_subprocess_effect(child).effect
    names = {name for _scope, name in must_writes}
    assert "SPINE" in names
    assert "ARM_ONLY" not in names, must_writes


def test_a_reference_only_child_is_inert():
    """No authored child root to inspect, so no content authority."""
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "process_call", "process_ref": "$ref:CHILD"}]}})
    from boomi_mcp.models.authoring_workflow import ProcessIRSubprocessEffectDeclarationV1
    declarations = ProcessIREffectDeclarationsV1(subprocess_effects=(
        ProcessIRSubprocessEffectDeclarationV1(process_ref="$ref:CHILD", effect=_effect()),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", root)], declarations, _symbols(), [])
    assert resolution.ok, resolution.findings
    assert resolution.inert == ("/effect_declarations/subprocess_effects/0",)
    assert resolution.capabilities_by_root["p"].subprocess_summaries == ()


# ---------------------------------------------------------------------------
# item 10 — the boundary is machine-visible, not just implemented
# ---------------------------------------------------------------------------


def test_the_served_contract_states_where_each_effect_content_comes_from():
    from boomi_mcp.authoring.process_ir_projection import (
        build_process_ir_authoring_entries,
        reset_process_ir_authoring_cache,
    )

    reset_process_ir_authoring_cache()
    served = {
        entry.contract_entry_id: entry
        for entry in build_process_ir_authoring_entries()
        if entry.contract_entry_id.startswith("semantic_rule.effect.")
    }
    assert set(served) == {
        "semantic_rule.effect.declaration_boundary",
        "semantic_rule.effect.map_inspection",
        "semantic_rule.effect.script_registry",
        "semantic_rule.effect.subprocess_inspection",
        "semantic_rule.effect.external_writer",
    }
    # the two facts a caller most needs, stated in served text rather than only
    # in behaviour
    assert "inert" in served["semantic_rule.effect.script_registry"].summary
    assert "never establishes" in served["semantic_rule.effect.external_writer"].summary
    # item 9's recorded decision is served, not merely commented
    assert "cache_get is the" in served["semantic_rule.effect.external_writer"].summary


def test_every_declaration_family_has_exactly_one_served_authority_row():
    """A family with no row would be a trust boundary nobody published."""
    from boomi_mcp.authoring.process_ir_effects import effect_authority_rows

    rows = dict(effect_authority_rows())
    for field in ProcessIREffectDeclarationsV1.model_fields:
        assert field in rows, field
    assert rows["external_writers"].startswith("caller-assertion")
    assert rows["map_effects"].startswith("server-inspection")
    assert rows["script_effects"].startswith("server-registry")


def test_the_public_schema_exposes_the_declarations_and_hides_the_internal_context():
    from boomi_mcp.models.authoring_workflow import AuthoringRequestV1

    schema = AuthoringRequestV1.model_json_schema()
    blob = str(schema)
    assert "effect_declarations" in schema["properties"]
    assert "ProcessIREffectDeclarationsV1" in blob
    # the compiler's own trusted-context model is NOT public API
    assert "ProcessIRValidationCapabilitiesV1" not in blob


def test_the_effect_authorities_are_in_the_capability_revision():
    """Re-annotating a function family must move the served revision.

    Otherwise a caller could hold a binding across a change in which strict
    findings their declaration is able to silence.
    """
    from boomi_mcp.authoring.contract import _effect_authority_payload

    payload = _effect_authority_payload()
    assert len(payload["map_function_effects"]) == 20
    names = {row[0] for row in payload["map_function_effects"]}
    assert "dynamic_process_property_set" in names
    # the production vetted registry really is empty at this HEAD
    assert payload["vetted_scripts"] == []


def test_an_unannotated_function_family_would_fail_closed():
    """The non-vacuity witness for the OPAQUE default.

    The probe must be an EXISTING family with its annotation stripped, not an
    invented name: derivation is gated on the builder accepting the config, and a
    family the registry does not know is also one the builder refuses — so an
    invented probe would go opaque for a reason that has nothing to do with the
    annotation, and the witness would pass vacuously.
    """
    import dataclasses
    from types import MappingProxyType

    from boomi_mcp.categories.components.builders import map_function_registry as reg

    real = reg.FUNCTION_FAMILIES["uppercase"]
    assert real.effect_kind == "pure"
    stripped = dataclasses.replace(real, effect_kind=None)
    assert stripped.effect_kind is None  # the mutation took effect

    mapping = _accepted("uppercase")
    # CONTROL: annotated, this family derives.
    assert _derive(
        _valid_map_config("function", function_mappings=[mapping])
    ) == ((), (), True)

    patched = dict(reg.FUNCTION_FAMILIES)
    patched["uppercase"] = stripped
    original = reg.FUNCTION_FAMILIES
    reg.FUNCTION_FAMILIES = MappingProxyType(patched)
    try:
        # ...and unannotated it is OPAQUE rather than silently pure.
        assert _derive(
            _valid_map_config("function", function_mappings=[mapping])
        ) is None
    finally:
        reg.FUNCTION_FAMILIES = original


# ---------------------------------------------------------------------------
# QA-154-r1-05: the canonical payload must not gain a key for an absent field
# ---------------------------------------------------------------------------


def test_effect_declarations_stay_out_of_the_canonical_payload_when_absent():
    """An `effect_declarations: null` key would rotate every existing hash.

    Nothing pinned this before (QA-154-r1-05): `_normalized_payload` was
    referenced by zero test files, so the protection was load-bearing and
    unwitnessed.
    """
    import sys as _sys
    from pathlib import Path as _Path

    _support = str(_Path(__file__).resolve().parent)
    if _support not in _sys.path:
        _sys.path.insert(0, _support)
    from _m12_11_support import process_ir_request

    from boomi_mcp.authoring.workflow import _normalize_intent, _normalized_payload

    request = process_ir_request()
    assert request.effect_declarations is None
    payload = _normalized_payload(_normalize_intent(request), request)
    assert "effect_declarations" not in payload, sorted(payload)


def test_a_supplied_declaration_DOES_enter_the_canonical_payload():
    """The control: the key is omitted because the field is absent, not because
    the payload never carries it."""
    import sys as _sys
    from pathlib import Path as _Path

    _support = str(_Path(__file__).resolve().parent)
    if _support not in _sys.path:
        _sys.path.insert(0, _support)
    from _m12_11_support import process_ir_request

    from boomi_mcp.authoring.workflow import _normalize_intent, _normalized_payload

    declarations = ProcessIREffectDeclarationsV1(external_writers=(
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:CACHE"),))
    request = process_ir_request(effect_declarations=declarations)
    assert request.effect_declarations is not None
    payload = _normalized_payload(_normalize_intent(request), request)
    assert "effect_declarations" in payload


def test_an_empty_envelope_leaves_the_payload_untouched():
    """Empty normalises to None on the request, so the payload cannot gain a key."""
    import sys as _sys
    from pathlib import Path as _Path

    _support = str(_Path(__file__).resolve().parent)
    if _support not in _sys.path:
        _sys.path.insert(0, _support)
    from _m12_11_support import process_ir_request

    from boomi_mcp.authoring.workflow import _normalize_intent, _normalized_payload

    request = process_ir_request(effect_declarations=ProcessIREffectDeclarationsV1())
    assert request.effect_declarations is None
    payload = _normalized_payload(_normalize_intent(request), request)
    assert "effect_declarations" not in payload


# ---------------------------------------------------------------------------
# QA-154-r1-02: an exception's own registered codes, not its class name
# ---------------------------------------------------------------------------


def test_a_compile_error_serves_its_registered_codes_not_its_class_name():
    """`ProcessIRCompileError` carries `diagnostics` whose `code` IS the answer.

    Serving `"ProcessIRCompileError"` discarded it — the same pair QA-153-r16-01
    closed for pydantic (an exception CLASS treated as provenance), recurring on
    a different exception type.
    """
    from boomi_mcp.authoring.workflow import _cause_codes_for
    from boomi_mcp.compiler.process_ir.diagnostics import (
        CompilerDiagnostic,
        ProcessIRCompileError,
    )

    exc = ProcessIRCompileError([
        CompilerDiagnostic(
            code="PROCESS_IR_SEMANTIC_LINEAGE_CACHE_WRITER_MISSING",
            phase="semantic_lowering", path="/body/steps/1",
            node_identity="", message="m", remediation="r", internal_node_id="n1",
        ),
    ])
    assert _cause_codes_for(exc) == ("PROCESS_IR_SEMANTIC_LINEAGE_CACHE_WRITER_MISSING",)
    assert "ProcessIRCompileError" not in _cause_codes_for(exc)


def test_repeated_codes_are_reported_once_in_order():
    from boomi_mcp.authoring.workflow import _cause_codes_for
    from boomi_mcp.compiler.process_ir.diagnostics import (
        CompilerDiagnostic,
        ProcessIRCompileError,
    )

    def diag(code, path):
        return CompilerDiagnostic(
            code=code, phase="semantic_lowering", path=path, node_identity="",
            message="m", remediation="r", internal_node_id="n",
        )

    exc = ProcessIRCompileError([
        diag("CODE_A", "/a"), diag("CODE_B", "/b"), diag("CODE_A", "/c"),
    ])
    assert _cause_codes_for(exc) == ("CODE_A", "CODE_B")


def test_an_exception_carrying_no_diagnostics_still_falls_back_to_its_class():
    """The fallback is preserved — this widens what is reported, never what is
    refused."""
    from boomi_mcp.authoring.workflow import _cause_codes_for

    class _Bare(Exception):
        pass

    assert _cause_codes_for(_Bare()) == ("_Bare",)


# ---------------------------------------------------------------------------
# Codex P1: effects must describe the artifact that will EXECUTE
# ---------------------------------------------------------------------------


def test_a_reference_only_map_is_opaque_not_pure():
    """The hole this closed.

    A reference-only component carries no map fields at all. Reading that as
    "direct, therefore pure and replay-safe" let an arbitrary live map — never
    inspected, not version-bound — be established as touching no process state,
    which could suppress a real retry-safety or lineage error.
    """
    assert _derive({}) is None
    assert _derive({"component_id": "some-live-map"}) is None
    # ...and the control: a config that DOES say what it is still derives.
    assert _derive(_valid_map_config("direct")) == ((), (), True)


def test_a_create_under_reuse_is_opaque_because_the_plan_may_substitute_it():
    roots = [("p", _root_with_map())]
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))
    components = _components(_map_component([
        _accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})]))

    reuse = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="reuse")
    assert reuse.ok, reuse.findings
    assert reuse.inert == ("/effect_declarations/map_effects/0",)
    assert reuse.capabilities_by_root["p"].map_effects == ()

    # CONTROL: the identical request under a policy that really creates it.
    fail = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), components, conflict_policy="fail")
    assert fail.ok and len(fail.capabilities_by_root["p"].map_effects) == 1


def test_an_update_is_not_substitutable_even_under_reuse():
    """An update's config IS applied to the named component."""
    from boomi_mcp.authoring.process_ir_effects import _may_be_substituted

    create = IntegrationComponentSpec(key="MAP", type="transform.map", action="create", config={})
    update = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="update", component_id="live-1", config={})
    assert _may_be_substituted(create, "reuse") is True
    assert _may_be_substituted(create, "fail") is False
    assert _may_be_substituted(update, "reuse") is False


def test_the_function_lookup_is_the_builders_own():
    """A padded, upper-cased family name the builder accepts must not read as
    unknown here — two spellings of one lookup rule is the duplicate-authority
    defect even when the divergence happens to fail closed."""
    from boomi_mcp.categories.components.builders.map_function_registry import (
        get_function_family,
    )

    assert get_function_family("  SEQUENTIAL_VALUE  ") is not None
    derived = _derive(_valid_map_config("function", function_mappings=[
        dict(_accepted("sequential_value"), function_type="  SEQUENTIAL_VALUE  ")]))
    assert derived == ((), (), False), derived


def test_a_defaulted_property_get_records_no_strict_read():
    """A contract read carries no has-default flag and lineage treats every one
    as strict, so recording a defaulted read would fail a flow that runs fine."""
    defaulted = _derive(_valid_map_config("function", function_mappings=[
        _accepted("dynamic_process_property_get",
                  parameters={"property_name": "P", "default_value": "fallback"})]))
    assert defaulted == ((), (), True), defaulted
    # CONTROL: without the default it IS a read, so the omission is about the
    # default rather than about the derivation never recording reads.
    plain = _derive(_valid_map_config("function", function_mappings=[
        _accepted("dynamic_process_property_get", parameters={"property_name": "P"})]))
    assert plain == ((("dpp", "P"),), (), True), plain


# ---------------------------------------------------------------------------
# QA-154-r2-03: pin the CALL SITE, not only the callee
# ---------------------------------------------------------------------------


def _drive_compile_watching_materialization(monkeypatch, drop_argument):
    """Compile a fixture request and record what the call site handed onward.

    The resolver is replaced with one that returns a KNOWN context for every
    root, so the test does not depend on the fixture plan carrying a bindable
    cache — the subject is the THREADING from resolver to call site to callee,
    which is exactly what QA's mutant severed.
    """
    import sys as _sys
    from pathlib import Path as _Path

    _support = str(_Path(__file__).resolve().parent)
    if _support not in _sys.path:
        _sys.path.insert(0, _support)
    from _m12_11_support import MutationSpy, process_ir_request

    from boomi_mcp.authoring import process_ir_effects as _effects
    from boomi_mcp.authoring import process_materialization as _pm
    from boomi_mcp.authoring import workflow as _workflow
    from boomi_mcp.compiler.process_ir.semantic_validation.contracts import (
        ProcessIRValidationCapabilitiesV1,
    )

    MutationSpy().install(monkeypatch)
    sentinel = ProcessIRValidationCapabilitiesV1()

    def fake_resolve(process_roots, declarations, symbols, components=(), **kwargs):
        return _effects.EffectResolutionV1(
            {key: sentinel for key, _ir in process_roots}, (), ()
        )

    monkeypatch.setattr(_effects, "resolve_process_ir_effect_declarations", fake_resolve)

    seen = []
    real = _pm.build_materialization_plan

    def watcher(**kwargs):
        if drop_argument:
            kwargs.pop("capabilities", None)
        seen.append(kwargs.get("capabilities"))
        return real(**kwargs)

    monkeypatch.setattr(_pm, "build_materialization_plan", watcher)
    try:
        _workflow.compile_authoring_request_v1(
            process_ir_request(), profile="qa_profile", account_id="qa_account"
        )
    except Exception:
        pass
    return seen, sentinel


def test_the_compile_path_hands_the_resolved_context_to_materialization(monkeypatch):
    """Pin the CALL SITE, not only the callee.

    Both earlier tests targeted `build_materialization_plan` itself, so deleting
    `(effect_capabilities or {}).get(component_key)` at its call site in
    `build_artifact_descriptors` left the suite green while the external-writer
    compile failed again — QA measured 4041 tests green under that mutant. A
    callee that accepts a parameter nobody passes is not a fix.
    """
    seen, sentinel = _drive_compile_watching_materialization(monkeypatch, drop_argument=False)
    assert seen, "build_materialization_plan was never called — the pin is vacuous"
    assert all(item is sentinel for item in seen), seen


def test_the_call_site_pin_fails_when_the_argument_is_dropped(monkeypatch):
    """CONTROL: reproduce QA's mutant and prove the pin above discriminates."""
    seen, _sentinel = _drive_compile_watching_materialization(monkeypatch, drop_argument=True)
    assert seen, "the mutant harness never fired — the control is vacuous"
    assert all(item is None for item in seen), seen


# ---------------------------------------------------------------------------
# QA-154-r2-01: reference_only resolves to a reuse INDEPENDENT of the policy
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("policy", ["reuse", "clone", "fail"])
def test_a_reference_only_component_is_substitutable_under_every_policy(policy):
    """`component_materialization_mode` checks `reference_only` BEFORE `action`,
    and the builder resolves it to a reuse independent of `conflict_policy`.

    The first version of `_may_be_substituted` re-derived that rule as "update is
    safe, otherwise ask the policy" and missed this case entirely, so a
    `{reference_only: true, map_type: "direct"}` spec derived a pure,
    replay-safe effect for a component nobody had read.
    """
    from boomi_mcp.authoring.process_ir_effects import _may_be_substituted

    spec = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="create",
        config={"reference_only": True, "map_type": "direct"},
    )
    assert _may_be_substituted(spec, policy) is True
    # ...and the QA reproduction derives nothing rather than a pure effect
    assert _derive(spec.config, substitutable=True) is None


def test_substitutability_asks_apply_not_a_copy(monkeypatch):
    """The rule is ASKED of apply's own answer (`apply_writes_component_config`).

    Three defects in turn: the rule was re-derived and missed `reference_only`; the first
    fix compared against the literal `"reuse"` while the constant is `"reuse_reference"`;
    and reading the flag through `component_materialization_mode` made a `reference_only`
    UPDATE opaque although apply writes its config (#184).
    """
    from boomi_mcp.authoring.process_ir_effects import _may_be_substituted
    from boomi_mcp.categories import integration_builder

    update = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="update", component_id="live-1",
        config={"reference_only": True},
    )
    assert _may_be_substituted(update, "reuse") is False
    monkeypatch.setattr(integration_builder, "apply_writes_component_config", lambda comp, conflict_policy: False)
    assert _may_be_substituted(update, "reuse") is True


@pytest.mark.parametrize(
    "action,config,policy,expected",
    [
        ("create", {}, "reuse", True),    # may collide and be reused
        ("create", {}, "clone", False),   # writes a suffixed NEW component
        ("create", {}, "fail", False),    # refuses on collision
        ("update", {}, "reuse", False),   # the config IS applied
    ],
)
def test_the_policy_overlay_is_the_part_the_authority_does_not_model(
    action, config, policy, expected
):
    from boomi_mcp.authoring.process_ir_effects import _may_be_substituted

    spec = IntegrationComponentSpec(
        key="MAP", type="transform.map", action=action,
        component_id="live-1" if action == "update" else None, config=config,
    )
    assert _may_be_substituted(spec, policy) is expected


# ---------------------------------------------------------------------------
# Codex round 2 P1: the map-type vocabulary is the builders', not a copy
# ---------------------------------------------------------------------------


def test_every_function_map_alias_the_builder_supports_is_derivable():
    """`map_function` is a supported alias, and the hand-written list omitted it.

    A declaration on such a map went silently INERT, so legitimate writes could
    not satisfy lineage and an impure family inside a retry region lost its
    `replay_safe=False` — a retry-safety ERROR degraded to a non-blocking
    opaque-effect warning.
    """
    from boomi_mcp.categories.components.builders.map_builder import MapFunctionBuilder

    impure = [_accepted("sequential_value")]
    assert MapFunctionBuilder.SUPPORTED_MAP_TYPES, "no aliases — the test would be vacuous"
    for alias in MapFunctionBuilder.SUPPORTED_MAP_TYPES:
        derived = _derive(_valid_map_config(alias, function_mappings=impure))
        assert derived == ((), (), False), (alias, derived)


def test_every_direct_map_type_the_builder_supports_is_pure():
    from boomi_mcp.categories.components.builders.map_builder import DirectMapBuilder

    assert DirectMapBuilder.SUPPORTED_MAP_TYPES
    for alias in DirectMapBuilder.SUPPORTED_MAP_TYPES:
        assert _derive(_valid_map_config(alias)) == ((), (), True), alias


def test_a_script_map_is_opaque_because_its_authority_is_the_registry():
    """`MapScriptBuilder`'s types are deliberately absent from the derivation.

    A script map's effect depends on what its embedded scripts do, and the only
    authority for that is the vetted registry. Inspecting the map config would
    establish nothing, so falling through to opaque is the correct answer rather
    than a gap.
    """
    from boomi_mcp.categories.components.builders.map_builder import MapScriptBuilder

    assert MapScriptBuilder.SUPPORTED_MAP_TYPES
    for alias in MapScriptBuilder.SUPPORTED_MAP_TYPES:
        assert _derive(_valid_map_config(alias)) is None, alias


def test_the_vocabulary_is_read_from_the_builders_not_restated():
    """NON-VACUITY WITNESS.

    Narrows a builder's supported types and proves the derivation follows. A
    hand-written copy would keep deriving the removed alias, which is exactly how
    the original list drifted in both directions at once.
    """
    from boomi_mcp.categories.components.builders import map_builder as mb

    original = mb.MapFunctionBuilder.SUPPORTED_MAP_TYPES
    assert "map_function" in original
    try:
        mb.MapFunctionBuilder.SUPPORTED_MAP_TYPES = ("function",)
        assert "map_function" not in mb.MapFunctionBuilder.SUPPORTED_MAP_TYPES
        assert _derive(_valid_map_config("map_function", function_mappings=[_noop_mapping()])) is None
        # CONTROL: the alias that remains still derives, so the None above is
        # about the narrowing rather than about the derivation breaking.
        assert _derive(_valid_map_config("function", function_mappings=[_noop_mapping()])) == ((), (), True)
    finally:
        mb.MapFunctionBuilder.SUPPORTED_MAP_TYPES = original
    assert _derive(_valid_map_config("map_function", function_mappings=[_noop_mapping()])) == ((), (), True)


def test_a_map_type_no_builder_supports_is_opaque():
    """`profile` was in the hand-written list and is supported by nothing."""
    from boomi_mcp.categories.components.builders.map_builder import (
        DirectMapBuilder,
        MapFunctionBuilder,
        MapScriptBuilder,
    )

    known = (
        set(DirectMapBuilder.SUPPORTED_MAP_TYPES)
        | set(MapFunctionBuilder.SUPPORTED_MAP_TYPES)
        | set(MapScriptBuilder.SUPPORTED_MAP_TYPES)
    )
    assert "profile" not in known
    assert _derive(_valid_map_config("profile")) is None


# ---------------------------------------------------------------------------
# QA-154-r3-01/-02/-04: the direct branch is pinned too, and both vocabularies
# ---------------------------------------------------------------------------


def test_a_direct_map_carrying_function_mappings_is_opaque_not_pure():
    """QA-154-r3-01. Deciding `direct` before looking at the config turned a
    REFUSED declaration into an AGREED one.

    `{map_type: "direct", function_mappings: [sequential_value]}` derived
    `((), (), True)` — pure and replay-safe — where the previous tree derived
    `replay_safe=False`. That is the mirror of the defect that motivated deriving
    the vocabulary, and worse in kind: it agreed silently instead of warning.
    """
    impure = [_accepted("sequential_value")]
    assert _derive(_valid_map_config("direct", function_mappings=impure)) is None
    # CONTROL: a well-formed direct map still derives, so the None above is about
    # the rejected key rather than about `direct` having stopped working.
    assert _derive(_valid_map_config("direct")) == ((), (), True)


def test_every_direct_reject_key_makes_a_direct_map_opaque():
    """SIBLING SWEEP, read off the builder's own table rather than enumerated.

    `function_mappings` is one of six keys a direct map may not carry; fixing only
    the one QA reported would leave the same hole under five other spellings.
    """
    from boomi_mcp.categories.components.builders.map_builder import (
        _DIRECT_ONLY_REJECT_KEYS,
    )

    assert _DIRECT_ONLY_REJECT_KEYS, "no reject keys — the sweep would be vacuous"
    for key in _DIRECT_ONLY_REJECT_KEYS:
        assert _derive(_valid_map_config("direct", **{key: ["anything"]})) is None, key


def test_the_direct_vocabulary_is_read_from_its_builder_too(monkeypatch):
    """QA-154-r3-02. The first witness narrowed only the FUNCTION vocabulary, so
    hand-copying the DIRECT one back survived the affected file and the full
    suite — a hole exactly one mutation wide.
    """
    from boomi_mcp.categories.components.builders import map_builder as mb

    original = mb.DirectMapBuilder.SUPPORTED_MAP_TYPES
    assert "direct" in original
    try:
        mb.DirectMapBuilder.SUPPORTED_MAP_TYPES = ()
        assert "direct" not in mb.DirectMapBuilder.SUPPORTED_MAP_TYPES
        assert _derive(_valid_map_config("direct")) is None
        # CONTROL: the function vocabulary is untouched and still derives, so the
        # None above is about the narrowing rather than a wholesale break.
        assert _derive(_valid_map_config("function", function_mappings=[_noop_mapping()])) == ((), (), True)
    finally:
        mb.DirectMapBuilder.SUPPORTED_MAP_TYPES = original
    assert _derive(_valid_map_config("direct")) == ((), (), True)


@pytest.mark.parametrize("bad", [["direct"], {"a": 1}, {"direct"}, 3, None])
def test_a_non_string_map_type_is_opaque_and_does_not_crash(bad):
    """QA-154-r3-04. An authored `map_type` need not be hashable.

    `["direct"]` raised `TypeError: unhashable type` straight out of the tool
    with `error_code: None` and no machine code at all — a caller learned nothing
    from a value they had supplied.
    """
    assert _derive(_valid_map_config(bad, function_mappings=[_noop_mapping()])) is None


def test_a_non_string_map_type_survives_the_whole_resolver():
    """The crash reached the tool, so the guard is asserted at that level too."""
    spec = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="create",
        config={"map_type": ["direct"], "function_mappings": []},
    )
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(map_ref="$ref:MAP", effect=_effect()),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", _root_with_map())], declarations, _symbols(), [spec],
        conflict_policy="fail")
    # INERT, not a crash and not a false agreement.
    assert resolution.ok, resolution.findings
    assert resolution.inert == ("/effect_declarations/map_effects/0",)


def test_a_raw_xml_map_is_opaque_whatever_its_structured_fields_say():
    """Codex round 3 P2. The raw-XML escape hatch bypasses the structured
    builder entirely, so the emitted bytes are `config["xml"]` and the
    structured fields alongside it never run.

    Deriving from them would let a matching declaration describe content the
    server never inspected — the slice's recurring defect in its purest form.
    """
    structured = [_accepted("dynamic_process_property_set", parameters={"property_name": "OUT"})]
    # CONTROL: without the raw XML this config DOES derive, so the None below is
    # about the escape hatch rather than about the mappings being unreadable.
    assert _derive(
        _valid_map_config("map_function", function_mappings=structured)
    ) == ((), (("dpp", "OUT"),), True)
    assert _derive(
        _valid_map_config("map_function", xml="<Map/>", function_mappings=structured)
    ) is None
    # ...and a direct map carrying raw XML is opaque for the same reason.
    assert _derive(_valid_map_config("direct", xml="<Map/>")) is None


def test_the_raw_xml_bypass_matches_the_builder_predicate():
    """The builder's condition is a TRUTHY check on `xml`, not a presence check.

    Asserted behaviourally at both ends so the two cannot drift into disagreeing
    about an empty string.
    """
    from boomi_mcp.categories.integration_builder import _resolve_preservation_policy
    from boomi_mcp.models.integration_models import IntegrationComponentSpec

    comp = IntegrationComponentSpec(key="MAP", type="transform.map", config={})
    assert _resolve_preservation_policy(comp, {"xml": "<Map/>"}) is None
    # an EMPTY xml is falsy for the builder, and must be falsy here too
    assert _derive(_valid_map_config("direct", xml="")) == ((), (), True)


# ---------------------------------------------------------------------------
# QA-154-r4-01: all FOUR route-class tables, asked rather than modelled
# ---------------------------------------------------------------------------


def _all_route_class_keys():
    from boomi_mcp.categories.components.builders import map_builder as mb

    return {
        "raw_xml": set(mb._RAW_XML_REJECT_KEYS),
        "direct_only": set(mb._DIRECT_ONLY_REJECT_KEYS),
        "function_builder": set(mb._FUNCTION_BUILDER_REJECT_KEYS),
        "script_builder": set(mb._SCRIPT_BUILDER_REJECT_KEYS),
    }


def test_derivation_requires_builder_ACCEPTANCE_across_every_reject_table():
    """QA-154-r4-01 / r5-02, rewritten.

    The first version of this test gated all 72 cells behind
    `if _route_is_rejected(config)` — a call to the very predicate under test — so
    it passed whatever that predicate said: 68 of 72 assertions executed at HEAD,
    16 under a one-table mutant, 0 under another, green every time.

    The expectation is now computed from the BUILDER, independently: for every key
    of every route-class table, whatever the builder says about the config is what
    derivation must do. No cell is skipped.
    """
    from boomi_mcp.categories.components.builders.map_builder import MAP_BUILDERS

    tables = _all_route_class_keys()
    assert all(tables.values()), tables
    checked = 0
    for table, keys in tables.items():
        for key in sorted(keys):
            for map_type in ("direct", "function", "map_function"):
                base = _valid_map_config(map_type)
                if map_type != "direct":
                    base["function_mappings"] = [_noop_mapping()]
                config = dict(base, **{key: ["v"]})
                builder = MAP_BUILDERS[("transform.map", map_type)]
                accepted = builder.validate_config(dict(config)) is None
                derived = _derive(config)
                assert (derived is not None) is accepted, (table, key, map_type, derived)
                checked += 1
    assert checked == sum(len(k) for k in tables.values()) * 3, checked


def test_a_secret_shaped_key_cannot_mask_a_route_violation():
    """QA-154-r5-01. Every map builder runs a deep secret-shaped-key scan BEFORE
    its route tables, so reading only the FIRST error let a route violation
    accompanied by a secret-shaped key answer with the secret code — and the
    effect was trusted.

    Asking for ACCEPTANCE rather than for a particular error code removes the
    order dependence entirely.
    """
    base = _valid_map_config("direct")
    plain = dict(base, xslt=["v"])
    masked = dict(base, xslt=["v"], token="sekrit")
    nested = dict(base, xslt=["v"],
                  field_mappings=[{"source_path": "x", "target_path": "y", "password": "p"}])
    assert _derive(dict(base)) == ((), (), True)  # control: base derives
    for label, config in (("plain", plain), ("masked", masked), ("nested", nested)):
        assert _derive(config) is None, label


def test_an_incomplete_config_is_opaque_and_that_costs_no_diagnostic():
    """The scoping question, settled by measurement rather than by argument.

    An earlier version deliberately let an INCOMPLETE config still derive, on the
    reasoning that incompleteness says nothing about whether the fields present
    are the ones the route runs, and that going inert would hide a diagnostic.
    QA measured the premise away: an incomplete map config has its step refused at
    plan time and a forced apply executes nothing, so nothing is hidden. With the
    justification gone the simpler property is also the safer one.
    """
    from boomi_mcp.categories.components.builders.map_builder import MAP_BUILDERS

    incomplete = {"map_type": "direct"}
    error = MAP_BUILDERS[("transform.map", "direct")].validate_config(dict(incomplete))
    assert error is not None
    assert _derive(incomplete) is None
    # CONTROL: completing it makes it derive, so the None is about completeness
    # rather than about `direct` having stopped working.
    assert _derive(_valid_map_config("direct")) == ((), (), True)


def test_a_map_type_with_no_builder_route_is_opaque():
    from boomi_mcp.categories.components.builders.map_builder import MAP_BUILDERS

    assert ("transform.map", "profile") not in MAP_BUILDERS
    assert _derive({"map_type": "profile"}) is None


# ---------------------------------------------------------------------------
# QA-154-r4-02: witness the shapes where the two predicates could DIVERGE
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "value,bypassed",
    [
        ("", False),        # falsy for both -- the builder RUNS
        ("<Map/>", True),
        ("   ", True),      # truthy whitespace: a strip-based predicate would differ
        (1, True),          # non-string truthy: a presence/str predicate would differ
        (0, False),         # falsy non-string
        ([], False),        # falsy container
        (["<Map/>"], True), # truthy container
    ],
)
def test_the_raw_xml_predicate_matches_the_builder_on_divergent_shapes(value, bypassed):
    """QA-154-r4-02. The first witness pinned only `""` — the ONE shape where a
    strip-based and a truthiness-based predicate agree.

    A mutant using `.strip()`, or `in config` instead of truthiness, survived
    the whole suite. These are the shapes that tell them apart.
    """
    from boomi_mcp.categories.components.builders.map_builder import MAP_BUILDERS
    from boomi_mcp.categories.integration_builder import _resolve_preservation_policy
    from boomi_mcp.models.integration_models import IntegrationComponentSpec

    comp = IntegrationComponentSpec(key="MAP", type="transform.map", config={})
    builder_bypasses = _resolve_preservation_policy(comp, {"xml": value}) is None
    assert builder_bypasses is bypassed, (value, builder_bypasses)

    derived = _derive(_valid_map_config("direct", xml=value))
    if bypassed:
        assert derived is None, (value, derived)
    else:
        assert derived == ((), (), True), (value, derived)
    assert MAP_BUILDERS  # the routing table is real, not an empty stand-in


def test_both_raw_xml_bypass_sites_use_the_same_predicate():
    """QA-154-r5-03. The shape witness exercises `_resolve_preservation_policy`,
    which is a PROXY: the authoritative bypass is inside `_execute_component`,
    and moving that one survived the whole suite.

    `_execute_component` needs a live client and a resolved plan, so it cannot be
    driven here. What CAN be checked is bounded and stated as such: both sites
    test `xml` for TRUTHINESS rather than presence or emptiness, and neither
    normalises it. A change to either lands in this diff.

    The authoritative evidence that the predicate matches the platform is the
    live measurement recorded in the round-4 QA report — `xml=""` runs the
    builder, `xml="   "` and `xml=1` bypass it — which the shape table above
    encodes. This test guards the two in-repo sites from drifting apart; it does
    not re-derive that measurement.
    """
    import re
    from pathlib import Path as _P

    source = (_P(__file__).resolve().parent.parent
              / "src" / "boomi_mcp" / "categories" / "integration_builder.py").read_text()
    conditions = re.findall(r'(?:not )?(?:raw_config|payload)\.get\("xml"\)', source)
    assert len(conditions) >= 2, conditions
    # neither site strips, lowercases, or compares to a literal
    assert not re.search(r'\.get\("xml"\)\s*(?:\.strip\(\)|!=\s*""|==\s*""|is not None)', source)
    assert '"xml" in raw_config' not in source and '"xml" in payload' not in source


@pytest.mark.parametrize(
    "present,expected",
    [
        ("__absent__", True),   # nothing to disagree about -- every predicate injects
        ("", False),            # present-but-EMPTY: setdefault does NOT inject
        (None, False),          # present-but-None: same
        (0, False),             # present-but-falsy non-string
        ([], False),            # present-but-falsy container
        ("   ", False),         # truthy whitespace: neither predicate injects, so
                                # they AGREE -- and the plan then refuses it,
                                # because it strips before requiring. The axis's
                                # own control: measured, not assumed.
    ],
)
def test_the_name_injection_matches_the_plans_setdefault_form(present, expected):
    """QA-154-r6-01 / r6-03.

    `integration_builder` has nine `component_name` injection sites and EIGHT use
    `setdefault` — including the transform.map plan gate. The one falsy-form site
    is the apply-time drift re-validation, and copying that outlier made a
    present-but-falsy `component_name` derive a TRUSTED effect for a config the
    plan refuses: measured 5 misalignments before, 8 after.

    The first guard's ONLY case deleted `component_name` entirely — the one shape
    where every candidate predicate agrees — so swapping the predicate for the
    authority's own `setdefault` survived the whole reachable universe. These are
    the shapes that tell them apart.
    """
    from boomi_mcp.categories.components.builders.transform_map_validation import (
        validate_transform_map,
    )

    config = _valid_map_config("direct")
    if present == "__absent__":
        del config["component_name"]
    else:
        config["component_name"] = present

    depends_on, by_key = _plan_context()
    # What the PLAN would say, using its own injection form.
    effective = dict(config)
    if not effective.get("component_name"):
        effective.setdefault("component_name", "M12.16 spec name")
    plan_accepts = validate_transform_map(dict(effective), depends_on, by_key) is None
    assert plan_accepts is expected, (present, plan_accepts)

    derived = _derive(config, name="M12.16 spec name")
    assert (derived is not None) is expected, (present, derived)


def test_the_effective_config_uses_setdefault_not_a_falsy_check():
    """The two forms differ on exactly one shape, and that shape is asserted."""
    from boomi_mcp.authoring.process_ir_effects import _effective_map_config

    # absent -> injected by both forms
    assert _effective_map_config({}, "N")["component_name"] == "N"
    # present-but-empty -> setdefault leaves it; a falsy check would overwrite it
    assert _effective_map_config({"component_name": ""}, "N")["component_name"] == ""
    # present-and-truthy -> untouched by both
    assert _effective_map_config({"component_name": "X"}, "N")["component_name"] == "X"


def test_the_resolver_passes_the_specs_name_through():
    """End to end: a spec naming itself at the top level must not go inert."""
    config = _valid_map_config("function", function_mappings=[
        _accepted("dynamic_process_property_set")])
    del config["component_name"]
    spec = IntegrationComponentSpec(
        key="MAP", type="transform.map", name="M12.16 map", action="create",
        depends_on=["SP", "TP"], config=config)
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", _root_with_map())], declarations, _symbols(), _components(spec), conflict_policy="fail")
    assert resolution.ok, resolution.findings
    assert resolution.inert == (), resolution.inert
    assert len(resolution.capabilities_by_root["p"].map_effects) == 1

    # CONTROL: an UNNAMED spec has nothing to inject, so it is genuinely inert —
    # the acceptance above is about the name arriving, not about the gate being off.
    unnamed = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="create",
        depends_on=["SP", "TP"], config=config)
    inert = resolve_process_ir_effect_declarations(
        [("p", _root_with_map())], declarations, _symbols(), _components(unnamed), conflict_policy="fail")
    assert inert.inert == ("/effect_declarations/map_effects/0",)


def test_a_literal_profile_map_is_not_refused_for_an_index_this_call_cannot_supply():
    """Codex round 6 P1.

    `validate_transform_map` resolves a LITERAL existing-profile UUID only from
    `literal_indexes`, which the plan supplies from caller-provided or
    live-discovered indexes and this resolver has none of. Treating that as a
    refusal made every literal-profile map inert even when the plan builds it.

    Inertness is NOT uniformly the safe direction, which is why this is not left
    to fail closed: for a claimed WRITE inert establishes nothing and is
    conservative, but for REPLAY SAFETY a derived `replay_safe=False` produces a
    retry-safety ERROR while an opaque map produces only a non-blocking warning —
    so treating an unavailable index as a refusal can LOSE an error.
    """
    from boomi_mcp.categories.components.builders.transform_map_validation import (
        validate_transform_map,
    )

    depends_on, by_key = _plan_context()
    literal = dict(_valid_map_config("direct"),
                   source_profile_id="aaaaaaaa-1111-1111-1111-111111111111",
                   target_profile_id="bbbbbbbb-2222-2222-2222-222222222222")
    # The premise: asking from here really does return the index error.
    error = validate_transform_map(dict(literal), depends_on, by_key)
    assert getattr(error, "error_code", None) == "MAP_PROFILE_INDEX_UNAVAILABLE"
    # ...and derivation declines to treat that as the plan's verdict.
    assert _derive(literal) == ((), (), True)


def test_only_the_undecidable_profile_index_branch_is_deferred():
    """QA-154-r7-01 / r7-02. The profile-index refusal has THREE sources and only
    one is a question this call cannot ask.

    The `$ref` branch reports the key it could not resolve and is fully decidable
    from the `components_by_key` this call already supplies; deferring it let a
    map naming a CONNECTION as its profile derive a trusted, pure, replay-safe
    effect. The literal existing-profile branch reports no key because there is
    nothing here to resolve it against.

    Pins the SCOPE, not just the direction: a broader predicate (defer on the code
    alone) and a narrower one (never defer) both fail here.
    """
    from boomi_mcp.categories.components.builders.transform_map_validation import (
        validate_transform_map,
    )

    depends_on, by_key = _plan_context()
    base = _valid_map_config("direct")
    deps = depends_on + ["NOPE", "MAP"]

    literal = dict(base, source_profile_id="aaaaaaaa-1111-1111-1111-111111111111",
                   target_profile_id="bbbbbbbb-2222-2222-2222-222222222222")
    missing_ref = dict(base, source_profile_id="$ref:NOPE")

    # Both refuse with the SAME code — the code alone cannot separate them.
    for config in (literal, missing_ref):
        error = validate_transform_map(dict(config), deps, by_key)
        assert getattr(error, "error_code", None) == "MAP_PROFILE_INDEX_UNAVAILABLE"
    # ...and only the `$ref` one carries the key that makes it decidable.
    assert "ref_key" in (validate_transform_map(dict(missing_ref), deps, by_key).details or {})
    assert "ref_key" not in (validate_transform_map(dict(literal), deps, by_key).details or {})

    # DEFERRED: nothing here could answer it.
    assert _derive(literal, depends_on=deps) == ((), (), True)
    # NOT deferred: this call had everything it needed to answer.
    assert _derive(missing_ref, depends_on=deps) is None
    # ...including a `$ref` that resolves to something that is not a profile.
    assert _derive(dict(base, source_profile_id="$ref:MAP"), depends_on=deps) is None
    # CONTROL: the ordinary valid map still derives.
    assert _derive(base) == ((), (), True)


def test_declining_on_the_index_does_not_soften_any_other_refusal():
    """CONTROL: only the profile-index question is deferred.

    Every other refusal still makes the map opaque, so the exception is scoped to
    one question rather than being a general loosening.
    """
    depends_on, _by_key = _plan_context()
    impure = [_accepted("sequential_value")]
    literal_base = dict(_valid_map_config("function", function_mappings=impure),
                        source_profile_id="aaaaaaaa-1111-1111-1111-111111111111",
                        target_profile_id="bbbbbbbb-2222-2222-2222-222222222222")
    # a literal-profile impure map derives, and KEEPS replay_safe=False
    assert _derive(literal_base) == ((), (), False)
    # ...but a route violation on the same map is still opaque
    assert _derive(dict(literal_base, xslt=["v"])) is None
    # ...and so is a missing name. Asserted WITH a spec name supplied, because
    # `_derive` alone passes none — so the earlier version of this leg passed for
    # a reason unrelated to the refusal it claimed to check (QA-154-r7-03).
    nameless = {k: v for k, v in literal_base.items() if k != "component_name"}
    assert _derive(nameless, name="M12.16 spec name") is not None  # the name IS injected
    assert _derive(dict(nameless, component_name=""), name="M12.16 spec name") is None


@pytest.mark.parametrize(
    "expected_code,override",
    [
        # r6-02 made these two visible; deferring either would undo that.
        ("MAP_FIELD_NOT_FOUND",
         {"field_mappings": [{"source_path": "nope", "target_path": "root/a"}]}),
        ("MAP_PROFILE_REF_REQUIRED",
         {"source_profile_id": "$ref:SP", "depends_on_override": []}),
        # the code the deferred residue in #179 is built on
        ("MAP_DOCUMENT_CACHE_JOINS_INVALID", {"document_cache_joins": "not-a-list"}),
    ],
)
def test_other_profile_related_refusals_are_not_deferred(expected_code, override):
    """QA-154-r8-02. The docstring said "these two codes" and the case list had one.

    Waving `MAP_PROFILE_REF_REQUIRED` survived the whole 559-node reachable
    universe, which left half of the round-7 disposition undischarged. The
    document-cache-joins code is included because it is the one the deferred
    residue in #179 is built on — if that ever became deferred here, the residue
    would silently widen.
    """
    from boomi_mcp.categories.components.builders.transform_map_validation import (
        validate_transform_map,
    )

    depends_on, by_key = _plan_context()
    override = dict(override)
    if "depends_on_override" in override:
        depends_on = override.pop("depends_on_override")
    config = dict(_valid_map_config("direct"), **override)

    error = validate_transform_map(dict(config), depends_on, by_key)
    assert getattr(error, "error_code", None) == expected_code, error
    assert _derive(config, depends_on=depends_on) is None


def test_the_deferred_branch_is_the_one_carrying_only_a_side_detail():
    """QA-154-r8-03, recorded rather than silently relied on.

    The profile-index refusal has THREE branches. The literal index TYPE-mismatch
    branch also carries no resolved-key detail, so the current predicate defers it
    too — and that is harmless ONLY because it is unreachable from this caller,
    which supplies no indexes. Proven here with a positive control rather than
    asserted: the identical config WITH indexes reaches the type-mismatch branch,
    WITHOUT them it reaches the literal branch.

    This is why #179's acceptance criterion is worded against the exact detail set
    rather than against the absence of a key: threading indexes makes the
    type-mismatch branch reachable, and a predicate keyed on absence alone would
    keep deferring it.
    """
    from boomi_mcp.categories.components.builders.transform_map_validation import (
        validate_transform_map,
    )

    depends_on, by_key = _plan_context()
    literal = dict(_valid_map_config("direct"),
                   source_profile_id="aaaaaaaa-1111-1111-1111-111111111111",
                   target_profile_id="bbbbbbbb-2222-2222-2222-222222222222")

    without = validate_transform_map(dict(literal), depends_on, by_key)
    assert set((without.details or {})) == {"side"}, without.details

    # POSITIVE CONTROL, stated as an EXACT requirement rather than as "different".
    # The first version accepted `None` and accepted any unrelated error whose
    # detail keys merely differed, so a regression that stopped reaching the
    # type-mismatch refusal at all would have left it green.
    with_index = validate_transform_map(
        dict(literal), depends_on, by_key,
        literal_indexes={"aaaaaaaa-1111-1111-1111-111111111111": {
            "profile_component_type": "profile.xml", "field_index_by_path": {"root/a": {}}}},
    )
    assert with_index is not None, "the type-mismatch branch was not reached at all"
    assert with_index.error_code == "MAP_PROFILE_INDEX_UNAVAILABLE", with_index.error_code
    assert set((with_index.details or {})) == {"side", "index_type", "declared_type"}, (
        with_index.details
    )


# ---------------------------------------------------------------------------
# §6 architect review: plan-conformance corrections
# ---------------------------------------------------------------------------


def _cache_plan_context():
    """Plan context including an indexable document cache, for join fixtures."""
    depends_on, by_key = _plan_context()
    by_key = dict(by_key)
    by_key["CACHE"] = IntegrationComponentSpec(
        key="CACHE", type="documentcache", action="create", name="CACHE",
        config={"component_name": "CACHE",
                "indexes": [{"index_id": 1, "keys": [{"id": 1, "name": "a (Root/a)"}]}]},
    )
    return depends_on + ["CACHE"], by_key


def _join(**over):
    join = {"document_cache_id": "$ref:CACHE", "cache_index": 1, "join_id": 1,
            "src_parent_key": "1",
            "key_values": [{"cache_key_id": 1, "cache_key_name": "a (Root/a)",
                            "src_link_key": "2"}]}
    join.update(over)
    return join


@pytest.mark.parametrize("map_type", ["direct", "function"])
def test_a_map_document_cache_join_is_a_cache_READ(map_type):
    """§6 P1. `document_cache_joins` were never inspected, so a map carrying one
    reported reading nothing — on BOTH routes.

    The repository already owns this fact: `cache_property_lineage` records one
    cache read per join. Deriving map effects without asking the joins made this
    module a second, incomplete model of a fact that had an owner — the defect
    class this issue exists to remove, reproduced inside the fix for it.
    """
    depends_on, by_key = _cache_plan_context()
    overrides = {"document_cache_joins": [_join()]}
    if map_type == "function":
        overrides["function_mappings"] = [_accepted("dynamic_process_property_set")]
    config = _valid_map_config(map_type, **overrides)
    reads, writes, _replay = derive_map_effect(
        config, depends_on=depends_on, components_by_key=by_key)
    assert ("cache", "$ref:CACHE") in reads, (map_type, reads)
    if map_type == "function":
        assert ("dpp", "OUT") in writes, writes
    # CONTROL: the same map without the join records no cache read.
    plain = _valid_map_config(map_type, **{k: v for k, v in overrides.items()
                                           if k != "document_cache_joins"})
    assert derive_map_effect(
        plain, depends_on=depends_on, components_by_key=by_key)[0] == ()


def test_an_unrepresentable_join_makes_the_whole_map_opaque():
    """§6 eval-2 F4. Skipping such a join published a PARTIAL effect as EXACT.

    An externally-written join, and a literal (non-`$ref`) cache id, cannot be
    modelled: a contract read carries no "externally satisfied" flag and lineage
    treats every contracted read as strict, so recording the read would be fatal
    on a flow that runs fine. Skipping it instead bought a true-but-incomplete
    read set and then served it as exact — a map that joins a cache reported
    reading nothing, and a caller declaration matching that omission was
    trusted. The plan's rule is the one applied everywhere else in this
    derivation: no partial effect is treated as complete.
    """
    depends_on, by_key = _cache_plan_context()
    for label, join in (
        ("external_writer", _join(external_writer=True)),
        ("literal cache id", dict(_join(), document_cache_id="LITERAL-CACHE-ID")),
    ):
        config = _valid_map_config("direct", document_cache_joins=[join])
        assert derive_map_effect(
            config, depends_on=depends_on, components_by_key=by_key) is None, label

    # CONTROL: a representable join still derives its read exactly, so "opaque"
    # is a property of the unmodellable join and not of joins in general.
    config = _valid_map_config("direct", document_cache_joins=[_join()])
    reads, _writes, _replay = derive_map_effect(
        config, depends_on=depends_on, components_by_key=by_key)
    assert ("cache", "$ref:CACHE") in reads, reads


def test_a_subprocess_read_the_child_satisfies_is_not_required_of_the_caller():
    """§6 P1(a). Reporting it made a valid payload invalid purely by declaring
    the child's truthful summary, so the only way to stay green was to omit the
    declaration — which costs exactly what the channel exists for."""
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    values = [{"value_type": "static", "value": "v"}]
    read_p = [{"value_type": "dpp", "property_name": "P"}]
    src = {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"}

    satisfied = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        src, {"kind": "set_dpp", "name": "P", "source_values": values},
        {"kind": "set_ddp", "name": "D", "source_values": read_p},
        {"kind": "return_documents"}]}})
    reads, writes, _ = derive_subprocess_effect(satisfied).effect
    assert ("dpp", "P") not in reads, reads
    assert ("dpp", "P") in writes

    # CONTROL: the same read with NO preceding write IS required of the caller.
    unsatisfied = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        src, {"kind": "set_ddp", "name": "D", "source_values": read_p},
        {"kind": "return_documents"}]}})
    assert ("dpp", "P") in derive_subprocess_effect(unsatisfied).effect[0]


def test_a_subprocess_that_writes_a_cache_is_not_replay_safe():
    """§6 P1(c). Re-running the child would write the cache twice.

    #184 amendment 3: a child that writes a cache must stage the write as a branch
    leg (or catch) TERMINAL. Add to Cache hands on no documents, so the earlier
    child's `cache_put` then `cache_get` on one path ran a read that never executes,
    and the model now refuses it. The read moves to a later leg.

    A second, connector-free pair pins the verdict to the cache write itself: a
    connector makes a child replay-unsafe on its own, so the source-led child could
    never show that the write mattered.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "branch", "legs": [
            {"steps": [], "terminal": {"kind": "cache_put", "cache_ref": "$ref:DC"}},
            {"steps": [{"kind": "cache_get", "cache_ref": "$ref:DC"}],
             "terminal": {"kind": "stop"}},
        ]}]}})
    _reads, writes, replay_safe = derive_subprocess_effect(child).effect
    assert ("cache", "$ref:DC") in writes
    assert replay_safe is False

    def _connector_free(first_leg_terminal):
        return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
            {"kind": "branch", "legs": [
                {"steps": [{"kind": "message", "text": "stage"}],
                 "terminal": first_leg_terminal},
                {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}},
            ]}]}})

    _reads, writes, replay_safe = derive_subprocess_effect(
        _connector_free({"kind": "cache_put", "cache_ref": "$ref:DC"})).effect
    assert ("cache", "$ref:DC") in writes
    assert replay_safe is False
    # CONTROL: the same connector-free child ending that leg on a stop instead is
    # replay-safe, so the verdict above comes from the cache write.
    _reads, writes, replay_safe = derive_subprocess_effect(
        _connector_free({"kind": "stop"})).effect
    assert ("cache", "$ref:DC") not in writes
    assert replay_safe is True


def test_a_subprocess_that_removes_a_cache_is_not_replay_safe():
    """#184 amendment 3: a whole-cache removal mutates the cache as a write does, so
    re-running the child would clear it again.

    A removal establishes no content, so the must-write set stays empty and only the
    replay verdict moves. Connector-free for the reason the cache-write test gives: a
    connector makes a child replay-unsafe on its own. The removal is a Branch-leg
    TERMINAL, its only legal placement; the control ends the same leg on a stop.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    def _child(first_leg_terminal):
        return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
            {"kind": "branch", "legs": [
                {"steps": [{"kind": "message", "text": "stage"}], "terminal": first_leg_terminal},
                {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}},
            ]}]}})

    _reads, writes, replay_safe = derive_subprocess_effect(
        _child({"kind": "cache_remove", "cache_ref": "$ref:DC"})).effect
    assert writes == ()
    assert replay_safe is False
    _reads, writes, replay_safe = derive_subprocess_effect(_child({"kind": "stop"})).effect
    assert writes == ()
    assert replay_safe is True


def test_a_child_with_an_uninspectable_step_is_INERT_not_exact_empty():
    """§6 P1(d). An exact-empty summary for an uninspectable child was an unsound
    ACCEPTANCE — it asserted "this child touches nothing" about contents nobody
    read, and a declaration matching that fabrication was then trusted."""
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    # A `map` is uninspectable in the only sense that matters here: its STATE
    # effect is knowable only through a typed contract, which a child summary
    # does not carry. (`connector` is deliberately NOT this case — it does I/O
    # but attributes no state key, so it stays inspectable and is handled on
    # the replay axis instead.)
    opaque = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "return_documents"}]}})
    assert derive_subprocess_effect(opaque).effect is None
    # CONTROL: an inspectable child still derives, so INERT is about the opaque
    # step rather than about derivation having stopped working.
    plain = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "set_dpp", "name": "P",
         "source_values": [{"value_type": "static", "value": "v"}]},
        {"kind": "return_documents"}]}})
    # replay_safe is False: the child contains a connector, whose repetition is
    # observable outside the process.
    assert derive_subprocess_effect(plain).effect == ((), (("dpp", "P"),), False)


def test_declaration_families_hash_the_same_in_any_authored_order():
    """§6 §6. These tuples enter the payload the semantic hash covers, so two
    requests declaring the SAME effects in a different order produced different
    plan and compile hashes and forced a re-plan that established nothing.

    Stage-2 r9 P2 moved WHERE that is enforced. Canonicalising by reordering the
    parsed request bought hash stability with pointer fidelity: the resolver
    enumerates these same tuples to build `/effect_declarations/<family>/<index>`
    diagnostics, so the caller was sent to whichever item the sort put at that
    position. Both properties hold now, at their own seams.
    """
    a = ProcessIREffectDeclarationsV1(external_writers=(
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:B"),
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:A")))
    b = ProcessIREffectDeclarationsV1(external_writers=(
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:A"),
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:B")))
    # the HASH INPUT is order-independent ...
    assert a.canonical_payload() == b.canonical_payload()
    # ... while the request still reads back as the caller wrote it.
    assert [w.cache_ref for w in a.external_writers] == ["$ref:B", "$ref:A"]
    assert [w.cache_ref for w in b.external_writers] == ["$ref:A", "$ref:B"]


def test_a_finding_points_at_the_index_the_caller_actually_authored():
    """The r9 P2 regression, at the seam that produces the pointer.

    `$ref:UNBOUND` names nothing in the root, so the SECOND authored writer is
    the invalid one. Sorting the request first moved it to index 0 and the
    caller was sent to edit the declaration that was fine.
    """
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "cache_get", "cache_ref": "$ref:ZCACHE"},
        {"kind": "return_documents"}]}})
    declarations = ProcessIREffectDeclarationsV1(external_writers=(
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:ZCACHE"),
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:UNBOUND")))
    resolution = resolve_process_ir_effect_declarations(
        [("p", root)], declarations, _symbols(), [])
    unbound = [f for f in resolution.findings if f.reason == "unbound"]
    assert len(unbound) == 1, resolution.findings
    assert unbound[0].path == "/effect_declarations/external_writers/1", unbound[0].path


def test_the_public_script_language_matches_the_compilers_own():
    """§6 §6. Accepting any non-empty string let a declaration name a language the
    authored step cannot carry, surfacing only as a failed digest lookup later."""
    import typing

    from boomi_mcp.models.authoring_workflow import (
        ProcessIRScriptLanguageV1, _script_languages,
    )

    assert set(typing.get_args(ProcessIRScriptLanguageV1)) == set(_script_languages())
    with pytest.raises(Exception):
        ProcessIRScriptEffectDeclarationV1(
            language="python", source_sha256="sha256:" + "a" * 64,
            effect=ProcessIRStateEffectDeclarationV1())


def test_a_declared_map_effect_reaches_compile_and_emit_on_the_legacy_topology():
    """§6 §7. The audit record claimed NO map_ref compiles through the public
    path, and every checked-in test drove resolvers directly or substituted a
    fake — so the claim was never contradicted by coverage.

    It is false. The bracketed `connector_call` form is blocked by call-pair
    profile checking, but the LEGACY `source -> map_ref -> return_documents` form
    deliberately bypasses that check, and compiles. This drives a real declared
    map effect through resolve -> compile -> emit on that topology.
    """
    import sys as _sys
    from pathlib import Path as _P

    _here = str(_P(__file__).resolve().parent)
    if _here not in _sys.path:
        _sys.path.insert(0, _here)
    from _wave_gate_golden_corpus import error_symbols

    from boomi_mcp.categories.components.process_graph_verifier import verify_process_graph
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1
    from boomi_mcp.compiler.process_ir.emitter_registry import emit_process
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1

    symbols = error_symbols(
        ComponentSymbolV1(ref="$ref:MAP", component_id="m-1", component_type="transform.map"))
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "return_documents"}]}})

    depends_on, by_key = _plan_context()
    map_spec = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="create", name="M12.16 map",
        depends_on=depends_on,
        config=_valid_map_config("function", function_mappings=[
            _accepted("dynamic_process_property_set")]),
    )
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP",
            effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))

    resolution = resolve_process_ir_effect_declarations(
        [("p", root)], declarations, symbols, _components(map_spec), conflict_policy="fail")
    assert resolution.ok, resolution.findings
    assert resolution.inert == (), "the declaration went inert — it establishes nothing"
    capabilities = resolution.capabilities_by_root["p"]
    assert capabilities.map_effect("$ref:MAP").writes == (("dpp", "OUT"),)

    # ...and the SAME context reaches a real compile, which then emits.
    _cfg, plan = compile_process_ir_v1(root, symbols, capabilities=capabilities)
    xml = emit_process(plan, symbols).process_xml
    assert "<bns:" in xml or "shapetype" in xml
    assert not verify_process_graph(xml).get("errors")

    # CONTROL: without the declaration the same root still compiles, so the
    # assertion above is about the effect arriving rather than about the compile.
    _cfg2, plan2 = compile_process_ir_v1(root, symbols)
    assert emit_process(plan2, symbols).process_xml == xml


# ---------------------------------------------------------------------------
# Stage-2 r9 P1 — the summary is read off the lineage walk, not a second scan
# ---------------------------------------------------------------------------


def _control_only_child(arm_steps):
    """A connector-free root: exactly one Decision and nothing else (#141)."""
    return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "decision", "label": "d", "comparison": "equals",
         "left": {"value_type": "static", "static_value": "a"},
         "right": {"value_type": "static", "static_value": "b"},
         "true_arm": {"steps": arm_steps, "terminal": {"kind": "stop"}},
         "false_arm": {"steps": [], "terminal": {"kind": "stop"}}}]}})


def test_a_read_inside_a_control_body_is_still_required_of_the_caller():
    """The r9 P1 regression: a root-spine-only scan reported requiring nothing.

    A child that reads `dpp:K` inside a Decision arm genuinely depends on its
    caller establishing K. The scan this replaces matched only `/body/steps/N`,
    so the read vanished — and BOTH directions were then wrong: a caller
    declaring the truthful read was rejected as a content mismatch, while a
    caller declaring nothing matched the fabricated empty summary and was
    trusted. The dependency disappeared from the strict classifiers either way.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    child = _control_only_child([
        {"kind": "set_dpp", "name": "OUT",
         "source_values": [{"value_type": "dpp", "property_name": "K"}]}])
    reads, _writes, _replay = derive_subprocess_effect(child).effect
    assert reads == (("dpp", "K"),), reads


def test_a_read_the_child_satisfies_itself_is_not_required_of_the_caller():
    """CONTROL for the test above, in the opposite direction.

    Without this, a derivation that simply reported EVERY read would pass the
    regression test while making every self-contained child's declaration
    impossible to write truthfully.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    child = _control_only_child([
        {"kind": "set_dpp", "name": "K",
         "source_values": [{"value_type": "static", "value": "v"}]},
        {"kind": "set_dpp", "name": "OUT",
         "source_values": [{"value_type": "dpp", "property_name": "K"}]}])
    reads, _writes, _replay = derive_subprocess_effect(child).effect
    assert reads == (), reads


def test_a_write_on_one_decision_arm_is_never_a_guarantee():
    """The two axes approximate in OPPOSITE directions.

    Reads are a MAY set and writes are a MUST set. A derivation that used one
    lattice for both would have to be wrong on one of them.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    child = _control_only_child([
        {"kind": "set_dpp", "name": "ARM_ONLY",
         "source_values": [{"value_type": "static", "value": "v"}]}])
    _reads, writes, _replay = derive_subprocess_effect(child).effect
    assert writes == (), writes


def test_a_connector_anywhere_makes_the_child_replay_unsafe():
    """Replay safety is a MAY property: I/O on any path is observable."""
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "set_dpp", "name": "P",
         "source_values": [{"value_type": "static", "value": "v"}]},
        {"kind": "return_documents"}]}})
    assert derive_subprocess_effect(child).effect[2] is False
    # CONTROL: the same child without the connector IS replay-safe, so the flag
    # is about the connector rather than pinned False for everything.
    assert derive_subprocess_effect(_control_only_child([
        {"kind": "set_dpp", "name": "P",
         "source_values": [{"value_type": "static", "value": "v"}]}])).effect[2] is True


def test_the_inspectable_and_opaque_child_kinds_partition_the_vocabulary():
    """The allowlist is pinned BIDIRECTIONALLY to the compiler's own union.

    The denylist this replaces named `connector_call` and silently missed
    `connector` — the kind a `source`/`target` step actually lowers to — so the
    most common child shape was summarised rather than refused. A hand-written
    set on either side can drift the same way; this fails instead, on both a
    kind added to the compiler and a kind dropped from it.
    """
    import typing

    from boomi_mcp.authoring.process_ir_effects import INSPECTABLE_CHILD_KINDS
    from boomi_mcp.compiler.process_ir import contracts as C

    vocabulary = set()
    for member in typing.get_args(typing.get_args(C.CfgSemanticV1)[0]):
        annotation = member.model_fields["semantic_kind"].annotation
        vocabulary.update(typing.get_args(annotation))
    assert vocabulary, "no semantic kinds discovered — the probe itself is vacuous"

    # The kinds a typed CONTRACT can make inspectable — decided per NODE by the
    # lineage authority, never per kind. Gating them at the kind level
    # short-circuited that check, so a child map with a verified contract
    # stayed opaque and the contract bought nothing.
    from boomi_mcp.authoring.process_ir_effects import CONTRACT_GATED_CHILD_KINDS

    opaque = set(CONTRACT_GATED_CHILD_KINDS)
    assert opaque == {"map", "data_process", "process_call"}, opaque
    assert INSPECTABLE_CHILD_KINDS | opaque == vocabulary, (
        "unclassified kinds: {0}".format(
            vocabulary ^ (INSPECTABLE_CHILD_KINDS | opaque)))
    assert not (INSPECTABLE_CHILD_KINDS & opaque)

    # ... and the per-node gate is real in BOTH directions.
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    def data_process_child(steps):
        return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
            {"kind": "source", "connection_ref": "$ref:CONN",
             "operation_ref": "$ref:GETOP"},
            {"kind": "data_process", "steps": steps},
            {"kind": "return_documents"}]}})

    pure = data_process_child([{
        "operation": "split_documents", "profile_type": "json",
        "profile_ref": "$ref:PROF", "link_element_key": "k",
        "link_element_name": "n"}])
    assert derive_subprocess_effect(pure).effect is not None
    scripted = data_process_child([{
        "operation": "custom_scripting", "language": "groovy2", "script": "x"}])
    assert derive_subprocess_effect(scripted).effect is None


def test_every_effect_authority_row_names_its_own_authority():
    """Stage-2 r9 P2. All five rows were served as `runtime.process_ir_models`.

    That module carries the declaration SHAPE and none of these facts: map
    effects come from the map-function registry, script effects from the vetted
    registry, subprocess effects from inspecting the child. A served `source_id`
    is a claim about provenance, and a wrong one sends a caller to the wrong
    place to verify it — the same defect `_SEMANTIC_RULE_SOURCES` was
    introduced to fix, recurring in the generated rows.

    Totality is the load-bearing half: without it a family added to
    `effect_authority_rows()` would inherit whatever the lookup defaulted to.
    """
    from boomi_mcp.authoring.process_ir_effects import effect_authority_rows
    from boomi_mcp.authoring.process_ir_projection import (
        SOURCE_MODELS,
        _EFFECT_AUTHORITY_SOURCES,
        _effect_authority_entries,
    )

    authorities = {authority for _family, authority in effect_authority_rows()}
    assert set(_EFFECT_AUTHORITY_SOURCES) == authorities, sorted(
        set(_EFFECT_AUTHORITY_SOURCES) ^ authorities)

    entries = _effect_authority_entries()
    assert len(entries) == len(authorities)
    served = {s.source_id for entry in entries for s in entry.sources}
    # The rows state facts about several DIFFERENT modules, so one shared source
    # for all of them is exactly the wrong answer.
    assert len(served) > 1, served
    assert SOURCE_MODELS not in served, served


def test_the_control_body_union_is_composed_from_the_linear_members():
    """QA-154-r9-07. Nothing pinned the composition: respelling the control
    union back to a duplicated literal Union passed the whole corpus.

    This catches DIVERGENCE, which is the risk that actually materialises — a
    second copy edited on one side only. It does NOT catch a faithful
    re-spelling, and cannot: a duplicate that still lists exactly these members
    in this order IS this union, and no runtime probe can tell them apart. The
    next edit to either side is what this test is waiting for.
    """
    import typing

    from boomi_mcp.models import process_ir as M

    linear = typing.get_args(typing.get_args(M.LinearNodeV1)[0])
    control = typing.get_args(typing.get_args(M.ControlBodyStepV1)[0])
    assert linear == M._LINEAR_MEMBERS, linear
    assert control == M._LINEAR_MEMBERS + (M.ConnectorCallNodeV1,), control


def test_a_persisted_property_makes_a_child_replay_unsafe():
    """QA-154-r9 mutation residue: deleting the persist check was invisible.

    A persisted process property outlives the execution, so re-running the
    child does not start from the same state.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    def child(persist):
        step = {"kind": "set_dpp", "name": "P",
                "source_values": [{"value_type": "static", "value": "v"}]}
        if persist:
            step["persist"] = True
        return _control_only_child([step])

    assert derive_subprocess_effect(child(True)).effect[2] is False
    # CONTROL: the same child without the flag stays replay-safe, so the check
    # is about persistence rather than pinned False for every set_property.
    assert derive_subprocess_effect(child(False)).effect[2] is True


def test_every_effect_authority_family_has_served_wording():
    """QA-154-r9 mutation residue: the prose map's fail-closed branch was never
    exercised, and the correspondence was pinned in NEITHER direction.

    A `raises` probe cannot pin it: the construction site now looks up TWO
    hand-written maps by the same generated authority token, so an unknown
    token raises from whichever is consulted first and the assertion passes
    whichever branch is broken. (Measured: making the prose lookup fail OPEN
    left a `pytest.raises(KeyError)` test green, because the sources lookup
    raised instead.) Totality, asserted per map, is what actually distinguishes
    them.
    """
    from boomi_mcp.authoring.process_ir_effects import effect_authority_rows
    from boomi_mcp.authoring.process_ir_projection import (
        _EFFECT_AUTHORITY_PROSE,
        _effect_authority_entries,
    )

    authorities = {authority for _family, authority in effect_authority_rows()}
    assert set(_EFFECT_AUTHORITY_PROSE) == authorities, sorted(
        set(_EFFECT_AUTHORITY_PROSE) ^ authorities)
    # ... and every row actually carries its wording through to the served entry.
    for entry in _effect_authority_entries():
        assert entry.summary.strip(), entry.contract_entry_id


def _linear_child(filler):
    """A child whose LAST stateful step reads a key nothing establishes."""
    steps = [{"kind": "source", "connection_ref": "$ref:CONN",
              "operation_ref": "$ref:GETOP"}]
    steps += [{"kind": "set_dpp", "name": "FILLER%d" % i,
               "source_values": [{"value_type": "static", "value": "v"}]}
              for i in range(filler)]
    steps.append({"kind": "set_dpp", "name": "OUT",
                  "source_values": [{"value_type": "dpp", "property_name": "LATE"}]})
    steps.append({"kind": "return_documents"})
    return parse_process_ir_v1(
        {"version": "1", "body": {"kind": "sequence", "steps": steps}})


def test_a_long_child_derives_exactly():
    """Stage-2 r10 P1, re-decided by #184 D12.

    The walk's depth bound was a hang guard, and inheriting it silently turned a
    partial answer into an exact-looking summary. So until D12 a child past the
    cutoff was served INERT rather than trusted. The controller is now iterative
    with no depth bound, so the same long child derives EXACTLY: its late read is
    required, and nothing past the old cutoff is lost. A root sequence has no
    length bound, so this is an ordinary long child, not a pathological one.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    reads, _writes, _replay = derive_subprocess_effect(_linear_child(5)).effect
    assert ("dpp", "LATE") in reads, reads

    summary = derive_subprocess_effect(_linear_child(400))
    assert summary.inert_reason is None, summary
    reads, _writes, _replay = summary.effect
    assert ("dpp", "LATE") in reads, reads


def test_the_lineage_walk_has_no_depth_bound():
    """#184 D12 withdrew the walk's truncation flag together with its cause.

    A caller that re-derived "was this too deep?" from the node count would be a
    second model of the walk's own bound. With no bound there is nothing left to
    model, and a 400-step child's late read is reported directly.
    """
    from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1
    from boomi_mcp.compiler.process_ir.semantic_validation.context import (
        prepare_validation_context,
    )
    from boomi_mcp.compiler.process_ir.semantic_validation.lineage import (
        LineageWalkV1,
        walk_lineage,
    )

    assert "truncated" not in LineageWalkV1._fields
    empty = SymbolTableV1(symbols=())
    walk = walk_lineage(prepare_validation_context(_linear_child(400), empty))
    assert ("dpp", "LATE") in walk.unestablished_reads, walk.unestablished_reads


def test_the_authority_prose_states_provenance_not_the_rule():
    """The authority sentence says WHERE a fact comes from; the rule says what
    it is. Keeping both statements of the rule is how they drifted apart.

    QA-154-r10-05: the first version of this guard required the authority prose
    to POINT AT the rule id. That was right while the authority was a separate
    served entry and became self-reference the moment the two were folded into
    one — and the guard then pinned the self-pointer in place. It now checks the
    property the fold actually needs.
    """
    from boomi_mcp.authoring.process_ir_projection import (
        _EFFECT_AUTHORITY_PROSE,
        _EFFECT_FAMILY_RULES,
        _effect_authority_entries,
    )

    prose = _EFFECT_AUTHORITY_PROSE["server-inspection:child-process-ir"]
    # the claims that went stale when the derivation changed
    assert "root sequence" not in prose, prose
    assert "a call, a script, a map" not in prose, prose
    # no entry may cross-reference ITSELF
    for entry in _effect_authority_entries():
        assert entry.contract_entry_id not in entry.summary, entry.contract_entry_id
        assert entry.contract_entry_id not in entry.related_entry_ids, entry.contract_entry_id
    # every authority sentence names an authority rather than restating a rule
    for authority, text in _EFFECT_AUTHORITY_PROSE.items():
        assert "authority" in text.lower() or "INERT" in text or "inert" in text, authority
    assert set(_EFFECT_FAMILY_RULES.values()) == {
        e.contract_entry_id for e in _effect_authority_entries()}



def test_a_registry_authority_is_served_as_a_registry():
    """Stage-2 r10 P2. Source id was derived; provenance stayed hardcoded.

    They are one fact about the authority, so an entry citing a registry while
    labelled as coming from a runtime model is internally contradictory.
    """
    from boomi_mcp.authoring.process_ir_effects import effect_authority_rows
    from boomi_mcp.authoring.process_ir_projection import (
        _EFFECT_AUTHORITY_SOURCES,
        _effect_authority_entries,
    )

    authorities = {authority for _family, authority in effect_authority_rows()}
    assert set(_EFFECT_AUTHORITY_SOURCES) == authorities

    by_source = {}
    for entry in _effect_authority_entries():
        for source in entry.sources:
            by_source[source.source_id] = source.provenance
    for source_id, provenance in by_source.items():
        expected = "runtime_registry" if "registry" in source_id else "runtime_model"
        assert provenance == expected, (source_id, provenance)
    # Non-vacuity: at least one of each kind is actually served.
    assert set(by_source.values()) == {"runtime_registry", "runtime_model"}, by_source


def test_every_inert_reason_is_reachable_and_served():
    """Stage-2 r12 P2. The reason table sat BESIDE the branches, not behind them.

    The r11 fix read as derived — a published list the rule composed its
    sentence from — but nothing emitted the tokens. Every refusal was an
    indistinguishable `None` to its caller, one refusal path had no row at all,
    and this test "checked" the others by asserting `is None`, which any
    refusal satisfies. A branch added or removed still left the served rule
    stale with every test green.

    Now each branch RETURNS its reason, so the assertions below distinguish
    them: a witness per reason checking the exact token, and the reverse
    direction — every token a witness produces must be served.
    """
    from boomi_mcp.authoring import process_ir_effects as E

    witnesses = {
        E.INERT_UNINSPECTABLE_STEP: parse_process_ir_v1(
            {"version": "1", "body": {"kind": "sequence", "steps": [
                {"kind": "source", "connection_ref": "$ref:CONN",
                 "operation_ref": "$ref:GETOP"},
                {"kind": "map_ref", "map_ref": "$ref:MAP"},
                {"kind": "return_documents"}]}}),
    }
    for token, child in witnesses.items():
        summary = E.derive_subprocess_effect(child)
        assert summary.effect is None and summary.inert_reason == token, (
            token, summary.inert_reason)

    # There is deliberately NO reason for a lowering failure. That is a
    # COMPILER defect, which `semantic_validation.context` requires to escape
    # rather than become a report entry, so it must not be served as an
    # authored inert case. The branch that once caught it needed a
    # monkeypatched raise to witness at all — which was the tell.

    # `bare_reference` is raised by the RESOLVER, where a declaration names a
    # child with no authored root, so its witness is a resolution.
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "process_call", "process_ref": "$ref:CHILD"}]}})
    from boomi_mcp.models.authoring_workflow import (
        ProcessIRSubprocessEffectDeclarationV1,
    )
    declarations = ProcessIREffectDeclarationsV1(subprocess_effects=(
        ProcessIRSubprocessEffectDeclarationV1(
            process_ref="$ref:CHILD", effect=_effect()),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", root)], declarations, _symbols(), [])
    assert resolution.inert == ("/effect_declarations/subprocess_effects/0",)

    # `reused` is raised by the RESOLVER too (#184 wave review): the child IS authored in this
    # request, and apply reuses an existing process for it, so its submitted body is not inspected.
    child = _linear_child(5)
    authored = resolve_process_ir_effect_declarations(
        [("p", root), ("CHILD", child)], declarations, _symbols(), [],
        child_roots={"$ref:CHILD": child})
    assert "/effect_declarations/subprocess_effects/0" not in authored.inert
    reused = resolve_process_ir_effect_declarations(
        [("p", root), ("CHILD", child)], declarations, _symbols(), [],
        child_roots={"$ref:CHILD": child}, opaque_roots=frozenset({"CHILD"}))
    assert reused.inert == ("/effect_declarations/subprocess_effects/0",)

    # CONTROL: a child matching no reason derives, so "inert" is a property of
    # these cases and not of the derivation being broken.
    assert E.derive_subprocess_effect(_linear_child(5)).effect is not None

    # Every reason is served, and every served reason is one the code emits.
    served = dict(E.subprocess_inert_reasons())
    emitted = set(witnesses) | {E.INERT_BARE_REFERENCE, E.INERT_REUSED}
    assert set(served) == emitted, sorted(set(served) ^ emitted)

    from boomi_mcp.authoring.process_ir_projection import _SEMANTIC_RULES
    rule = next(r for r in _SEMANTIC_RULES
                if r[0] == "semantic_rule.effect.subprocess_inspection")
    for wording in served.values():
        assert wording in rule[3], wording


# ---------------------------------------------------------------------------
# §6 eval-2 F3 — identity is the COMPONENT, not the spelling
# ---------------------------------------------------------------------------


def _aliased_symbols():
    """`$ref:MAP` and `$ref:MAP_ALIAS` name ONE component.

    `SymbolTableV1` states that two refs sharing a `component_id` are allowed
    (intentional reuse), so this table is legal, not contrived.
    """
    base = list(_symbols().symbols)
    base.append(ComponentSymbolV1(
        ref="$ref:MAP_ALIAS", component_id="m-1", component_type="transform.map"))
    return SymbolTableV1(symbols=tuple(base))


def test_a_declaration_binds_by_component_identity_not_by_spelling():
    """§6 eval-2 F3. Raw string equality rejected a legal alias as `unbound`.

    The plan requires identity through the symbol table and canonical component
    identity, with internal rows rebound to each root's own occurrence
    spelling. Declaring `$ref:MAP` while the root spells it `$ref:MAP_ALIAS`
    named a real component and a real occurrence of it, and the resolver said
    the declaration was about nothing.
    """
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP_ALIAS"},
        {"kind": "return_documents"}]}})
    # a direct map derives an empty, replay-SAFE effect
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(replay_safe=True)),))
    components = _components(IntegrationComponentSpec(
        key="MAP", type="transform.map", depends_on=["SP", "TP"],
        config=_valid_map_config("direct")))

    resolution = resolve_process_ir_effect_declarations(
        [("p", root)], declarations, _aliased_symbols(), components,
        conflict_policy="fail")
    assert resolution.ok, resolution.findings
    rows = resolution.capabilities_by_root["p"].map_effects
    # REBOUND to the root's own spelling: lineage looks the contract up by the
    # NODE's ref, so a row carrying the declaration's spelling would bind to
    # nothing at the point of use.
    assert [r.map_ref for r in rows] == ["$ref:MAP_ALIAS"], rows


def test_an_unrelated_ref_still_does_not_bind():
    """CONTROL for the test above. Widening identity must not bind everything.

    Without this, a resolver that simply stopped checking identity would pass
    the alias test while accepting declarations about components the root never
    mentions.
    """
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP_ALIAS"},
        {"kind": "return_documents"}]}})
    symbols = SymbolTableV1(symbols=tuple(list(_aliased_symbols().symbols) + [
        ComponentSymbolV1(ref="$ref:OTHER_MAP", component_id="m-2",
                          component_type="transform.map")]))
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:OTHER_MAP", effect=_effect(replay_safe=True)),))
    resolution = resolve_process_ir_effect_declarations(
        [("p", root)], declarations, symbols,
        _components(IntegrationComponentSpec(
            key="OTHER_MAP", type="transform.map", depends_on=["SP", "TP"],
            config=_valid_map_config("direct"))),
        conflict_policy="fail")
    assert not resolution.ok
    assert [f.reason for f in resolution.findings] == ["unbound"], resolution.findings


# ---------------------------------------------------------------------------
# §6 eval-2 F1(a) — a child's required reads are PRECONDITIONS, not its defects
# ---------------------------------------------------------------------------


def _child_requiring_k():
    """A child that reads `dpp:K` and does not establish it itself."""
    return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [{
        "kind": "decision", "label": "d", "comparison": "equals",
        "left": {"value_type": "static", "static_value": "a"},
        "right": {"value_type": "static", "static_value": "b"},
        "true_arm": {"steps": [{"kind": "set_dpp", "name": "OUT",
                     "source_values": [{"value_type": "dpp", "property_name": "K"}]}],
                     "terminal": {"kind": "stop"}},
        "false_arm": {"steps": [], "terminal": {"kind": "stop"}}}]}})


def test_a_childs_required_read_is_demanded_of_the_caller_not_of_the_child():
    """§6 eval-2 F1(a). Every root is validated independently from EMPTY state.

    So a child whose whole purpose is to consume caller-supplied state reported
    read-before-write against ITSELF, and no request carrying a non-empty
    required-reads summary could plan — the channel contradicted its own
    meaning. The server derives those reads precisely to say "the caller owes
    these", and the caller is separately checked for them at the call site, so
    seeding them as the child's entry state demands nothing new.
    """
    from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import (
        validate_process_ir,
    )
    from boomi_mcp.models.authoring_workflow import (
        ProcessIRSubprocessEffectDeclarationV1,
    )

    child = _child_requiring_k()
    assert derive_subprocess_effect(child).effect == ((("dpp", "K"),), (), True)

    parent = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "process_call", "process_ref": "$ref:CHILD"}]}})
    declarations = ProcessIREffectDeclarationsV1(subprocess_effects=(
        ProcessIRSubprocessEffectDeclarationV1(
            process_ref="$ref:CHILD",
            effect=_effect(reads=[("dpp", "K")], replay_safe=True)),))
    roots = [("parent", parent), ("CHILD", child)]
    resolution = resolve_process_ir_effect_declarations(
        roots, declarations, _symbols(), [],
        child_roots={"$ref:CHILD": child, "CHILD": child})
    assert resolution.ok, resolution.findings
    assert resolution.capabilities_by_root["CHILD"].established_at_entry == (
        ("dpp", "K"),)

    reports = {
        key: validate_process_ir(
            ir, _symbols(), capabilities=resolution.capabilities_by_root.get(key))
        for key, ir in roots
    }
    # The child is CORRECT — it simply has a precondition.
    assert reports["CHILD"].errors == (), reports["CHILD"].errors
    # ... and the demand lands on the caller, which is who can satisfy it.
    assert any("READ_BEFORE_WRITE" in e.code for e in reports["parent"].errors), (
        reports["parent"].errors)


def test_a_root_nobody_calls_still_starts_from_empty_state():
    """CONTROL. Preconditions are seeded ONLY for a root some caller calls.

    Without this, a resolver that seeded every root — or seeded unconditionally
    — would pass the test above while silently excusing a genuine
    read-before-write in a top-level process.
    """
    from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import (
        validate_process_ir,
    )

    child = _child_requiring_k()
    resolution = resolve_process_ir_effect_declarations(
        [("standalone", child)], ProcessIREffectDeclarationsV1(), _symbols(), [])
    assert resolution.ok, resolution.findings
    caps = resolution.capabilities_by_root["standalone"]
    assert caps is None or caps.established_at_entry == ()
    report = validate_process_ir(child, _symbols(), capabilities=caps)
    assert any("READ_BEFORE_WRITE" in e.code for e in report.errors), report.errors


# ---------------------------------------------------------------------------
# #179 (absorbed into #154) — thread literal profile indexes into the gate
# ---------------------------------------------------------------------------


def _literal_index_context():
    """`(depends_on, components_by_key, uuids, indexes)` for literal endpoints.

    The index is built by the PROFILE BUILDER's own `build_field_index`, not
    hand-modelled here: a fixture index invented by the test would prove the
    gate agrees with the test rather than with the plan.
    """
    from boomi_mcp.categories.components.builders.json_profile_builder import (
        JSONGeneratedProfileBuilder,
    )

    depends_on, by_key = _plan_context()
    source_uuid = "aaaaaaaa-1111-1111-1111-111111111111"
    target_uuid = "bbbbbbbb-2222-2222-2222-222222222222"
    indexes = {
        uuid: {
            "profile_component_type": "profile.json",
            "field_index_by_path": JSONGeneratedProfileBuilder.build_field_index(
                by_key[key].config),
        }
        for uuid, key in ((source_uuid, "SP"), (target_uuid, "TP"))
    }
    return depends_on, by_key, (source_uuid, target_uuid), indexes


def _literal_map(**over):
    _d, _b, (source_uuid, target_uuid), _i = _literal_index_context()
    return dict(_valid_map_config("direct"), source_profile_id=source_uuid,
                target_profile_id=target_uuid, **over)


def _derive_literal(config, indexes):
    depends_on, by_key, _u, _i = _literal_index_context()
    return derive_map_effect(dict(config), name="MAP", depends_on=depends_on,
                             components_by_key=by_key, literal_indexes=indexes)


def test_a_literal_profile_map_is_answered_when_its_indexes_are_supplied():
    """#179. With indexes threaded in, the deferral branch is not reached.

    The effect gate asks the plan's own authority whether it would build the
    map. For a literal existing-profile UUID that authority answered "index
    unavailable" — an EARLY refusal that short-circuits every check ordered
    after it, and that also causes the authority to SKIP its index-conditional
    checks. #154 deferred that answer, so a map the plan refuses could derive a
    trusted effect.
    """
    _d, _b, _u, indexes = _literal_index_context()
    assert _derive_literal(_literal_map(), indexes) == ((), (), True)


def test_an_index_conditional_refusal_is_no_longer_masked():
    """#179 residue 2, the larger half: checks ordered BEFORE the deferral.

    The authority skips path-existence checks when the index is `None`, which is
    exactly the literal-UUID case, so ordering was never the whole mechanism. A
    map naming a `source_path` the profile does not contain is refused by the
    plan and must not derive.
    """
    import json as _json

    _d, _b, _u, indexes = _literal_index_context()
    mappings = _json.loads(_json.dumps(_valid_map_config("direct")["field_mappings"]))
    mappings[0] = dict(mappings[0], source_path="no/such/path")
    bad = _literal_map(field_mappings=mappings)

    assert _derive_literal(bad, indexes) is None
    # CONTROL: the same map with a path the profile DOES contain still derives,
    # so opacity is about the bad path and not about indexes making everything
    # opaque.
    assert _derive_literal(_literal_map(), indexes) == ((), (), True)
    # MUTATION WITNESS: dropping the threaded indexes re-opens the mask.
    assert _derive_literal(bad, None) is not None


def test_an_ordered_after_refusal_is_no_longer_masked():
    """#179 residue 1. `document_cache_joins` is validated AFTER the profile
    index lookup, so the early refusal hid it entirely.

    Now closed twice over: the joins are unmodellable here regardless of
    indexes (§6 eval-2 F4 made an unrepresentable join opaque), and with
    indexes the authority reaches its own joins check as well.
    """
    _d, _b, _u, indexes = _literal_index_context()
    bad = _literal_map(document_cache_joins="not-a-list")
    assert _derive_literal(bad, indexes) is None
    assert _derive_literal(bad, None) is None
    # CONTROL: the same map WITHOUT the malformed joins derives, so opacity is
    # about the joins and not about the literal endpoints. (A well-formed join
    # deriving its cache read is covered by
    # `test_an_unrepresentable_join_makes_the_whole_map_opaque`, which carries
    # the cache component that case needs in its context.)
    assert _derive_literal(_literal_map(), indexes) == ((), (), True)


def test_only_an_endpoint_nothing_can_resolve_is_still_deferred():
    """#179's remaining deferral, scoped by SUPPLIED indexes.

    Recorded correction. I first claimed #179's own criterion — "defer only when
    the refusal's details are exactly `{side}`" — did not separate the branches,
    citing a cell where `literal_indexes={uuid: "not-a-dict"}` also reports
    `{side}`. That claim was WRONG twice over: the real type-mismatch branch
    reports THREE keys (`declared_type`, `index_type`, `side`), and the cell I
    cited is a different branch that `IntegrationSpecV1` refuses to produce, so
    I was comparing one branch against itself. #179's criterion holds.

    The predicate shipped here is EQUIVALENT to it on every input the production
    resolver can produce, and is kept for a different reason than the one I
    first gave: it asks a question this call can answer from its own arguments —
    was an index supplied for this map's endpoints — instead of depending on the
    private detail SHAPE of another module's error.
    """
    from boomi_mcp.categories.components.builders.json_profile_builder import (
        JSONGeneratedProfileBuilder,
    )
    from boomi_mcp.categories.components.builders.transform_map_validation import (
        validate_transform_map,
    )

    depends_on, by_key, (source_uuid, _target_uuid), _indexes = _literal_index_context()
    config = _literal_map()
    index = JSONGeneratedProfileBuilder.build_field_index(by_key["SP"].config)

    # PREMISE, stated correctly: the two branches ARE distinguishable by detail
    # set, which is why #179's criterion works.
    unresolvable = validate_transform_map(dict(config), depends_on + ["MAP"], by_key)
    assert set(unresolvable.details or {}) == {"side"}, unresolvable.details
    mistyped = validate_transform_map(
        dict(config), depends_on + ["MAP"], by_key,
        literal_indexes={source_uuid: {
            "component_id": source_uuid, "profile_component_type": "profile.xml",
            "field_index_by_path": index}})
    assert set(mistyped.details or {}) == {"declared_type", "index_type", "side"}, (
        mistyped.details)

    # ...and the shipped predicate agrees with it on both.
    assert _derive_literal(config, None) is not None, "unresolvable endpoint defers"
    assert _derive_literal(config, {source_uuid: {
        "component_id": source_uuid, "profile_component_type": "profile.xml",
        "field_index_by_path": index}}) is None, "a mistyped index is a real refusal"



# ---------------------------------------------------------------------------
# Stage-2 r15 — three defects introduced by the §6 eval-2 batch
# ---------------------------------------------------------------------------


def test_a_routed_target_is_a_normal_exit():
    """Stage-2 r15 P1. The meet omitted a whole normal path and OVER-CLAIMED.

    A `target` ending a Branch leg or a Decision arm completes normally — the
    emission plan grows it a synthetic Stop — but its SEMANTIC KIND is
    `connector`, so classifying exits by kind skipped it. A Decision whose true
    arm routes to a target and whose false arm writes `dpp:P` then reported `P`
    as definitely written, and a trusted summary carrying that could suppress a
    real read-before-write downstream. Over-claiming is the one direction a
    guarantee must never take.
    """
    import json as _json

    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    fixture = _json.loads(io_read(
        "tests/fixtures/process_ir/issue154/source_target_return_documents.json"))
    source = fixture["body"]["steps"][0]
    target = [s for s in fixture["body"]["steps"] if s.get("kind") == "target"][0]
    write_p = {"kind": "set_dpp", "name": "P",
               "source_values": [{"value_type": "static", "value": "v"}]}

    def child(true_steps):
        return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
            source, {"kind": "decision", "label": "d", "comparison": "equals",
                     "left": {"value_type": "static", "static_value": "a"},
                     "right": {"value_type": "static", "static_value": "b"},
                     "true_arm": {"steps": true_steps, "terminal": target},
                     "false_arm": {"steps": [write_p],
                                   "terminal": {"kind": "stop"}}}]}})

    # the routed path does NOT write P, so P is no guarantee
    _reads, writes, _replay = derive_subprocess_effect(child([])).effect
    assert ("dpp", "P") not in writes, writes
    # CONTROL: when the routed path DOES write it, it is a guarantee — so the
    # fix counts that exit rather than merely ignoring targets.
    _reads, writes, _replay = derive_subprocess_effect(child([write_p])).effect
    assert ("dpp", "P") in writes, writes


def test_a_caller_supplied_profile_index_survives_offline_planning():
    """Stage-2 r15 P1. Gating index resolution on a live client threw away
    indexes the CALLER supplied.

    The shared resolver checks `profile_indexes_by_component_id` BEFORE
    attempting discovery, and its discovery helper already returns None on any
    failure — so a null client still resolves everything the caller supplied.
    Discarding them sent offline planning back to the no-index deferral, where
    it could accept an effect for a map the caller's own index disproves.
    """
    from boomi_mcp.authoring.workflow import _literal_profile_indexes
    from boomi_mcp.categories.components.builders.json_profile_builder import (
        JSONGeneratedProfileBuilder,
    )

    _depends_on, by_key = _plan_context()
    uuid = "aaaaaaaa-1111-1111-1111-111111111111"
    index = JSONGeneratedProfileBuilder.build_field_index(by_key["SP"].config)

    class _Spec:
        components = [IntegrationComponentSpec(
            key="MAP", type="transform.map", depends_on=["SP", "TP"],
            config=dict(_valid_map_config("direct"), source_profile_id=uuid))]
        profile_indexes_by_component_id = {
            uuid: {"component_id": uuid, "profile_component_type": "profile.json",
                   "field_index_by_path": index}}

    class _Normalized:
        integration_spec = _Spec()

    resolved = _literal_profile_indexes(None, _Normalized())
    assert resolved and uuid in resolved, resolved
    assert sorted(resolved[uuid]["field_index_by_path"]) == sorted(index)


def test_two_declarations_naming_one_component_are_a_finding_not_a_crash():
    """Stage-2 r15 P2. Canonical binding made raw-ref uniqueness insufficient.

    The public model rejects duplicates by REFERENCE SPELLING, which stopped
    being the identity once binding went canonical: two legal aliases of one
    component passed that check, expanded to the same occurrence, and produced
    two rows carrying one binding key. The internal capabilities model rejects
    that correctly — with a pydantic error that escaped as a CRASH instead of a
    value-free finding on the caller's own payload.
    """
    symbols = _aliased_symbols()
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "return_documents"}]}})
    config = _valid_map_config("direct")
    components = _components(
        IntegrationComponentSpec(key="MAP", type="transform.map",
                                 depends_on=["SP", "TP"], config=config),
        IntegrationComponentSpec(key="MAP_ALIAS", type="transform.map",
                                 depends_on=["SP", "TP"], config=config))

    duplicate = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(replay_safe=True)),
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP_ALIAS", effect=_effect(replay_safe=True))))
    resolution = resolve_process_ir_effect_declarations(
        [("p", root)], duplicate, symbols, components, conflict_policy="fail")
    assert not resolution.ok
    assert [f.reason for f in resolution.findings] == ["duplicate-binding"]
    # the pointer addresses the SECOND declaration, which is the one to remove
    assert resolution.findings[0].path.endswith("/1"), resolution.findings[0].path

    # CONTROL: ONE declaration through the alias still binds and still rebinds
    # to the root's own spelling, so this is a duplicate check and not a ban.
    single = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP_ALIAS", effect=_effect(replay_safe=True)),))
    ok = resolve_process_ir_effect_declarations(
        [("p", root)], single, symbols, components, conflict_policy="fail")
    assert ok.ok, ok.findings
    assert [r.map_ref for r in ok.capabilities_by_root["p"].map_effects] == ["$ref:MAP"]


def test_a_branch_leg_routing_to_a_target_is_not_a_process_exit():
    """Stage-2 r16 P1. Branch legs run SEQUENTIALLY, Decision arms exclusively.

    Adding routed targets to a single global meet treated an early leg's end as
    an alternative process exit, so `[target]` followed by `[set dpp:P, stop]`
    lost `P` — meeting away a write that ALWAYS happens, and rejecting a
    truthful declaration. The distinction is the one the lattice already
    tracks: `leg` is non-None exactly inside a branch leg, and a Decision arm
    inherits its enclosing leg.

    All three cases must hold AT ONCE — this is the third revision of this
    rule, and each earlier one fixed one case by breaking another.
    """
    import json as _json

    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    fixture = _json.loads(io_read(
        "tests/fixtures/process_ir/issue154/source_target_return_documents.json"))
    source = fixture["body"]["steps"][0]
    target = [s for s in fixture["body"]["steps"] if s.get("kind") == "target"][0]
    write_p = {"kind": "set_dpp", "name": "P",
               "source_values": [{"value_type": "static", "value": "v"}]}

    def root(step):
        return parse_process_ir_v1({"version": "1", "body": {
            "kind": "sequence", "steps": [source, step]}})

    def decision(true_steps):
        return {"kind": "decision", "label": "d", "comparison": "equals",
                "left": {"value_type": "static", "static_value": "a"},
                "right": {"value_type": "static", "static_value": "b"},
                "true_arm": {"steps": true_steps, "terminal": target},
                "false_arm": {"steps": [write_p], "terminal": {"kind": "stop"}}}

    # 1. SEQUENTIAL: the later leg always runs, so its write IS guaranteed.
    branch = {"kind": "branch", "label": "b", "legs": [
        {"steps": [], "terminal": target},
        {"steps": [write_p], "terminal": {"kind": "stop"}}]}
    _r, writes, _s = derive_subprocess_effect(root(branch)).effect
    assert ("dpp", "P") in writes, writes

    # 2. EXCLUSIVE: the routed arm never writes it, so it is NOT guaranteed.
    _r, writes, _s = derive_subprocess_effect(root(decision([]))).effect
    assert ("dpp", "P") not in writes, writes

    # 3. EXCLUSIVE and both arms write it, so it IS guaranteed.
    _r, writes, _s = derive_subprocess_effect(root(decision([write_p]))).effect
    assert ("dpp", "P") in writes, writes


def test_the_exit_role_partition_is_total():
    """QA-154-r10-01. The exit rule is stated as an EXCLUSION, and must stay one.

    An inclusion list fails OPEN here: fewer exits in a meet means a larger
    result, so a role nobody listed silently promises writes a path never makes.
    That is how a routed `target` and then a staging `cache_put` were each
    missed. This pins the exclusion against the compiler's own vocabulary, so a
    seventh role forces a decision instead of defaulting to the unsafe side.

    #184 amendment 1 rule 7 (ledger row C20a): a terminal `process_call` completes
    its path too. Excluded, it let a process with one arm ending in a call that
    writes nothing promise what its other arm wrote.
    """
    import typing

    from boomi_mcp.compiler.process_ir import contracts as C
    from boomi_mcp.compiler.process_ir.semantic_validation.lineage import (
        _ABNORMAL_EXIT_ROLES,
    )

    roles = set(typing.get_args(C.CfgExitRoleV1))
    assert roles, "no exit roles discovered — the probe itself is vacuous"
    assert _ABNORMAL_EXIT_ROLES <= roles, _ABNORMAL_EXIT_ROLES - roles
    # everything else COMPLETES; which completions a Branch may meet together
    # is decided per compartment at the Branch, not by suppressing path ends.
    assert roles - _ABNORMAL_EXIT_ROLES == {
        "stop", "return_documents", "routed_target", "cache_stage", "process_call"}, roles


def _catch_terminal_child(catch_terminal_is_cache_put, catch_writes_k):
    """The catch-body fixture, with its terminal and writes varied.

    #184 amendment 3 retired the carrier this used to read,
    `issue154/catch_cache_put_exception.json`: its catch body had a `cache_put` STEP
    before the `exception` terminal. Add to Cache hands on no documents, so that
    exception never throws, and the model now refuses the shape. The replacement
    fixture is the same try/catch with an EMPTY catch prefix before the `exception`.
    The staging variant authors the `cache_put` as the catch TERMINAL, the only
    legal catch placement for a cache write.
    """
    import copy as _copy
    import json as _json

    fixture = _json.loads(io_read(
        "tests/fixtures/process_ir/issue184/catch_exception_without_cache_put.json"))
    write_k = {"kind": "set_dpp", "name": "K",
               "source_values": [{"value_type": "static", "value": "v"}]}
    doc = _copy.deepcopy(fixture)
    node = doc["body"]["steps"][0]
    node["try_body"]["steps"].append(write_k)
    if catch_terminal_is_cache_put:
        node["catch_body"]["terminal"] = {"kind": "cache_put", "cache_ref": "$ref:CACHE"}
    if catch_writes_k:
        node["catch_body"]["steps"].append(write_k)
    return parse_process_ir_v1(doc)


def test_a_catch_body_staging_a_cache_is_a_normal_exit():
    """QA-154-r10-01, the half `189923c` left open — and an OVER-claim.

    A catch body may terminate on a `cache_put`, whose exit role is
    `cache_stage`. Excluding that role on the ground that it is "a staging leg,
    not a process exit" is true of a Branch leg and FALSE here: the catch path
    completes. With it excluded only the try path was counted, so a key written
    ONLY in the try body was reported as definitely written — and a caller's
    real read-before-write was silenced by the trusted summary.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    _reads, writes, _replay = derive_subprocess_effect(
        _catch_terminal_child(True, False)).effect
    assert ("dpp", "K") not in writes, writes
    # CONTROL: when the catch path writes it too, it IS a guarantee.
    _reads, writes, _replay = derive_subprocess_effect(
        _catch_terminal_child(True, True)).effect
    assert ("dpp", "K") in writes, writes


def test_an_exception_terminal_is_not_a_normal_exit():
    """QA-154-r10 refuted my "equivalent mutant" claim, with a witness.

    I had asserted no authorable child distinguishes including `exception` in
    the exit set. QA constructed one: a try body that writes `K` and reaches
    `stop`, with a catch body that reaches `exception`. Counting the exception
    path meets `K` away; excluding it keeps the guarantee the try path makes.
    The conclusion was right and the justification was not — a claim asserted in
    prose beside a correct assertion, which is this slice's recurring shape.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    # catch terminal stays `exception` (the fixture's own shape). #184 amendment 3:
    # the catch body is now LEGAL, an empty prefix before the exception, because
    # the retired carrier's `cache_put` step made that exception unreachable.
    child = _catch_terminal_child(False, False)
    catch_body = child.body.steps[0].catch_body
    assert catch_body.terminal.kind == "exception" and not catch_body.steps, catch_body
    _reads, writes, _replay = derive_subprocess_effect(child).effect
    assert ("dpp", "K") in writes, writes
    # CONTROL: the same child with a normal-exit catch terminal meets `K` away, so
    # the guarantee above is decided by the exception terminal being excluded.
    _reads, writes, _replay = derive_subprocess_effect(
        _catch_terminal_child(True, False)).effect
    assert ("dpp", "K") not in writes, writes


def test_the_exit_rule_holds_on_every_shape_at_once():
    """The FOURTH revision of the normal-exit rule, so every case is asserted
    together. Each earlier version fixed one shape by breaking another:

    1. the original scan ignored control bodies entirely;
    2. r15 fixed a Decision over-claim by widening the exit set globally, which
       broke sequential Branch legs;
    3. r16 made routed targets leg-local, which left a Branch whose legs ALL
       route with no completion point at all;
    4. r17 records the Branch's own completion, which no leaf can record;
    5. r18 made that synthetic completion conditional, because it was built
       from leg CONTINUATIONS — a meet that folds an exception arm back in;
    6. r19 replaced all of it. The root was never the shapes: the two state
       COMPARTMENTS aggregate differently at a Branch and every earlier version
       treated them alike. Execution (DPP, cache) accumulates because every leg
       runs; document (DDP) does not, because each leg re-copies the documents.
       Nothing is suppressed and nothing synthesised now — each leg contributes
       one completion carrying its own document copies and the execution state
       all legs together guarantee.

    They were never asserted together, which is exactly why each fix could
    trade one shape for another without anything failing.
    """
    import json as _json

    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect

    fixture = _json.loads(io_read(
        "tests/fixtures/process_ir/issue154/source_target_return_documents.json"))
    source = fixture["body"]["steps"][0]
    target = [s for s in fixture["body"]["steps"] if s.get("kind") == "target"][0]
    write_p = {"kind": "set_dpp", "name": "P",
               "source_values": [{"value_type": "static", "value": "v"}]}

    def root(steps):
        return parse_process_ir_v1({"version": "1", "body": {
            "kind": "sequence", "steps": [source] + steps}})

    def writes(steps):
        _reads, written, _replay = derive_subprocess_effect(root(steps)).effect
        return written

    all_routed = {"kind": "branch", "label": "b", "legs": [
        {"steps": [], "terminal": target}, {"steps": [], "terminal": target}]}
    mixed = {"kind": "branch", "label": "b", "legs": [
        {"steps": [], "terminal": target},
        {"steps": [write_p], "terminal": {"kind": "stop"}}]}

    def decision(true_steps):
        return {"kind": "decision", "label": "d", "comparison": "equals",
                "left": {"value_type": "static", "static_value": "a"},
                "right": {"value_type": "static", "static_value": "b"},
                "true_arm": {"steps": true_steps, "terminal": target},
                "false_arm": {"steps": [write_p], "terminal": {"kind": "stop"}}}

    # 1. a write BEFORE a fully-routed branch survives (r17)
    assert ("dpp", "P") in writes([write_p, all_routed])
    # 2. a later sequential leg's write survives an earlier routed leg (r16)
    assert ("dpp", "P") in writes([mixed])
    # 3. an exclusive routed arm that never writes it does NOT promise it (r15)
    assert ("dpp", "P") not in writes([decision([])])
    # 4. ...and two writing arms still do
    assert ("dpp", "P") in writes([decision([write_p])])
    # 5. a leg ending in a Decision whose only NORMAL arm writes it keeps the
    #    guarantee — the abnormal arm must not fold back in (r18)
    throwing = {"kind": "decision", "label": "d", "comparison": "equals",
                "left": {"value_type": "static", "static_value": "a"},
                "right": {"value_type": "static", "static_value": "b"},
                "true_arm": {"steps": [write_p], "terminal": {"kind": "stop"}},
                "false_arm": {"steps": [], "terminal": {
                    "kind": "exception", "message_template": "boom {1}"}}}
    assert ("dpp", "P") in writes([{"kind": "branch", "label": "b", "legs": [
        {"steps": [], "terminal": throwing}, {"steps": [], "terminal": target}]}])
    # 6. ...and the same Decision at the ROOT, with no Branch around it
    assert ("dpp", "P") in writes([throwing])
    # 7. DOCUMENT scope does NOT accumulate across legs: each leg re-copies the
    #    pre-Branch documents, so a DDP written in one leg is absent from the
    #    copies another leg routed out, and must not be promised (r19).
    write_d = {"kind": "set_ddp", "name": "D",
               "source_values": [{"value_type": "static", "value": "v"}]}
    ddp_mixed = {"kind": "branch", "label": "b", "legs": [
        {"steps": [], "terminal": target},
        {"steps": [write_d], "terminal": {"kind": "stop"}}]}
    assert ("ddp", "D") not in writes([ddp_mixed])
    #    ...and when EVERY leg writes it, every emitted copy has it, so it IS
    #    promised. Without this pair the rule passes for a derivation that
    #    simply never promises a document write.
    ddp_all = {"kind": "branch", "label": "b", "legs": [
        {"steps": [write_d], "terminal": {"kind": "stop"}},
        {"steps": [write_d], "terminal": {"kind": "stop"}}]}
    assert ("ddp", "D") in writes([ddp_all])
    # ...while the SAME shape writing an execution-scoped key DOES promise it,
    # because every leg runs. This pair is the whole rule.
    assert ("dpp", "P") in writes([mixed])

    # 8. NEGATIVE CONTROL: nothing writes it, so nothing promises it. Without
    #    this every assertion above passes for a derivation that claims
    #    everything.
    assert ("dpp", "P") not in writes([all_routed])


# ---------------------------------------------------------------------------
# §6 eval-3 (the capped final architect gate)
# ---------------------------------------------------------------------------


def _issue154_source_symbols():
    """The fixture source's own connection and operation (#189: an endpoint's
    references must resolve for the semantic report to judge the rest)."""
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1, SymbolTableV1

    return SymbolTableV1(symbols=(
        ComponentSymbolV1(ref="$ref:CONN", component_id="CONN",
                          component_type="connector-settings", connector_type="database"),
        ComponentSymbolV1(ref="$ref:GETOP", component_id="GETOP",
                          component_type="connector-action", connector_type="database",
                          action_type="Get"),
    ))


def test_a_legs_normal_write_reaches_the_next_leg():
    """§6 eval-3 F1. The next leg was seeded from a CONTINUATION, not a guarantee.

    A leg whose only normal path writes `dpp:P` and whose other arm throws
    hands back a MEET without `P`. Seeding the next leg from that reported a
    read of `P` in a later leg as read-before-write, and made the derived
    summary both REQUIRE and GUARANTEE the same key — a contradiction no caller
    could satisfy.
    """
    import json as _json

    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect
    from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1
    from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import (
        validate_process_ir,
    )

    fixture = _json.loads(io_read(
        "tests/fixtures/process_ir/issue154/source_target_return_documents.json"))
    source = fixture["body"]["steps"][0]
    write_p = {"kind": "set_dpp", "name": "P",
               "source_values": [{"value_type": "static", "value": "v"}]}
    read_p = {"kind": "set_dpp", "name": "OUT",
              "source_values": [{"value_type": "dpp", "property_name": "P"}]}
    throwing = {"kind": "decision", "label": "d", "comparison": "equals",
                "left": {"value_type": "static", "static_value": "a"},
                "right": {"value_type": "static", "static_value": "b"},
                "true_arm": {"steps": [write_p], "terminal": {"kind": "stop"}},
                "false_arm": {"steps": [], "terminal": {
                    "kind": "exception", "message_template": "x {1}"}}}
    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        source, {"kind": "branch", "label": "b", "legs": [
            {"steps": [], "terminal": throwing},
            {"steps": [read_p], "terminal": {"kind": "stop"}}]}]}})

    assert validate_process_ir(child, _issue154_source_symbols()).errors == ()
    reads, writes, _replay = derive_subprocess_effect(child).effect
    assert ("dpp", "P") not in reads, reads
    assert ("dpp", "P") in writes, writes


def test_the_connector_entry_invariant_reconciles_edges_with_ordinals():
    """§6 eval-3 F3. An ordinal sort alone is self-consistent under mutation.

    Moving BOTH the source paths and the roles leaves the ordinal order
    agreeing with the roles, so the check passed a graph whose execution-first
    call carried `downstream` — emission then gives the two calls each other's
    shapes. A guard that reads only what the lowering wrote cannot catch the
    lowering; execution order now comes from the ordering EDGES and must agree.
    """
    import copy as _copy

    import pytest

    from boomi_mcp.compiler.process_ir.invariants import check_cfg_invariants
    from boomi_mcp.compiler.process_ir.lowering import lower_process_ir_to_cfg

    ir = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "connector_call", "operation_ref": "$ref:GETOP"},
        {"kind": "connector_call", "operation_ref": "$ref:PATCHOP"},
        {"kind": "stop"}]}})
    cfg = lower_process_ir_to_cfg(ir)
    check_cfg_invariants(cfg)  # CONTROL: the honest graph passes

    def mutated(swap_roles):
        graph = _copy.deepcopy(cfg)
        calls = [n for n in graph.nodes
                 if n.semantic.semantic_kind == "connector_call"]
        object.__setattr__(calls[0], "source_path", "/body/steps/1")
        object.__setattr__(calls[1], "source_path", "/body/steps/0")
        if swap_roles:
            object.__setattr__(calls[0].semantic, "role", "downstream")
            object.__setattr__(calls[1].semantic, "role", "entry")
        return graph

    # paths only — caught since the previous round
    with pytest.raises(Exception):
        check_cfg_invariants(mutated(False))
    # paths AND roles — self-consistent under an ordinal sort, and the one the
    # previous closure did not cover
    with pytest.raises(Exception):
        check_cfg_invariants(mutated(True))


def test_content_authority_is_resolved_through_identity_in_both_directions():
    """§6 eval-3 F4. Binding used identity; CONTENT still used the spelling.

    In the REVERSE alias case — declaration through the alias, occurrence and
    authored spec under the canonical ref — identity matched and the content
    lookup then found nothing, so the request resolved `ok` with no row and no
    diagnostic. Silently establishing nothing is the failure mode this channel
    exists to remove.
    """
    symbols = _aliased_symbols()
    root = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "return_documents"}]}})
    components = _components(IntegrationComponentSpec(
        key="MAP", type="transform.map", depends_on=["SP", "TP"],
        config=_valid_map_config("direct")))

    for spelling in ("$ref:MAP_ALIAS", "$ref:MAP"):
        declarations = ProcessIREffectDeclarationsV1(map_effects=(
            ProcessIRMapEffectDeclarationV1(
                map_ref=spelling, effect=_effect(replay_safe=True)),))
        resolution = resolve_process_ir_effect_declarations(
            [("p", root)], declarations, symbols, components, conflict_policy="fail")
        assert resolution.ok, (spelling, resolution.findings)
        assert not resolution.inert, (spelling, resolution.inert)
        assert [r.map_ref for r in resolution.capabilities_by_root["p"].map_effects] == [
            "$ref:MAP"], spelling


def test_the_public_language_alias_is_importable_from_the_package():
    """§6 eval-3 F5. It was added to the defining module's `__all__` only.

    `boomi_mcp.models.ProcessIRScriptLanguageV1` is the import a caller writes,
    and it did not exist — so the ledger row recording the export as fixed was
    false.
    """
    import boomi_mcp.models as models

    assert hasattr(models, "ProcessIRScriptLanguageV1")
    assert "ProcessIRScriptLanguageV1" in models.__all__


def test_a_verified_contract_makes_a_child_step_inspectable():
    """§6 eval-3 F2. Child inspection ran against the STRICT default.

    A contract exists precisely so the thing it covers stops being opaque. The
    child's own verified rows were resolved and then not passed, and the kind
    gate short-circuited the per-node check anyway, so a child containing a map
    whose effect the SERVER derived stayed `uninspectable_step` — the map
    declaration bound, and its parent's subprocess declaration went silently
    inert.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect
    from boomi_mcp.compiler.process_ir.semantic_validation.contracts import (
        MapEffectContractV1,
        ProcessIRValidationCapabilitiesV1,
        StateEffectV1,
    )

    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "return_documents"}]}})

    # CONTROL: with nothing vouching for the map, the child is inert.
    bare = derive_subprocess_effect(child)
    assert bare.effect is None and bare.inert_reason == "uninspectable_step", bare

    covered = derive_subprocess_effect(child, capabilities=(
        ProcessIRValidationCapabilitiesV1(map_effects=(MapEffectContractV1(
            map_ref="$ref:MAP",
            effect=StateEffectV1(reads=(), writes=(("dpp", "M"),), replay_safe=True)),))))
    assert covered.effect is not None, covered
    _reads, writes, _replay = covered.effect
    # the contract's own write reaches the child summary
    assert ("dpp", "M") in writes, writes


def test_a_child_map_declaration_unblocks_its_parents_subprocess_declaration():
    """§6 eval-3 F2, end to end through the resolver's own wiring.

    The direct-derivation test above proves the check consults the capabilities
    it is handed; this proves the RESOLVER hands over the right ones. A child
    root carrying a map, a map declaration bound inside that child, and a
    subprocess declaration in the parent: before the fix the parent's
    declaration resolved `ok` and went silently INERT, because the child was
    inspected with only its external writers.
    """
    from boomi_mcp.models.authoring_workflow import (
        ProcessIRSubprocessEffectDeclarationV1,
    )

    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "source", "connection_ref": "$ref:CONN", "operation_ref": "$ref:GETOP"},
        {"kind": "map_ref", "map_ref": "$ref:MAP"},
        {"kind": "return_documents"}]}})
    parent = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "process_call", "process_ref": "$ref:CHILD"}]}})
    components = _components(IntegrationComponentSpec(
        key="MAP", type="transform.map", depends_on=["SP", "TP"],
        config=_valid_map_config("direct")))

    declarations = ProcessIREffectDeclarationsV1(
        map_effects=(ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(replay_safe=True)),),
        subprocess_effects=(ProcessIRSubprocessEffectDeclarationV1(
            process_ref="$ref:CHILD", effect=_effect(replay_safe=False)),))
    resolution = resolve_process_ir_effect_declarations(
        [("parent", parent), ("CHILD", child)], declarations, _symbols(), components,
        child_roots={"$ref:CHILD": child, "CHILD": child}, conflict_policy="fail")

    assert resolution.ok, resolution.findings
    assert resolution.inert == (), resolution.inert
    rows = resolution.capabilities_by_root["parent"].subprocess_summaries
    assert [r.process_ref for r in rows] == ["$ref:CHILD"], rows


# ---------------------------------------------------------------------------
# §6 eval-3 F7 — the channel through the PUBLIC plan boundary
# ---------------------------------------------------------------------------


def test_an_external_writer_declaration_changes_the_public_plan_verdict():
    """§6 eval-3 F7. Every other test here calls the resolver directly.

    That proves the resolver agrees with itself. This drives
    `plan_authoring_request_v1` — the entry a caller actually reaches — and
    asserts the declaration changes the VERDICT: a `cache_get` authoring
    `external_writer` over a cache nothing in the request writes blocks the
    plan, and the same request carrying the declaration plans clean.

    The pair is the point. Asserting only the second half would pass for a
    build that never validated cache lineage at all.
    """
    import copy as _copy
    import sys as _sys

    _sys.path.insert(0, str(_pathlib.Path(__file__).resolve().parent))
    from _m12_11_support import (
        VALID_IR_DOC,
        process_ir_request,
        supporting_components,
    )

    from boomi_mcp.authoring.workflow import plan_authoring_request_v1
    from boomi_mcp.models.authoring_workflow import (
        ProcessIRExternalWriterDeclarationV1,
    )

    document = _copy.deepcopy(VALID_IR_DOC)
    document["body"]["steps"].insert(1, {
        "kind": "cache_get", "cache_ref": "$ref:cache", "external_writer": True})
    spec_type = type(supporting_components()[0])
    cache = spec_type(
        key="cache", type="documentcache", action="create", name="qa cache",
        config={"component_name": "qa cache", "cache_index": [
            {"name": "k", "keys": [
                {"profile_ref": "$ref:api_op", "element_path": "id"}]}]})

    def plan(declarations):
        extra = {} if declarations is None else {
            "effect_declarations": declarations}
        request = process_ir_request(doc=document, **extra)
        request = request.model_copy(update={"intent": request.intent.model_copy(
            update={"components": tuple(supporting_components()) + (cache,)})})
        return plan_authoring_request_v1(
            request, profile="qa_profile", account_id="qa_account")[0]

    # CONTROL: nothing vouches for a writer, so the plan is refused.
    without = plan(None)
    assert without.validation_report.is_valid is False
    assert any("COMPILE_BLOCKED" in e.code for e in without.errors), without.errors

    # ...and the declaration is what changes the answer.
    with_declaration = plan(ProcessIREffectDeclarationsV1(external_writers=(
        ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:cache"),)))
    assert with_declaration.validation_report.is_valid is True, with_declaration.errors
    assert with_declaration.errors == ()


def test_a_throwing_arm_does_not_drop_what_the_continuing_arm_established():
    """§6 eval-3 F1, at the seam that actually governs it.

    The Decision meet folded in an arm that only THROWS. Nothing downstream of
    the Decision runs for the document that took that arm, so meeting its state
    into the continuation dropped whatever the other arm established for every
    document that DOES continue.

    Fixing this by seeding the next Branch leg from that leg's normal
    COMPLETIONS instead looked equivalent and was not: a leg ending in a WAITING
    `process_call` records no completion — that exit role is deliberately not a
    normal exit — so the next leg stopped seeing the write the call
    established, and five orchestration tests went red. The correction belongs
    at the Decision, not at the Branch.
    """
    import json as _json

    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect
    from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1
    from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import (
        validate_process_ir,
    )

    fixture = _json.loads(io_read(
        "tests/fixtures/process_ir/issue154/source_target_return_documents.json"))
    source = fixture["body"]["steps"][0]
    write_p = {"kind": "set_dpp", "name": "P",
               "source_values": [{"value_type": "static", "value": "v"}]}
    read_p = {"kind": "set_dpp", "name": "OUT",
              "source_values": [{"value_type": "dpp", "property_name": "P"}]}

    def child(false_terminal):
        decision = {"kind": "decision", "label": "d", "comparison": "equals",
                    "left": {"value_type": "static", "static_value": "a"},
                    "right": {"value_type": "static", "static_value": "b"},
                    "true_arm": {"steps": [write_p], "terminal": {"kind": "stop"}},
                    "false_arm": {"steps": [], "terminal": false_terminal}}
        return parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
            source, {"kind": "branch", "label": "b", "legs": [
                {"steps": [], "terminal": decision},
                {"steps": [read_p], "terminal": {"kind": "stop"}}]}]}})

    throwing = child({"kind": "exception", "message_template": "x {1}"})
    assert validate_process_ir(throwing, _issue154_source_symbols()).errors == ()
    reads, writes, _replay = derive_subprocess_effect(throwing).effect
    assert ("dpp", "P") not in reads, reads
    assert ("dpp", "P") in writes, writes

    # CONTROL: when the other arm CONTINUES without writing `P`, the meet is
    # correct to drop it — so this is about throwing arms, not about ignoring
    # the false arm.
    continuing = child({"kind": "stop"})
    codes = {e.code for e in
             validate_process_ir(continuing, _issue154_source_symbols()).errors}
    assert any("READ_BEFORE_WRITE" in c for c in codes), codes


def test_a_contracts_replay_verdict_reaches_the_child_summary():
    """Post-architect r21. A contract is what made the node inspectable, so its
    replay verdict is part of what it establishes.

    Reading only the node KINDS missed it: a child whose sole hazard is an
    impure contracted map — no connector, no cache write, no persisted property
    — was summarised `replay_safe=True`, so the truthful declaration was refused
    and one claiming replay safety was accepted. Uses a connector-free
    control-only root, because a connector forces the flag False on its own and
    would hide the difference.
    """
    from boomi_mcp.authoring.process_ir_effects import derive_subprocess_effect
    from boomi_mcp.compiler.process_ir.semantic_validation.contracts import (
        MapEffectContractV1,
        ProcessIRValidationCapabilitiesV1,
        StateEffectV1,
    )

    child = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [{
        "kind": "decision", "label": "d", "comparison": "equals",
        "left": {"value_type": "static", "static_value": "a"},
        "right": {"value_type": "static", "static_value": "b"},
        "true_arm": {"steps": [{"kind": "map_ref", "map_ref": "$ref:MAP"}],
                     "terminal": {"kind": "stop"}},
        "false_arm": {"steps": [], "terminal": {"kind": "stop"}}}]}})

    def capabilities(replay_safe):
        return ProcessIRValidationCapabilitiesV1(map_effects=(MapEffectContractV1(
            map_ref="$ref:MAP", effect=StateEffectV1(
                reads=(), writes=(("dpp", "M"),), replay_safe=replay_safe)),))

    assert derive_subprocess_effect(
        child, capabilities=capabilities(False)).effect[2] is False
    # CONTROL: a replay-SAFE contract leaves the child replay-safe, so the flag
    # tracks the contract rather than being pinned False by any contract.
    assert derive_subprocess_effect(
        child, capabilities=capabilities(True)).effect[2] is True


def test_an_aliased_child_still_receives_its_own_preconditions():
    """Post-architect r21. The alias lookup found the child and dropped WHICH
    root matched, so `child_key` was rebuilt from the declaration's spelling.

    The child's capability rows and its required-read entry state are selected
    by that key, so both were attached to a root that does not exist: the parent
    got its summary while the child got no preconditions and failed its own
    validation — the exact contradiction the entry-state fix removed.
    """
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1
    from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import (
        validate_process_ir,
    )
    from boomi_mcp.models.authoring_workflow import (
        ProcessIRSubprocessEffectDeclarationV1,
    )

    symbols = SymbolTableV1(symbols=tuple(list(_symbols().symbols) + [
        ComponentSymbolV1(ref="$ref:CHILD_ALIAS", component_id="p-1",
                          component_type="process")]))
    child = _child_requiring_k()
    parent = parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "process_call", "process_ref": "$ref:CHILD"}]}})

    # the declaration names the child through a LEGAL alias
    declarations = ProcessIREffectDeclarationsV1(subprocess_effects=(
        ProcessIRSubprocessEffectDeclarationV1(
            process_ref="$ref:CHILD_ALIAS",
            effect=_effect(reads=[("dpp", "K")], replay_safe=True)),))
    resolution = resolve_process_ir_effect_declarations(
        [("parent", parent), ("CHILD", child)], declarations, symbols, [],
        child_roots={"$ref:CHILD": child, "CHILD": child})
    assert resolution.ok, resolution.findings

    # the preconditions land on the CHILD's real root key ...
    assert resolution.capabilities_by_root["CHILD"].established_at_entry == (
        ("dpp", "K"),)
    # ... so the child validates clean instead of failing against itself
    report = validate_process_ir(
        child, symbols, capabilities=resolution.capabilities_by_root["CHILD"])
    assert report.errors == (), report.errors


# ---------------------------------------------------------------------------
# Issue #180 — the declaration channel at the PUBLIC boundary
#
# `test_an_external_writer_declaration_changes_the_public_plan_verdict` above
# closed ONE of the four families inside #154's window; the other three were
# deferred. Every other test in this file calls the resolver, the compiler or
# the emitter directly, which proves those parts agree with each other and not
# that the entry a caller actually reaches gets to them. These three drive
# `plan_authoring_request_v1` — the public entry — for map, subprocess and
# registered script, each with a control in the opposite direction.
# ---------------------------------------------------------------------------


def _public_support():
    """The shared #146/#153 public-boundary fixture, imported once."""
    from _m12_11_support import (  # noqa: F401
        VALID_IR_DOC,
        process_ir_request,
        process_unit,
        supporting_components,
    )

    return VALID_IR_DOC, process_ir_request, process_unit, supporting_components


def _public_plan(units, components, declarations, conflict_policy="fail"):
    """Plan `units` through the PUBLIC entry and return the served result.

    `conflict_policy` is load-bearing and defaults to `fail` here rather than to
    the request default `reuse`. Under `reuse` the plan may substitute an
    existing component for an authored one, so derivation refuses to speak for
    the config in front of it and EVERY map declaration goes inert — a test left
    on the default would report "the declaration established nothing" for a
    reason that has nothing to do with the declaration.
    """
    from boomi_mcp.authoring.workflow import plan_authoring_request_v1

    _doc, process_ir_request, _unit, _support = _public_support()
    extra = {} if declarations is None else {"effect_declarations": declarations}
    request = process_ir_request(units=tuple(units), **extra)
    request = request.model_copy(update={"intent": request.intent.model_copy(
        update={"components": tuple(components),
                "conflict_policy": conflict_policy})})
    return plan_authoring_request_v1(
        request, profile="qa_profile", account_id="qa_account")[0]


def _public_profile_component(key):
    """A profile the PLAN can index — the same shape `_profile_component` uses.

    Spelled out again rather than reused because this one travels in an
    `IntegrationComponentSpec` list handed to the public request, where a stub
    the generated-profile builder cannot index makes every map referencing it
    refused for a profile reason instead of an effect one.
    """
    return IntegrationComponentSpec(
        key=key, type="profile.json", action="create", name=key,
        config={
            "component_type": "profile.json",
            "profile_type": "json.generated",
            "component_name": key,
            "root": {"name": "root", "kind": "object", "children": [
                {"name": "a", "kind": "simple", "data_type": "character"}]},
        },
    )


def _blocked_on_unmet_read(result):
    """True when the served plan refused for a read-before-write."""
    return any(
        e.code == "AUTHORING_COMPILE_BLOCKED"
        and "read before any write establishes it" in (e.message or "")
        for e in result.errors
    )


def _contract_invalid_codes(result):
    return [e.code for e in result.errors
            if e.code == "PROCESS_IR_CAPABILITY_EFFECT_CONTRACT_INVALID"]


def test_a_map_declaration_changes_the_public_plan_verdict():
    """#180 item 1, map family, through `plan_authoring_request_v1`.

    A root reads `dpp:OUT` after a `map_ref`. Nothing else writes it, so the
    plan refuses — the map is opaque to lineage until something vouches for it.
    Declaring the map's effect makes the same request plan clean.

    Both controls are the point. The ABSENT control keeps the accepting half
    from passing for a build that never checked lineage at all; the UNTRUTHFUL
    control keeps it from passing for a build that trusts whatever the caller
    says. A declaration supplies identity, never content: the server re-derives
    the effect from the map's own config and rejects a declaration that
    disagrees with it.
    """
    import copy as _copy

    doc_source, _request, process_unit, supporting_components = _public_support()

    document = _copy.deepcopy(doc_source)
    document["body"]["steps"].insert(1, {"kind": "map_ref", "map_ref": "$ref:MAP"})
    document["body"]["steps"].insert(2, {
        "kind": "set_dpp", "name": "ECHO",
        "source_values": [{"value_type": "dpp", "property_name": "OUT"}]})

    # A map whose DERIVED effect really is `writes dpp:OUT` — the function
    # mapping is what the server inspects, and `_accepted` supplies the shape
    # the builder accepts for this family.
    map_spec = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="create", name="M12.16 map",
        depends_on=["SP", "TP"],
        config=_valid_map_config(
            "function", function_mappings=[_accepted("dynamic_process_property_set")]),
    )
    units = (process_unit(
        doc=document,
        depends_on=("api_conn", "api_op", "db_conn", "db_op", "MAP", "SP", "TP")),)
    components = tuple(supporting_components()) + (
        map_spec, _public_profile_component("SP"), _public_profile_component("TP"))

    def declaring(scope, name):
        return ProcessIREffectDeclarationsV1(map_effects=(
            ProcessIRMapEffectDeclarationV1(
                map_ref="$ref:MAP",
                effect=_effect(writes=[(scope, name)], replay_safe=True)),))

    # CONTROL: no declaration -> the read has no establishing write.
    absent = _public_plan(units, components, None)
    assert absent.validation_report.is_valid is False
    assert _blocked_on_unmet_read(absent), absent.errors

    # ...and the declaration is what changes the answer.
    declared = _public_plan(units, components, declaring("dpp", "OUT"))
    assert declared.validation_report.is_valid is True, declared.errors
    assert declared.errors == ()

    # CONTROL, other direction: a declaration the map's own config does not
    # support is REFUSED rather than believed, and the read stays unmet.
    untruthful = _public_plan(units, components, declaring("dpp", "NOT_WRITTEN"))
    assert untruthful.validation_report.is_valid is False
    assert _contract_invalid_codes(untruthful) == [
        "PROCESS_IR_CAPABILITY_EFFECT_CONTRACT_INVALID"], untruthful.errors
    assert _blocked_on_unmet_read(untruthful), untruthful.errors


def test_a_map_declaration_is_inert_when_the_plan_may_substitute_the_component():
    """The `reuse` half of the same public path — and why the test above pins
    `conflict_policy`.

    Under `reuse` the plan may bind an EXISTING component instead of the
    authored one, so the config in the request is not necessarily the config
    that will run. Derivation declines to speak for it, the declaration goes
    inert, and the read stays unmet. This is the correct answer, not a gap: the
    alternative is trusting a config the plan is free to replace.
    """
    import copy as _copy

    doc_source, _request, process_unit, supporting_components = _public_support()
    document = _copy.deepcopy(doc_source)
    document["body"]["steps"].insert(1, {"kind": "map_ref", "map_ref": "$ref:MAP"})
    document["body"]["steps"].insert(2, {
        "kind": "set_dpp", "name": "ECHO",
        "source_values": [{"value_type": "dpp", "property_name": "OUT"}]})
    map_spec = IntegrationComponentSpec(
        key="MAP", type="transform.map", action="create", name="M12.16 map",
        depends_on=["SP", "TP"],
        config=_valid_map_config(
            "function", function_mappings=[_accepted("dynamic_process_property_set")]),
    )
    units = (process_unit(
        doc=document,
        depends_on=("api_conn", "api_op", "db_conn", "db_op", "MAP", "SP", "TP")),)
    components = tuple(supporting_components()) + (
        map_spec, _public_profile_component("SP"), _public_profile_component("TP"))
    declarations = ProcessIREffectDeclarationsV1(map_effects=(
        ProcessIRMapEffectDeclarationV1(
            map_ref="$ref:MAP", effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))

    reused = _public_plan(units, components, declarations, conflict_policy="reuse")
    assert reused.validation_report.is_valid is False
    assert _blocked_on_unmet_read(reused), reused.errors
    # Inert, not INVALID: the declaration is not wrong, it simply cannot be
    # backed here. Turning "this proves nothing" into "your payload is invalid"
    # is the overreach the resolver deliberately avoids.
    assert _contract_invalid_codes(reused) == [], reused.errors

    # ...and the SAME declaration under `fail` does establish the write, which
    # is what keeps this test about substitutability rather than about a broken
    # fixture.
    pinned = _public_plan(units, components, declarations, conflict_policy="fail")
    assert pinned.validation_report.is_valid is True, pinned.errors


def test_a_subprocess_declaration_changes_the_public_plan_verdict_across_a_branch():
    """#180 item 1, subprocess family, through `plan_authoring_request_v1`.

    This one is deliberately shaped around the rule that cost #154 six rounds:
    the two state compartments aggregate DIFFERENTLY at a Branch. EXECUTION
    (dpp, cache) accumulates because every leg runs; DOCUMENT (ddp) does not,
    because each leg re-copies the pre-Branch documents. A later leg may
    therefore read what an earlier leg's `process_call` established — but only
    if the server knows what that call does.

    A `process_call` cannot be sequenced after anything (it is a terminal, and
    ProcessIR v1 publishes only the non-returning form), and it may not share a
    root-to-leaf path with a connector. A Branch leg is where a call's effect
    can be observed by the SAME root at all, so it is the only public shape that
    can carry this assertion.

    Leg 1 calls the child; leg 2 reads `dpp:OUT`, which only the child writes.
    """
    from boomi_mcp.models.authoring_workflow import (
        ProcessIRSubprocessEffectDeclarationV1,
    )

    _doc, _request, process_unit, supporting_components = _public_support()

    source = {"kind": "source", "connection_ref": "$ref:db_conn",
              "operation_ref": "$ref:db_op"}
    parent_document = {"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "branch", "label": "b", "legs": [
            {"steps": [], "terminal": {
                "kind": "process_call", "process_ref": "$ref:CHILD"}},
            {"steps": [{"kind": "set_dpp", "name": "ECHO", "source_values": [
                {"value_type": "dpp", "property_name": "OUT"}]}],
             "terminal": {"kind": "stop"}}]}]}}
    child_document = {"version": "1", "body": {"kind": "sequence", "steps": [
        source,
        {"kind": "set_dpp", "name": "OUT",
         "source_values": [{"value_type": "static", "value": "v"}]},
        {"kind": "return_documents"}]}}

    units = (
        process_unit(key="proc", doc=parent_document, depends_on=("CHILD",)),
        process_unit(key="CHILD", name="M12.16 Child", doc=child_document,
                     depends_on=("db_conn", "db_op")),
    )
    components = tuple(supporting_components())

    def declaring(writes, replay_safe):
        return ProcessIREffectDeclarationsV1(subprocess_effects=(
            ProcessIRSubprocessEffectDeclarationV1(
                process_ref="$ref:CHILD",
                effect=_effect(writes=writes, replay_safe=replay_safe)),))

    # CONTROL: undeclared, the call is opaque and leg 2's read is unmet.
    absent = _public_plan(units, components, None)
    assert absent.validation_report.is_valid is False
    assert _blocked_on_unmet_read(absent), absent.errors

    # The child carries a connector, so its DERIVED summary is replay-UNSAFE.
    # Declaring the write truthfully — including that axis — plans clean.
    declared = _public_plan(
        units, components, declaring([("dpp", "OUT")], replay_safe=False))
    assert declared.validation_report.is_valid is True, declared.errors
    assert declared.errors == ()

    # CONTROL, other direction #1: a write the child does not make.
    wrong_key = _public_plan(
        units, components, declaring([("dpp", "NOT_WRITTEN")], replay_safe=False))
    assert wrong_key.validation_report.is_valid is False
    assert _contract_invalid_codes(wrong_key) == [
        "PROCESS_IR_CAPABILITY_EFFECT_CONTRACT_INVALID"], wrong_key.errors
    assert _blocked_on_unmet_read(wrong_key), wrong_key.errors

    # CONTROL, other direction #2: the right key on the WRONG replay axis. The
    # comparison is over the whole derived triple, so a declaration that is
    # correct about state and wrong about replay safety is refused too —
    # otherwise a caller could launder an unsafe child into a retry region by
    # getting only the reads and writes right.
    wrong_axis = _public_plan(
        units, components, declaring([("dpp", "OUT")], replay_safe=True))
    assert wrong_axis.validation_report.is_valid is False
    assert _contract_invalid_codes(wrong_axis) == [
        "PROCESS_IR_CAPABILITY_EFFECT_CONTRACT_INVALID"], wrong_axis.errors


def test_a_script_declaration_reaches_the_public_boundary_and_is_inert_here():
    """#180 item 1, registered-script family, through `plan_authoring_request_v1`.

    The honest result, stated rather than worked around: at this HEAD the
    shipped vetted-script registry is EMPTY by design, so no script declaration
    can establish anything through the public entry. `_validate_processes` takes
    no registry parameter — the production table is the only authority a public
    caller reaches — and injecting a test registry there would be a production
    change #180 does not authorise.

    So the claim this test can make, and does, is the one that distinguishes
    "inert because nothing is vetted" from "the public path never consults the
    script authority at all": a MISMATCHED digest is refused at the public
    boundary. That is only reachable if the script branch really ran.

    The emptiness is asserted against `PRODUCTION_VETTED_SCRIPTS` itself, not
    hand-modelled. The day a script is vetted this test fails loudly and is
    rewritten to assert the stronger verdict change — which is the behaviour a
    recorded limitation should have.
    """
    import copy as _copy

    from boomi_mcp.authoring.vetted_scripts import PRODUCTION_VETTED_SCRIPTS

    doc_source, _request, process_unit, supporting_components = _public_support()

    # The limitation, pinned to its authority.
    assert len(PRODUCTION_VETTED_SCRIPTS) == 0, (
        "a script is now vetted; this test must be rewritten to assert the "
        "verdict change a registry-backed declaration makes reachable")

    document = _copy.deepcopy(doc_source)
    document["body"]["steps"].insert(1, {"kind": "data_process", "steps": [
        {"operation": "custom_scripting", "language": "groovy2", "script": _SCRIPT}]})
    document["body"]["steps"].insert(2, {
        "kind": "set_dpp", "name": "ECHO",
        "source_values": [{"value_type": "dpp", "property_name": "OUT"}]})
    units = (process_unit(doc=document),)
    components = tuple(supporting_components())

    def declaring(digest):
        return ProcessIREffectDeclarationsV1(script_effects=(
            ProcessIRScriptEffectDeclarationV1(
                language="groovy2", source_sha256=digest,
                effect=_effect(writes=[("dpp", "OUT")], replay_safe=True)),))

    absent = _public_plan(units, components, None)
    assert absent.validation_report.is_valid is False
    assert _blocked_on_unmet_read(absent), absent.errors

    # A declaration whose digest DOES name this script: bound, inert, and
    # therefore no better than saying nothing. Not an error — the caller told
    # the truth about identity and the server simply has no content authority.
    matching = _public_plan(
        units, components, declaring("sha256:" + script_digest(_SCRIPT)))
    assert matching.validation_report.is_valid is False
    assert _blocked_on_unmet_read(matching), matching.errors
    assert _contract_invalid_codes(matching) == [], matching.errors

    # CONTROL: a digest naming no script in the request IS refused publicly.
    # This is what proves the branch above ran at all.
    other = "def out = 2\n"
    assert script_digest(other) != script_digest(_SCRIPT)
    mismatched = _public_plan(
        units, components, declaring("sha256:" + script_digest(other)))
    assert mismatched.validation_report.is_valid is False
    assert _contract_invalid_codes(mismatched) == [
        "PROCESS_IR_CAPABILITY_EFFECT_CONTRACT_INVALID"], mismatched.errors

    # ...and the mechanism the empty registry is blocking is live: the SAME
    # declaration against a registry a test owns does establish the write.
    # Resolver-level by necessity — the public entry has no seam for it.
    registry = vetted_script_registry_for_tests(VettedScriptContractV1(
        "groovy2", _SCRIPT, writes=(("dpp", "OUT"),), replay_safe=True,
        rationale="issue #180 public-boundary control"))
    resolution = resolve_process_ir_effect_declarations(
        [("p", _root_with_script())],
        declaring("sha256:" + script_digest(_SCRIPT)),
        _symbols(), [], script_registry=registry)
    assert resolution.ok, resolution.findings
    assert resolution.inert == (), resolution.inert
    assert resolution.capabilities_by_root["p"].script_effect(
        "groovy2", _SCRIPT).writes == (("dpp", "OUT"),)
