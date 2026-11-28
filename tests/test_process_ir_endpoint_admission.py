"""#189: one connector capability authority for both dialects.

A ``source``/``target`` endpoint is admitted only by the closed allowlist a
``connector_call`` is checked against (``CONNECTOR_CALL_CAPABILITIES_V1``):

* a ``source`` needs a row that runs with no inbound documents
  (``accepts_input == "none_or_documents"``) AND produces output;
* a ``target`` needs only a row.

Anything else is refused with ``PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED``
at the endpoint's ``/operation_ref``, with the same code and pointer from
``parse_and_compile_process_ir_v1``, ``compile_process_ir_v1`` and
``compile_process_ir_model_v1`` (the #178 pair), and with the same cause through
the public typed plan and compile route.

The compiler-level symbols here are SYNTHETIC resolved symbols: they carry the
family and action a real operation symbol carries after resolution, under
sentinel component ids. The public-route cases author created REST components,
whose family and action the route itself resolves.
"""

from __future__ import annotations

import copy
import sys
from pathlib import Path
from unittest.mock import MagicMock

import pytest

_HERE = Path(__file__).resolve().parent
_src = str(_HERE.parent / "src")
if _src not in sys.path:
    sys.path.insert(0, _src)
sys.path.insert(0, str(_HERE))

from _m12_11_support import APPLIABLE_CONN, APPLIABLE_OP  # noqa: E402
from boomi_mcp.categories.integration_builder import build_integration_action  # noqa: E402
from boomi_mcp.compiler.process_ir import (  # noqa: E402
    ComponentSymbolV1,
    ProcessIRCompileError,
    SymbolTableV1,
    compile_process_ir_v1,
    lower_cfg_to_emission_plan,
    lower_process_ir_to_cfg,
    parse_and_compile_process_ir_v1,
)
from boomi_mcp.compiler.process_ir import connector_capabilities as capabilities  # noqa: E402
from boomi_mcp.compiler.process_ir.connector_capabilities import (  # noqa: E402
    CONNECTOR_CALL_CAPABILITIES_V1,
    DATABASE_FAMILY,
    REST_FAMILY,
    SOAP_FAMILY,
    endpoint_roles_for,
    lookup_capability,
)
from boomi_mcp.compiler.process_ir.contracts import LISTENER_CONNECTOR_TYPES  # noqa: E402
from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_model_v1  # noqa: E402
from boomi_mcp.compiler.process_ir.semantic_validation.pipeline import (  # noqa: E402
    validate_process_ir,
)
from boomi_mcp.errors import (  # noqa: E402
    PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_UNSUPPORTED,
    PROCESS_IR_REFERENCE_CONNECTION_MISMATCH,
    PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND,
    PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND,
)
from boomi_mcp.models.authoring_workflow import (  # noqa: E402
    AuthoringRequestV1,
    ProcessIRAuthoringIntentV1,
)
from boomi_mcp.models.process_component import (  # noqa: E402
    ProcessAuthoringUnitV1,
    ProcessComponentEnvelopeV1,
)
from boomi_mcp.models.process_ir import parse_process_ir_v1  # noqa: E402
from test_issue_158_listener_deployment import (  # noqa: E402,F401
    _ApplyBoundary,
    _cause_codes,
    _no_live_metadata_queries,
    _registry_restored,
)

_CODE = PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED
_STOP = {"kind": "stop"}


def _source(op="src_op", conn="src_conn"):
    return {"kind": "source", "connection_ref": "$ref:" + conn, "operation_ref": "$ref:" + op}


def _target(op="tgt_op", conn="tgt_conn"):
    return {"kind": "target", "connection_ref": "$ref:" + conn, "operation_ref": "$ref:" + op}


def _doc(*steps):
    return {"version": "1", "body": {"kind": "sequence", "steps": list(steps)}}


def _linear(source_pair, target_pair):
    return _doc(_source(), _target(), _STOP), _symbols(src_op=source_pair, tgt_op=target_pair)


def _symbols(**operations):
    """Resolved symbols: one connection per operation, the operation carrying its pair."""
    symbols = []
    for op_key, (family, action) in sorted(operations.items()):
        conn_key = op_key.replace("_op", "_conn")
        symbols.append(
            ComponentSymbolV1(
                ref="$ref:" + conn_key, component_id=conn_key, component_type="connector-settings"
            )
        )
        symbols.append(
            ComponentSymbolV1(
                ref="$ref:" + op_key,
                component_id=op_key,
                component_type="connector-action",
                connector_type=family,
                action_type=action,
            )
        )
    return SymbolTableV1(symbols=tuple(symbols))


def _three_entries(payload, symbols):
    """(code, phase, path) per diagnostic from each compile entry; asserted equal."""
    results = []
    for entry in ("parse_and_compile", "model", "model_v1"):
        try:
            if entry == "parse_and_compile":
                parse_and_compile_process_ir_v1(payload, symbols)
            elif entry == "model":
                compile_process_ir_v1(parse_process_ir_v1(payload), symbols)
            else:
                compile_process_ir_model_v1(parse_process_ir_v1(payload), symbols)
        except ProcessIRCompileError as exc:
            results.append(tuple((d.code, d.phase, d.path) for d in exc.diagnostics))
        else:
            results.append(())
    assert results[0] == results[1] == results[2], results
    return results[0]


def _refused_at(payload, symbols, path):
    assert _three_entries(payload, symbols) == ((_CODE, "reference_resolution", path),)


_REST_GET = (REST_FAMILY, "GET")
_REST_POST = (REST_FAMILY, "POST")
_DB_GET = (DATABASE_FAMILY, "Get")

# ---------------------------------------------------------------------------
# The role rule
# ---------------------------------------------------------------------------


def test_the_role_rule_is_derived_from_the_two_row_facts():
    assert endpoint_roles_for("none_or_documents", True) == ("source", "target")
    assert endpoint_roles_for("none_or_documents", False) == ("target",)
    assert endpoint_roles_for("documents_required", True) == ("target",)
    assert endpoint_roles_for("documents_required", False) == ("target",)


def test_put_and_delete_are_downstream_only_writes_whose_replay_is_derived():
    for action in ("PUT", "DELETE"):
        table = CONNECTOR_CALL_CAPABILITIES_V1[(REST_FAMILY, action.casefold())]
        assert (table.accepts_input, table.produces_output, table.side_effect) == (
            "documents_required", True, "write")
        assert table.retry_safety == "unverified"
        # The packaged PUT/DELETE observations derive the served classification.
        assert lookup_capability(REST_FAMILY, action).retry_safety == "conditionally_idempotent"


# ---------------------------------------------------------------------------
# Sources
# ---------------------------------------------------------------------------

_REFUSED_SOURCES = [
    pytest.param(("officialboomi-X9999Z-openapi-prod", "GET"), id="oem_openapi_read"),
    pytest.param((DATABASE_FAMILY, "Send"), id="database_send"),
    pytest.param((REST_FAMILY, "POST"), id="rest_post"),
    pytest.param((REST_FAMILY, "PATCH"), id="rest_patch"),
    pytest.param((REST_FAMILY, "PUT"), id="rest_put"),
    pytest.param((REST_FAMILY, "DELETE"), id="rest_delete"),
    pytest.param(("invented_family_189", "Fetch"), id="invented_family"),
    pytest.param(("jms", "Listen"), id="queue_listen"),
] + [
    pytest.param((spelling, "Listen"), id="wss_listen_" + spelling.replace(" ", "_"))
    for spelling in sorted(LISTENER_CONNECTOR_TYPES)
]


@pytest.mark.parametrize("pair", _REFUSED_SOURCES)
def test_a_source_without_an_admitting_row_is_refused_at_its_operation_ref(pair):
    payload, symbols = _linear(pair, _REST_POST)
    _refused_at(payload, symbols, "/body/steps/0/operation_ref")


def test_the_oem_read_feeding_a_rest_post_is_refused_on_the_source():
    """The measured probe: OEM/OpenAPI read -> REST POST compiled with zero diagnostics."""
    payload, symbols = _linear(("officialboomi-X9999Z-openapi-prod", "GET"), _REST_POST)
    _refused_at(payload, symbols, "/body/steps/0/operation_ref")


@pytest.mark.parametrize("pair", [_REST_GET, _DB_GET, (SOAP_FAMILY, "EXECUTE")],
                         ids=["rest_get", "database_get", "soap_execute"])
def test_the_entry_rows_are_admitted_as_sources(pair):
    payload, symbols = _linear(pair, _REST_POST)
    assert _three_entries(payload, symbols) == ()


@pytest.mark.parametrize("conjunct", ["accepts_input", "produces_output"])
def test_each_source_conjunct_refuses_on_its_own(monkeypatch, conjunct):
    """Non-vacuity: flip ONE fact of an admitted entry row and the source is refused."""
    key = (DATABASE_FAMILY, "get")
    row = CONNECTOR_CALL_CAPABILITIES_V1[key]
    changed = row.model_copy(update=(
        {"accepts_input": "documents_required"} if conjunct == "accepts_input"
        else {"produces_output": False}))
    table = dict(CONNECTOR_CALL_CAPABILITIES_V1)
    table[key] = changed
    monkeypatch.setattr(capabilities, "CONNECTOR_CALL_CAPABILITIES_V1", table)
    payload, symbols = _linear(_DB_GET, _REST_POST)
    _refused_at(payload, symbols, "/body/steps/0/operation_ref")


def test_a_wss_listen_source_no_longer_raises_the_generic_capability_code():
    payload, symbols = _linear(("wss", "Listen"), _REST_POST)
    codes = {code for code, _phase, _path in _three_entries(payload, symbols)}
    assert PROCESS_IR_CAPABILITY_UNSUPPORTED not in codes
    assert codes == {_CODE}


# ---------------------------------------------------------------------------
# Targets
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "key", sorted(CONNECTOR_CALL_CAPABILITIES_V1), ids=lambda key: "{0}_{1}".format(*key))
def test_every_registered_row_is_admitted_as_a_target(key):
    row = CONNECTOR_CALL_CAPABILITIES_V1[key]
    payload, symbols = _linear(_DB_GET, (row.family, row.action))
    assert _three_entries(payload, symbols) == ()


@pytest.mark.parametrize("pair", [
    pytest.param((REST_FAMILY, "OPTIONS"), id="rest_options"),
    pytest.param(("officialboomi-X9999Z-openapi-prod", "POST"), id="oem_openapi_write"),
    pytest.param(("invented_family_189", "Push"), id="invented_family"),
    pytest.param(("wss", "Listen"), id="wss_listen"),
])
def test_a_target_without_a_row_is_refused_at_its_operation_ref(pair):
    payload, symbols = _linear(_DB_GET, pair)
    _refused_at(payload, symbols, "/body/steps/1/operation_ref")


# ---------------------------------------------------------------------------
# Branch legs, the passthrough root and the Decision true arm
# ---------------------------------------------------------------------------


def _branch(*terminal_ops):
    return {"kind": "branch", "legs": [
        {"steps": [], "terminal": _target(op, op.replace("_op", "_conn"))} for op in terminal_ops
    ]}


def _emitted_targets(payload, symbols):
    """What an ADMITTED routed document emits (ARC-189-10): per target, its
    source path, the action its emitter input carries, and the synthetic role
    of the one shape it leads to — a terminal Stop the plan also lists."""
    assert _three_entries(payload, symbols) == ()
    _cfg, plan = compile_process_ir_v1(parse_process_ir_v1(payload), symbols)
    by_shape = {node.shape_id: node for node in plan.nodes}
    emitted = []
    for node in plan.nodes:
        if getattr(node.emitter_input, "emitter_kind", None) != "connectoraction_target":
            continue
        (edge,) = node.outgoing
        stop = by_shape[edge.to_shape_id]
        assert stop.shape_id in plan.terminal_shape_ids, (stop.shape_id, plan.terminal_shape_ids)
        emitted.append((node.source_path, node.emitter_input.action_type, stop.synthetic_role))
    return sorted(emitted)


def test_branch_leg_targets_admit_put_and_delete_and_refuse_an_unregistered_verb():
    symbols = _symbols(src_op=_DB_GET, put_op=(REST_FAMILY, "PUT"),
                       delete_op=(REST_FAMILY, "DELETE"), bad_op=(REST_FAMILY, "OPTIONS"))
    admitted = _doc(_source(), _branch("put_op", "delete_op"))
    assert _emitted_targets(admitted, symbols) == [
        ("/body/steps/1/legs/0/terminal", "PUT", "terminal_stop"),
        ("/body/steps/1/legs/1/terminal", "DELETE", "terminal_stop"),
    ]
    refused = _doc(_source(), _branch("put_op", "bad_op", "delete_op"))
    _refused_at(refused, symbols, "/body/steps/1/legs/1/terminal/operation_ref")


def test_passthrough_root_branch_leg_targets_pass_through_the_same_check():
    symbols = _symbols(put_op=(REST_FAMILY, "PUT"), delete_op=(REST_FAMILY, "DELETE"),
                       bad_op=(REST_FAMILY, "OPTIONS"))
    entry = {"kind": "passthrough", "label": "Receive"}
    admitted = _doc(entry, _branch("put_op", "delete_op"))
    assert _emitted_targets(admitted, symbols) == [
        ("/body/steps/1/legs/0/terminal", "PUT", "terminal_stop"),
        ("/body/steps/1/legs/1/terminal", "DELETE", "terminal_stop"),
    ]
    refused = _doc(entry, _branch("put_op", "bad_op"))
    _refused_at(refused, symbols, "/body/steps/1/legs/1/terminal/operation_ref")


def _decision_with_target(op):
    static = {"static_value": "a", "value_type": "static"}
    return {
        "kind": "decision",
        "comparison": "equals",
        "left": static,
        "right": dict(static, static_value="b"),
        "true_arm": {"steps": [], "terminal": _target(op, op.replace("_op", "_conn"))},
        "false_arm": {"steps": [], "terminal": _STOP},
    }


def test_a_decision_true_arm_target_passes_through_the_same_check():
    symbols = _symbols(src_op=_DB_GET, put_op=(REST_FAMILY, "PUT"),
                       bad_op=(REST_FAMILY, "OPTIONS"))
    assert _emitted_targets(_doc(_source(), _decision_with_target("put_op")), symbols) == [
        ("/body/steps/1/true_arm/terminal", "PUT", "terminal_stop")]
    _refused_at(_doc(_source(), _decision_with_target("bad_op")), symbols,
                "/body/steps/1/true_arm/terminal/operation_ref")


_INCOMPLETE_METADATA = [
    pytest.param("http", None, "connector-action", id="family_without_action"),
    pytest.param(None, None, "connector-action", id="no_metadata"),
    pytest.param("  ", "GET", "connector-action", id="blank_family"),
    pytest.param(None, None, "transform.map", id="not_an_operation"),
]


def _incomplete_target_symbols(family, action, component_type):
    return SymbolTableV1(symbols=_symbols(src_op=_DB_GET).symbols + (
        ComponentSymbolV1(ref="$ref:tgt_conn", component_id="tgt_conn",
                          component_type="connector-settings"),
        ComponentSymbolV1(ref="$ref:tgt_op", component_id="tgt_op",
                          component_type=component_type, connector_type=family,
                          action_type=action),
    ))


@pytest.mark.parametrize("family,action,component_type", _INCOMPLETE_METADATA)
def test_a_resolved_operation_without_a_connector_pair_is_refused_like_a_call(
        family, action, component_type):
    """The endpoint mirrors the call path: an operation that resolves but carries no
    (family, action) is an unsupported pair supplied by the caller — not a
    compiler defect at compile while typed plan admitted it."""
    symbols = _incomplete_target_symbols(family, action, component_type)
    _refused_at(_doc(_source(), _target(), _STOP), symbols, "/body/steps/1/operation_ref")


# ---------------------------------------------------------------------------
# Parsing stays structural; lowering serves the same diagnostic as a backstop
# ---------------------------------------------------------------------------


def test_bare_parsing_accepts_the_structurally_valid_negatives():
    payload, _symbols_unused = _linear((REST_FAMILY, "POST"), (REST_FAMILY, "OPTIONS"))
    parse_process_ir_v1(payload)


def test_direct_lowering_serves_the_identical_diagnostic():
    payload, symbols = _linear(_DB_GET, (REST_FAMILY, "OPTIONS"))
    cfg = lower_process_ir_to_cfg(parse_process_ir_v1(payload))
    with pytest.raises(ProcessIRCompileError) as excinfo:
        lower_cfg_to_emission_plan(cfg, symbols)
    assert [(d.code, d.phase, d.path) for d in excinfo.value.diagnostics] == [
        (_CODE, "reference_resolution", "/body/steps/1/operation_ref")]


@pytest.mark.parametrize("family,action,component_type", _INCOMPLETE_METADATA)
def test_direct_lowering_refuses_incomplete_metadata_like_compile(
        family, action, component_type):
    """The backstop is the same check, not a lowering-only guard: a missing or
    blank pair is the action code at `/operation_ref` here too, never
    `PROCESS_IR_COMPILE_EMISSION_PLAN_INVALID` at the node."""
    symbols = _incomplete_target_symbols(family, action, component_type)
    cfg = lower_process_ir_to_cfg(parse_process_ir_v1(_doc(_source(), _target(), _STOP)))
    with pytest.raises(ProcessIRCompileError) as excinfo:
        lower_cfg_to_emission_plan(cfg, symbols)
    assert [(d.code, d.phase, d.path) for d in excinfo.value.diagnostics] == [
        (_CODE, "reference_resolution", "/body/steps/1/operation_ref")]


def _first_diagnostic_both_ways(payload, symbols):
    """(code, phase, path) of the FIRST diagnostic from compile and from direct
    lowering, asserted equal (ARC-189-2): one admission order for both."""
    with pytest.raises(ProcessIRCompileError) as compiled:
        compile_process_ir_v1(parse_process_ir_v1(payload), symbols)
    cfg = lower_process_ir_to_cfg(parse_process_ir_v1(payload))
    with pytest.raises(ProcessIRCompileError) as lowered:
        lower_cfg_to_emission_plan(cfg, symbols)
    first = [(d.code, d.phase, d.path) for d in (compiled.value.diagnostics[0],
                                                  lowered.value.diagnostics[0])]
    assert first[0] == first[1], first
    return first[0]


def test_a_path_bound_endpoint_on_an_unregistered_pair_is_refused_for_its_pair():
    """Endpoint admission precedes the dynamic-path passes: the pair is the
    refusal, at `/operation_ref`, not DYNAMIC_PATH_UNSUPPORTED at the node."""
    target = dict(_target(), path_binding={"property_name": "Path"})
    symbols = _symbols(src_op=_DB_GET, tgt_op=("jms", "Send"))
    assert _first_diagnostic_both_ways(_doc(_source(), target, _STOP), symbols) == (
        _CODE, "reference_resolution", "/body/steps/1/operation_ref")


@pytest.mark.parametrize("pair", [(REST_FAMILY, "OPTIONS"), _REST_POST],
                         ids=["unregistered_verb", "registered_verb"])
@pytest.mark.parametrize("missing,code,field", [
    ("$ref:tgt_conn", PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND, "connection_ref"),
    ("$ref:tgt_op", PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND, "operation_ref"),
], ids=["connection", "operation"])
def test_an_unresolved_endpoint_reference_is_refused_as_that_reference(pair, missing, code, field):
    """Admission needs both references resolved, in lowering's order: an
    unresolved one is the missing reference at its own field, identically from
    compile, direct lowering and the semantic report typed plan serves (L3C-189-1)
    — whatever pair sits behind it, so a registered verb is no longer a
    compiler-defect EMISSION_PLAN_INVALID and an unregistered one is not the
    action code."""
    symbols = _symbols(src_op=_DB_GET, tgt_op=pair)
    symbols = SymbolTableV1(symbols=tuple(
        symbol for symbol in symbols.symbols if symbol.ref != missing))
    payload = _doc(_source(), _target(), _STOP)
    expected = (code, "reference_resolution", "/body/steps/1/" + field)
    assert _first_diagnostic_both_ways(payload, symbols) == expected
    report = validate_process_ir(parse_process_ir_v1(payload), symbols)
    assert report.is_valid is False, report
    assert [(f.code, f.path) for f in report.errors][:1] == [(code, "/body/steps/1/" + field)]


def _admission_refusals():
    """Every refusal `admit_endpoint` can serve, TRIGGERED rather than listed:
    a missing connection, a connection of another kind, a missing operation,
    and an unadmitted pair. Returns {code: path}."""
    def without(symbols, ref):
        return SymbolTableV1(symbols=tuple(s for s in symbols.symbols if s.ref != ref))

    base = _symbols(src_op=_DB_GET, tgt_op=_REST_POST)
    wrong_kind = SymbolTableV1(symbols=tuple(
        ComponentSymbolV1(ref=s.ref, component_id=s.component_id,
                          component_type="connector-action", connector_type="rest",
                          action_type="POST")
        if s.ref == "$ref:tgt_conn" else s for s in base.symbols))
    cases = (without(base, "$ref:tgt_conn"), wrong_kind, without(base, "$ref:tgt_op"),
             _symbols(src_op=_DB_GET, tgt_op=(REST_FAMILY, "OPTIONS")))
    refusals = {}
    for symbols in cases:
        code, _phase, path = _first_diagnostic_both_ways(_doc(_source(), _target(), _STOP), symbols)
        refusals[code] = path
    return refusals


def test_a_sentinel_typed_connection_is_exempt_only_inside_the_legacy_adapter():
    """The legacy adapter's alias-table exemption is scoped to its own lowering
    call: a caller that types its "connection" `sentinel` is refused like any
    other non-connection, and the same symbols lower inside the scope."""
    from boomi_mcp.compiler.process_ir.connector_resolution import legacy_alias_lowering

    base = _symbols(src_op=_DB_GET, tgt_op=_REST_POST)
    symbols = SymbolTableV1(symbols=tuple(
        ComponentSymbolV1(ref=s.ref, component_id=s.component_id, component_type="sentinel")
        if s.ref == "$ref:tgt_conn" else s for s in base.symbols))
    payload = _doc(_source(), _target(), _STOP)
    assert _first_diagnostic_both_ways(payload, symbols) == (
        PROCESS_IR_REFERENCE_CONNECTION_MISMATCH, "reference_resolution",
        "/body/steps/1/connection_ref")
    cfg = lower_process_ir_to_cfg(parse_process_ir_v1(payload))
    with legacy_alias_lowering():
        lower_cfg_to_emission_plan(cfg, symbols)


def _admission_codes_in_source():
    """Every code `admit_endpoint` can raise, read from the SOURCE (L3C-189-6/-8):
    the first argument of each `raise_compile_error` in `admit_endpoint` and in
    every function it calls, transitively, ACROSS modules — each callee is
    resolved through the calling function's own globals and parsed from its own
    source. A callee that cannot be accounted for (not a plain function, a
    builtin or a class) fails the walk instead of being skipped, so a refusal
    added anywhere in the admission chain is in the set by construction."""
    import ast
    import builtins
    import inspect
    import textwrap
    import types

    from boomi_mcp import errors
    from boomi_mcp.compiler.process_ir import connector_resolution as module

    def code_of(node, fn):
        if isinstance(node, ast.Name):
            value = fn.__globals__.get(node.id, getattr(errors, node.id, None))
            assert isinstance(value, str), (fn.__qualname__, node.id)
            return value
        raise AssertionError("unaccountable refusal code in {0}".format(fn.__qualname__))

    seen, pending, codes = set(), [module.admit_endpoint], set()
    while pending:
        fn = pending.pop()
        key = (fn.__module__, fn.__qualname__)
        if key in seen:
            continue
        seen.add(key)
        tree = ast.parse(textwrap.dedent(inspect.getsource(fn)))
        for call in ast.walk(tree):
            if not isinstance(call, ast.Call):
                continue
            if isinstance(call.func, ast.Name):
                name = call.func.id
                if name == "raise_compile_error":
                    codes.add(code_of(call.args[0], fn))
                    continue
                target = fn.__globals__.get(name, getattr(builtins, name, None))
                if target is None:
                    # A function-local import: resolve it in the module it names.
                    target = _local_import(tree, name, fn)
            else:
                continue  # attribute calls: methods on values (str.strip, ...), never a refusal site
            if isinstance(target, types.FunctionType):
                if target.__module__.startswith("boomi_mcp"):
                    pending.append(target)
                continue
            assert isinstance(target, (type, types.BuiltinFunctionType)) or target is None or callable(target), (
                fn.__qualname__, name, target)
    qualnames = {qual for _mod, qual in seen}
    assert {"admit_endpoint", "resolve_endpoint_references",
            "require_endpoint_connector_capability", "canonicalize_connector_metadata",
            "lookup_capability"} <= qualnames, sorted(qualnames)
    return codes


def _local_import(tree, name, fn):
    import ast
    import importlib

    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and any(a.asname == name or a.name == name for a in node.names):
            package = fn.__module__.rsplit(".", node.level)[0] if node.level else ""
            module = importlib.import_module(
                (package + "." + node.module) if node.level and node.module else (node.module or package))
            return getattr(module, name)
    raise AssertionError("unresolvable callee {0} in {1}".format(name, fn.__qualname__))


def test_every_admission_refusal_serves_text_for_an_endpoint():
    """Structural (L3C-189-4, second instance of the served-text class): a code
    endpoint admission raises must not serve only connector_call guidance. The
    code set is DERIVED from the routine's source; every code in it must also be
    triggered by a real endpoint (so the set is not vacuous) and must serve a
    message addressing a step generally and a remediation naming the endpoint
    form, so the next code admission starts raising is covered by construction."""
    from boomi_mcp.compiler.process_ir import diagnostics

    derived = _admission_codes_in_source()
    refusals = _admission_refusals()
    assert set(refusals) == derived, (sorted(refusals), sorted(derived))
    assert refusals == {
        PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND: "/body/steps/1/connection_ref",
        PROCESS_IR_REFERENCE_CONNECTION_MISMATCH: "/body/steps/1/connection_ref",
        PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND: "/body/steps/1/operation_ref",
        _CODE: "/body/steps/1/operation_ref",
    }, refusals
    for code in derived:
        remediation = diagnostics._REMEDIATION[code]
        assert "source or target" in remediation, (code, remediation)
        assert "this call's" not in diagnostics._MESSAGES[code], code
        assert "connector call's" not in diagnostics._MESSAGES[code], code


# ---------------------------------------------------------------------------
# PUT and DELETE as downstream connector calls
# ---------------------------------------------------------------------------


def _call_symbols(action):
    return SymbolTableV1(symbols=(
        ComponentSymbolV1(ref="$ref:rconn", component_id="rconn",
                          component_type="connector-settings", connector_type=REST_FAMILY),
        ComponentSymbolV1(ref="$ref:get_op", component_id="get_op",
                          component_type="connector-action", connector_type=REST_FAMILY,
                          action_type="GET", connection_ref="$ref:rconn"),
        ComponentSymbolV1(ref="$ref:call_op", component_id="call_op",
                          component_type="connector-action", connector_type=REST_FAMILY,
                          action_type=action, connection_ref="$ref:rconn"),
    ))


@pytest.mark.parametrize("action", ["PUT", "DELETE"])
def test_put_and_delete_compile_as_downstream_connector_calls(action):
    payload = _doc({"kind": "connector_call", "operation_ref": "$ref:get_op"},
                   {"kind": "connector_call", "operation_ref": "$ref:call_op"}, _STOP)
    assert _three_entries(payload, _call_symbols(action)) == ()


@pytest.mark.parametrize("action", ["PUT", "DELETE"])
def test_put_and_delete_cannot_be_the_entry_connector_call(action):
    """Downstream only: as the entry call there is no inbound document to consume."""
    payload = _doc({"kind": "connector_call", "operation_ref": "$ref:call_op"}, _STOP)
    codes = {code for code, _phase, _path in _three_entries(payload, _call_symbols(action))}
    assert codes == {"PROCESS_IR_SEMANTIC_CARDINALITY_MISMATCH"}, codes


# ---------------------------------------------------------------------------
# The public typed route: plan and compile carry the same cause
# ---------------------------------------------------------------------------


def _rest_op(key, method):
    op = copy.deepcopy(APPLIABLE_OP)
    op.update(key=key, name="I189 " + key)
    op["config"].update(component_name="I189 " + key, method=method)
    return op


def _typed_request(source_method, target_method):
    components = (APPLIABLE_CONN, _rest_op("src", source_method), _rest_op("dst", target_method))
    doc = _doc(
        {"kind": "source", "connection_ref": "$ref:conn", "operation_ref": "$ref:src"},
        {"kind": "target", "connection_ref": "$ref:conn", "operation_ref": "$ref:dst"},
        _STOP,
    )
    unit = ProcessAuthoringUnitV1(
        envelope=ProcessComponentEnvelopeV1(
            component_key="root", name="I189 Root", action="create",
            depends_on=("conn", "src", "dst")),
        process_ir=parse_process_ir_v1(doc),
    )
    return AuthoringRequestV1(intent=ProcessIRAuthoringIntentV1(
        integration_name="I189 Integration", units=(unit,), components=components,
    )).model_dump(mode="json")


def _plan_and_compile(raw):
    boundary = _ApplyBoundary()
    with boundary.installed():
        planned = build_integration_action(
            MagicMock(), "qa_profile", "plan", config={"authoring_request": raw})
        compiled = build_integration_action(
            MagicMock(), "qa_profile", "compile", config={"authoring_request": raw})
    assert boundary.created == [] and boundary.executed == {}
    return planned, compiled


def _capability_items(items):
    return [item for item in items or ()
            if _CODE == item.get("code") or _CODE in (item.get("cause_codes") or ())]


def _assert_refused_envelopes(planned, compiled):
    """Each surface's OWN envelope, never a pool of buckets (ARC-189-9): a plan
    refuses in ``authoring_result.errors`` with an invalid report; a compile
    refuses with ``_success`` False, its causes in ``authoring_diagnostics``,
    and no artifact fingerprints served."""
    plan_result = planned["authoring_result"]
    assert plan_result["validation_report"]["is_valid"] is False, plan_result
    assert compiled["_success"] is False, compiled
    assert "artifact_fingerprints" not in (compiled.get("authoring_result") or {}), compiled
    return (_capability_items(plan_result.get("errors")),
            _capability_items(compiled.get("authoring_diagnostics")))


@pytest.mark.parametrize("source_method,target_method,pointer", [
    pytest.param("POST", "PUT", "/body/steps/0/operation_ref", id="rest_post_source"),
    pytest.param("GET", "OPTIONS", "/body/steps/1/operation_ref", id="rest_options_target"),
])
def test_typed_plan_and_compile_refuse_with_the_same_cause_and_pointer(
        source_method, target_method, pointer):
    planned, compiled = _plan_and_compile(_typed_request(source_method, target_method))
    assert "PROCESS_COMPONENT_AUTHORING_UNIT_REQUIRED" not in _cause_codes(planned)
    plan_items, compile_items = _assert_refused_envelopes(planned, compiled)
    assert plan_items and compile_items, (_cause_codes(planned), _cause_codes(compiled))
    assert {item.get("path") for item in plan_items} == {pointer}, plan_items
    assert {item.get("path") for item in compile_items} == {pointer}, compile_items
    assert {item.get("code") for item in compile_items} == {"AUTHORING_COMPILE_BLOCKED"}


def test_typed_plan_and_compile_admit_routed_put_and_delete_targets():
    """ARC-189-10: the public route admits PUT and DELETE as Branch-leg targets
    behind a REST GET source, and compile serves the artifact fingerprints."""
    components = (APPLIABLE_CONN, _rest_op("src", "GET"), _rest_op("put", "PUT"),
                  _rest_op("delete", "DELETE"))
    target = lambda key: {"kind": "target", "connection_ref": "$ref:conn",  # noqa: E731
                          "operation_ref": "$ref:" + key}
    doc = _doc(
        {"kind": "source", "connection_ref": "$ref:conn", "operation_ref": "$ref:src"},
        {"kind": "branch", "legs": [{"steps": [], "terminal": target("put")},
                                    {"steps": [], "terminal": target("delete")}]},
    )
    unit = ProcessAuthoringUnitV1(
        envelope=ProcessComponentEnvelopeV1(
            component_key="root", name="I189 Root", action="create",
            depends_on=("conn", "src", "put", "delete")),
        process_ir=parse_process_ir_v1(doc),
    )
    raw = AuthoringRequestV1(intent=ProcessIRAuthoringIntentV1(
        integration_name="I189 Integration", units=(unit,), components=components,
    )).model_dump(mode="json")
    planned, compiled = _plan_and_compile(raw)
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _cause_codes(planned)
    assert compiled["_success"] is True, _cause_codes(compiled)
    assert compiled["authoring_result"]["artifact_fingerprints"], compiled["authoring_result"]


def test_typed_plan_admits_a_rest_put_target():
    planned, compiled = _plan_and_compile(_typed_request("GET", "PUT"))
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _cause_codes(planned)
    assert compiled["_success"] is True, _cause_codes(compiled)


# ---------------------------------------------------------------------------
# ARC-189-1: the declared pair cannot stand over submitted bytes of another family
# ---------------------------------------------------------------------------

_SUBMITTED_GET = (
    _HERE / "fixtures" / "boomi" / "replay_identity" / "cap159-s3-bound-profiles"
    / "op-get-3cbe300a.xml"
)
_REST_SUBTYPE = 'subType="officialboomi-X3979C-rest-prod"'
_OEM_SUBTYPE = 'subType="officialboomi-X3979C-openapi-prod"'


def _submitted_source_request(subtype):
    xml = _SUBMITTED_GET.read_text()
    assert _REST_SUBTYPE in xml  # non-vacuity: the swap below changes the family
    source = _rest_op("src", "GET")
    # The capture's own route, so the truthful control declares nothing false.
    source["config"]["path"] = "/admin/refdata/api/v1/rdcds/currency/QA_currency_E0D9B5299C"
    source["config"]["xml"] = (
        xml.replace(" " + _REST_SUBTYPE, "") if subtype == "" else xml.replace(_REST_SUBTYPE, subtype))
    components = (APPLIABLE_CONN, source, _rest_op("dst", "POST"))
    doc = _doc(
        {"kind": "source", "connection_ref": "$ref:conn", "operation_ref": "$ref:src"},
        {"kind": "target", "connection_ref": "$ref:conn", "operation_ref": "$ref:dst"},
        _STOP,
    )
    unit = ProcessAuthoringUnitV1(
        envelope=ProcessComponentEnvelopeV1(
            component_key="root", name="I189 Root", action="create",
            depends_on=("conn", "src", "dst")),
        process_ir=parse_process_ir_v1(doc),
    )
    return AuthoringRequestV1(intent=ProcessIRAuthoringIntentV1(
        integration_name="I189 Integration", units=(unit,), components=components,
    )).model_dump(mode="json")


@pytest.mark.parametrize("subtype", [_OEM_SUBTYPE, 'subType=""', ""],
                         ids=["unrecognized_family", "blank_subtype", "no_subtype"])
def test_submitted_xml_of_an_unrecognized_family_cannot_be_declared_rest(subtype):
    """ARC-189-1 and its reopened sibling: bytes naming an unrecognized family,
    or naming none at all, cannot stand behind a declared REST pair."""
    planned, compiled = _plan_and_compile(_submitted_source_request(subtype))
    _assert_refused_envelopes(planned, compiled)
    for result in (planned, compiled):
        assert "CONNECTOR_REPLAY_IDENTITY_MISMATCH" in _cause_codes(result), _cause_codes(result)


def test_submitted_rest_xml_declared_rest_still_compiles():
    planned, compiled = _plan_and_compile(_submitted_source_request(_REST_SUBTYPE))
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _cause_codes(planned)
    assert compiled["_success"] is True, _cause_codes(compiled)
