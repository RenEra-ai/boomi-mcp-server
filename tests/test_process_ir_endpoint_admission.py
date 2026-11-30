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
import re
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
from boomi_mcp.authoring.connector_resolution_snapshot import live_identity_from_component_xml  # noqa: E402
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
]
# A resolved symbol that is not a connector action at all is the reference's
# kind, not its pair: `test_an_endpoint_reference_of_another_kind_is_refused_at_its_field`.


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


def test_every_admission_refusal_serves_text_for_an_endpoint():
    """Structural (L3C-189-4/-6/-8/-9, the served-text class): the codes endpoint
    admission may refuse with are the CLOSED contract `ENDPOINT_ADMISSION_CODES`,
    which `admit_endpoint` enforces at runtime (any other code beneath it is a
    compiler defect — witnessed below). Every declared code is triggered by a
    real endpoint, so the contract is not vacuous, and each serves a message
    addressing a step generally and a remediation naming the endpoint form."""
    from boomi_mcp.compiler.process_ir import diagnostics
    from boomi_mcp.compiler.process_ir.connector_resolution import ENDPOINT_ADMISSION_CODES

    derived = set(ENDPOINT_ADMISSION_CODES)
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


def test_a_refusal_outside_the_admission_contract_is_a_compiler_defect(monkeypatch):
    """The contract is enforced, not described: a helper beneath `admit_endpoint`
    that starts refusing with an undeclared code — however it is called, module-
    qualified or not — reaches the caller as PROCESS_IR_COMPILE_INTERNAL, never as
    a refusal whose served text was never checked for an endpoint."""
    from boomi_mcp.compiler.process_ir import connector_capabilities as caps
    from boomi_mcp.compiler.process_ir import diagnostics

    def refusing(_family, _action):
        raise diagnostics.raise_compile_error(
            PROCESS_IR_CAPABILITY_UNSUPPORTED, "reference_resolution", "/body")

    monkeypatch.setattr(caps, "lookup_capability", refusing)
    monkeypatch.setattr(
        "boomi_mcp.compiler.process_ir.connector_resolution.lookup_capability", refusing)
    code, _phase, path = _first_diagnostic_both_ways(
        _doc(_source(), _target(), _STOP), _symbols(src_op=_DB_GET, tgt_op=_REST_POST))
    assert (code, path) == ("PROCESS_IR_COMPILE_INTERNAL", "/body/steps/0"), (code, path)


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
    if subtype == "untyped_root":
        # L3C-189-10: the root names neither its type nor its subtype, while an
        # inner field still carries a `type` attribute — the case a reader taking
        # the first `type` it meets would have mistaken for the document's kind.
        stripped = xml.replace(" " + _REST_SUBTYPE, "").replace(' type="connector-action"', "", 1)
        assert 'type="connector-action"' not in stripped.split(">", 1)[0] and ' type="' in stripped
        source["config"]["xml"] = stripped
    else:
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


@pytest.mark.parametrize("subtype", [_OEM_SUBTYPE, 'subType=""', "", "untyped_root"],
                         ids=["unrecognized_family", "blank_subtype", "no_subtype",
                              "no_root_type_or_subtype"])
def test_submitted_xml_of_an_unrecognized_family_cannot_be_declared_rest(subtype):
    """ARC-189-1 and its reopened sibling: bytes naming an unrecognized family,
    or naming none at all, cannot stand behind a declared REST pair."""
    planned, compiled = _plan_and_compile(_submitted_source_request(subtype))
    _assert_refused_envelopes(planned, compiled)
    # An untyped root is refused one step earlier, as bytes that do not name the
    # declared component type (ARC-189-r2-1); the rest as a family mismatch.
    expected = ("CONNECTOR_REPLAY_SUBMITTED_XML_UNREADABLE" if subtype == "untyped_root"
                else "CONNECTOR_REPLAY_IDENTITY_MISMATCH")
    for result in (planned, compiled):
        assert expected in _cause_codes(result), _cause_codes(result)


def _identity_mismatch_fields(node, found=None):
    """The field every served CONNECTOR_REPLAY_IDENTITY_MISMATCH row names."""
    found = set() if found is None else found
    if isinstance(node, dict):
        if node.get("code") == "CONNECTOR_REPLAY_IDENTITY_MISMATCH":
            found.add(node.get("path"))
        for value in node.values():
            _identity_mismatch_fields(value, found)
    elif isinstance(node, list):
        for value in node:
            _identity_mismatch_fields(value, found)
    return found


@pytest.mark.parametrize("subtype", [_OEM_SUBTYPE, 'subType=""', ""],
                         ids=["unrecognized_family", "blank_subtype", "no_subtype"])
def test_an_unsettled_family_is_reported_once_not_as_a_missing_route_too(subtype):
    """QA-189-r15-01: bytes that carry exactly the declared static route but no
    recognized family are wrong in ONE field. The route reader needs a known
    family, so its unread path is the family's defect: a second row calling the
    bytes pathless would send the caller to fix a field that is right."""
    planned, compiled = _plan_and_compile(_submitted_source_request(subtype))
    _assert_refused_envelopes(planned, compiled)
    for result in (planned, compiled):
        assert _identity_mismatch_fields(result) == {"family"}, _identity_mismatch_fields(result)


def test_a_route_the_bytes_omit_is_still_reported_beside_a_settled_family():
    """Control for the suppression above: with the family settled, a declared
    static route the bytes do not carry is its own row."""
    planned, compiled = _plan_and_compile(_request_with_source_xml(_unsettled_variant("no_path")))
    for result in (planned, compiled):
        assert _identity_mismatch_fields(result) == {"path"}, _identity_mismatch_fields(result)


def test_submitted_rest_xml_declared_rest_still_compiles():
    planned, compiled = _plan_and_compile(_submitted_source_request(_REST_SUBTYPE))
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _cause_codes(planned)
    assert compiled["_success"] is True, _cause_codes(compiled)


# ---------------------------------------------------------------------------
# ARC-189-r2-1: submitted bytes must SETTLE every fact the declaration asserts
# ---------------------------------------------------------------------------

_SUBMITTED_CONN = _SUBMITTED_GET.parent / "rest-conn-b0d70f36.xml"
_GET_VERB = 'customOperationType="GET"'
_ROOT_ACTION_TYPE = ' type="connector-action"'
_SUBMITTED_ROUTE = "/admin/refdata/api/v1/rdcds/currency/QA_currency_E0D9B5299C"
_BOOMI_NS_DECL = 'xmlns:bns="http://api.platform.boomi.com/"'
_UNSETTLED = {"CONNECTOR_REPLAY_IDENTITY_MISMATCH", "CONNECTOR_REPLAY_SUBMITTED_XML_UNREADABLE"}


def _unsettled_variant(variant):
    """Operation bytes that do not positively settle the declared REST GET."""
    xml = _SUBMITTED_GET.read_text()
    assert _GET_VERB in xml and _ROOT_ACTION_TYPE in xml.split(">", 2)[1]
    if variant == "connection_capture":
        conn = _SUBMITTED_CONN.read_text()
        assert 'type="connector-settings"' in conn and _REST_SUBTYPE in conn
        return conn
    if variant == "no_verb":
        return xml.replace(_GET_VERB, "")
    if variant == "no_root_type_no_verb":
        return xml.replace(_ROOT_ACTION_TYPE, "", 1).replace(_GET_VERB, "")
    if variant == "subtype_only_on_a_child":
        moved = xml.replace(" " + _REST_SUBTYPE, "", 1)
        return moved.replace("<Operation ", "<Operation " + _REST_SUBTYPE + " ", 1)
    if variant == "connection_root_type":
        return xml.replace(_ROOT_ACTION_TYPE, ' type="connector-settings"', 1)
    # ARC-189-r3-1: the operation's facts exist only off the storage path the
    # platform reads — a root in a foreign namespace, a root of another name, or
    # the real object/Operation/Configuration nested one level too deep beside
    # an empty operation at the true location.
    if variant == "foreign_namespace_root":
        assert _BOOMI_NS_DECL in xml
        return xml.replace(_BOOMI_NS_DECL, 'xmlns:bns="urn:not-boomi"', 1)
    if variant == "root_of_another_name":
        return xml.replace("<bns:Component ", "<bns:Thing ", 1).replace("</bns:Component>", "</bns:Thing>")
    if variant == "operation_nested_below_its_location":
        start, end = xml.index("<bns:object>"), xml.index("</bns:object>") + len("</bns:object>")
        return (xml[:start] + '<bns:object><Operation xmlns=""><Configuration/></Operation><wrap>'
                + xml[start:end] + "</wrap></bns:object>" + xml[end:])
    path_field = '<field id="path" type="string" value="{0}"/>'.format(_SUBMITTED_ROUTE)
    assert path_field in xml
    # L3C-189-r14-2: the namespace rule holds for EVERY element a fact is read
    # from, not only the anchor path above it — the family config and its path
    # field included, whether foreign by prefix or by a default redeclaration.
    if variant == "family_config_in_a_foreign_default_namespace":
        return xml.replace("<GenericOperationConfig ", '<GenericOperationConfig xmlns="urn:not-boomi" ', 1)
    if variant == "verb_only_on_a_foreign_family_config":
        real = re.search(r"<GenericOperationConfig\b[^>]*>", xml).group(0)
        decoy = '<x:GenericOperationConfig xmlns:x="urn:not-boomi" {0}/>'.format(_GET_VERB)
        return xml.replace(real, decoy + real.replace(_GET_VERB, ""), 1)
    if variant == "path_field_in_a_foreign_namespace":
        return xml.replace(path_field, path_field.replace("<field ", '<x:field xmlns:x="urn:not-boomi" ', 1))
    # L3C-189-r15-1: XML binds the reserved ``xml`` prefix implicitly, so an
    # ``xml:``-qualified element is in a foreign namespace without any
    # declaration. A hand-kept scope map read it as "none" and let it speak.
    if variant == "family_config_in_the_reserved_xml_namespace":
        assert xml.count("<GenericOperationConfig ") == 1 and xml.count("</GenericOperationConfig>") == 1
        return xml.replace("<GenericOperationConfig ", "<xml:GenericOperationConfig ", 1).replace(
            "</GenericOperationConfig>", "</xml:GenericOperationConfig>", 1)
    if variant == "path_field_in_the_reserved_xml_namespace":
        return xml.replace(path_field, path_field.replace("<field ", "<xml:field ", 1))
    # An undeclared ``bns:`` prefix is unbound: the platform's namespace-aware
    # parser cannot read it, so neither does this one (pinned direction).
    if variant == "undeclared_component_prefix":
        assert xml.count(_BOOMI_NS_DECL) == 1
        return xml.replace(_BOOMI_NS_DECL, "", 1)
    if variant == "no_path":
        return xml.replace(path_field, "")
    if variant == "path_composed_per_document":
        return xml.replace(path_field, '<field id="path" type="string" value=""/>')
    raise AssertionError(variant)


def _request_with_source_xml(xml):
    raw = _submitted_source_request(_REST_SUBTYPE)
    for component in raw["intent"]["components"]:
        if component["key"] == "src":
            component["config"]["xml"] = xml
    return raw


@pytest.mark.parametrize("variant", [
    "connection_capture", "no_verb", "no_root_type_no_verb", "subtype_only_on_a_child",
    "connection_root_type", "no_path", "path_composed_per_document",
    "foreign_namespace_root", "root_of_another_name", "operation_nested_below_its_location",
    "family_config_in_a_foreign_default_namespace", "verb_only_on_a_foreign_family_config",
    "path_field_in_a_foreign_namespace",
    "family_config_in_the_reserved_xml_namespace", "path_field_in_the_reserved_xml_namespace",
    "undeclared_component_prefix",
])
def test_submitted_bytes_that_do_not_settle_the_declared_operation_are_refused(variant):
    """ARC-189-r2-1: the caller's OWN bytes are what apply installs, so a declared
    fact they omit or contradict is refused at plan AND compile — a connection
    capture standing in for an operation, an operation naming no verb, a root
    naming no kind, a subtype only a child element carries, a connection's kind."""
    planned, compiled = _plan_and_compile(_request_with_source_xml(_unsettled_variant(variant)))
    _assert_refused_envelopes(planned, compiled)
    for result in (planned, compiled):
        assert _UNSETTLED & set(_cause_codes(result)), _cause_codes(result)


def test_a_submitted_connection_capture_still_compiles_as_the_connection():
    """Positive control: a raw connection's bytes name no verb because a
    connection has none, and its declaration asserts none."""
    raw = _submitted_source_request(_REST_SUBTYPE)
    for component in raw["intent"]["components"]:
        if component["key"] == "conn":
            component["config"]["xml"] = _SUBMITTED_CONN.read_text()
    planned, compiled = _plan_and_compile(raw)
    assert planned["authoring_result"]["validation_report"]["is_valid"] is True, _cause_codes(planned)
    assert compiled["_success"] is True, _cause_codes(compiled)


# ---------------------------------------------------------------------------
# ARC-189-r2-2: both endpoint references are kind-checked by one rule
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("field,kind,code", [
    ("tgt_conn", "connector-action", PROCESS_IR_REFERENCE_CONNECTION_MISMATCH),
    ("tgt_op", "connector-settings", PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND),
    ("tgt_op", "sentinel", PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND),
    ("tgt_op", "transform.map", PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND),
    # ARC-189-r3-3: the emitter matches a kind exactly, so admission does too.
    ("tgt_op", "Connector-Action", PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND),
    ("tgt_conn", "Connector-Settings", PROCESS_IR_REFERENCE_CONNECTION_MISMATCH),
], ids=["connection_naming_an_operation", "operation_naming_a_connection",
        "operation_typed_sentinel_outside_the_adapter", "operation_naming_a_map",
        "operation_kind_in_another_case", "connection_kind_in_another_case"])
def test_an_endpoint_reference_of_another_kind_is_refused_at_its_field(field, kind, code):
    """A reference resolving to a component of another kind is refused at its own
    field — an operation_ref naming a connection that carries a pair, too, which
    planned valid and compiled while apply refused it. The connector pair rides
    on the swapped symbol so only its kind is wrong."""
    base = _symbols(src_op=_DB_GET, tgt_op=_REST_POST)
    symbols = SymbolTableV1(symbols=tuple(
        ComponentSymbolV1(ref=s.ref, component_id=s.component_id, component_type=kind,
                          connector_type=REST_FAMILY, action_type="POST")
        if s.ref == "$ref:" + field else s for s in base.symbols))
    payload = _doc(_source(), _target(), _STOP)
    pointer = "/body/steps/1/" + ("connection_ref" if field.endswith("_conn") else "operation_ref")
    assert _first_diagnostic_both_ways(payload, symbols) == (code, "reference_resolution", pointer)
    report = validate_process_ir(parse_process_ir_v1(payload), symbols)
    assert [(f.code, f.path) for f in report.errors][:1] == [(code, pointer)]


def test_a_sentinel_typed_operation_is_exempt_only_inside_the_legacy_adapter():
    from boomi_mcp.compiler.process_ir.connector_resolution import legacy_alias_lowering

    base = _symbols(src_op=_DB_GET, tgt_op=_REST_POST)
    symbols = SymbolTableV1(symbols=tuple(
        ComponentSymbolV1(ref=s.ref, component_id=s.component_id, component_type="sentinel",
                          connector_type=REST_FAMILY, action_type="POST")
        if s.ref in ("$ref:tgt_conn", "$ref:tgt_op") else s for s in base.symbols))
    cfg = lower_process_ir_to_cfg(parse_process_ir_v1(_doc(_source(), _target(), _STOP)))
    with legacy_alias_lowering():
        lower_cfg_to_emission_plan(cfg, symbols)


def test_typed_plan_and_compile_refuse_an_operation_ref_naming_a_connection():
    """ARC-189-r2-2 at the public boundary: a connector-settings component carrying
    `config.action_type` named as an endpoint's operation_ref."""
    raw = _typed_request("GET", "POST")
    for component in raw["intent"]["components"]:
        if component["key"] == "dst":
            component.update(type="connector-settings")
            component["config"] = {"connector_type": "rest", "component_name": "I189 dst",
                                   "base_url": "https://orders.example.invalid", "auth": "NONE",
                                   "action_type": "GET"}
    planned, compiled = _plan_and_compile(raw)
    assert planned["authoring_result"]["validation_report"]["is_valid"] is False, planned
    assert compiled["_success"] is False, compiled
    for result in (planned, compiled):
        assert PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND in _cause_codes(result), _cause_codes(result)


# ---------------------------------------------------------------------------
# ARC-189-r3-2: apply dispatches on the component's own type, never a duplicate
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("outer,inner", [
    ("connector-action", "connector-settings"),
    ("connector-settings", "connector-action"),
])
def test_a_duplicate_component_type_cannot_redirect_the_create(monkeypatch, outer, inner):
    """Plan validates, and the compiler admits, a component by its own ``type``. A
    ``config.component_type`` naming another kind used to survive into the
    payload, so a declared operation was created by the connection builder and
    its symbol rebound to that connection. Apply now hands the builder the
    declared kind."""
    from unittest import mock

    from boomi_mcp.categories import integration_builder
    from boomi_mcp.models.integration_models import IntegrationComponentSpec

    seen = []

    def recording_create(_client, _profile, payload, **_kwargs):
        seen.append(payload.get("component_type"))
        return {"_success": True, "component_id": "id-new", "name": "n", "type": outer}

    monkeypatch.setattr(integration_builder, "create_connector", recording_create)
    comp = IntegrationComponentSpec(
        key="op", type=outer, action="create", name="I189 Op",
        config={"connector_type": "rest_client", "component_type": inner, "method": "GET",
                "path": "/v1/items"},
    )
    client = mock.MagicMock()
    integration_builder._execute_component(client, "dev", comp, comp.config)
    assert seen == [outer], seen


def test_a_namespace_redeclared_back_to_the_component_namespace_still_settles():
    """The rule is about the namespace an element is IN, not about declarations:
    a family config that re-declares the Boomi namespace (or the empty one) is
    still the operation, so the B19 invariant does not refuse ordinary bytes."""
    xml = _SUBMITTED_GET.read_text()
    for declaration in ('xmlns="http://api.platform.boomi.com/"', 'xmlns=""'):
        variant = xml.replace("<GenericOperationConfig ", "<GenericOperationConfig " + declaration + " ", 1)
        identity = live_identity_from_component_xml("src", variant)
        assert (identity.action, identity.path) == ("GET", _SUBMITTED_ROUTE), identity


@pytest.mark.parametrize("kind", ["profile.json", "Profile.JSON", "PROFILE.XML"])
def test_a_profile_kind_the_emitter_never_resolves_keeps_its_case_folded_reading(kind):
    """L3C-189-r14-1: the exact kind rule is the EMITTER's and applies where the
    emitter resolves a symbol. A listener's request profile is never an emitter
    requirement, so a ``Profile.JSON`` request profile compiles AND emits, as it
    did before ARC-189-r3-3; the map-continuity identity reads it the same way."""
    from boomi_mcp.compiler.process_ir.connector_resolution import _profile_identity
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1, SymbolTableV1
    from boomi_mcp.compiler.process_ir.emitter_registry import emit_process
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1

    profile = ComponentSymbolV1(ref="$ref:req_profile", component_id="PROF-1", component_type=kind)
    symbols = SymbolTableV1(symbols=(
        ComponentSymbolV1(ref="$ref:op", component_id="WSSOP-1", component_type="connector-action",
                          connector_type="wss", action_type="Listen",
                          input_document_type="singlejson", input_profile_ref="$ref:req_profile"),
        ComponentSymbolV1(ref="$ref:tc", component_id="TGT-CONN",
                          component_type="connector-settings", connector_type="rest"),
        ComponentSymbolV1(ref="$ref:to", component_id="TGT-OP", component_type="connector-action",
                          connector_type="rest", action_type="POST"),
        profile,
    ))
    doc = {"version": "1", "body": {"kind": "sequence", "steps": [
        {"kind": "listener", "operation_ref": "$ref:op",
         "inbound_validation": {"mode": "profile_bound"}},
        {"kind": "target", "connection_ref": "$ref:tc", "operation_ref": "$ref:to"},
        {"kind": "stop"},
    ]}}
    _cfg, plan = compile_process_ir_v1(parse_process_ir_v1(doc), symbols)
    emit_process(plan, symbols)
    assert _profile_identity({"$ref:req_profile": profile}, "$ref:req_profile") is not None


@pytest.mark.parametrize("variant,claim", [
    ("foreign_namespace_root", "has no Component root in the Boomi namespace"),
    ("root_of_another_name", "has no Component root in the Boomi namespace"),
    ("operation_nested_below_its_location", "names no operation type at the platform's storage path"),
])
def test_a_storage_path_refusal_says_why_the_bytes_were_not_read(variant, claim):
    """QA-189-r18-01: the code was right and the text was not. A root that is not
    the platform's Component element carries a ``type``, so "names no component
    type on its root" is false; an operation off the storage path carries a verb,
    so "names no operation type" alone is false. The served text names the path."""
    import json

    planned, compiled = _plan_and_compile(_request_with_source_xml(_unsettled_variant(variant)))
    for result in (planned, compiled):
        text = json.dumps(result)
        assert claim in text, variant
        assert "names no component type on its root" not in text


def test_the_stored_readers_apply_the_namespace_rule_on_every_path_step():
    """L3C-189-r14-2 sibling sweep: the document-cache and map readers match
    ``Component/object/<Element>`` by position, and their positives come from live
    captures. A look-alike element in a foreign namespace (or beneath one) at that
    position must not be read as the stored component's configuration."""
    from boomi_mcp.authoring.connector_resolution_snapshot import stored_document_cache_profile
    from boomi_mcp.authoring.stored_profile_bindings import stored_map_profile_links

    cache = (_HERE / "fixtures" / "live_xml" / "m11" / "documentcache_profile_key_component.xml").read_text(
        encoding="utf-8")
    assert stored_document_cache_profile("c", cache, "cache-id").profile_state == "known"
    for foreign in (
        cache.replace('<DocumentCache xmlns=""', '<DocumentCache xmlns="urn:not-boomi"', 1),
        cache.replace("<bns:object>", '<bns:object xmlns:bns="urn:not-boomi">', 1),
    ):
        assert foreign != cache
        assert stored_document_cache_profile("c", foreign, "cache-id").profile_state == "unknown"

    stored_map = (_HERE / "fixtures" / "boomi" / "replay_identity" / "cap159-s3-bound-profiles"
                  / "map-a3e236b6.xml").read_text(encoding="utf-8")
    assert stored_map_profile_links(stored_map) is not None
    foreign_map = stored_map.replace('<Map xmlns=""', '<Map xmlns="urn:not-boomi"', 1)
    assert foreign_map != stored_map
    assert stored_map_profile_links(foreign_map) is None

    # L3C-189-r15-1: the reserved ``xml`` prefix needs no declaration to be foreign.
    def _into_xml_namespace(document, element):
        assert document.count("<" + element + " ") == 1 and document.count("</" + element + ">") == 1
        return document.replace("<" + element + " ", "<xml:" + element + " ", 1).replace(
            "</" + element + ">", "</xml:" + element + ">", 1)

    assert stored_document_cache_profile(
        "c", _into_xml_namespace(cache, "DocumentCache"), "cache-id").profile_state == "unknown"
    assert stored_map_profile_links(_into_xml_namespace(stored_map, "Map")) is None


def test_the_reserved_xml_prefix_is_resolved_by_the_parser_not_a_scope_map():
    """L3C-189-r15-1, reader level: ``xml:`` on the family config or its path field
    reads exactly as the element's absence does, while the unmodified bytes and an
    explicit Boomi redeclaration keep their verb and route."""
    xml = _SUBMITTED_GET.read_text()
    assert live_identity_from_component_xml("src", xml).action == "GET"
    unread_config = live_identity_from_component_xml(
        "src", _unsettled_variant("family_config_in_the_reserved_xml_namespace"))
    assert unread_config.document_parsed is True and unread_config.action is None
    unread_path = live_identity_from_component_xml(
        "src", _unsettled_variant("path_field_in_the_reserved_xml_namespace"))
    assert unread_path.action == "GET" and unread_path.path != _SUBMITTED_ROUTE
    assert live_identity_from_component_xml(
        "src", _unsettled_variant("undeclared_component_prefix")).document_parsed is False


@pytest.mark.parametrize("family", sorted(
    __import__("boomi_mcp.authoring.connector_resolution_snapshot", fromlist=["x"])
    ._FAMILIES_WITH_A_KNOWN_VERB_LOCATION))
def test_the_missing_verb_remediation_is_where_the_reader_reads_the_verb(family):
    """L3C-189-r15-2 (second instance of the QA-189-r18-01 pair): the refusal's
    remediation is BUILT from the tables the reader reads. For every family with a
    known verb location, bytes written the way the text says settle that verb, and
    the text names each config element the reader accepts."""
    from boomi_mcp.authoring import connector_resolution_snapshot as snap
    from boomi_mcp.categories.components.builders.connector_builder import SOAP_CLIENT_SUBTYPE

    subtype = {"rest": "officialboomi-X3979C-rest-prod", "soap_client": SOAP_CLIENT_SUBTYPE,
               "database": "database", "wss": "wss"}[family]
    text = snap._verb_location(family)
    for element in snap._CONFIG_ELEMENTS_BY_FAMILY[family]:
        assert element in text, (family, text)
        attribute = snap._VERB_ATTRIBUTE_BY_FAMILY.get(family)
        if attribute is not None:
            assert attribute in text
            config, expected = '<{0} {1}="GET"/>'.format(element, attribute), "GET"
        else:
            config, expected = "<{0}/>".format(element), snap._VERB_BY_ELEMENT_BY_FAMILY[family][element]
        document = ('<bns:Component {0} type="connector-action" subType="{1}"><bns:object>'
                    "<Operation><Configuration>{2}</Configuration></Operation>"
                    "</bns:object></bns:Component>").format(_BOOMI_NS_DECL, subtype, config)
        assert live_identity_from_component_xml("k", document).action == expected, (family, element)


def test_the_served_missing_verb_text_names_the_familys_own_location():
    """L3C-189-r15-2, served: the REST refusal names the attribute and element the
    reader reads, and no longer claims the path must be in the component's namespace
    (the reader accepts unprefixed operation elements under a Boomi ``object``)."""
    import json

    planned, compiled = _plan_and_compile(_request_with_source_xml(_unsettled_variant("no_verb")))
    for result in (planned, compiled):
        text = json.dumps(result)
        assert "the verb is a customOperationType attribute on GenericOperationConfig" in text
        assert "in the component's namespace" not in text


# ---------------------------------------------------------------------------
# L3C-189-r16-1 / QA-189-r20-01: the unreadable remediation is the parser's answer
# ---------------------------------------------------------------------------


def _unreadable_variant(kind):
    """The caller's own bytes, unreadable in each way the parser can report."""
    xml = _SUBMITTED_GET.read_text()
    if kind == "entity":
        body = xml.split("?>", 1)[1] if xml.lstrip().startswith("<?xml") else xml
        return '<?xml version="1.0"?><!DOCTYPE d [<!ENTITY unused "x">]>' + body
    if kind == "unbound_prefix":
        return _unsettled_variant("undeclared_component_prefix")
    if kind == "mismatched_tag":
        assert xml.count("</GenericOperationConfig>") == 1
        return xml.replace("</GenericOperationConfig>", "</GenericOperationConfigX>", 1)
    if kind == "truncated":
        return xml[: len(xml) // 2]
    raise AssertionError(kind)


def _unreadable_messages(node, found=None):
    """The text of every served CONNECTOR_REPLAY_SUBMITTED_XML_UNREADABLE row."""
    found = [] if found is None else found
    if isinstance(node, dict):
        if node.get("code") == "CONNECTOR_REPLAY_SUBMITTED_XML_UNREADABLE":
            found.extend(v for k, v in node.items() if k in ("message", "detail") and isinstance(v, str))
        for value in node.values():
            _unreadable_messages(value, found)
    elif isinstance(node, list):
        for value in node:
            _unreadable_messages(value, found)
    return found


def _served_unreadable_text(source):
    """The UNREADABLE messages served for `source` on both routes, as one text each."""
    import json

    planned, compiled = _plan_and_compile(_request_with_source_xml(source))
    _assert_refused_envelopes(planned, compiled)
    texts = []
    for result in (planned, compiled):
        assert "CONNECTOR_REPLAY_SUBMITTED_XML_UNREADABLE" in _cause_codes(result)
        messages = _unreadable_messages(result)
        assert messages, result
        text = json.dumps(messages)
        assert "document-type" not in text
        # Only the parser's name and position: never the caller's bytes.
        assert _SUBMITTED_ROUTE not in text
        texts.append(text)
    return texts


def test_the_unreadable_remediation_for_an_entity_names_the_entity():
    """Every expat failure was told to remove a document-type or entity
    declaration. The entity advice now appears only when an entity was
    declared, and an entity carries no parser position."""
    from boomi_mcp.authoring.connector_resolution_snapshot import _parse_submitted_xml

    source = _unreadable_variant("entity")
    assert _parse_submitted_xml(source) == ("entity", "", 0, 0)
    for text in _served_unreadable_text(source):
        assert "It declares an entity" in text
        assert "The XML parser stops" not in text


@pytest.mark.parametrize(
    "kind,parser_name",
    [
        ("unbound_prefix", "unbound prefix"),
        ("mismatched_tag", "mismatched tag"),
        ("truncated", "unclosed token"),
    ],
    ids=["unbound_prefix", "mismatched_tag", "truncated"],
)
def test_the_unreadable_remediation_for_a_syntax_error_names_the_parsers_failure(
    kind, parser_name
):
    """A syntax failure is remediated with the parser's own error name and
    position, never with the entity advice that fixes none of them."""
    from boomi_mcp.authoring.connector_resolution_snapshot import _parse_submitted_xml

    source = _unreadable_variant(kind)
    failure_kind, name, line, column = _parse_submitted_xml(source)
    assert (failure_kind, name) == ("syntax", parser_name)
    assert line >= 1 and column >= 1
    expected = "The XML parser stops at line {0}, column {1}: {2}.".format(
        line, column, parser_name
    )
    for text in _served_unreadable_text(source):
        assert expected in text
        assert "It declares an entity" not in text


def test_the_submitted_parse_helper_has_exactly_the_exits_the_remediation_handles():
    """Coverage over the helper's full case set: parsed, not text, entity, syntax."""
    from boomi_mcp.authoring.connector_resolution_snapshot import (
        _parse_submitted_xml,
        _unreadable_remediation,
    )

    assert _parse_submitted_xml(_SUBMITTED_GET.read_text()) is None
    exits = {
        _parse_submitted_xml(None)[0],
        _parse_submitted_xml(_unreadable_variant("entity"))[0],
        _parse_submitted_xml(_unreadable_variant("mismatched_tag"))[0],
    }
    assert exits == {"text", "entity", "syntax"}
    texts = {kind: _unreadable_remediation((kind, "x", 1, 1)) for kind in exits}
    assert len(set(texts.values())) == 3
    assert "entity" in texts["entity"] and "entity" not in texts["syntax"] + texts["text"]


def test_the_soap_missing_verb_location_takes_its_article_from_the_name():
    from boomi_mcp.authoring.connector_resolution_snapshot import _verb_location

    assert _verb_location("soap_client").startswith("an operationType attribute")
    assert _verb_location("rest").startswith("a customOperationType attribute")
