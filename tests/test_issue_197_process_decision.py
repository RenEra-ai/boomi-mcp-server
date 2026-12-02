"""#197 M12.27: a Decision reads a dynamic process property through the process operand.

Measured on the demo account before this slice: a Decision ``track`` operand with
``property_id="process.K"`` compiled clean and then ALWAYS took the false arm — the
runtime does not resolve a ``process.``-prefixed tracked read. The platform reads a
process property in a Decision only through its process-parameter form, which the
two UI-built captures in ``tests/fixtures/live_xml/m11/`` carry.

So this slice adds a typed ``process`` operand emitted in that form, refuses the
failing ``track process.*`` spelling at the parser (and so at direct compilation,
which re-parses, #178), and makes every operand dispatch exhaustive.
"""

import copy
import re
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

import pytest
from pydantic import ValidationError

_ROOT = Path(__file__).resolve().parent.parent
for _p in (str(_ROOT), str(_ROOT / "src")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from boomi_mcp.categories.components.builders.process_emitters import rendering  # noqa: E402
from boomi_mcp.compiler.process_ir import emitter_registry, lowering  # noqa: E402
from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1  # noqa: E402
from boomi_mcp.compiler.process_ir.diagnostics import ProcessIRCompileError  # noqa: E402
from boomi_mcp.compiler.process_ir.emitter_registry import emit_process  # noqa: E402
from boomi_mcp.compiler.process_ir.pipeline import (  # noqa: E402
    compile_process_ir_v1,
    parse_and_compile_process_ir_v1,
)
from boomi_mcp.compiler.process_ir.semantic_validation import lineage  # noqa: E402
from boomi_mcp.compiler.process_ir.semantic_validation.validation_policy import (  # noqa: E402
    lookup_policy,
)
from boomi_mcp.errors import (  # noqa: E402
    PROCESS_IR_COMPILE_EMITTER_INPUT_INVALID,
    PROCESS_IR_COMPILE_XML_INVALID,
    PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_UNSUPPORTED,
    PROCESS_IR_SCHEMA_INVALID,
    PROCESS_IR_SCHEMA_INVALID_CARDINALITY,
    PROCESS_IR_SCHEMA_UNKNOWN_FIELD,
)
from boomi_mcp.models import _process_ir_compat as compat  # noqa: E402
from boomi_mcp.models import process_ir as process_ir_module  # noqa: E402
from boomi_mcp.models.process_ir import (  # noqa: E402
    PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE,
    ProcessIRV1,
    ProcessIRValidationError,
    ProcessOperandV1,
    TrackOperandV1,
    canonical_process_ir_json,
    parse_process_ir_v1,
)
from boomi_mcp.models.process_ir_tokens import (  # noqa: E402
    DECISION_TRACK_REFUSED_NAMESPACES,
    DPP_PROPERTY_PREFIX,
    decision_track_namespace,
    is_decision_track_process_id,
)

_CAPTURES = _ROOT / "tests" / "fixtures" / "live_xml" / "m11"
_CAPTURE_FLOW = _CAPTURES / "process_dpp_profile_decision_flow.xml"
_CAPTURE_VARIANT = _CAPTURES / "process_doccacheretrieve_loadalldoc_variant.xml"

_STATIC_TRUE = {"value_type": "static", "static_value": "true"}


def _arm(text):
    return {"steps": [{"kind": "message", "text": text}], "terminal": {"kind": "stop"}}


def _decision(left, right=None, label=None):
    node = {
        "kind": "decision",
        "comparison": "equals",
        "left": left,
        "right": right if right is not None else dict(_STATIC_TRUE),
        "true_arm": _arm("true"),
        "false_arm": _arm("false"),
    }
    if label is not None:
        node["label"] = label
    return node


def _doc(*steps):
    return {"version": "1", "body": {"kind": "sequence", "steps": list(steps)}}


def _emit(doc):
    symbols = SymbolTableV1()
    _ir, _cfg, plan = parse_and_compile_process_ir_v1(doc, symbols)
    return emit_process(plan, symbols).process_xml


def _decisionvalues(xml):
    return re.findall(r"<decisionvalue .*?</decisionvalue>", xml, re.DOTALL)


def _parse_error(doc):
    with pytest.raises(ProcessIRValidationError) as excinfo:
        parse_process_ir_v1(doc)
    return [(d.code, d.path) for d in excinfo.value.diagnostics]


def _full(diagnostics):
    return [(d.code, d.path, d.message, d.remediation) for d in diagnostics]


# ---------------------------------------------------------------------------
# Emission: byte-exact against the UI captures
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "capture, name",
    [
        (_CAPTURE_FLOW, "DPP_QUERY_MORE"),
        (_CAPTURE_FLOW, "DPP_COUNT_RESULT"),
        (_CAPTURE_VARIANT, "DPP_TEST_INSTALLATION"),
    ],
)
def test_the_process_operand_emits_the_captured_bytes(capture, name):
    """Every process-operand element in the UI captures, reproduced byte for byte."""
    captured = (
        '<decisionvalue valueType="process"><processparameter processproperty="{0}" '
        'processpropertydefaultvalue=""/></decisionvalue>'
    ).format(name)
    assert captured in capture.read_text(encoding="utf-8")
    xml = _emit(_doc(_decision({"value_type": "process", "name": name})))
    assert _decisionvalues(xml) == [
        captured,
        '<decisionvalue valueType="static"><staticparameter staticproperty="true"/></decisionvalue>',
    ]


def test_the_process_operand_renders_on_either_side():
    xml = _emit(_doc(_decision(dict(_STATIC_TRUE), {"value_type": "process", "name": "K"})))
    assert _decisionvalues(xml) == [
        '<decisionvalue valueType="static"><staticparameter staticproperty="true"/></decisionvalue>',
        '<decisionvalue valueType="process"><processparameter processproperty="K" '
        'processpropertydefaultvalue=""/></decisionvalue>',
    ]


def test_a_supplied_default_is_emitted_and_escaped():
    raw = "a&b<c>\"d'"
    xml = _emit(_doc(_decision({"value_type": "process", "name": "K", "default_value": raw})))
    left = _decisionvalues(xml)[0]
    assert left == (
        '<decisionvalue valueType="process"><processparameter processproperty="K" '
        'processpropertydefaultvalue="a&amp;b&lt;c&gt;&quot;d&apos;"/></decisionvalue>'
    )
    element = ET.fromstring(left).find("processparameter")
    assert element.attrib == {"processproperty": "K", "processpropertydefaultvalue": raw}


def test_an_edge_padded_name_is_emitted_stripped():
    """The bare-name rule admits surrounding whitespace, as it does for set_dpp; the
    wire form and the lineage key both use the stripped name."""
    xml = _emit(_doc(_decision({"value_type": "process", "name": "  K  "})))
    assert 'processproperty="K"' in _decisionvalues(xml)[0]


#: Every markup character, in a NAME the bare-name rule admits (no whitespace, no wire
#: prefix): the identifier is escaped like every other writer of the same key (CDX-197-6).
_MARKUP_NAME = "a<b>&\"'c"


def test_markup_in_the_process_operand_name_round_trips_exactly():
    xml = _emit(_doc(_decision({"value_type": "process", "name": _MARKUP_NAME})))
    left = _decisionvalues(xml)[0]
    assert left == (
        '<decisionvalue valueType="process"><processparameter '
        'processproperty="a&lt;b&gt;&amp;&quot;&apos;c" '
        'processpropertydefaultvalue=""/></decisionvalue>'
    )
    # The whole process document parses, and the attribute value is the authored name.
    ET.fromstring(xml)
    assert ET.fromstring(left).find("processparameter").attrib["processproperty"] == _MARKUP_NAME


@pytest.mark.parametrize("name", [" K ", "\tK\n", "  K"])
def test_an_edge_padded_process_name_is_admitted_and_emitted_stripped(name):
    xml = _emit(_doc(_decision({"value_type": "process", "name": name})))
    element = ET.fromstring(_decisionvalues(xml)[0]).find("processparameter")
    assert element.attrib["processproperty"] == "K"
    assert 'processproperty="K"' in xml


@pytest.mark.parametrize("name", ["A B", "A\tB", "A\nB", "A\u00a0B"])
def test_an_interior_whitespace_process_name_is_refused_at_the_parser(name):
    assert _parse_error(_doc(_decision({"value_type": "process", "name": name}))) == [
        (PROCESS_IR_SCHEMA_INVALID_CARDINALITY, "/body/steps/0/left/name")
    ]


def test_the_shared_fragment_keeps_the_property_source_bytes():
    """The property-source wrapper shares the fragment and keeps its own bytes."""
    source = rendering.RenderPropertySource(
        value_type="dpp", property_name=" P ", default_value="d&"
    )
    assert rendering.render_property_source_value(3, source) == (
        '<parametervalue key="3" usesEncryption="false" valueType="process">'
        '<processparameter processproperty="P" processpropertydefaultvalue="d&amp;"/>'
        '</parametervalue>'
    )


def test_parse_compile_and_direct_compile_emit_identical_bytes():
    doc = _doc(_decision({"value_type": "process", "name": "K", "default_value": "x"}))
    via_payload = _emit(doc)
    model = parse_process_ir_v1(doc)
    exported = parse_process_ir_v1(__import__("json").loads(canonical_process_ir_json(model)))
    symbols = SymbolTableV1()
    _cfg, plan = compile_process_ir_v1(exported, symbols)
    assert emit_process(plan, symbols).process_xml == via_payload


# ---------------------------------------------------------------------------
# Name rules
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    "name, expected",
    [
        ("", PROCESS_IR_SCHEMA_INVALID),
        ("   ", PROCESS_IR_SCHEMA_INVALID_CARDINALITY),
        ("A B", PROCESS_IR_SCHEMA_INVALID_CARDINALITY),
        ("process.K", PROCESS_IR_CAPABILITY_UNSUPPORTED),
        ("dynamicdocument.K", PROCESS_IR_CAPABILITY_UNSUPPORTED),
    ],
)
def test_a_process_operand_name_must_be_bare(name, expected):
    assert _parse_error(_doc(_decision({"value_type": "process", "name": name}))) == [
        (expected, "/body/steps/0/left/name")
    ]


def test_a_process_operand_requires_a_name_and_forbids_extras():
    missing = _parse_error(_doc(_decision({"value_type": "process"})))
    assert [path for _code, path in missing] == ["/body/steps/0/left/name"]
    extra = _parse_error(
        _doc(_decision({"value_type": "process", "name": "K", "property_id": "process.K"}))
    )
    assert [path for _code, path in extra] == ["/body/steps/0/left/property_id"]


# ---------------------------------------------------------------------------
# The refusal of `track process.*` and its parity
# ---------------------------------------------------------------------------


#: Every measured spelling of a process-property namespace, in the letter cases QA r1
#: measured and the padded form lowering strips. Generated from the closed contract.
_REFUSED_IDS = [
    variant
    for namespace in DECISION_TRACK_REFUSED_NAMESPACES
    for variant in (
        namespace + ".K",
        "  " + namespace + ".K  ",
        namespace.upper() + ".K",
        namespace.capitalize() + ".K",
    )
]


def test_the_refused_namespaces_are_the_measured_closed_set():
    """Pinned in BOTH directions: exactly the namespaces live QA measured taking the
    false arm (``process`` — the owner's measurement and QA r1 cell 4; ``dynamicprocess``
    — QA r1 cell 5, execution recorded in the slice record). Adding a member needs a
    measurement; removing one reopens a silent wrong-arm read."""
    assert DECISION_TRACK_REFUSED_NAMESPACES == ("process", "dynamicprocess")
    assert DPP_PROPERTY_PREFIX == DECISION_TRACK_REFUSED_NAMESPACES[0] + "."


@pytest.mark.parametrize("property_id", _REFUSED_IDS)
@pytest.mark.parametrize("side", ["left", "right"])
def test_a_track_process_id_is_refused_at_the_parser(property_id, side):
    operand = {"value_type": "track", "property_id": property_id}
    doc = (
        _doc(_decision(operand))
        if side == "left"
        else _doc(_decision(dict(_STATIC_TRUE), operand))
    )
    assert _parse_error(doc) == [
        (
            PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED,
            "/body/steps/0/{0}/property_id".format(side),
        )
    ]


def test_the_refusal_remediation_names_the_process_operand():
    with pytest.raises(ProcessIRValidationError) as excinfo:
        parse_process_ir_v1(_doc(_decision({"value_type": "track", "property_id": "process.K"})))
    (diag,) = excinfo.value.diagnostics
    assert diag.remediation == (
        "Replace this track operand with a process operand (value_type='process'): set "
        "name to the bare process property name and carry over default_value if one was "
        "supplied. A track property_id in the 'process.' or 'dynamicprocess.' namespace, "
        "in any letter case, never resolves at runtime. See "
        "get_schema_template(schema_name='process_ir_authoring', "
        "authoring_entry_id='capability.decision_process_operand')."
    )
    for namespace in DECISION_TRACK_REFUSED_NAMESPACES:
        assert "'{0}.'".format(namespace) in diag.remediation


def test_the_served_text_guard_fails_without_the_refusal_registration(monkeypatch):
    """The #177 guard covers the new code: with its parser message and remediation
    removed, the served-text invariant goes red naming it."""
    import test_process_ir_served_text_enforcement as guard
    from boomi_mcp.models import process_ir as model

    code = PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED
    monkeypatch.setattr(model, "_MESSAGES", {k: v for k, v in model._MESSAGES.items() if k != code})
    monkeypatch.setattr(
        model, "_REMEDIATION", {k: v for k, v in model._REMEDIATION.items() if k != code}
    )
    with pytest.raises(AssertionError) as caught:
        guard.test_every_emittable_process_ir_code_has_complete_served_text()
    assert code in str(caught.value)


def test_a_nested_track_process_id_is_refused_at_its_own_pointer():
    inner = _decision({"value_type": "track", "property_id": "process.K"})
    doc = _doc(
        {
            "kind": "branch",
            "legs": [
                {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}},
                {"steps": [], "terminal": inner},
            ],
        }
    )
    assert _parse_error(doc) == [
        (
            PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED,
            "/body/steps/0/legs/1/terminal/left/property_id",
        )
    ]


@pytest.mark.parametrize(
    "property_id",
    [
        "dynamicdocument.F",
        "meta.base.catcherrorsmessage",
        # near misses: the namespace is the whole text before the first dot
        "processX.K",
        "dynamicprocessX.K",
        "xprocess.K",
        "process",
        "K",
        "dynamicdocument.process.K",
    ],
)
def test_other_track_ids_are_admitted(property_id):
    parse_process_ir_v1(_doc(_decision({"value_type": "track", "property_id": property_id})))


def test_a_blank_track_id_keeps_its_own_code_and_pointer():
    assert _parse_error(_doc(_decision({"value_type": "track", "property_id": "  "}))) == [
        (PROCESS_IR_SCHEMA_INVALID_CARDINALITY, "/body/steps/0/left")
    ]


@pytest.mark.parametrize("property_id", ["process.K", "  process.K", "DynamicProcess.K"])
@pytest.mark.parametrize("side", ["left", "right"])
def test_direct_compilation_serves_the_parser_identity(property_id, side):
    """A legal model mutated to carry the failing operand (``model_construct`` skips
    every validator) is refused by direct compilation with the parser's exact code,
    pointer, message and remediation — the #178 re-parse, not a second rule."""
    failing = {"value_type": "track", "property_id": property_id}
    payload_doc = (
        _doc(_decision(failing))
        if side == "left"
        else _doc(_decision(dict(_STATIC_TRUE), failing))
    )
    with pytest.raises(ProcessIRValidationError) as parsed:
        parse_process_ir_v1(payload_doc)

    legal = parse_process_ir_v1(_doc(_decision({"value_type": "process", "name": "K"}, dict(_STATIC_TRUE))))
    decision = legal.body.steps[0]
    setattr(
        decision,
        side,
        TrackOperandV1.model_construct(value_type="track", property_id=property_id),
    )
    with pytest.raises(ProcessIRCompileError) as compiled:
        compile_process_ir_v1(legal, SymbolTableV1())
    assert _full(compiled.value.diagnostics) == _full(parsed.value.diagnostics)
    assert [d.phase for d in compiled.value.diagnostics] == ["schema"]


def test_parse_and_compile_refuses_before_lowering():
    with pytest.raises(ProcessIRCompileError) as excinfo:
        parse_and_compile_process_ir_v1(
            _doc(_decision({"value_type": "track", "property_id": "process.K"})), SymbolTableV1()
        )
    assert [(d.code, d.path) for d in excinfo.value.diagnostics] == [
        (PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED, "/body/steps/0/left/property_id")
    ]


def _at(model, pointer):
    """The sub-model a JSON pointer addresses in a parsed ProcessIRV1."""
    node = model
    for token in [t for t in pointer.split("/") if t]:
        node = node[int(token)] if token.isdigit() else getattr(node, token)
    return node


def _in_branch_leg(decision):
    return _doc(
        {
            "kind": "branch",
            "legs": [
                {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}},
                {"steps": [], "terminal": decision},
            ],
        }
    )


def _in_true_arm(decision):
    outer = _decision(dict(_STATIC_TRUE))
    outer["true_arm"] = {"steps": [], "terminal": decision}
    return _doc(outer)


def _in_false_arm(decision):
    outer = _decision(dict(_STATIC_TRUE))
    outer["false_arm"] = {"steps": [], "terminal": decision}
    return _doc(outer)


#: placement -> (document builder around the Decision under test, pointer of that Decision)
_PLACEMENTS = {
    "root": (_doc, "/body/steps/0"),
    "branch_leg_terminal": (_in_branch_leg, "/body/steps/0/legs/1/terminal"),
    "true_arm_terminal": (_in_true_arm, "/body/steps/0/true_arm/terminal"),
    "false_arm_terminal": (_in_false_arm, "/body/steps/0/false_arm/terminal"),
}


@pytest.mark.parametrize("policy_name", [None, "flow_sequence", "wrapper_subprocess", "sync_pipeline"])
@pytest.mark.parametrize("side", ["left", "right"])
@pytest.mark.parametrize("placement", sorted(_PLACEMENTS))
def test_the_parser_and_direct_compilation_agree_in_every_placement_and_policy(
    placement, side, policy_name
):
    """The differential over placement x side x validation policy. A refused track
    operand NESTED in a Branch leg or a Decision arm is refused at its own pointer by
    the parser, and direct compilation of a mutated model returns the identical
    (code, pointer) — under strict validation and under every legacy adapter policy
    (a policy reclassifies post-lowering lineage findings only; it exempts nothing at
    the grammar boundary). The expected pointer is spelled out, so a refusal that moved
    to the parent Decision, or to another placement, fails."""
    build, decision_pointer = _PLACEMENTS[placement]

    def document(operand):
        if side == "left":
            return build(_decision(operand, dict(_STATIC_TRUE)))
        return build(_decision(dict(_STATIC_TRUE), operand))

    expected = [
        (
            PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED,
            "{0}/{1}/property_id".format(decision_pointer, side),
        )
    ]
    failing = {"value_type": "track", "property_id": "DynamicProcess.K"}
    assert _parse_error(document(failing)) == expected

    legal = parse_process_ir_v1(document({"value_type": "process", "name": "K"}))
    setattr(
        _at(legal, decision_pointer),
        side,
        TrackOperandV1.model_construct(value_type="track", property_id="DynamicProcess.K"),
    )
    policy = None
    if policy_name is not None:
        policy = lookup_policy(policy_name)
        assert policy is not None, policy_name
    with pytest.raises(ProcessIRCompileError) as compiled:
        compile_process_ir_v1(legal, SymbolTableV1(), validation_policy=policy)
    assert [(d.code, d.path) for d in compiled.value.diagnostics] == expected
    assert [d.phase for d in compiled.value.diagnostics] == ["schema"]


def test_the_flat_legacy_surface_serves_the_same_identity():
    """The legacy flow_sequence surface: its forward codec forwards a track id into the
    model, so the refusal is the parser's (code, canonical pointer) — identical to the
    parser on the exported document and to direct compilation under the flow_sequence
    policy. Its reverse codec has no process operand and refuses it as unrepresentable
    with PROCESS_IR_SCHEMA_INVALID at the operand's own pointer."""
    import json

    import test_process_ir_flow_sequence_codec as codec

    config = copy.deepcopy(codec.CASES["decision_branch_map"]["config"])
    legal_ir = compat.legacy_flow_sequence_to_ir(config)
    index = len(legal_ir.body.steps) - 1
    assert legal_ir.body.steps[index].kind == "decision"
    expected = [
        (
            PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED,
            "/body/steps/{0}/left/property_id".format(index),
        )
    ]

    flat = copy.deepcopy(config)
    codec._decision_of(flat)["left"] = {"value_type": "track", "property_id": "process.K"}
    with pytest.raises(ProcessIRValidationError) as forward:
        compat.legacy_flow_sequence_to_ir(flat)
    assert [(d.code, d.path) for d in forward.value.diagnostics] == expected

    payload = json.loads(canonical_process_ir_json(legal_ir))
    payload["body"]["steps"][index]["left"] = {"value_type": "track", "property_id": "process.K"}
    assert _parse_error(payload) == expected

    mutated = parse_process_ir_v1(json.loads(canonical_process_ir_json(legal_ir)))
    mutated.body.steps[index].left = TrackOperandV1.model_construct(
        value_type="track", property_id="process.K"
    )
    with pytest.raises(ProcessIRCompileError) as direct:
        compile_process_ir_v1(
            mutated, SymbolTableV1(), validation_policy=lookup_policy("flow_sequence")
        )
    assert [(d.code, d.path) for d in direct.value.diagnostics] == expected

    # Reverse: the process operand has no flat spelling.
    payload = json.loads(canonical_process_ir_json(legal_ir))
    payload["body"]["steps"][index]["left"] = {"value_type": "process", "name": "K"}
    with pytest.raises(ProcessIRValidationError) as reverse:
        compat.ir_to_legacy_flow_sequence(
            parse_process_ir_v1(payload), codec.build_context(with_fallback=True)
        )
    assert [(d.code, d.path) for d in reverse.value.diagnostics] == [
        (PROCESS_IR_SCHEMA_INVALID, "/body/steps/{0}/left".format(index))
    ]


def test_the_refusal_predicate_reuses_the_one_prefix():
    assert DPP_PROPERTY_PREFIX == "process."
    assert is_decision_track_process_id(" process.K ")
    assert is_decision_track_process_id("PROCESS.K")
    assert is_decision_track_process_id("dynamicProcess.K")
    assert not is_decision_track_process_id("dynamicdocument.K")
    assert not is_decision_track_process_id("processK")
    assert decision_track_namespace("  Process.A.B ") == "process"
    assert decision_track_namespace("K") == ""
    from boomi_mcp.compiler.process_ir.semantic_validation import lineage as _lineage

    assert lowering._DPP_PROPERTY_PREFIX is DPP_PROPERTY_PREFIX
    assert emitter_registry._DPP_PROPERTY_PREFIX is DPP_PROPERTY_PREFIX
    assert _lineage._DPP_PROPERTY_PREFIX is DPP_PROPERTY_PREFIX


# ---------------------------------------------------------------------------
# Exhaustive dispatch
# ---------------------------------------------------------------------------


class _Unknown:
    value_type = "document_content"
    static_value = "x"
    property_id = "x"
    name = "x"
    default_value = None


def test_lowering_refuses_an_unknown_operand_kind():
    with pytest.raises(ValueError):
        lowering._operand_semantic(_Unknown())


def test_the_render_carrier_refuses_an_unknown_operand_kind():
    with pytest.raises(ValueError):
        emitter_registry._render_operand(_Unknown())
    with pytest.raises(ValueError):
        rendering.render_decisionvalue(rendering.RenderDecisionValue(value_type="document_content"))


def test_lineage_refuses_an_unknown_operand_kind():
    class _Semantic:
        semantic_kind = "decision"
        left = _Unknown()
        right = _Unknown()

    with pytest.raises(ValueError):
        lineage._reads_of(_Semantic())


def test_the_reverse_codec_refuses_a_process_operand():
    operand = ProcessOperandV1(value_type="process", name="K")
    with pytest.raises(ProcessIRValidationError) as excinfo:
        compat._operand_to_legacy(operand, "/body/steps/3/left")
    assert [(d.code, d.path) for d in excinfo.value.diagnostics] == [
        (PROCESS_IR_SCHEMA_INVALID, "/body/steps/3/left")
    ]
    with pytest.raises(ProcessIRValidationError):
        compat._operand_to_legacy(_Unknown(), "/body/steps/3/left")


@pytest.mark.parametrize(
    "operand, message",
    [
        (
            TrackOperandV1.model_construct(value_type="track", property_id="process.K"),
            "decision track operand cannot read a process property",
        ),
        (
            ProcessOperandV1.model_construct(value_type="process", name="A B"),
            "decision process operand requires a bare property name",
        ),
        (
            ProcessOperandV1.model_construct(value_type="process", name="process.K"),
            "decision process operand requires a bare property name",
        ),
        (_Unknown(), "decision operand has an unknown value_type"),
    ],
)
def test_the_emitter_precondition_holds_a_hand_built_plan(operand, message):
    class _Input:
        left = operand
        right = TrackOperandV1.model_construct(value_type="track", property_id="dynamicdocument.F")

    assert emitter_registry._pre_decision(_Input()) == message


def _plan_with_decision_input(**update):
    """The real plan of a one-Decision process with the Decision's emitter input rebuilt
    around ``update`` (``model_copy`` skips validation: a hand-built plan that never
    passed the parser), plus its symbols."""
    symbols = SymbolTableV1()
    doc = _doc(_decision({"value_type": "process", "name": "K"}))
    _ir, _cfg, plan = parse_and_compile_process_ir_v1(doc, symbols)
    (target,) = [n for n in plan.nodes if n.emitter_input.emitter_kind == "decision"]
    changed = target.model_copy(update={"emitter_input": target.emitter_input.model_copy(update=update)})
    nodes = tuple(changed if node is target else node for node in plan.nodes)
    return plan.model_copy(update={"nodes": nodes}), symbols


def test_the_unmutated_plan_emits_through_the_public_entry_point():
    plan, symbols = _plan_with_decision_input()
    assert 'processproperty="K"' in emit_process(plan, symbols).process_xml


@pytest.mark.parametrize(
    "update",
    [
        {"left": ProcessOperandV1.model_construct(value_type="process", name="A B")},
        {"left": ProcessOperandV1.model_construct(value_type="process", name="process.K")},
        {"left": ProcessOperandV1.model_construct(value_type="process", name=None)},
        {"right": TrackOperandV1.model_construct(value_type="track", property_id="process.K")},
        {"right": TrackOperandV1.model_construct(value_type="track", property_id="  ")},
        {"left": _Unknown()},
    ],
    ids=["interior-space", "wire-prefix", "not-a-string", "track-process", "blank-track", "unknown-kind"],
)
def test_a_malformed_operand_in_a_plan_is_refused_by_the_public_emitter(update):
    """The private precondition, reached the way a caller reaches it: ``emit_process``
    over a plan whose Decision operand is malformed refuses the whole emission with
    EMITTER_INPUT_INVALID at the Decision's own pointer and produces no XML."""
    plan, symbols = _plan_with_decision_input(**update)
    with pytest.raises(ProcessIRCompileError) as excinfo:
        emit_process(plan, symbols)
    assert [(d.code, d.path) for d in excinfo.value.diagnostics] == [
        (PROCESS_IR_COMPILE_EMITTER_INPUT_INVALID, "/body/steps/0")
    ]


@pytest.mark.parametrize(
    "operand, pointer",
    [
        ({"value_type": "process", "name": "K", "default_value": "\ud800"},
         "/body/steps/0/left/default_value"),
        ({"value_type": "process", "name": "K", "default_value": "ab\udfffcd"},
         "/body/steps/0/left/default_value"),
        ({"value_type": "static", "static_value": "\ud800"}, "/body/steps/0/left/static_value"),
        ({"value_type": "track", "property_id": "dynamicdocument.K", "default_value": "\ud800"},
         "/body/steps/0/left/default_value"),
        ({"value_type": "static", "static_value": "x", "\udc00": "y"}, "/body/steps/0/left"),
    ],
    ids=["process-default", "process-default-inner", "static", "track-default", "key"],
)
def test_a_lone_surrogate_is_refused_by_the_parser_at_its_pointer(operand, pointer):
    """A lone surrogate is a ``str`` but no document can carry it: the canonical hash,
    the revision binding and the emitted XML all encode it and fail. The parser refuses
    it at its own pointer (a bad KEY at the object holding it); the model itself refuses
    it on every other route; and direct compilation of a model mutated after validation
    serves the same code and pointer."""
    doc = _doc(_decision(operand))
    assert _parse_error(doc) == [(PROCESS_IR_SCHEMA_INVALID, pointer)]
    if "\udc00" in operand:
        return
    # The model is the authority every route constructs (CDX-197-17): pydantic alone
    # refuses it, with the offending field in the error context.
    with pytest.raises(ValidationError) as excinfo:
        ProcessIRV1.model_validate(doc)
    [error] = excinfo.value.errors()
    assert error["type"] == PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE
    # Pydantic's own location style (a union position carries its tag); the parser's
    # tag-stripping normalization turns it into the authored pointer.
    offending = tuple(error["ctx"]["offending_path"])
    assert offending[:4] == ("body", "steps", 0, "decision")
    assert "/" + "/".join(str(p) for p in process_ir_module._loc_to_path(offending)) == pointer
    # A model validated clean and mutated afterwards reaches the compile entry's
    # re-parse (#178), which serves the parser's verdict.
    clean = copy.deepcopy(operand)
    field = pointer.rsplit("/", 1)[1]
    clean[field] = "ok"
    model = ProcessIRV1.model_validate(_doc(_decision(clean)))
    object.__setattr__(model.body.steps[0].left, field, operand[field])
    with pytest.raises(ProcessIRCompileError) as compile_excinfo:
        compile_process_ir_v1(model, SymbolTableV1())
    assert [(d.code, d.path) for d in compile_excinfo.value.diagnostics] == [
        (PROCESS_IR_SCHEMA_INVALID, pointer)
    ]


def _compile_error(payload):
    with pytest.raises(ProcessIRCompileError) as excinfo:
        parse_and_compile_process_ir_v1(payload, SymbolTableV1())
    return [(d.code, d.path) for d in excinfo.value.diagnostics]


def test_a_lone_surrogate_in_a_tuple_or_prebuilt_node_is_refused_by_both_compile_entries():
    """CDX-197-17's non-vacuity witness: the shapes a raw-payload walk skipped. A Python
    caller may hand the parser a TUPLE of steps or an already-built node model; pydantic
    accepts both, so the refusal must come from the validated values. Both public
    compile entries agree, code and pointer."""
    pointer = "/body/steps/0/left/default_value"
    bad = {"value_type": "process", "name": "K", "default_value": "\ud800"}
    as_tuple = {"version": "1", "body": {"kind": "sequence", "steps": (_decision(bad),)}}
    prebuilt = ProcessIRV1.model_validate(_doc(_decision(dict(bad, default_value="ok"))))
    object.__setattr__(prebuilt.body.steps[0].left, "default_value", "\ud800")
    as_model = {"version": "1", "body": prebuilt.body}
    for payload in (as_tuple, as_model):
        assert _parse_error(payload) == [(PROCESS_IR_SCHEMA_INVALID, pointer)]
        assert _compile_error(payload) == [(PROCESS_IR_SCHEMA_INVALID, pointer)]
    with pytest.raises(ProcessIRCompileError) as excinfo:
        compile_process_ir_v1(prebuilt, SymbolTableV1())
    assert [(d.code, d.path) for d in excinfo.value.diagnostics] == [
        (PROCESS_IR_SCHEMA_INVALID, pointer)
    ]


def test_a_str_subclass_with_an_overridden_encode_is_judged_by_its_text():
    """CDX-197-18: the check reads the text, never an override. A valid value whose
    ``encode`` raises compiles through both entries, as it did before the check."""

    class _LoudStr(str):
        def encode(self, *args, **kwargs):  # noqa: D401 - deliberately hostile
            raise UnicodeEncodeError("utf-8", "", 0, 1, "override")

    doc = _doc(_decision({"value_type": "process", "name": "K", "default_value": _LoudStr("ok")}))
    parse_process_ir_v1(doc)
    parse_and_compile_process_ir_v1(doc, SymbolTableV1())
    compile_process_ir_v1(ProcessIRV1.model_validate(doc), SymbolTableV1())


def test_a_lone_surrogate_in_a_nested_process_ir_is_named_on_the_integration_routes():
    """QA-197-r11-02: an integration or authoring unit nests ``process_ir`` as a model
    field and never calls the parser. The model's own refusal reaches those routes, and
    the integration builder names it rather than serving anonymous prose."""
    from boomi_mcp.categories import integration_builder
    from boomi_mcp.models.process_component import ProcessAuthoringUnitV1

    assert (
        integration_builder._NAMED_VALIDATION_CODES[PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE]
        == PROCESS_IR_SCHEMA_INVALID
    )
    doc = _doc(_decision({"value_type": "process", "name": "K", "default_value": "\ud800"}))
    with pytest.raises(ValidationError) as excinfo:
        ProcessAuthoringUnitV1.model_validate({"envelope": {}, "process_ir": doc})
    types = {error["type"] for error in excinfo.value.errors()}
    assert PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE in types
    # QA-197-r12-02: the served location names the field, not just the holder.
    served = integration_builder._validation_error_message(excinfo.value)
    assert (
        "process_ir.body.steps.0.decision.left.process.default_value: string cannot be encoded"
        in served
    )


@pytest.mark.parametrize(
    "operand, pointer",
    [
        ({"value_type": "process", "name": "K\ud800"}, "/body/steps/0/left/name"),
        ({"value_type": "track", "property_id": "dynamicdocument.K\ud800"},
         "/body/steps/0/left/property_id"),
    ],
    ids=["process-name", "track-property-id"],
)
def test_a_lone_surrogate_in_a_constrained_field_gets_the_named_refusal_on_every_route(
    operand, pointer
):
    """QA-197-r12-01: a constrained string field (``min_length``, a pattern) is checked
    by pydantic-core before any after-validator, and its own ``string_unicode`` error
    carries no code of ours. The model's BEFORE walk refuses first, so the nested routes
    get the named type too, and the parser serves the same code and pointer."""
    from boomi_mcp.models.process_component import ProcessAuthoringUnitV1

    doc = _doc(_decision(operand))
    assert _parse_error(doc) == [(PROCESS_IR_SCHEMA_INVALID, pointer)]
    with pytest.raises(ValidationError) as excinfo:
        ProcessAuthoringUnitV1.model_validate({"envelope": {}, "process_ir": doc})
    types = {error["type"] for error in excinfo.value.errors()}
    assert PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE in types
    assert "string_unicode" not in types


def test_a_cyclic_python_input_reaches_the_schema_rules_instead_of_recursing():
    """CDX-197-19: a step whose malformed field refers back to its own steps tuple. The
    walk does not re-enter a container on its active path, so the schema refuses the
    field as it did before the walk existed."""
    step = _decision(dict(_STATIC_TRUE))
    steps = (step,)
    step["label"] = steps
    diagnostics = _parse_error({"version": "1", "body": {"kind": "sequence", "steps": steps}})
    assert diagnostics == [(PROCESS_IR_SCHEMA_INVALID, "/body/steps/0/label")]


def test_every_route_serves_one_diagnostic_for_a_lone_surrogate():
    """CDX-197-20: a list, a tuple and a one-shot iterator of the same steps (the last is
    walked only after pydantic materializes it) serve the identical full diagnostic,
    message included."""
    bad = _decision({"value_type": "process", "name": "K", "default_value": "\ud800"})

    def full(steps):
        with pytest.raises(ProcessIRValidationError) as excinfo:
            parse_process_ir_v1({"version": "1", "body": {"kind": "sequence", "steps": steps}})
        return _full(excinfo.value.diagnostics)

    expected = full([copy.deepcopy(bad)])
    assert expected[0][:2] == (PROCESS_IR_SCHEMA_INVALID, "/body/steps/0/left/default_value")
    assert full((copy.deepcopy(bad),)) == expected
    assert full(iter([copy.deepcopy(bad)])) == expected


def test_a_lone_surrogate_in_a_hand_built_plan_fails_with_the_xml_code():
    """A plan that never passed the parser can still carry one; emission refuses it with
    the compiler's XML code, never a raw UnicodeEncodeError."""
    plan, symbols = _plan_with_decision_input(
        left=ProcessOperandV1.model_construct(value_type="process", name="K", default_value="\ud800")
    )
    with pytest.raises(ProcessIRCompileError) as excinfo:
        emit_process(plan, symbols)
    assert [(d.code, d.path) for d in excinfo.value.diagnostics] == [
        (PROCESS_IR_COMPILE_XML_INVALID, "")
    ]


def test_a_well_formed_astral_default_still_emits():
    """Control for the two refusals above: only an unencodable value is refused, so a
    character outside the BMP (a valid surrogate PAIR in UTF-16) round-trips."""
    raw = "x\U0001F600y"
    xml = _emit(_doc(_decision({"value_type": "process", "name": "K", "default_value": raw})))
    element = ET.fromstring(_decisionvalues(xml)[0]).find("processparameter")
    assert element.attrib["processpropertydefaultvalue"] == raw


# ---------------------------------------------------------------------------
# Lineage: a non-strict (DPP, name) read
# ---------------------------------------------------------------------------


def _writer(name="K"):
    return {"kind": "set_dpp", "name": name, "source_values": [{"value_type": "static", "value": "v"}]}


def _legs(*legs):
    return {"kind": "branch", "legs": [{"steps": list(s), "terminal": t} for s, t in legs]}


def _reader(**extra):
    return _decision(dict({"value_type": "process", "name": "K"}, **extra))


def _codes(doc):
    try:
        parse_and_compile_process_ir_v1(doc, SymbolTableV1())
    except ProcessIRCompileError as error:
        return [(d.code, d.path) for d in error.diagnostics]
    return []


def _message():
    return {"kind": "message", "text": "m"}


def _later_leg(reader):
    return _doc(_legs(([], reader), ([_writer()], {"kind": "stop"})))


_LATER_LEG_REFUSAL = [
    ("PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID", "/body/steps/0/legs/0/terminal")
]


@pytest.mark.parametrize("extra", [{}, {"default_value": ""}, {"default_value": "d"}])
def test_an_unwritten_property_is_admitted(extra):
    assert _codes(_doc(_legs(([_message()], {"kind": "stop"}), ([], _reader(**extra))))) == []


def test_a_writer_on_an_earlier_leg_is_visible():
    assert _codes(_doc(_legs(([_writer()], {"kind": "stop"}), ([], _reader())))) == []


def test_a_writer_earlier_in_its_own_leg_is_visible():
    assert _codes(_doc(_legs(([_message()], {"kind": "stop"}), ([_writer()], _reader())))) == []


def test_an_invisible_writer_is_refused_without_a_default():
    assert _codes(_later_leg(_reader())) == _LATER_LEG_REFUSAL


def test_an_invisible_writer_is_tolerated_with_a_default():
    assert _codes(_later_leg(_reader(default_value=""))) == []


def test_a_track_operand_never_reads_a_process_property():
    """A ``track`` operand of any family but ``dynamicdocument.`` reads no authored
    state: it never registers a DPP read. Before #197 an unprefixed id (or any id with a
    ``property_name``) was keyed as the DPP of that name, so a DPP writer on a later
    Branch leg refused a Decision the runtime never connects to it."""
    for operand in (
        {"value_type": "track", "property_id": "K"},
        {"value_type": "track", "property_id": "meta.base.x", "property_name": "K"},
    ):
        assert _codes(_later_leg(_decision(operand))) == []
    assert lineage._tracked_property_key("K", "K") is None
    assert lineage._tracked_property_key("meta.base.x", "K") is None
    # The document form keeps its read: the writer is a DDP, so a DPP writer is unrelated.
    assert lineage._tracked_property_key("dynamicdocument.K", None) == (lineage.DDP, "K")


def test_the_process_operand_reads_what_track_process_used_to_read():
    """The same cell the refused ``track process.K`` spelling produced before #197:
    the key is ``(DPP, "K")`` either way, so the verdict carries over."""
    assert lineage._tracked_property_key("process.K", None) == (lineage.DPP, "K")
    assert _codes(_later_leg(_reader())) == _LATER_LEG_REFUSAL


def test_the_later_leg_witness_fails_without_the_process_read(monkeypatch):
    """Non-vacuity: with the process branch of ``_reads_of`` reverted (the operand
    registers no read), the invisible writer is no longer refused — so the witness
    above observes the new branch, not something incidental."""
    original = lineage._reads_of

    def without_process_reads(semantic):
        if getattr(semantic, "semantic_kind", None) == "decision":
            return tuple(
                read
                for read in original(semantic)
                if not any(
                    getattr(op, "value_type", None) == "process"
                    and read[0] == (lineage.DPP, op.name)
                    for op in (semantic.left, semantic.right)
                )
            )
        return original(semantic)

    monkeypatch.setattr(lineage, "_reads_of", without_process_reads)
    assert _codes(_later_leg(_reader())) == []


# ---------------------------------------------------------------------------
# Lineage across a process call (#184/#186 cells), through the served oracle
# ---------------------------------------------------------------------------


def _non_strict_call_cells():
    """The served child-call oracle's cells for the Decision read, which #197 moved to
    the process operand, PER CELL: ``{(caller, read position, call mode): (the caller's
    errors, the child's errors)}`` with each error a ``(code, pointer)`` pair."""
    from boomi_mcp.authoring.contract import _child_call_state_oracle

    rows = [
        row for row in _child_call_state_oracle()["calls"]
        if row[1].startswith("the_property_non_strictly")
    ]
    assert len(rows) == 48, len(rows)
    cells = {
        (row[0], row[1], row[2]): (
            tuple(tuple(error) for error in row[3]["errors"]),
            tuple(tuple(error) for error in row[5]["errors"]),
        )
        for row in rows
    }
    assert len(cells) == 48
    return cells


_BRANCH_ORDER = "PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID"
_READ_BEFORE_WRITE_CODE = "PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE"
_ENTRY_CONTEXT = "PROCESS_IR_CAPABILITY_ENTRY_CONTEXT_UNSUPPORTED"
_AFTER = "the_property_non_strictly_after_the_call"
_BEFORE = "the_property_non_strictly_before_the_call"

#: Every cell with a refusal: (caller, read position, call mode) -> (code, pointer). The
#: other 31 of the 48 cells are clean, and the CHILD's own verdict is clean in all 48 —
#: each refusal is at the caller's call site (the call is leg 0 when it runs before the
#: writer and leg 1 after it), never at the child's Decision.
#:
#: Source of the expected values: the served oracle run at the step-0 baseline
#: (``42982ef``, the ``track process.K`` spelling) in a detached worktree; every one of
#: the 48 cells, pointers included, equals the process-operand run on this tree.
_EXPECTED_REFUSED_CELLS = {
    ("fills_the_cache_on_a_proved_path", _AFTER, "unwaited"):
        (_ENTRY_CONTEXT, "/body/steps/0/legs/0/terminal/wait"),
    ("fills_the_cache_on_a_proved_path", _BEFORE, "unwaited"):
        (_ENTRY_CONTEXT, "/body/steps/0/legs/1/terminal/wait"),
    ("writes_a_property_after_an_uninspectable_step", _AFTER, "waited_abort"):
        (_READ_BEFORE_WRITE_CODE, "/body/steps/0/legs/1/terminal"),
    ("writes_a_property_after_an_uninspectable_step", _AFTER, "waited_continue"):
        (_READ_BEFORE_WRITE_CODE, "/body/steps/0/legs/1/terminal"),
    ("writes_a_property_after_an_uninspectable_step", _BEFORE, "waited_abort"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
    ("writes_a_property_after_an_uninspectable_step", _BEFORE, "waited_continue"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
    ("writes_a_property_behind_a_retrieve_of_a_cache_it_filled", _AFTER, "unwaited"):
        (_ENTRY_CONTEXT, "/body/steps/0/legs/0/terminal/wait"),
    ("writes_a_property_behind_a_retrieve_of_a_cache_it_filled", _AFTER, "waited_continue"):
        (_READ_BEFORE_WRITE_CODE, "/body/steps/0/legs/1/terminal"),
    ("writes_a_property_behind_a_retrieve_of_a_cache_it_filled", _BEFORE, "unwaited"):
        (_ENTRY_CONTEXT, "/body/steps/0/legs/1/terminal/wait"),
    ("writes_a_property_behind_a_retrieve_of_a_cache_it_filled", _BEFORE, "waited_abort"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
    ("writes_a_property_behind_a_retrieve_of_a_cache_it_filled", _BEFORE, "waited_continue"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
    ("writes_a_property_on_a_proved_and_an_unproved_path", _AFTER, "waited_continue"):
        (_READ_BEFORE_WRITE_CODE, "/body/steps/0/legs/1/terminal"),
    ("writes_a_property_on_a_proved_and_an_unproved_path", _BEFORE, "waited_abort"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
    ("writes_a_property_on_a_proved_and_an_unproved_path", _BEFORE, "waited_continue"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
    ("writes_a_property_on_every_completion", _AFTER, "waited_continue"):
        (_READ_BEFORE_WRITE_CODE, "/body/steps/0/legs/1/terminal"),
    ("writes_a_property_on_every_completion", _BEFORE, "waited_abort"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
    ("writes_a_property_on_every_completion", _BEFORE, "waited_continue"):
        (_BRANCH_ORDER, "/body/steps/0/legs/0/terminal"),
}


def test_the_cross_process_cells_keep_the_track_form_verdicts():
    """Measured at the step-0 baseline with the ``track process.K`` spelling: 31 of the
    48 cells clean, 8 branch-order, 5 read-before-write and 4 entry-context refusals.
    The process operand reproduces every one, CELL BY CELL with its pointer: a refusal
    that moved from the caller's call site to the child's Decision, or two cells that
    swapped verdicts, fails here even when the totals still agree."""
    cells = _non_strict_call_cells()
    assert {key: value for key, value in cells.items() if value != ((), ())} == {
        key: ((expected,), ()) for key, expected in _EXPECTED_REFUSED_CELLS.items()
    }
    refused = [code for code, _pointer in _EXPECTED_REFUSED_CELLS.values()]
    assert (len(cells) - len(refused), {c: refused.count(c) for c in set(refused)}) == (
        31, {_BRANCH_ORDER: 8, _READ_BEFORE_WRITE_CODE: 5, _ENTRY_CONTEXT: 4},
    )


def test_the_cross_process_cells_observe_the_process_read(monkeypatch):
    """Non-vacuity: with the process operand registering no read, the lineage refusals
    of those cells disappear — the verdicts above come from the new read. What remains
    is exactly the entry-context cells, which do not depend on the read."""
    original = lineage._reads_of

    def without_process_reads(semantic):
        reads = original(semantic)
        if getattr(semantic, "semantic_kind", None) != "decision":
            return reads
        dropped = {
            (lineage.DPP, op.name)
            for op in (semantic.left, semantic.right)
            if getattr(op, "value_type", None) == "process"
        }
        return tuple(read for read in reads if read[0] not in dropped)

    monkeypatch.setattr(lineage, "_reads_of", without_process_reads)
    cells = _non_strict_call_cells()
    assert {key: value for key, value in cells.items() if value != ((), ())} == {
        key: ((expected,), ())
        for key, expected in _EXPECTED_REFUSED_CELLS.items()
        if expected[0] == _ENTRY_CONTEXT
    }


@pytest.mark.parametrize("raw", ["a\nb", "a\tb", "a\rb", "  lead\n\ttrail  ", "x\r\ny"])
def test_a_default_survives_xml_attribute_normalization(raw):
    """CDX-197-2: an XML parser turns a literal tab, newline or carriage return in an
    attribute into a space. The emitted default must round-trip to the authored value."""
    xml = _emit(_doc(_decision({"value_type": "process", "name": "K", "default_value": raw})))
    element = ET.fromstring(_decisionvalues(xml)[0]).find("processparameter")
    assert element.attrib["processpropertydefaultvalue"] == raw


def test_the_served_contract_does_not_promise_an_arm():
    """CDX-197-3: an unresolved read compares as empty, so which arm runs depends on the
    comparison; the served text states the resolution fact, never a fixed arm."""
    from boomi_mcp.authoring.process_ir_projection import build_process_ir_authoring_entries
    from boomi_mcp.errors import ERROR_TAXONOMY

    entries = {e.contract_entry_id: e for e in build_process_ir_authoring_entries()}
    summary = entries["capability.decision_process_operand"].summary
    # The served wording (reworded in this tree's uncommitted src edit) states the
    # resolution fact and scopes the measurement: no fixed arm is promised.
    assert "never compares the property's value" in summary
    assert "measured without a default_value: it compared as an empty value" in summary
    texts = [summary] + list(entries["node.decision"].ordering_facts)
    spec = next(
        s for s in (ERROR_TAXONOMY.values() if hasattr(ERROR_TAXONOMY, "values") else ERROR_TAXONOMY)
        if getattr(s, "code", None) == PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED
    )
    texts.append(spec.summary)
    for text in texts:
        assert "always take" not in text, text


@pytest.mark.parametrize("raw", ["a\nb", "a\tb", "a\rb", "x\r\ny"])
def test_both_sides_of_a_comparison_survive_attribute_normalization(raw):
    """CDX-197-4 / QA-197-r3-01: a process default and an identical static literal must
    parse to the SAME value — encoding only one side made them compare unequal. Every
    value attribute the Decision operand renderer emits round-trips to its authored
    value: static, track default and display name, process default."""
    xml = _emit(_doc(_decision(
        {"value_type": "process", "name": "K", "default_value": raw},
        {"value_type": "static", "static_value": raw},
    )))
    left, right = (ET.fromstring(v) for v in _decisionvalues(xml))
    assert left.find("processparameter").attrib["processpropertydefaultvalue"] == raw
    assert right.find("staticparameter").attrib["staticproperty"] == raw

    track = _emit(_doc(_decision(
        {"value_type": "track", "property_id": "dynamicdocument.F",
         "property_name": raw, "default_value": raw},
    )))
    element = ET.fromstring(_decisionvalues(track)[0]).find("trackparameter")
    assert element.attrib["defaultValue"] == raw
    # An identifier is NOT a value (CDX-197-6): it keeps the escaping every other
    # writer of the same key uses, so it normalizes alike on every side.
    assert 'propertyName="{0}"'.format(raw) in _decisionvalues(track)[0]


@pytest.mark.parametrize("raw", ["a\nb", "a\tb", "a\rb"])
def test_every_property_source_value_survives_attribute_normalization(raw):
    """The sibling sweep: every value the property-source renderer emits goes through
    the same attribute boundary as the Decision operands."""
    sources = {
        "static": rendering.RenderPropertySource(value_type="static", value=raw),
        "ddp": rendering.RenderPropertySource(value_type="ddp", property_name="D", default_value=raw),
        "dpp": rendering.RenderPropertySource(value_type="dpp", property_name="P", default_value=raw),
    }
    attribute = {"static": ("staticparameter", "staticproperty"),
                 "ddp": ("trackparameter", "defaultValue"),
                 "dpp": ("processparameter", "processpropertydefaultvalue")}
    for kind, source in sources.items():
        element = ET.fromstring(rendering.render_property_source_value(1, source))
        tag, attr = attribute[kind]
        assert element.find(tag).attrib[attr] == raw, kind


@pytest.mark.parametrize("name", ["A\tB", "A\nB", "A\rB"])
def test_a_property_key_parses_alike_on_the_writer_and_the_reader(name):
    """CDX-197-6: a property NAME is a key shared across components. The Set Properties
    target that writes a DPP and every reader of it (the property source, the Decision
    process operand) must parse to the same key, whatever normalization the platform
    applies — so identifiers keep the plain attribute escaping writers use."""
    written = ET.fromstring(
        rendering.render_documentproperty_assignment("dpp", name, False, "")
    ).attrib["propertyId"]
    assert written.startswith(DPP_PROPERTY_PREFIX)
    key = written[len(DPP_PROPERTY_PREFIX):]
    source = ET.fromstring(rendering.render_property_source_value(
        1, rendering.RenderPropertySource(value_type="dpp", property_name=name)))
    assert source.find("processparameter").attrib["processproperty"] == key
    operand = ET.fromstring(rendering.render_decisionvalue(
        rendering.RenderDecisionValue(value_type="process", process_property=name)))
    assert operand.find("processparameter").attrib["processproperty"] == key
    ddp_written = ET.fromstring(
        rendering.render_documentproperty_assignment("ddp", name, False, "")
    ).attrib["propertyId"]
    ddp_source = ET.fromstring(rendering.render_property_source_value(
        1, rendering.RenderPropertySource(value_type="ddp", property_name=name)))
    assert ddp_source.find("trackparameter").attrib["propertyId"] == ddp_written


# ---------------------------------------------------------------------------
# B13: the refusal reads only what pydantic validated
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("placement", sorted(_PLACEMENTS))
@pytest.mark.parametrize(
    "operand, field",
    [
        ({"value_type": "process", "name": "K"}, "default_value"),
        ({"value_type": "static", "static_value": "x"}, "static_value"),
    ],
    ids=["process", "static"],
)
def test_the_refusal_location_is_written_the_way_pydantic_writes_its_own(
    placement, operand, field
):
    """QA-197-r13-01: one response, one location style. The surrogate's location equals
    the loc pydantic itself reports for a wrong-typed value in the same field, tags
    and all; the parser's normalization of it is the authored pointer."""
    build, decision_pointer = _PLACEMENTS[placement]
    with pytest.raises(ValidationError) as typed:
        ProcessIRV1.model_validate(build(_decision(dict(operand, **{field: 5}))))
    [pydantic_loc] = [
        tuple(e["loc"]) for e in typed.value.errors() if tuple(e["loc"])[-1] == field
    ]
    with pytest.raises(ValidationError) as excinfo:
        ProcessIRV1.model_validate(build(_decision(dict(operand, **{field: "\ud800"}))))
    [error] = excinfo.value.errors()
    assert tuple(error["ctx"]["offending_path"]) == pydantic_loc
    pointer = "{0}/left/{1}".format(decision_pointer, field)
    assert _parse_error(build(_decision(dict(operand, **{field: "\ud800"})))) == [
        (PROCESS_IR_SCHEMA_INVALID, pointer)
    ]


def test_an_unvalidated_key_never_reaches_a_served_location():
    """CDX-197-21 / QA-197-r13-02: a surrogate inside the VALUE of an unknown key is not
    walked; the schema refuses the unknown key exactly as it did before #197, and no
    nested authored key is served on the integration route or the parser."""
    from boomi_mcp.categories import integration_builder
    from boomi_mcp.models.process_component import ProcessAuthoringUnitV1

    decision = _decision(dict(_STATIC_TRUE))
    decision["CANARYOUTER"] = {"CANARYINNER": "\ud800"}
    doc = _doc(decision)
    diagnostics = _parse_error(doc)
    assert all("CANARYINNER" not in path for _code, path in diagnostics)
    with pytest.raises(ValidationError) as excinfo:
        ProcessAuthoringUnitV1.model_validate({"envelope": {}, "process_ir": doc})
    served = integration_builder._validation_error_message(excinfo.value)
    assert "CANARYINNER" not in served
    assert "CANARYOUTER: Extra inputs are not permitted" in served


def test_a_deeply_nested_malformed_value_is_refused_by_the_schema_not_the_stack():
    """CDX-197-22: the model walks nothing unvalidated, so a deep malformed value on the
    nested integration route is pydantic's to refuse, at the field, as before #197.
    (The parser's own secret-key scan predates #197 and is not this rule.)"""
    from boomi_mcp.models.process_component import ProcessAuthoringUnitV1

    deep = "\ud800"
    for _ in range(5000):
        deep = [deep]
    decision = _decision(dict(_STATIC_TRUE))
    decision["label"] = deep
    with pytest.raises(ValidationError) as excinfo:
        ProcessAuthoringUnitV1.model_validate({"envelope": {}, "process_ir": _doc(decision)})
    process_ir_errors = [
        e for e in excinfo.value.errors() if tuple(e["loc"])[:1] == ("process_ir",)
    ]
    assert [tuple(e["loc"])[-1] for e in process_ir_errors] == ["label"]
    assert PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE not in {e["type"] for e in process_ir_errors}


def test_an_authored_key_spelled_like_a_tag_is_not_stripped_from_a_pointer():
    """CDX-197-23: the refusal's location never carries an authored key, so an unknown
    key named after a discriminator tag is served by the schema's own extra-key rule,
    with the key kept, and nothing below it."""
    left = {"value_type": "static", "static_value": "x", "process": {"example": "\ud800"}}
    diagnostics = _parse_error(_doc(_decision(left)))
    assert diagnostics and all(not path.endswith("/example") for _code, path in diagnostics)
    assert any(path.endswith("/left/process") for _code, path in diagnostics)


# ---------------------------------------------------------------------------
# B14: guarded walks, derived discriminators, original-text checks
# ---------------------------------------------------------------------------


def test_the_discriminators_are_read_from_the_models():
    """CDX-197-26: the tag lookup is derived from every ``Field(discriminator=...)`` the
    models declare, so a union keyed on a third field (``operation``) is not missed."""
    assert process_ir_module._declared_discriminators() == ("kind", "operation", "value_type")


def _data_process_doc(script):
    doc = _in_branch_leg(_decision(dict(_STATIC_TRUE)))
    doc["body"]["steps"][0]["legs"][0]["steps"] = [
        {"kind": "data_process", "steps": [{"operation": "custom_scripting", "script": script}]}
    ]
    return doc


def test_an_operation_union_location_matches_pydantic():
    """CDX-197-26 witness: a surrogate reached by the validated walk inside a Data
    Process operation carries the operation's tag, exactly like pydantic's own loc."""
    with pytest.raises(ValidationError) as typed:
        ProcessIRV1.model_validate(_data_process_doc(5))
    [pydantic_loc] = [tuple(e["loc"]) for e in typed.value.errors() if tuple(e["loc"])[-1] == "script"]
    model = ProcessIRV1.model_validate(_data_process_doc("ok"))
    object.__setattr__(model.body.steps[0].legs[0].steps[0].steps[0], "script", "\ud800")
    with pytest.raises(ValidationError) as excinfo:
        ProcessIRV1.model_validate({"version": "1", "body": model.body})
    [error] = excinfo.value.errors()
    assert tuple(error["ctx"]["offending_path"]) == pydantic_loc


def test_a_cyclic_prebuilt_model_is_walked_without_recursing():
    """CDX-197-24: pydantic reuses a prebuilt body without revalidating it, so a node
    that refers to itself reaches the walk. The walk skips the cyclic edge and still
    finds the surrogate in a later sibling."""
    model = ProcessIRV1.model_validate(_in_branch_leg(_decision(dict(_STATIC_TRUE))))
    first = model.body.steps[0].legs[0].steps[0]
    later = model.body.steps[0].legs[1].terminal
    object.__setattr__(first, "text", first)
    object.__setattr__(later.left, "static_value", "\ud800")
    with pytest.raises(ValidationError) as excinfo:
        ProcessIRV1.model_validate({"version": "1", "body": model.body})
    [error] = excinfo.value.errors()
    assert error["type"] == PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE
    assert process_ir_module._loc_to_path(tuple(error["ctx"]["offending_path"])) == (
        "body", "steps", 0, "legs", 1, "terminal", "left", "static_value",
    )


def test_a_deep_or_cyclic_payload_never_reaches_the_recursion_limit_in_the_parser():
    """The sibling sweep: the parser's secret-key scan is iterative and cycle-guarded
    too, so deep or cyclic authored input is the schema's to refuse."""
    deep = "\ud800"
    for _ in range(5000):
        deep = [deep]
    decision = _decision(dict(_STATIC_TRUE))
    decision["label"] = deep
    assert _parse_error(_doc(decision)) == [(PROCESS_IR_SCHEMA_INVALID, "/body/steps/0/label")]
    cyclic = _decision(dict(_STATIC_TRUE))
    cyclic["label"] = {"loop": None}
    cyclic["label"]["loop"] = cyclic["label"]
    assert _parse_error(_doc(cyclic)) == [(PROCESS_IR_SCHEMA_INVALID, "/body/steps/0/label")]
    assert process_ir_module._find_secret_shaped_key(cyclic["label"]) is None


@pytest.mark.parametrize(
    "build, pointer",
    [
        (lambda: _doc({"kind": "stop\ud800"}), "/body/steps/0/kind"),
        (lambda: _doc(_decision({"value_type": "\ud800"})), "/body/steps/0/left/value_type"),
    ],
    ids=["node-kind", "operand-value-type"],
)
def test_a_lone_surrogate_in_a_discriminator_is_the_utf8_refusal(build, pointer):
    """CDX-197-25 / QA-197-r14-01: pydantic rewrites a bad tag to U+FFFD in its context;
    the original under the declared discriminator decides, at the discriminator field."""
    assert _parse_error(build()) == [(PROCESS_IR_SCHEMA_INVALID, pointer)]


def test_undecodable_bytes_are_not_called_a_lone_surrogate():
    """CDX-197-27: pydantic's ``string_unicode`` also covers bytes it cannot decode; the
    refusal is decided on the original text, so bytes keep pydantic's own error."""
    doc = _doc(_decision({"value_type": "process", "name": b"\xff"}))
    with pytest.raises(ValidationError) as excinfo:
        ProcessIRV1.model_validate(doc)
    assert PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE not in {e["type"] for e in excinfo.value.errors()}


def test_an_unknown_key_with_a_surrogate_value_stays_the_unknown_field_refusal():
    """QA-197-r14-02: an unknown key's value was never validated, so its refusal is the
    schema's own, with the key kept even when it is spelled like a union tag."""
    doc = _in_branch_leg(_decision(dict(_STATIC_TRUE)))
    doc["body"]["steps"][0]["legs"][1]["process"] = "\ud800"
    assert _parse_error(doc) == [
        (PROCESS_IR_SCHEMA_UNKNOWN_FIELD, "/body/steps/0/legs/1/process")
    ]


def test_the_utf8_refusal_keeps_every_sibling_error_of_the_same_pass():
    """ARCH-197-6: a lone surrogate in one operand must not hide the other operand's
    refusal. Both diagnostics are served, each with its own code, pointer and remediation,
    on the parser and on the public compile entry."""
    doc = _doc(
        _decision(
            {"value_type": "track", "property_id": "process.K"},
            {"value_type": "process", "name": "K\ud800"},
        )
    )
    expected = [
        (PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED, "/body/steps/0/left/property_id"),
        (PROCESS_IR_SCHEMA_INVALID, "/body/steps/0/right/name"),
    ]
    assert sorted(_parse_error(doc)) == sorted(expected)
    with pytest.raises(ProcessIRCompileError) as excinfo:
        parse_and_compile_process_ir_v1(doc, SymbolTableV1())
    assert sorted((d.code, d.path) for d in excinfo.value.diagnostics) == sorted(expected)
    track = [d for d in excinfo.value.diagnostics if d.path.endswith("/property_id")]
    assert track and track[0].remediation


def test_a_sibling_error_keeps_its_rendered_message_verbatim():
    """CDX-197-31 / QA-197-r16-01: a sibling row rebuilt beside the UTF-8 refusal serves
    exactly the message it serves alone — the Exception template rule keeps ``{1}``."""
    def with_terminal(text):
        doc = _in_branch_leg(_decision(dict(_STATIC_TRUE)))
        doc["body"]["steps"][0]["legs"][1]["terminal"]["true_arm"]["terminal"] = {
            "kind": "exception",
            "message_template": "ARM_TRUE",
            "parameter_source": "current_document",
        }
        doc["body"]["steps"][0]["legs"][0]["steps"][0]["text"] = text
        return doc

    def full(doc):
        with pytest.raises(ProcessIRValidationError) as excinfo:
            parse_process_ir_v1(doc)
        return {d.path: (d.code, d.message) for d in excinfo.value.diagnostics}

    alone = full(with_terminal("reader"))
    mixed = full(with_terminal("reader\ud800"))
    [(path, served)] = alone.items()
    assert "{1}" in served[1] and "{{1}}" not in served[1]
    assert mixed[path] == served
    assert mixed["/body/steps/0/legs/0/steps/0/text"][0] == PROCESS_IR_SCHEMA_INVALID


@pytest.mark.parametrize("right", [dict(_STATIC_TRUE), {"value_type": "process", "name": "K\ud800"}],
                         ids=["alone", "beside-utf8-refusal"])
def test_an_invalid_union_tag_is_never_echoed_on_the_integration_route(right):
    """ARCH-197-7: pydantic's ``union_tag_invalid`` message carries the caller's tag; the
    integration route's served text names the discriminator and the expected tags only,
    alone and beside a sibling UTF-8 refusal."""
    from boomi_mcp.categories import integration_builder
    from boomi_mcp.models.process_component import ProcessAuthoringUnitV1

    doc = _doc(_decision({"value_type": "SECRETMARKER123"}, right))
    with pytest.raises(ValidationError) as excinfo:
        ProcessAuthoringUnitV1.model_validate({"envelope": {}, "process_ir": doc})
    served = integration_builder._validation_error_message(excinfo.value)
    assert "SECRETMARKER123" not in served
    assert "does not match any of the expected tags" in served
    assert "[type=union_tag_invalid]" in served
