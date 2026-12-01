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
from boomi_mcp.errors import (  # noqa: E402
    PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_UNSUPPORTED,
    PROCESS_IR_SCHEMA_INVALID,
    PROCESS_IR_SCHEMA_INVALID_CARDINALITY,
)
from boomi_mcp.models import _process_ir_compat as compat  # noqa: E402
from boomi_mcp.models.process_ir import (  # noqa: E402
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
    the process operand. Each row: caller, read position, call mode, then the
    caller's verdict, the child contract and the child's verdict."""
    from boomi_mcp.authoring.contract import _child_call_state_oracle

    rows = [
        row for row in _child_call_state_oracle()["calls"]
        if row[1].startswith("the_property_non_strictly")
    ]
    assert len(rows) == 48, len(rows)
    codes = {}
    for row in rows:
        for code, _path in row[3]["errors"] + row[5]["errors"]:
            codes[code] = codes.get(code, 0) + 1
    clean = sum(1 for row in rows if not (row[3]["errors"] + row[5]["errors"]))
    return clean, codes


def test_the_cross_process_cells_keep_the_track_form_verdicts():
    """Measured at the step-0 baseline with the ``track process.K`` spelling: 31 of the
    48 cells clean, 8 branch-order, 5 read-before-write and 4 entry-context refusals.
    The process operand reproduces every one."""
    clean, codes = _non_strict_call_cells()
    assert (clean, codes) == (
        31,
        {
            "PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID": 8,
            "PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE": 5,
            "PROCESS_IR_CAPABILITY_ENTRY_CONTEXT_UNSUPPORTED": 4,
        },
    )


def test_the_cross_process_cells_observe_the_process_read(monkeypatch):
    """Non-vacuity: with the process operand registering no read, the lineage refusals
    of those cells disappear — the verdicts above come from the new read."""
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
    _clean, codes = _non_strict_call_cells()
    assert "PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID" not in codes, codes
    assert "PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE" not in codes, codes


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
    assert "compares as an empty value" in summary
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


def _source_doc(source):
    return _doc({"kind": "branch", "legs": [
        {"steps": [{"kind": "set_dpp", "name": "O", "source_values": [source]}],
         "terminal": {"kind": "stop"}},
        {"steps": [{"kind": "message", "text": "m"}], "terminal": {"kind": "stop"}},
    ]})


_SOURCE_POINTER = "/body/steps/0/legs/0/steps/0/source_values/0/property_name"


@pytest.mark.parametrize("key", ["A B", "A\tB", "A\nB", "A\rB"])
def test_a_property_key_a_reader_names_is_whitespace_free(key):
    """CDX-197-7/-8: a key with internal whitespace is ambiguous across writers — an
    XML-attribute writer's key is normalized, an execution request's or a script's is
    not — so every surface that READS a key refuses it, as the bare-name rule already
    refuses it for the writers."""
    assert _parse_error(_doc(_decision(
        {"value_type": "track", "property_id": "dynamicdocument." + key}))) == [
        (PROCESS_IR_SCHEMA_INVALID_CARDINALITY, "/body/steps/0/left/property_id")]
    for kind in ("dpp", "ddp"):
        assert _parse_error(_source_doc({"value_type": kind, "property_name": key})) == [
            (PROCESS_IR_SCHEMA_INVALID_CARDINALITY, _SOURCE_POINTER)]
    assert [code for code, _ in _parse_error(_doc(_decision(
        {"value_type": "process", "name": key})))] == [PROCESS_IR_SCHEMA_INVALID_CARDINALITY]


def test_edge_padding_on_a_key_stays_admitted():
    parse_process_ir_v1(_doc(_decision({"value_type": "track", "property_id": " dynamicdocument.AB "})))
    for kind in ("dpp", "ddp"):
        parse_process_ir_v1(_source_doc({"value_type": kind, "property_name": "  AB  "}))


@pytest.mark.parametrize("side", ["left", "right"])
def test_direct_compilation_serves_the_key_refusal_identity(side):
    failing = {"value_type": "track", "property_id": "dynamicdocument.A B"}
    payload = _doc(_decision(failing)) if side == "left" else _doc(_decision(dict(_STATIC_TRUE), failing))
    with pytest.raises(ProcessIRValidationError) as parsed:
        parse_process_ir_v1(payload)
    legal = parse_process_ir_v1(_doc(_decision({"value_type": "process", "name": "K"}, dict(_STATIC_TRUE))))
    setattr(legal.body.steps[0], side,
            TrackOperandV1.model_construct(value_type="track", property_id="dynamicdocument.A B"))
    with pytest.raises(ProcessIRCompileError) as compiled:
        compile_process_ir_v1(legal, SymbolTableV1())
    assert _full(compiled.value.diagnostics) == _full(parsed.value.diagnostics)
