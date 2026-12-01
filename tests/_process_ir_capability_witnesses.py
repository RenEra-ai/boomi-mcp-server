"""One executable witness per `PROCESS_IR_V1_CAPABILITIES` key — manifest-keyed.

#177 invariant 2. The manifest is a SERVED promise: `supported` tells a caller the
construct will be admitted, `gated` tells them it will be refused. Nothing checked either
direction, which is DC-175-D read at the capability level — served text describing a
capability the enforcement no longer grants.

WHY MANIFEST-KEYED AND NOT MATRIX-ENUMERATED
--------------------------------------------
The obvious shape is to enumerate today's placement matrix and assert over it. #154
rewrites that matrix, so such a pin would be rewritten along with the thing it exists to
police. This registry is keyed by the MANIFEST instead: the guard asserts
`set(CAPABILITY_WITNESSES) == set(PROCESS_IR_V1_CAPABILITIES)`, so a new capability key
with no witness FAILS, a retired key leaves a stale witness and FAILS, and #154 extends the
gate by adding rows rather than by rewriting it.

WHY THE STATE IS NOT STORED HERE
--------------------------------
A witness records what it DOES (admits / refuses / is dispositioned), never what the
manifest SAYS. Copying the state into this file would be a second record of one fact — the
exact mechanism this issue exists to close — and a capability flipped in the manifest would
still pass against its stale copy. The guard reads the live manifest and requires the
witness KIND to match it, so a flip fails until the witness is deliberately rewritten.

FIXTURE PROVENANCE
------------------
All five committed ProcessIR documents used below were frozen BEFORE this slice's step-0
baseline `6f26caff7481356119fee5b36a1730cec0fb5df2` (latest is `3c07ad2`, 2026-08-20), so
they are causally independent of the code under test.

An earlier version of this note said inline documents are only REFUSAL inputs. That was not
true of the file it sat in — five ADMISSION witnesses were inline, and two of the frozen
fixtures listed here were never loaded at all. The architect review caught it. Both are
fixed: `scoped_try_catch` and `bounded_retry` now load their frozen anchors, so every
admission witness that has a frozen fixture available uses it.

What remains inline, and why each is acceptable:

* REFUSAL inputs. Their job is to be rejected, so they carry no served field names the
  implementation could have taught me — a wrong guess produces the wrong diagnostic and the
  witness fails.
* Three ADMISSION inputs — `generalized_connector_call`, `mixed_connector_execution` and
  `typed_idempotency_evidence` — for which no frozen fixture exists. These are declared
  `PROVENANCE_INLINE_ADMISSION` rather than described as something stronger, and the
  enforcement gate checks that declaration against a closed set instead of accepting any
  non-blank string.
"""

from __future__ import annotations

import copy
import pathlib
import hashlib
import json
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Tuple

_ROOT = Path(__file__).resolve().parent.parent
for _p in (str(_ROOT), str(_ROOT / "src")):
    if _p not in sys.path:
        sys.path.insert(0, _p)

from _process_ir_entrypoint_differential import measure_entrypoints  # noqa: E402
from _wave_gate_golden_corpus import error_symbols  # noqa: E402

_FIXTURES = _ROOT / "tests" / "fixtures" / "process_ir"

#: Frozen documents, with the commit that froze them. All predate the step-0 baseline.
FIXTURE_PROVENANCE = {
    "rich_control/branch_process_call.json": "3c07ad2 (2026-08-20)",
    "rich_control/branch_mixed_connectors.json": "db7d177 (2026-07-25)",
    "rich_control/decision_nested_bare_false_stop.json": "395398f (2026-07-25)",
    "error_handling/scoped_try_catch_process_retry0_exception.json": "cde125f (2026-07-25)",
    "error_handling/scoped_try_catch_connector_read_retry5_cache_catch.json": (
        "cde125f (2026-07-25)"
    ),
}

EXCEPTION_TERMINAL = {"kind": "exception", "message_template": "caught {1}"}

#: The closed set of provenance kinds a witness may declare. The enforcement gate compares
#: against this rather than merely requiring a non-blank string, so "a fixture you wrote is
#: not evidence" is a check instead of a sentence.
PROVENANCE_FROZEN_FIXTURE = "frozen fixture"
PROVENANCE_INLINE_ADMISSION = "inline admission document (no frozen fixture exists)"
PROVENANCE_INLINE_REFUSAL = "inline refusal document"
PROVENANCE_SYNTHETIC_CFG = "synthetic CFG (not authorable)"
#: #156. A fixture written DURING the slice whose SHAPE was taken from something
#: causally independent of the code under test: a golden frozen long before the
#: slice, or a graph captured live from the frozen legacy builder, deployed and
#: executed before the canonical lowering existed.
#:
#: A fourth kind rather than a reuse of `PROVENANCE_FROZEN_FIXTURE`, because the
#: FILE is new and claiming otherwise would be false — the inventory above is
#: explicitly "documents frozen before the step-0 baseline", and #156's are not.
#: It is also not `PROVENANCE_INLINE_ADMISSION`, which asserts the weaker "no
#: frozen fixture exists". What makes these admissible is that the shape was not
#: learned from the implementation: the notify/recovery anchor reproduces a live
#: capture byte-for-byte with ids blinded, and the chain anchor reproduces
#: `golden-000005`, frozen in the repository since before this slice.
PROVENANCE_LIVE_ANCHORED = "live-anchored fixture"
PROVENANCE_KINDS = frozenset(
    {
        PROVENANCE_FROZEN_FIXTURE,
        PROVENANCE_INLINE_ADMISSION,
        PROVENANCE_INLINE_REFUSAL,
        PROVENANCE_SYNTHETIC_CFG,
        PROVENANCE_LIVE_ANCHORED,
    }
)

#: What each live-anchored fixture's shape was taken FROM. The evidence, named,
#: so the claim is checkable rather than asserted.
LIVE_ANCHOR_PROVENANCE = {
    "error_handling/scoped_try_catch_notify_terminal_process_call.json": (
        "tests/fixtures/boomi/process_ir/issue156/captures/oracle-graphs/B2_shapes.xml "
        "(legacy builder at b07babe, deployed and executed on renera 2026-09-06)"
    ),
    "error_handling/serialized_connector_regions_notify_dlq.json": (
        "tests/fixtures/golden_xml/"
        "connector_scoped_trycatch_notify_dlq_document_cache.xml (golden-000005)"
    ),
    # #158. The listener document's SHAPE reproduces a legacy-renderer golden frozen
    # at 9711a9c (2026-08-10), a month before this slice's baseline: the witness
    # asserts the canonical emission equals that golden's shapes byte-for-byte.
    "listener/listener_rest_send.json": (
        "tests/fixtures/golden_xml/sync_pipeline_listener_send.xml (golden-000042, "
        "legacy renderer, frozen 9711a9c)"
    ),
}


@dataclass(frozen=True)
class CapabilityWitness:
    """An executable case proving one capability is admitted or refused.

    `kind` is `"admits"` or `"refuses"` — what this witness OBSERVES, never a copy of the
    manifest state. `run` returns whatever `observe` needs; `observe` carries the
    feature-specific assertion, so a witness cannot pass by being merely a valid document.
    """

    key: str
    kind: str
    provenance: str
    run: Callable[[], object]
    observe: Callable[[object], None]


@dataclass(frozen=True)
class UnsupportedDisposition:
    """An `unsupported` manifest row, with the reason no execution contract is claimed.

    `unsupported` means "outside this authoring contract", not "there is one stable error
    for it". Asserting a specific refusal would invent a promise the contract does not
    make. These rows are recorded, never silently skipped: the guard requires the
    dispositioned set to equal the manifest's `unsupported` partition exactly.
    """

    key: str
    reason: str


#: Which fixtures `_fixture()` has read, and which MODELS actually reached the compiler.
#:
#: This binding moved four times, each time because the weaker form admitted a witness that
#: satisfied the letter of its claim: file opens, then parses, then compiles recorded in the
#: two obvious helpers, then set equality over those. The last version was still fail-open
#: because other helpers (`_measure`, `_compile_refusal_for_model`) call
#: `compile_process_ir_v1` DIRECTLY and were not instrumented — and instrumenting helpers
#: one at a time is the same whack-a-mole this slice already paid four rounds for with an
#: AST resolver. So the recording happens at the ONE compiler boundary every helper goes
#: through, and no helper can be forgotten because none of them is the thing instrumented.
_LOADED_FIXTURES = {}
_COMPILED_MODELS = []


def _digest(document):
    return hashlib.sha256(
        json.dumps(document, sort_keys=True, separators=(",", ":")).encode("utf-8")
    ).hexdigest()


def _model_digest(ir):
    """Digest of the MODEL the compiler received, so every path is comparable.

    A fixture's raw JSON and the model built from it differ (the parser expands defaults),
    so the claimed side is put through the same parse before digesting.
    """
    return _digest(ir.model_dump(mode="json", warnings=False))


def expected_model_digest(relative):
    return _model_digest(_parse(_fixture(relative)))


class record_compiles:
    """Record every model reaching the shared compile CORE.

    Patching `pipeline.compile_process_ir_v1` was not enough: the package re-exports that
    name as its own alias (`boomi_mcp.compiler.process_ir.compile_process_ir_v1`), which
    keeps pointing at the original, and `parse_and_compile_process_ir_v1` is a second public
    entry point entirely. Patching each binding is the same open-ended chase that the AST
    resolver and the per-helper recording both lost.

    `_compile_parsed_process_ir_v1` is the one function BOTH public entry points call
    (`pipeline.py:434`, `:461`, `:571`), so instrumenting it covers every binding, present
    or future, including aliases this module has never heard of.
    """

    def __enter__(self):
        from boomi_mcp.compiler.process_ir import pipeline

        self._pipeline = pipeline
        self._real = pipeline._compile_parsed_process_ir_v1

        def _recording(ir, *args, **kwargs):
            _COMPILED_MODELS.append(_model_digest(ir))
            return self._real(ir, *args, **kwargs)

        pipeline._compile_parsed_process_ir_v1 = _recording
        return self

    def __exit__(self, *exc):
        self._pipeline._compile_parsed_process_ir_v1 = self._real
        return False


def reset_loaded_fixtures():
    _LOADED_FIXTURES.clear()
    del _COMPILED_MODELS[:]


def loaded_fixtures():
    return dict(_LOADED_FIXTURES)


def compiled_digests():
    return tuple(_COMPILED_MODELS)


def _fixture(relative):
    assert relative in FIXTURE_PROVENANCE or relative in LIVE_ANCHOR_PROVENANCE, relative
    document = json.loads((_FIXTURES / relative).read_text(encoding="utf-8"))
    _LOADED_FIXTURES[relative] = _digest(document)
    return document


def _doc(steps):
    return {"version": "1", "body": {"kind": "sequence", "steps": steps}}


def _process_scope(retry=None, op="$ref:GETOP", **over):
    node = {
        "kind": "try_catch",
        "scope": "process",
        "try_body": {
            "steps": [{"kind": "connector_call", "operation_ref": op}],
            "terminal": {"kind": "stop"},
        },
        "catch_body": {
            "steps": [{"kind": "message", "text": "failed"}],
            "terminal": dict(EXCEPTION_TERMINAL),
        },
    }
    if retry is not None:
        node["retry"] = retry
    node.update(over)
    return _doc([node])


def _connector_scope(
    retry=None, protected="$ref:GETOP2", upstream="$ref:GETOP", idempotency=None, **over
):
    call = {"kind": "connector_call", "operation_ref": protected}
    if idempotency is not None:
        call["idempotency"] = idempotency
    node = {
        "kind": "try_catch",
        "scope": "connector",
        "try_body": {"steps": [call], "terminal": {"kind": "stop"}},
        "catch_body": {
            "steps": [{"kind": "message", "text": "failed"}],
            "terminal": dict(EXCEPTION_TERMINAL),
        },
    }
    if retry is not None:
        node["retry"] = retry
    node.update(over)
    return _doc([{"kind": "connector_call", "operation_ref": upstream}, node])


def _parse(doc):
    from boomi_mcp.models.process_ir import parse_process_ir_v1

    return parse_process_ir_v1(copy.deepcopy(doc))


def _measure(doc, symbols, mode="full", capabilities=None):
    """Both entry points on one document — reachability from the exported-model path too.

    #178's driver is IMPORTED, never copied: the issue's own instruction. Cross-entry
    diagnostic IDENTITY stays #178's invariant (it gates a derived product over the whole
    placement matrix); what a capability witness needs from it is that the enforcement is
    reached from BOTH public entry points, not just the one the witness happened to call.
    """
    return measure_entrypoints(
        _parse(doc), mode=mode, symbols=symbols, capabilities=capabilities
    )


def _parser_refusal(doc):
    """Refusal observed at the PARSE entry point."""
    from boomi_mcp.models.process_ir import ProcessIRValidationError

    try:
        _parse(doc)
    except ProcessIRValidationError as exc:
        return tuple((d.code, d.path) for d in exc.diagnostics)
    return ()


def _compile_refusal(doc, symbols, capabilities=None):
    """Refusal observed at the COMPILE entry point, past the grammar."""
    from boomi_mcp.compiler.process_ir.diagnostics import ProcessIRCompileError
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1

    try:
        compile_process_ir_v1(_parse(doc), symbols, capabilities=capabilities)
    except ProcessIRCompileError as exc:
        return tuple((d.code, d.path) for d in exc.diagnostics)
    return ()


def _compiles(doc, symbols, capabilities=None):
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1

    return compile_process_ir_v1(_parse(doc), symbols, capabilities=capabilities)


def _rich_compiles(relative):
    from _wave_gate_golden_corpus import rich_compile_doc

    # `rich_compile_doc` parses internally rather than through `_parse`, so the digest is
    # recorded here — otherwise the content binding could not see the document that was
    # actually compiled and would report a true claim as false.
    return rich_compile_doc(_fixture(relative))


def _emitter_kinds(plan):
    """The emitter kinds the plan will render.

    #177 architect review: seven of eight admission witnesses inspected only the CFG or the
    authored model, both derived straight from the input, so a compiler that produced a
    correct CFG and no emission plan left them green. A capability the manifest advertises
    is one the compiler EMITS, so the plan is asserted too.
    """
    return [node.emitter_input.emitter_kind for node in plan.nodes]


def _semantic_kinds(cfg):
    return [type(node.semantic).__name__ for node in cfg.nodes]


# ---------------------------------------------------------------------------
# Admission witnesses (`supported` rows)
#
# Each observes a FEATURE-SPECIFIC fact, never merely "it compiled": a witness that
# only asserted success would pass on any valid document and would keep passing if
# the capability it names were quietly dropped.
# ---------------------------------------------------------------------------


def _w_generalized_connector_call():
    doc = _doc(
        [{"kind": "connector_call", "operation_ref": "$ref:GETOP"}, {"kind": "stop"}]
    )

    def run():
        cfg, plan = _compiles(doc, error_symbols())
        return cfg, plan, _measure(doc, error_symbols())

    def observe(result):
        cfg, plan, (parser, compiler) = result
        assert parser[0] == "ACCEPTED", parser
        assert compiler[0] == "ACCEPTED", compiler
        assert "ConnectorCallSemanticV1" in _semantic_kinds(cfg), _semantic_kinds(cfg)
        assert "connectoraction_source" in _emitter_kinds(plan), _emitter_kinds(plan)

    return CapabilityWitness(
        "generalized_connector_call", "admits", PROVENANCE_INLINE_ADMISSION, run, observe
    )


def _w_mixed_connector_execution():
    # RECORDED SUBSTITUTION: the design plan named a REST GET -> map -> SOAP EXECUTE case.
    # `error_symbols()` registers REST and DATABASE families and no SOAP action, and adding
    # one would mean inventing a symbol table rather than reusing the corpus's. REST -> DB
    # exercises the property the manifest row actually states — two connector calls of
    # DIFFERENT families on one root-to-leaf path — and the observer below pins both
    # families AND both emitter forms. The map step is dropped with it: it carries no
    # connector family and so contributes nothing to this row.
    doc = _doc(
        [
            {"kind": "connector_call", "operation_ref": "$ref:GETOP"},
            {"kind": "connector_call", "operation_ref": "$ref:DBSEND"},
            {"kind": "stop"},
        ]
    )

    def run():
        return _compiles(doc, error_symbols())

    def observe(result):
        cfg, plan = result
        # DISTINCT emitter FORMS, not just two connector actions. Counting alone passed a
        # mutant that emitted the DB target as a second `connectoraction_source`, which is
        # not the construct this manifest row names.
        emitted = sorted(k for k in _emitter_kinds(plan) if k.startswith("connectoraction_"))
        assert emitted == ["connectoraction_source", "connectoraction_target"], emitted
        # TWO connector calls of DIFFERENT families on ONE root-to-leaf path — the
        # construct the manifest row names, not just "a connector call compiled".
        kinds = _semantic_kinds(cfg)
        assert kinds.count("ConnectorCallSemanticV1") == 2, kinds
        # The FAMILY is a property of the resolved symbol, not of the semantic node, so
        # it is read back through the symbol table the compile used.
        symbols = {symbol.ref: symbol for symbol in error_symbols().symbols}
        families = {
            symbols[node.semantic.operation_ref].connector_type
            for node in cfg.nodes
            if type(node.semantic).__name__ == "ConnectorCallSemanticV1"
        }
        assert len(families) == 2, families

    return CapabilityWitness(
        "mixed_connector_execution", "admits", PROVENANCE_INLINE_ADMISSION, run, observe
    )


def _w_connector_call_in_control_body():
    relative = "rich_control/branch_mixed_connectors.json"

    def run():
        (cfg, plan), _table = _rich_compiles(relative)
        return cfg, plan

    def observe(result):
        cfg, plan = result
        kinds = _emitter_kinds(plan)
        assert "branch" in kinds and kinds.count("connectoraction_target") >= 2, kinds
        inside = [
            node
            for node in cfg.nodes
            if type(node.semantic).__name__ == "ConnectorCallSemanticV1"
            and "/legs/" in node.source_path
        ]
        assert inside, [node.source_path for node in cfg.nodes]

    return CapabilityWitness(
        "connector_call_in_control_body",
        "admits",
        PROVENANCE_FROZEN_FIXTURE + " " + relative + " (" + FIXTURE_PROVENANCE[relative] + ")",
        run,
        observe,
    )


def _w_terminal_process_call():
    relative = "rich_control/branch_process_call.json"

    def run():
        (cfg, plan), _table = _rich_compiles(relative)
        return cfg, plan

    def observe(result):
        cfg, plan = result
        assert _emitter_kinds(plan).count("processcall") == 2, _emitter_kinds(plan)
        calls = [
            node
            for node in cfg.nodes
            if type(node.semantic).__name__ == "ProcessCallSemanticV1"
        ]
        assert calls, _semantic_kinds(cfg)
        # TERMINAL: every call is an exit of the graph, with no outgoing edge. That is
        # the whole content of the capability — a call that continued would be the
        # gated `process_call_return_path_binding` instead.
        outgoing = {edge.source_node_id for edge in cfg.edges}
        for node in calls:
            assert node.node_id not in outgoing, node.node_id
            assert node.node_id in cfg.exit_node_ids, (node.node_id, cfg.exit_node_ids)

    return CapabilityWitness(
        "terminal_process_call",
        "admits",
        PROVENANCE_FROZEN_FIXTURE + " " + relative + " (" + FIXTURE_PROVENANCE[relative] + ")",
        run,
        observe,
    )


def _w_rich_branch_decision_bodies():
    relative = "rich_control/decision_nested_bare_false_stop.json"

    def run():
        (cfg, plan), _table = _rich_compiles(relative)
        return cfg, plan

    def observe(result):
        cfg, plan = result
        kinds = _semantic_kinds(cfg)
        # NESTED decision — one Decision inside another's arm — plus the bare false
        # Stop. A single Decision would not witness the "rich bodies" row.
        assert kinds.count("DecisionSemanticV1") >= 2, kinds
        emitted = _emitter_kinds(plan)
        assert emitted.count("decision") >= 2, emitted
        # The bare false-arm Stop, by POSITION. `"StopSemanticV1" in kinds` was satisfied by
        # any Stop anywhere, so replacing the NESTED decision's false-arm Stop with an
        # Exception left the witness green on an unrelated outer Stop — the construct this
        # manifest row names is precisely that bare false arm.
        decisions = sorted(
            node.source_path
            for node in cfg.nodes
            if type(node.semantic).__name__ == "DecisionSemanticV1"
        )
        # The NESTED decision is the one whose path lies under another decision's arm.
        nested = [d for d in decisions if any(d.startswith(o + "/") for o in decisions)]
        assert nested, decisions
        stops = {
            node.source_path
            for node in cfg.nodes
            if type(node.semantic).__name__ == "StopSemanticV1"
        }
        # Its false arm terminates in a BARE Stop, asserted by exact position. Set
        # membership (`"StopSemanticV1" in kinds`) was satisfied by any Stop anywhere, so
        # replacing this one with an Exception left the witness green on the OUTER decision's
        # Stop — and the bare false arm is the construct this manifest row names.
        expected = nested[0] + "/false_arm/terminal"
        assert expected in stops, (expected, sorted(stops))
        # ...and it reaches EMISSION. The CFG record is derived from the input, so lowering
        # could drop or mis-emit this Stop while the CFG still carried the right node.
        emitted_stops = {
            node.cfg_node_id: node.emitter_input.emitter_kind for node in plan.nodes
        }
        by_id = {node.node_id: node for node in cfg.nodes}
        target = next(n for n in cfg.nodes if n.source_path == expected)
        assert emitted_stops.get(target.node_id) == "stop", (
            expected, emitted_stops.get(target.node_id))

    return CapabilityWitness(
        "rich_branch_decision_bodies",
        "admits",
        PROVENANCE_FROZEN_FIXTURE + " " + relative + " (" + FIXTURE_PROVENANCE[relative] + ")",
        run,
        observe,
    )


def _w_scoped_try_catch():
    relative = "error_handling/scoped_try_catch_process_retry0_exception.json"

    def run():
        # Read INSIDE the run: the provenance gate binds a frozen claim to what the run
        # actually loaded, and an import-time read is invisible to it.
        return _compiles(_fixture(relative), error_symbols())

    def observe(result):
        cfg, plan = result
        scopes = [
            node.semantic.scope
            for node in cfg.nodes
            if type(node.semantic).__name__ == "TryCatchSemanticV1"
        ]
        assert scopes == ["process"], scopes
        assert "catcherrors" in _emitter_kinds(plan), _emitter_kinds(plan)

    return CapabilityWitness(
        "scoped_try_catch",
        "admits",
        PROVENANCE_FROZEN_FIXTURE + " " + relative + " (" + FIXTURE_PROVENANCE[relative] + ")",
        run,
        observe,
    )


_RECOVERY_ANCHOR = "error_handling/scoped_try_catch_notify_terminal_process_call.json"
_CHAIN_ANCHOR = "error_handling/serialized_connector_regions_notify_dlq.json"


def _w_catch_notify():
    def run():
        return _compiles(_fixture(_RECOVERY_ANCHOR), error_symbols())

    def observe(result):
        cfg, plan = result
        # It reaches EMISSION, not merely the CFG: a capability the manifest
        # advertises is one the compiler emits.
        assert "notify" in _emitter_kinds(plan), _emitter_kinds(plan)
        # ...and it is on the RECOVERY path. A notify emitted anywhere else would
        # satisfy a bare kind check while contradicting the capability's name.
        notify_nodes = [
            node for node in cfg.nodes
            if node.semantic.semantic_kind == "notify"
        ]
        assert notify_nodes, "no notify node in the CFG"
        assert all("/catch_body/" in n.source_path for n in notify_nodes), (
            [n.source_path for n in notify_nodes]
        )

    return CapabilityWitness(
        "catch_notify",
        "admits",
        PROVENANCE_LIVE_ANCHORED + " " + _RECOVERY_ANCHOR
        + " (" + LIVE_ANCHOR_PROVENANCE[_RECOVERY_ANCHOR] + ")",
        run,
        observe,
    )


def _w_recovery_process_call():
    def run():
        return _compiles(_fixture(_RECOVERY_ANCHOR), error_symbols())

    def observe(result):
        cfg, plan = result
        calls = [
            node for node in plan.nodes
            if node.emitter_input.emitter_kind == "processcall"
        ]
        assert len(calls) == 1, _emitter_kinds(plan)
        call = calls[0]
        # The two flags are the capability. Emitted values, not authored ones:
        # lowering copies them, and a lowering that rewrote either would still
        # produce a document that parsed.
        # The EMITTER input's field is `abort`, the wire spelling — the authored
        # model calls it `abort_on_error`. Asserting the wire side is deliberate:
        # it is what reaches the XML as abort="true", and a lowering that dropped
        # the authored value on the way would still leave the model correct.
        assert call.emitter_input.wait is True, call.emitter_input
        assert call.emitter_input.abort is True, call.emitter_input
        # TERMINAL: nothing follows it, and no synthetic Stop was added.
        assert call.outgoing == (), call.outgoing
        by_cfg = {n.node_id: n for n in cfg.nodes}
        assert "/catch_body/terminal" in by_cfg[call.cfg_node_id].source_path

    return CapabilityWitness(
        "recovery_process_call",
        "admits",
        PROVENANCE_LIVE_ANCHORED + " " + _RECOVERY_ANCHOR
        + " (" + LIVE_ANCHOR_PROVENANCE[_RECOVERY_ANCHOR] + ")",
        run,
        observe,
    )


def _w_serialized_connector_regions():
    def run():
        return _compiles(_fixture(_CHAIN_ANCHOR), error_symbols())

    def observe(result):
        cfg, plan = result
        handlers = [
            node for node in cfg.nodes
            if node.semantic.semantic_kind == "try_catch"
        ]
        assert len(handlers) == 2, len(handlers)
        modes = [h.semantic.success_mode for h in handlers]
        # Exactly one continuation, and it is the FIRST handler — a chain whose
        # last region continued would have nowhere to go, and one where neither
        # continued would not be a chain at all.
        assert modes == ["continue", "terminal"], modes
        # Both handlers reach emission as real shapes.
        assert _emitter_kinds(plan).count("catcherrors") == 2, _emitter_kinds(plan)
        # `continue` itself emits NOTHING: no shape, no plan node.
        assert all(
            "/try_body/terminal" not in cfg_node.source_path
            or cfg_node.semantic.semantic_kind != "continue"
            for cfg_node in cfg.nodes
        )
        assert not any(
            node.emitter_input.emitter_kind == "continue" for node in plan.nodes
        )

    return CapabilityWitness(
        "serialized_connector_regions",
        "admits",
        PROVENANCE_LIVE_ANCHORED + " " + _CHAIN_ANCHOR
        + " (" + LIVE_ANCHOR_PROVENANCE[_CHAIN_ANCHOR] + ")",
        run,
        observe,
    )


def _w_bounded_retry():
    relative = "error_handling/scoped_try_catch_connector_read_retry5_cache_catch.json"

    def run():
        return _compiles(_fixture(relative), error_symbols())

    def observe(result):
        cfg, plan = result
        counts = [
            node.semantic.retry_count
            for node in cfg.nodes
            if type(node.semantic).__name__ == "TryCatchSemanticV1"
        ]
        # 5 is the top of the platform's own 0-5 bound: the boundary value, so a
        # narrowed bound fails here rather than passing on a mid-range count.
        assert counts == [5], counts

        # ...and the LOWERED value, which is the one that reaches the emitter. The CFG
        # semantic record is derived straight from the authored input, so inspecting it
        # alone would still pass if lowering hardcoded zero or dropped the value — the
        # capability the manifest advertises is the retry the compiler EMITS, not the
        # retry the caller typed.
        lowered = [
            node.emitter_input.retry_count
            for node in plan.nodes
            if type(getattr(node, "emitter_input", None)).__name__ == "CatchErrorsInputV1"
        ]
        assert lowered == [5], lowered

    return CapabilityWitness(
        "bounded_retry",
        "admits",
        PROVENANCE_FROZEN_FIXTURE + " " + relative + " (" + FIXTURE_PROVENANCE[relative] + ")",
        run,
        observe,
    )


def _w_typed_idempotency_evidence():
    doc = _connector_scope(
        protected="$ref:PATCHOP",
        retry={"count": 2},
        idempotency={"kind": "verified_action"},
    )

    def run():
        # DISCLOSED LIMITATION: no PRODUCTION connector row is classified replay-safe
        # (`retry_safety` is `unverified` for every stock write action — there is no
        # authoritative source classifying one, which is why
        # `verified_write_replay_safety` is itself gated). So the only way to reach the
        # admitted branch is to synthesise the row. The witness records that rather
        # than hiding it: this capability is admitted by the CONTRACT, and its
        # activation waits on the classification #155 owns.
        from boomi_mcp.compiler.process_ir import connector_capabilities as CC

        original = CC.CONNECTOR_CALL_CAPABILITIES_V1
        table = dict(original)
        key = (CC.REST_FAMILY, "patch")
        assert key in table, sorted(table)[:5]
        assert table[key].retry_safety == "unverified", table[key].retry_safety
        table[key] = table[key].model_copy(update={"retry_safety": "idempotent_write"})
        CC.CONNECTOR_CALL_CAPABILITIES_V1 = table
        try:
            cfg, plan = _compiles(doc, error_symbols())
        finally:
            CC.CONNECTOR_CALL_CAPABILITIES_V1 = original
        return cfg, plan

    def observe(result):
        cfg, plan = result
        kinds = _emitter_kinds(plan)
        assert "catcherrors" in kinds and "connectoraction_target" in kinds, kinds
        # EXACT authored evidence, not merely "something non-null". Proving only that the
        # field is populated passed a mutant that injected an invented `contract_ref` during
        # lowering — the capability is that the AUTHORED evidence is preserved.
        evidence = [
            node.semantic.idempotency.model_dump(mode="json", warnings=False)
            for node in cfg.nodes
            if type(node.semantic).__name__ == "ConnectorCallSemanticV1"
            and getattr(node.semantic, "idempotency", None) is not None
        ]
        # The model expands the union's optional fields, so the authored evidence appears as
        # `{"kind": "verified_action", "contract_ref": None}` — asserted whole rather than
        # trimmed, so an INVENTED `contract_ref` fails here instead of being normalised away.
        assert evidence == [{"kind": "verified_action", "contract_ref": None}], evidence

    return CapabilityWitness(
        "typed_idempotency_evidence",
        "admits",
        PROVENANCE_INLINE_ADMISSION,
        run,
        observe,
    )


# ---------------------------------------------------------------------------
# Refusal witnesses (`gated` rows)
#
# Each asserts the OWNING entry point refuses with the exact code and pointer, and
# that BOTH public entry points refuse — so a capability cannot be gated on one path
# and reachable on the other. Cross-entry diagnostic IDENTITY stays #178's invariant.
# ---------------------------------------------------------------------------


def _parser_gated(key, doc, code, path, provenance=PROVENANCE_INLINE_REFUSAL, mutate=None):
    """A capability the GRAMMAR refuses, asserted at the owning entry point.

    `mutate` closes the compile-side half where the construct is REACHABLE on a validated
    model. `ProcessIRV1` is exported and mutable and assignment is not re-validated, so a
    caller can parse a legal document, set a gated field, and hand the model straight to
    `compile_process_ir_v1` — the exact premise #178 is built on. Where that is possible,
    `mutate` builds the valid model, sets the field, and this asserts the compiler refuses
    it too.

    Where it is NOT possible, `mutate` is None and that is a MEASURED fact, not an excuse.
    Exactly one gated capability is in that position:

    * `catch_all` is an EXTRA key with no field on `TryCatchNodeV1`, so assignment raises
      before any model can carry it — measured verbatim:
      `ValueError: "TryCatchNodeV1" object has no field "catch_all"`.

    An earlier version of this docstring made the same claim for `definedparameter`, on the
    grounds that the `PropertySourceV1` union has no member class for it. That reasoning was
    WRONG and the Stage-2 reviewer caught it: `source_values` is an ordinary mutable list, so
    a caller can parse a legal `set_dpp` and assign the raw dict into `source_values[0]`
    without any union member existing. Measured: the compiler then refuses with
    `PROCESS_IR_CAPABILITY_UNSUPPORTED` at `/body/steps/1/source_values/0`. That path now has
    its own `mutate`, because a real enforcement nothing pins is a real enforcement that can
    regress.

    #178's derived product does not cover any of these: it varies node KINDS and PLACEMENTS
    from `BODY_CAPABILITIES_V1`, never field VALUES.
    """

    def run():
        refusal = _parser_refusal(doc)
        compiled = None
        if mutate is not None:
            model, clean, expected = mutate()
            # The unmutated model must COMPILE, so the refusal below is attributable to
            # the gated field and not to some unrelated defect in the carrier document.
            assert clean == (), ("carrier does not compile clean", clean)
            compiled = (_compile_refusal_for_model(model), expected)
        return refusal, compiled

    def observe(result):
        refusal, compiled = result
        assert refusal == ((code, path),), refusal
        if mutate is not None:
            observed, expected = compiled
            assert observed == expected, (observed, expected)

    return CapabilityWitness(key, "refuses", provenance, run, observe)


def _compile_refusal_for_model(model, symbols=None):
    """Refusal observed at the COMPILE entry point on an already-built model."""
    from boomi_mcp.compiler.process_ir.diagnostics import ProcessIRCompileError
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1

    try:
        compile_process_ir_v1(model, symbols or error_symbols())
    except ProcessIRCompileError as exc:
        return tuple((d.code, d.path) for d in exc.diagnostics)
    return ()


def _w_process_call_connector_mixing():
    return _parser_gated(
        "process_call_connector_mixing",
        _doc(
            [
                {"kind": "process_call", "process_ref": "a"},
                {"kind": "connector_call", "operation_ref": "$ref:GETOP"},
                {"kind": "stop"},
            ]
        ),
        "PROCESS_IR_CAPABILITY_UNSUPPORTED",
        "/body",
    )


def _w_process_call_return_path_binding():
    """Both halves of the historical `L2-r6-01` defect, verbatim.

    The old selection was written as "the first step that is not a process_call", which
    has TWO failure modes and the witness pins both:

    * an ALL-CALL root has no such element, so `next(...)` raised `StopIteration` straight
      out of the validator and escaped as an untyped crash;
    * `[call, call, stop]` selected the trailing STOP (`/body/steps/2`) rather than the
      second CALL (`/body/steps/1`) — but removing the stop would not fix the document, so
      the pointer sent the caller to the wrong node.

    Measured under the restored defect: `StopIteration` and `/body/steps/2` respectively.
    """
    code = "PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED"
    all_calls = _doc(
        [
            {"kind": "process_call", "process_ref": "a"},
            {"kind": "process_call", "process_ref": "b"},
        ]
    )
    with_stop = _doc(
        [
            {"kind": "process_call", "process_ref": "a"},
            {"kind": "process_call", "process_ref": "b"},
            {"kind": "stop"},
        ]
    )

    def run():
        return _parser_refusal(all_calls), _parser_refusal(with_stop)

    def observe(result):
        crash_case, pointer_case = result
        assert crash_case == ((code, "/body/steps/1"),), crash_case
        assert pointer_case == ((code, "/body/steps/1"),), pointer_case

    return CapabilityWitness(
        "process_call_return_path_binding",
        "refuses",
        PROVENANCE_INLINE_REFUSAL,
        run,
        observe,
    )


def _w_continuation_after_branch_or_decision():
    return _parser_gated(
        "continuation_after_branch_or_decision",
        _doc(
            [
                {
                    "kind": "branch",
                    "legs": [
                        {
                            "steps": [{"kind": "message", "text": "a"}],
                            "terminal": {"kind": "stop"},
                        },
                        {
                            "steps": [{"kind": "message", "text": "b"}],
                            "terminal": {"kind": "stop"},
                        },
                    ],
                },
                {"kind": "message", "text": "after"},
            ]
        ),
        "PROCESS_IR_SEMANTIC_CONTROL_CONTINUATION_UNSUPPORTED",
        "/body",
    )


def _w_catch_failure_trigger_selection():
    return _parser_gated(
        "catch_failure_trigger_selection",
        _process_scope(catch_all=False),
        "PROCESS_IR_CAPABILITY_UNSUPPORTED",
        "/body/steps/0/catch_all",
    )


def _w_listener_error_scope():
    def mutate():
        # A VALID process-scope document, parsed, then the scope field set to the gated
        # literal — the model-to-compiler path a caller can actually take.
        carrier = _parse(_process_scope())
        clean = _compile_refusal_for_model(carrier)
        model = _parse(_process_scope())
        model.body.steps[0].scope = "listener"
        return model, clean, (
            ("PROCESS_IR_CAPABILITY_ERROR_SCOPE_UNSUPPORTED", "/body/steps/0/scope"),
        )

    return _parser_gated(
        "listener_error_scope",
        _process_scope(scope="listener"),
        "PROCESS_IR_CAPABILITY_ERROR_SCOPE_UNSUPPORTED",
        "/body/steps/0/scope",
        mutate=mutate,
    )


_LISTENER_ANCHOR = "listener/listener_rest_send.json"


def _listener_symbols():
    """The golden's own ids, so the emitted bytes can be compared with it."""
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1, SymbolTableV1

    return SymbolTableV1(
        symbols=(
            ComponentSymbolV1(
                ref="$ref:wss_listen_op", component_id="WSSOP-1",
                component_type="connector-action", connector_type="wss",
                action_type="Listen",
            ),
            ComponentSymbolV1(
                ref="$ref:rest_conn", component_id="TGT-CONN",
                component_type="connector-settings", connector_type="rest",
            ),
            ComponentSymbolV1(
                ref="$ref:rest_post_op", component_id="TGT-OP",
                component_type="connector-action", connector_type="rest",
                action_type="POST", connection_ref="$ref:rest_conn",
            ),
        )
    )


def _w_listener_entry():
    def run():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process
        from boomi_mcp.compiler.process_ir.execution_profile import (
            derive_process_execution_profile,
        )

        symbols = _listener_symbols()
        cfg, plan = _compiles(_fixture(_LISTENER_ANCHOR), symbols)
        shapes = "".join(emit_process(plan, symbols).shape_xml_parts)
        return cfg, plan, shapes, derive_process_execution_profile(cfg, symbols)

    def observe(result):
        cfg, plan, shapes, profile = result
        # The entry is FUSED: the one synthesized Start at shape1 is the Listen
        # form, and the listener node has no shape of its own.
        start = plan.nodes[0]
        assert (start.shape_id, start.emitter_input.emitter_kind) == (
            "shape1", "start_listen",
        ), (start.shape_id, start.emitter_input.emitter_kind)
        assert "listener" not in _emitter_kinds(plan), _emitter_kinds(plan)
        assert profile == "listener", profile
        # ...and it is the AUDITED form, byte-for-byte: the frozen legacy golden's
        # `<shapes>` body is exactly what the canonical chain emits.
        golden = (_ROOT / "tests" / "fixtures" / "golden_xml"
                  / "sync_pipeline_listener_send.xml").read_text(encoding="utf-8")
        body = golden[golden.index("<shapes>") + len("<shapes>"):golden.index("</shapes>")]
        assert shapes == body, "the canonical listener emission drifted from its anchor"

    return CapabilityWitness(
        "listener_entry",
        "admits",
        PROVENANCE_LIVE_ANCHORED + " " + _LISTENER_ANCHOR
        + " (" + LIVE_ANCHOR_PROVENANCE[_LISTENER_ANCHOR] + ")",
        run,
        observe,
    )


#: #184. The UI-built Data Passthrough capture: its `<process>` open tag and its
#: Start's `<configuration>` are the byte authority for the passthrough entry.
#: Committed long before #184 and recorded as UI-built and causally independent
#: in `docs/architecture/evidence/issue-175/stage1-qa-round-4.md`.
PASSTHROUGH_UI_CAPTURE = (
    _ROOT / "tests" / "fixtures" / "live_xml" / "m11"
    / "process_doccacheretrieve_loadalldoc_variant.xml"
)


def _w_passthrough_entry():
    """Admission of the passthrough entry, anchored to the UI-built capture.

    The document is INLINE — no frozen passthrough ProcessIR document exists — so it is
    declared `PROVENANCE_INLINE_ADMISSION`. What it is checked AGAINST is not inline: the
    emitted Start's `<configuration>` and the materialized option bytes are compared with
    the capture's own, read from the file.
    """
    import re

    label = "Process Patches from Cache"
    document = _doc(
        [
            {"kind": "passthrough", "label": label},
            {"kind": "message", "text": "x"},
            {"kind": "stop"},
        ]
    )

    def run():
        from boomi_mcp.categories.components.process_component_materializer import (
            process_options_for_profile,
        )
        from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process
        from boomi_mcp.compiler.process_ir.execution_profile import (
            derive_process_execution_profile,
        )

        symbols = SymbolTableV1(symbols=())
        cfg, plan = _compiles(document, symbols)
        shapes = emit_process(plan, symbols).shape_xml_parts
        profile = derive_process_execution_profile(cfg, symbols)
        return plan, shapes, profile, process_options_for_profile(profile)

    def observe(result):
        plan, shapes, profile, options = result
        start = plan.nodes[0]
        assert (start.shape_id, start.emitter_input.emitter_kind) == (
            "shape1", "start_passthrough",
        ), (start.shape_id, start.emitter_input.emitter_kind)
        assert profile == "passthrough", profile
        capture = PASSTHROUGH_UI_CAPTURE.read_text(encoding="utf-8")
        captured_start = re.search(
            r'<shape image="start" name="shape1"[^>]*>(<configuration>.*?</configuration>)',
            capture,
        )
        emitted_start = re.match(
            r'<shape image="start" name="shape1"[^>]*userlabel="([^"]*)"[^>]*>'
            r"(<configuration>.*?</configuration>)",
            shapes[0],
        )
        assert captured_start and emitted_start, shapes[0]
        assert emitted_start.group(2) == captured_start.group(1), emitted_start.group(2)
        assert emitted_start.group(1) == label
        captured_options = re.search(r'<process xmlns="" ([^>]*)>', capture).group(1)
        assert options == captured_options, options

    return CapabilityWitness(
        "passthrough_entry",
        "admits",
        PROVENANCE_INLINE_ADMISSION,
        run,
        observe,
    )


def _w_nested_try_catch():
    inner = {
        "kind": "try_catch",
        "scope": "process",
        "try_body": {
            "steps": [{"kind": "connector_call", "operation_ref": "$ref:GETOP"}],
            "terminal": {"kind": "stop"},
        },
        "catch_body": {
            "steps": [{"kind": "message", "text": "x"}],
            "terminal": dict(EXCEPTION_TERMINAL),
        },
    }
    return _parser_gated(
        "nested_try_catch",
        _doc(
            [
                {
                    "kind": "try_catch",
                    "scope": "process",
                    "try_body": {"steps": [inner], "terminal": {"kind": "stop"}},
                    "catch_body": {
                        "steps": [{"kind": "message", "text": "y"}],
                        "terminal": dict(EXCEPTION_TERMINAL),
                    },
                }
            ]
        ),
        "PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY",
        "/body/steps/0/try_body/steps/0",
    )


def _w_keyed_cache():
    def _carrier():
        # A cleanly COMPILING document: leg 0's terminal `cache_put` satisfies the
        # cache-writer rule for the read in leg 1, so the only thing the mutation changes
        # is the gated field.
        #
        # #184 amendment 3: this carrier used to write and read on ONE path (`cache_put`
        # then `document_cache_retrieve`). Add to Cache hands on no documents, so that
        # read never runs and the model refuses it. The legal staging form ends an
        # earlier branch leg on the write and reads in a later leg, which runs after it
        # on the accumulated execution cache state.
        return _doc(
            [
                {
                    "kind": "source",
                    "connection_ref": "$ref:CONN",
                    "operation_ref": "$ref:GETOP",
                },
                {
                    "kind": "branch",
                    "legs": [
                        {
                            "steps": [],
                            "terminal": {"kind": "cache_put", "cache_ref": "$ref:CACHE"},
                        },
                        {
                            "steps": [
                                {"kind": "document_cache_retrieve", "cache_ref": "$ref:CACHE"}
                            ],
                            "terminal": {
                                "kind": "target",
                                "connection_ref": "$ref:DBCONN",
                                "operation_ref": "$ref:DBSEND",
                            },
                        },
                    ],
                },
            ]
        )

    def mutate():
        clean = _compile_refusal_for_model(_parse(_carrier()))
        model = _parse(_carrier())
        model.body.steps[1].legs[1].steps[0].load_all_documents = False
        return model, clean, (
            (
                "PROCESS_IR_CAPABILITY_UNSUPPORTED",
                "/body/steps/1/legs/1/steps/0/load_all_documents",
            ),
        )

    return _parser_gated(
        "keyed_cache",
        _doc(
            [
                {
                    "kind": "document_cache_retrieve",
                    "cache_ref": "$ref:CACHE",
                    "load_all_documents": False,
                },
                {"kind": "stop"},
            ]
        ),
        "PROCESS_IR_CAPABILITY_UNSUPPORTED",
        "/body/steps/0/load_all_documents",
        mutate=mutate,
    )


def _w_definedparameter_property_source():
    def _carrier():
        return _doc(
            [
                {
                    "kind": "source",
                    "connection_ref": "$ref:CONN",
                    "operation_ref": "$ref:GETOP",
                },
                {
                    "kind": "set_dpp",
                    "name": "X",
                    "source_values": [{"value_type": "static", "value": "v"}],
                },
                {
                    "kind": "target",
                    "connection_ref": "$ref:DBCONN",
                    "operation_ref": "$ref:DBSEND",
                },
                {"kind": "stop"},
            ]
        )

    def mutate():
        clean = _compile_refusal_for_model(_parse(_carrier()))
        model = _parse(_carrier())
        # `source_values` is an ordinary list: no union member class is needed to get the
        # gated shape onto a validated model.
        model.body.steps[1].source_values[0] = {
            "value_type": "definedparameter",
            "component_id": "c",
            "property_key": "k",
        }
        return model, clean, (
            ("PROCESS_IR_CAPABILITY_UNSUPPORTED", "/body/steps/1/source_values/0"),
        )

    return _parser_gated(
        "definedparameter_property_source",
        _doc(
            [
                {
                    "kind": "set_dpp",
                    "name": "x",
                    "source_values": [
                        {
                            "value_type": "definedparameter",
                            "component_id": "c",
                            "property_key": "k",
                        }
                    ],
                },
                {"kind": "stop"},
            ]
        ),
        "PROCESS_IR_CAPABILITY_UNSUPPORTED",
        "/body/steps/0/source_values/0",
        mutate=mutate,
    )



def _capability_witness_client():
    """A client reporting the account the packaged evidence was captured in."""
    import json
    import pathlib as _p
    from unittest.mock import MagicMock

    derivation = (_p.Path(__file__).resolve().parents[1]
                  / "tests/fixtures/boomi/connector_replay/captures"
                  / "cap155-e9-patch-operation-record/record_derivation.json")
    account = json.loads(derivation.read_text(encoding="utf-8"))[
        "account_scope_hash"]["account_id"]
    client = MagicMock()
    client._base_url_account_id = account
    client.account_id = account
    return client


def _w_verified_write_replay_safety():
    """ADMITS through the CALLER-AUTHORABLE path, on the third attempt.

    Two earlier versions of this witness were admissions that got withdrawn in
    the same slice. The first built its own trusted snapshot — the one object the
    public compile path cannot produce. The second used a component shape the
    authoring surface refuses. Both passed, and both passed for the same reason:
    the document never reached the evidence question, so "it compiled" said
    nothing about whether evidence was consulted.

    This one authors the documented reference-only reuse — a caller naming the
    component that already exists — over the packaged operation contract record,
    and asserts that the projection actually MINTED the contract and a per-call
    grant. That last assertion is the correction: a compile that succeeds without
    minting is exactly what the withdrawn versions were measuring.
    """
    from unittest.mock import MagicMock, patch  # noqa: F401

    from boomi_mcp.authoring.workflow import compile_authoring_request_v1
    from boomi_mcp.compiler.process_ir import connector_resolution as CR
    from boomi_mcp.connector_replay.registry import load_registry
    from boomi_mcp.models.process_ir import parse_process_ir_v1
    from _m12_11_support import (
        APPLIABLE_CONN,
        reuse_binding,
        APPLIABLE_OP,
        appliable_op_matching_the_capture,
        ProcessAuthoringUnitV1,
        ProcessComponentEnvelopeV1,
        appliable_process_ir_request,
    )

    record = load_registry().operation_records[0]
    operation = record.operation_identity
    connection = record.connection_identity
    captures = (
        pathlib.Path(__file__).resolve().parents[1]
        / "tests/fixtures/boomi/connector_replay/captures"
        / "cap155-e9-patch-operation-record"
    )

    def run():
        operation_xml = (captures / "component_op_tgt.xml").read_text(encoding="utf-8")
        connection_xml = (captures / "component_connection.xml").read_text(
            encoding="utf-8")
        projections = []
        real = CR.project_grants_for_root

        def _spy(ir, symbols, *, process_root_ref, registry=None, snapshot=None):
            table = real(ir, symbols, process_root_ref=process_root_ref,
                         registry=registry, snapshot=snapshot)
            projections.append((
                [c.ref for c in table.idempotency_contracts],
                len(table.idempotency_grants),
            ))
            return table

        def _get_xml(_client, component_id, *_a, **_k):
            is_operation = component_id == operation.component_id
            return {
                "component_id": component_id,
                "version": operation.version if is_operation else connection.version,
                "xml": operation_xml if is_operation else connection_xml,
            }

        request = appliable_process_ir_request(
            units=(ProcessAuthoringUnitV1(
                envelope=ProcessComponentEnvelopeV1(
                    component_key="proc", name="M12.15 Process", action="create",
                    depends_on=("conn", "op", "getop")),
                process_ir=parse_process_ir_v1(_connector_scope(
                    protected="$ref:op",
                    upstream="$ref:getop",
                    retry={"count": 2},
                    idempotency={"kind": "key_reference",
                                 "contract_ref": record.contract_ref},
                ))),),
            components=(
                dict(APPLIABLE_CONN, component_id=connection.component_id,
                     action="create",
                     config=reuse_binding(APPLIABLE_CONN)),
                dict(appliable_op_matching_the_capture(),
                     component_id=operation.component_id, action="create",
                     config=dict(appliable_op_matching_the_capture()["config"],
                                 reference_only=True, method="PATCH")),
                dict(APPLIABLE_OP, key="getop", name="M12.15 get", action="create",
                     config=dict(APPLIABLE_OP["config"],
                                 component_name="M12.15 get")),
            ),
        )
        with patch.object(CR, "project_grants_for_root", _spy), \
             patch("boomi_mcp.categories.components._shared.component_get_xml",
                   _get_xml), \
             patch("boomi_mcp.categories.integration_builder.paginate_metadata",
                   lambda *a, **k: []):
            result, _internals = compile_authoring_request_v1(
                request,
                # THE CAPTURE'S OWN ACCOUNT, not a bare mock. This ran on a client
                # exposing no account, which is precisely the arm where the
                # account-scope check was skipped rather than failed — so the
                # witness that admits `verified_write_replay_safety: supported`
                # was admitting it through the one configuration in which the
                # authorization was not actually checked. The issue-level
                # architect gate found that, and the manifest claim is only
                # honest if this witness runs where the check runs.
                boomi_client=_capability_witness_client(),
                profile="capability-witness")
        return result, projections, record.contract_ref

    def observe(outcome):
        result, projections, contract_ref = outcome
        assert result is not None, "the evidenced retried write did not compile"
        assert projections, "no projection ran, so nothing about evidence was shown"
        # MINTED, not merely compiled. Both withdrawn versions of this witness
        # would have passed the assertion above.
        assert all(refs == [contract_ref] and grants == 1
                   for refs, grants in projections), projections

    return CapabilityWitness(
        "verified_write_replay_safety",
        "admits",
        PROVENANCE_INLINE_ADMISSION,
        run,
        observe,
    )


#: #197. The UI-built captures carry a Decision reading a process property in the
#: platform's process-parameter form; they are the byte authority for the operand.
_PROCESS_OPERAND_UI_CAPTURE = (
    _ROOT / "tests" / "fixtures" / "live_xml" / "m11"
    / "process_dpp_profile_decision_flow.xml"
)


def _w_decision_process_operand():
    # Inline: #197 introduces the operand, so no frozen canonical fixture exists. The
    # OBSERVED bytes are compared with the UI capture, which predates the slice.
    doc = _doc(
        [
            {
                "kind": "decision",
                "comparison": "equals",
                "left": {"value_type": "process", "name": "DPP_QUERY_MORE"},
                "right": {"value_type": "static", "static_value": "true"},
                "true_arm": {"steps": [{"kind": "message", "text": "t"}], "terminal": {"kind": "stop"}},
                "false_arm": {"steps": [{"kind": "message", "text": "f"}], "terminal": {"kind": "stop"}},
            }
        ]
    )

    def run():
        from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        symbols = SymbolTableV1()
        cfg, plan = _compiles(doc, symbols)
        return cfg, plan, emit_process(plan, symbols).process_xml

    def observe(result):
        cfg, plan, xml = result
        decision = next(
            node for node in cfg.nodes if type(node.semantic).__name__ == "DecisionSemanticV1"
        )
        assert decision.semantic.left.value_type == "process", decision.semantic.left
        assert "decision" in _emitter_kinds(plan), _emitter_kinds(plan)
        element = (
            '<decisionvalue valueType="process"><processparameter '
            'processproperty="DPP_QUERY_MORE" processpropertydefaultvalue=""/></decisionvalue>'
        )
        assert element in _PROCESS_OPERAND_UI_CAPTURE.read_text(encoding="utf-8")
        assert element in xml, "the process operand drifted from the UI capture's form"
        assert "trackparameter" not in xml, xml

    return CapabilityWitness(
        "decision_process_operand", "admits", PROVENANCE_INLINE_ADMISSION, run, observe
    )


def _w_dynamic_path():
    # A profile-composed request path, bound on the call that consumes the documents
    # the writer reads from. No frozen fixture exists for the canonical form — #155
    # introduces it — so the document is inline and declared as such.
    #
    # #184: this witness used to put the writer FIRST, reading profile element 3 off
    # the empty No Data start document, which addresses nothing and is now refused
    # (amendment 2 §4). The writer now sits after `GETOP`, whose declared response
    # profile is the one it reads. The source-role spelling that the platform
    # attests composes its path from a run-supplied process property instead; it is
    # golden-000080.
    doc = _doc(
        [
            {"kind": "connector_call", "operation_ref": "$ref:GETOP"},
            {
                "kind": "set_ddp",
                "name": "DDP_PATH_CLIENTS",
                "source_values": [
                    {"value_type": "static", "value": "/admin/cdscm/api/v1/clients/"},
                    {
                        "value_type": "profile",
                        "element_id": "3",
                        "element_name": "clientId",
                        "profile_ref": "$ref:P1",
                        "profile_type": "profile.json",
                    },
                ],
            },
            {
                "kind": "connector_call",
                "operation_ref": "$ref:GETOP",
                "path_binding": {
                    "property_name": "DDP_PATH_CLIENTS",
                    "request_profile_ref": "$ref:P1",
                },
            },
            {"kind": "stop"},
        ]
    )

    def run():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        symbols = error_symbols()
        _cfg, plan = _compiles(doc, symbols)
        return emit_process(plan, symbols).process_xml

    def observe(process_xml):
        # The EMITTED strings, verbatim from the renderer — not the authored model
        # and not the plan. `parameter-profile` is an ATTRIBUTE on the connector
        # element, and the property rides a `key="path" name="Path"` propertyvalue;
        # asserting any other spelling would pass against a compiler that emitted
        # nothing. Both assertions were hand-run against a mutant with the binding
        # dropped, and both fail there.
        assert '<propertyvalue childKey="" key="path" name="Path"' in process_xml, process_xml
        assert 'propertyId="dynamicdocument.DDP_PATH_CLIENTS"' in process_xml, process_xml
        assert ' parameter-profile="prof-1"' in process_xml, process_xml

    return CapabilityWitness(
        "dynamic_path", "admits", PROVENANCE_INLINE_ADMISSION, run, observe
    )


def _w_source_replay_policy():
    doc = _process_scope(retry={"count": 2, "source_replay_policy": "allow_duplicates"})

    def run():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        symbols = error_symbols()
        cfg, plan = _compiles(doc, symbols)
        return cfg, emit_process(plan, symbols).process_xml

    def observe(result):
        cfg, process_xml = result
        # The acknowledgement reaches the semantic layer...
        policies = [
            node.semantic.source_replay_policy
            for node in cfg.nodes
            if type(node.semantic).__name__ == "TryCatchSemanticV1"
        ]
        assert policies == ["allow_duplicates"], policies
        # ...and changes NO emitted byte. The wire carries an all-errors flag and a
        # retry count; the policy is a compile-time acknowledgement, so a shape that
        # advertised it would be inventing a field the platform does not have.
        assert "catcherrors" in process_xml, process_xml
        assert "allow_duplicates" not in process_xml, process_xml
        assert "source_replay_policy" not in process_xml, process_xml

    return CapabilityWitness(
        "source_replay_policy", "admits", PROVENANCE_INLINE_ADMISSION, run, observe
    )


def _cfg_gated(key, build, code):
    """Refusal observed at the CFG-invariant boundary.

    `joins` and `loops` are refused there rather than at either public entry point,
    because `caller_authored_cfg_edges` is UNSUPPORTED — a caller cannot author the
    edge that would create a join or a cycle. Fabricating authoring syntax merely to
    reuse the dual-entry driver would witness a construct the contract does not have,
    so this is deliberately NOT described as public authored reachability.
    """

    def run():
        from boomi_mcp.compiler.process_ir.diagnostics import ProcessIRCompileError
        from boomi_mcp.compiler.process_ir.invariants import check_cfg_invariants

        try:
            check_cfg_invariants(build())
        except ProcessIRCompileError as exc:
            return tuple((d.code, d.path) for d in exc.diagnostics)
        return ()

    def observe(refusal):
        assert refusal and refusal[0][0] == code, refusal

    return CapabilityWitness(key, "refuses", PROVENANCE_SYNTHETIC_CFG, run, observe)


def _cfg_node(ordinal, semantic=None, path=None, exit_role=None):
    from boomi_mcp.compiler.process_ir.contracts import CfgNodeV1, MessageSemanticV1

    return CfgNodeV1(
        node_id="n{0}".format(ordinal),
        ordinal=ordinal,
        source_path=path or "/body/steps/{0}".format(ordinal - 1),
        semantic=semantic or MessageSemanticV1(text="m"),
        exit_role=exit_role,
    )


def _cfg_edge(ordinal, source, target, kind="ordering", local=1, **extra):
    from boomi_mcp.compiler.process_ir.contracts import CfgEdgeV1

    return CfgEdgeV1(
        edge_id="e{0}".format(ordinal),
        ordinal=ordinal,
        source_node_id="n{0}".format(source),
        target_node_id="n{0}".format(target),
        kind=kind,
        local_ordinal=local,
        provenance_path="/body/steps/{0}".format(target - 1),
        **extra
    )


def _join_cfg():
    from boomi_mcp.compiler.process_ir.contracts import (
        BranchSemanticV1,
        SemanticCfgV1,
        StopSemanticV1,
    )

    # Two Branch legs CONVERGING on one Stop — a node with two predecessors.
    return SemanticCfgV1(
        entry_node_id="n1",
        nodes=(
            _cfg_node(1, BranchSemanticV1(leg_count=2)),
            _cfg_node(2, path="/body/steps/0/legs/0/terminal"),
            _cfg_node(
                3,
                StopSemanticV1(),
                path="/body/steps/0/legs/1/terminal",
                exit_role="stop",
            ),
        ),
        edges=(
            _cfg_edge(1, 1, 2, kind="branch_leg", local=1, leg_ordinal=1),
            _cfg_edge(2, 1, 3, kind="branch_leg", local=2, leg_ordinal=2),
            _cfg_edge(3, 2, 3, kind="terminal"),
        ),
        exit_node_ids=("n3",),
    )


def _cycle_cfg():
    from boomi_mcp.compiler.process_ir.contracts import SemanticCfgV1, StopSemanticV1

    return SemanticCfgV1(
        entry_node_id="n1",
        nodes=(_cfg_node(1), _cfg_node(2, StopSemanticV1(), exit_role="stop")),
        edges=(_cfg_edge(1, 1, 2, kind="terminal"), _cfg_edge(2, 2, 1)),
        exit_node_ids=("n2",),
    )


# ---------------------------------------------------------------------------
# The registry. Keys are compared with `==` against the live manifest.
# ---------------------------------------------------------------------------

_ENTRIES: Tuple[object, ...] = (
    _w_generalized_connector_call(),
    _w_mixed_connector_execution(),
    _w_connector_call_in_control_body(),
    _w_terminal_process_call(),
    _w_rich_branch_decision_bodies(),
    _w_scoped_try_catch(),
    _w_catch_notify(),
    _w_recovery_process_call(),
    _w_serialized_connector_regions(),
    _w_bounded_retry(),
    _w_typed_idempotency_evidence(),
    _w_process_call_connector_mixing(),
    _w_process_call_return_path_binding(),
    _w_continuation_after_branch_or_decision(),
    _w_catch_failure_trigger_selection(),
    _w_listener_entry(),
    _w_listener_error_scope(),
    _w_passthrough_entry(),
    _w_nested_try_catch(),
    _w_keyed_cache(),
    _w_definedparameter_property_source(),
    _w_verified_write_replay_safety(),
    _w_dynamic_path(),
    _w_decision_process_operand(),
    _w_source_replay_policy(),
    _cfg_gated("joins", _join_cfg, "PROCESS_IR_SEMANTIC_JOIN_UNSUPPORTED"),
    # MEASURED, not assumed: a two-node cycle is refused as AMBIGUOUS_FLOW — flow past
    # a terminal is detected before any loop-specific rule, so that is the refusal a
    # caller actually receives.
    _cfg_gated("loops", _cycle_cfg, "PROCESS_IR_SEMANTIC_AMBIGUOUS_FLOW"),
    UnsupportedDisposition(
        "catch_error_type_lists",
        "no wire representation exists: the emitted error-handling shape carries only "
        "an all-errors flag and a retry count (#142 capture §G2)",
    ),
    UnsupportedDisposition(
        "retry_backoff_authoring",
        "the retry wait schedule is platform-owned and has no authorable field "
        "(#142 capture §G1)",
    ),
    UnsupportedDisposition(
        "queue_topology",
        "no queue component is modelled and creating topology is out of scope "
        "(#142 capture §G5)",
    ),
    UnsupportedDisposition(
        "caller_authored_cfg_edges",
        "edges are compiler-derived; there is no authored input shape to exercise "
        "(ADR-001 §12)",
    ),
    UnsupportedDisposition(
        "xml_or_layout_or_shape_ids",
        "identifiers and layout are compiler-owned and never authored (ADR-001 §12)",
    ),
    UnsupportedDisposition(
        "secret_values",
        "secret material is excluded from the contract; the existing secret scans are "
        "additional defence, not this capability's witness (ADR-001 §12)",
    ),
    UnsupportedDisposition(
        "parallel_branch_execution",
        "Branch legs are ordered and sequential by construction; concurrency is "
        "different semantics, not a setting (#146)",
    ),
    UnsupportedDisposition(
        "flow_control_parallel_chunks",
        "the platform has the setting; this contract authors no field for it (#146)",
    ),
)

CAPABILITY_WITNESSES = {entry.key: entry for entry in _ENTRIES}

assert len(CAPABILITY_WITNESSES) == len(_ENTRIES), "duplicate capability key"
