# Issue #197 fixture provenance

## `issue197:process_decision` — a Decision on a dynamic process property

| Field | Value |
| --- | --- |
| Expected file | `tests/fixtures/golden_xml/issue197_process_decision.xml` |
| Manifest row | `golden-000090`, owner `#197`, disposition `survivor`, renderer `process-xml-v1` |
| Provenance class | **UI-authored reference component** (the operand element) spliced into a **pre-baseline canonical render** (every other byte) |
| Input | `tests/fixtures/process_ir/issue197/process_decision.json` — a connector-free Decision `If DPP_QUERY_MORE == true`, `process` operand `DPP_QUERY_MORE` against static `"true"`, a Message then a Stop on each arm |
| Rendered by | `tests/_wave_gate_golden_corpus.py::_issue197_case` — `parse_process_ir_v1` → `compile_process_ir_v1` with an empty `SymbolTableV1()` → `emit_process(...).process_xml` |
| sha256 | `a9866f87002c135fd0b3996890275dd0fd7c40731be574a338aaff254e8d473d` (1882 bytes) |

**How the expected bytes were frozen, independently of the emitter under test.**

1. At the step-0 baseline `42982ef62bd76eb87213cb821ae4e6f6964e6610`, before any `src/` edit of this
   slice, the same graph was rendered through the canonical chain with the then-only spelling of the
   operand, `{"value_type": "track", "property_id": "process.DPP_QUERY_MORE"}`. That render contains
   exactly one `<decisionvalue valueType="track"><trackparameter defaultValue=""
   propertyId="process.DPP_QUERY_MORE" propertyName=""/></decisionvalue>` (asserted).
2. That one element was replaced by the operand element copied verbatim from the UI-built capture
   `tests/fixtures/live_xml/m11/process_dpp_profile_decision_flow.xml` (shape `shape49`,
   `If DPP_QUERY_MORE == true`):
   `<decisionvalue valueType="process"><processparameter processproperty="DPP_QUERY_MORE" processpropertydefaultvalue=""/></decisionvalue>`.

So no byte of the expected file comes from the code #197 adds: the shape frame is the baseline
emitter's, and the operand is the platform's own. The Codex architect plan computed the same size and
sha256 independently. The freeze script and its output are archived in the local evidence store
(`docs/architecture/evidence/issue-197/golden/`).
