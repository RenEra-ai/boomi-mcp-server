# ProcessIRV1 — Strict Semantic Process Models (issue #136, M12.1)

**Status:** shipped dark; the FIRST production cutover landed in #139A (2026-07-22). The models exist
(`src/boomi_mcp/models/process_ir.py`) and are exported from `boomi_mcp.models`; there is **no direct
ProcessIR authoring surface** — a caller never hand-writes IR. #136 added no MCP surface. **Production
ingress now exists** for two legacy dialects: `wrapper_subprocess` and the composed
`database_to_api_sync/flow_sequence` are normalized by the legacy adapters
(`src/boomi_mcp/compiler/process_ir/legacy_adapters/`, #139A) into `ProcessIRV1` and then
`compile_process_ir_v1 → emit_process`, replacing their pre-#139 per-dialect XML orchestration
byte-identically. The **compatibility projection** the adapter applies: an already-validated legacy
config's currently-executed fields feed the IR; safe unknown root/binding keys are recorded as
`compatibility_noop_paths` (never rejected); connector/component references become symbol requirements
(connector metadata rides on the operation symbol, ADR-001 §6); envelope data (description, folder,
process_extensions) stays OUTSIDE the IR, owned by the component assembler. Since **#139B** the flow
adapter's IR uses internal OCCURRENCE-SCOPED aliases (`$ref:legacy.adapter:<RFC6901-pointer>`, no
authored value) in place of raw component ids — each requirement carries a `legacy_selector` that
resolves through `SymbolTableV1` to the real component id before emission, so aliases NEVER appear in
XML and one id reused across roles keeps a distinct symbol per occurrence. Direct codec output (and
the frozen #136 equivalence contract) still contains authored raw refs — only the production adapter
aliases; all public `ComponentRefV1` semantics are unchanged. Direct ProcessIR authoring stays dark.
Every OTHER legacy dialect (ordinary `database_to_api_sync`, `sync_pipeline`, listeners, recipes)
continues through its unchanged path until a later #139 slice cuts it over — see the
[compatibility inventory](M12_COMPATIBILITY_INVENTORY.md) #139 ledger.
**References:** [ADR-001](ADR-001-process-ir-authority.md) (authority model, §7 error families,
§11 security), [ProcessIR Compiler V1](PROCESS_IR_COMPILER_V1.md) (the #137 CFG/lowering
contracts consuming these models), [M12 Compatibility Inventory](M12_COMPATIBILITY_INVENTORY.md)
(frozen baseline), issue #136 / epic #134.

ProcessIRV1 is the **promotion of the frozen `flow_sequence` vocabulary** into a strict,
versioned, discriminated model family (ADR-001 §12: it is a successor and normalization, not a
parallel fourth DSL). Current-parity nodes represent exactly what today's builder can execute;
everything richer is a **later M12 capability addition** (see the capability table below).

## 1. Document shape and versioning

```json
{"version": "1", "body": {"kind": "sequence", "steps": [ ... ]}}
```

- `ProcessIRV1(version="1", body=SequenceNodeV1(...))` is the semantic root — exactly one per
  authored process (ADR-001 §3).
- Every authored boundary is `extra="forbid"`; unknown fields are rejected, never dropped.
- Any semantic change to an accepted document requires a **new IR version** (ADR-001 §9);
  version `"1"` is never mutated in place. An unsupported/missing `version` fails with
  `PROCESS_IR_SCHEMA_VERSION_UNSUPPORTED` before model validation.
- Entry point: `parse_process_ir_v1(payload)` — gate order: payload shape → secret scan →
  version → strict model validation.

## 2. Authored vs derived (ADR-001 §6)

Callers author exactly **two things**: semantic nodes and **opaque component references**.

- `ComponentRefV1` accepts an exact `$ref:KEY` token (byte-0 prefix, no surrounding
  whitespace, non-empty whitespace-free key) or a literal component id. Violations fail with
  `PROCESS_IR_REFERENCE_INVALID_FORMAT`.
- The IR carries **no** connector family, HTTP action, profile metadata, CFG edges, shape or
  layout identifiers, XML fragments, coordinates, or free-form `config` dictionaries. Connector
  metadata (`connector_type`/`action_type`) is **derived** by the compiler from its
  symbol-table resolution context — never authored, never serialized in IR JSON.
- Generated Boomi ids for shapes/layout cannot be expressed; component ids appear only as
  opaque references.

## 3. Node inventory (current parity)

Root sequence (`SequenceNodeV1.steps`, discriminated on `kind`):

| Kind | Model | Notes / defaults (all grounded in the frozen builder grammar) |
|---|---|---|
| `listener` | `ListenerEntryNodeV1` | **#158**: `operation_ref` + optional `label` + optional `inbound_validation`. **No `connection_ref`** — refused with `PROCESS_IR_SCHEMA_LISTENER_CONNECTION_FORBIDDEN`. First root step, exactly once; see §3d |
| `passthrough` | `PassthroughEntryNodeV1` | **#184**: optional `label` only. First root step, exactly once, never beside a `listener` (`PROCESS_IR_SCHEMA_INVALID_CARDINALITY` at the misplaced entry). Followed by linear and `connector_call` steps ending in `stop`/`return_documents`/`branch`/`decision`, or by exactly one `process_call`; `source`/`target`/`try_catch`/`exception` are `PROCESS_IR_CAPABILITY_UNSUPPORTED` at that step. Fused with the Start as `start_passthrough`; execution profile `passthrough` |
| `source` | `SourceEndpointV1` | `connection_ref`, `operation_ref`, optional `label`; first step of a connector flow |
| `target` | `TargetEndpointV1` | same fields; success terminal position only |
| `connector_call` | `ConnectorCallNodeV1` | **#140**: `operation_ref` + optional `action` assertion + optional `label`. No `connection_ref` — see below |
| `flow_control` | `FlowControlNodeV1` | `for_each_count` strict int > 0 |
| `message` | `MessageNodeV1` | `text` non-empty |
| `map_ref` | `MapRefNodeV1` | `map_ref` component reference |
| `data_process` | `DataProcessNodeV1` | 1+ ops: `custom_scripting` (`language="groovy2"`, `use_cache=True`), `split_documents`, `combine_documents` (`combine_into_link_element_key="null"`) |
| `cache_put` | `CachePutNodeV1` | Add to Cache; consumes the stream (see sequence rules) |
| `document_cache_retrieve` | `DocumentCacheRetrieveNodeV1` | `empty_cache_behavior="stopprocess"`, `load_all_documents=True` (legacy M10.5 retrieve) |
| `cache_get` | `CacheGetNodeV1` | `empty_cache_behavior="stopprocess"`, `external_writer=False` (authored lineage assertion) — kept distinct from `document_cache_retrieve` |
| `cache_remove` | `CacheRemoveNodeV1` | `remove_all_documents=True` |
| `set_ddp` / `set_dpp` | `SetDdpNodeV1` / `SetDppNodeV1` | bare `name` (no wire prefix, no whitespace), ordered `source_values` (static/current/profile/ddp/dpp); DPP adds `persist=False` |
| `process_call` | `ProcessCallNodeV1` | `process_ref`, `wait=True`, `abort_on_error=False`, optional `label` (wrapper parity). **TERMINAL** (#175): the call ends its path — see §3b |
| `branch` | `BranchNodeV1` | 2–25 `BranchLegV1` legs; **#141** rich bodies — see §3b |
| `decision` | `DecisionNodeV1` | 7 comparisons; `track`/`static`/`process` (**#197**) operands; typed `true_arm`/`false_arm`; **#141** rich bodies incl. nested decision — see §3b |
| `exception` | `ExceptionNodeV1` | `message_template` (needs `{1}` unless `parameter_source="none"`), optional `title`, `stop_single_document=False`, `parameter_source="caught_error"`; **no `label`** (legacy parity) |
| `stop` | `StopNodeV1` | no fields (continue semantics are emitter-owned) |
| `return_documents` | `ReturnDocumentsNodeV1` | optional `label` |

Sequence rules (local/structural — the CFG-aware checks are #137/#143):

- A **connector flow** starts with `source` and ends in exactly one of `target`+`stop`, a
  **standalone** `return_documents` terminal, or a terminal control
  (`branch`/`decision`/`exception`). Controls and terminals may appear only in the final
  position. The Return Documents terminal is standalone because the legacy builder emits
  ONLY `returndocuments` after the sequence when `return_documents` is enabled — the
  configured legacy root target is dead config and is not represented in IR.
- A **process-call root** is EXACTLY one `process_call` and nothing else (#175). A call ends its
  own path — Boomi projects a call's outbound connection from the CALLED process's Return
  Documents shapes, and ProcessIR v1 declares none — so no trailing `stop`/`return_documents` and
  no second call may follow it. Each of those forms raises
  `PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED`. Mixing connector nodes
  with process calls stays separately capability-gated
  (`process_call_connector_mixing` — renamed from `mixed_connector_execution` by
  #140, which took that name back for its own, ADR-001 §8 meaning) and keeps its own diagnostic,
  because it remains gated on its own terms even once return-path binding lands.
- A **listener flow** (#158) starts with exactly one `listener` and continues either with linear
  steps, a `target` and a `stop` (the endpoint form every audited listener anchor has), or with
  `connector_call` steps ending on a call before a `stop` (the connector-call form, under the
  ordinary map-bracketing rule — the listener is an entry, not a call, so it brackets no map). A
  listener anywhere but the first step, or twice, is `PROCESS_IR_SCHEMA_INVALID_CARDINALITY`; a
  listener flow containing `source`, `process_call`, `try_catch`, `branch`, `decision`,
  `flow_control`, `return_documents` or `exception` is
  `PROCESS_IR_CAPABILITY_LISTENER_COMPOSITION_UNSUPPORTED`. The placement and composition rule is
  ONE shared verdict (`listener_root_verdict`) rendered by both the parser and the compiler.
- A cache write or an all-document cache removal **ends its document path** (#184 amendment 3):
  Add to Cache and Remove from Cache emit zero documents, and the platform skips a step wired after
  either while the run still reads COMPLETE. An authored successor is refused
  `PROCESS_IR_SCHEMA_INVALID_CARDINALITY` at the cache node's `/cache_ref`. `cache_put` is a Branch-leg
  or catch-body **terminal** and a whole-cache `cache_remove` a Branch-leg terminal; later work reads the
  cache in a separately triggered, later Branch leg. What each kind needs to run and hands on is one
  authority, `models/process_ir_document_semantics.py`.
- Branch/Decision **terminalize** their sequence. A node authored after one fails with
  `PROCESS_IR_SEMANTIC_CONTROL_CONTINUATION_UNSUPPORTED` (#141);
  `continuation_after_branch_or_decision` stays gated.
- A **control-only** root (#141) is exactly one `branch`/`decision` and nothing else. It models the
  live `start -> branch` shape, and it is what makes a ProcessCall-only path's root-to-leaf path
  genuinely connector-free.
- A **connector-call flow** may now also terminate in `branch`/`decision` (#141), not only
  `stop`/`return_documents`. `exception` is deliberately not admitted there. A `map_ref` still may
  not directly precede the control — its target profile would have nothing in the root body to be
  checked against, which is the continuity hole map bracketing exists to close.
- A **connector-call flow** (#140) is a third, mutually exclusive sequence mode: it starts with a
  `connector_call`, contains only `connector_call` and `map_ref` steps, and ends in `stop` or
  `return_documents`. Every `map_ref` must be immediately followed by a `connector_call` (so each map
  is *bracketed* by calls, which is what makes the compiler's profile-continuity check total). Mixing
  it with `source`/`target` or `process_call` is rejected. Legacy `source`/`target` and `process_call`
  sequences keep the shapes they had before #140, with one change made by #189: a `source`/`target`
  endpoint's resolved (family, action) is admitted by the same closed capability allowlist a
  `connector_call` is checked against. A `source` opens the process, so it needs a row that runs with
  no inbound documents and produces documents; a `target` needs any row. Both references must first
  resolve — an unresolved `connection_ref` or `operation_ref` is the reference code at that field, and a
  `connection_ref` naming a component that is not a connection is `PROCESS_IR_REFERENCE_CONNECTION_MISMATCH`
  there, and an `operation_ref` naming a component that is not a connector action is
  `PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND` there. Any other pair is refused with
  `PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED` at the endpoint's `operation_ref` —
  `/body/steps/{i}/operation_ref` for a root step, `/body/steps/{i}/legs/{j}/terminal/operation_ref`
  for a Branch-leg target and `/body/steps/{i}/true_arm/terminal/operation_ref` for a Decision
  true-arm target — identically from every compile entry and from typed plan. At the public typed
  boundary dependency lint runs first, so the parity holds for references that pass it: a `$ref` to a
  component key the request neither supplies nor reuses is `INTEGRATION_DEPENDENCY_REQUIRED` there;
  when that key is also listed in the envelope's `depends_on`, dependency ordering refuses it first as
  `INTEGRATION_DEPENDENCY_NOT_FOUND`.

### 3a. `connector_call` — the #140 node

```json
{"kind": "connector_call", "operation_ref": "$ref:op_rest_get", "action": "GET", "label": "Read orders"}
```

- **`operation_ref` is the only reference authored.** `connection_ref` is deliberately absent: no
  connector-action component declares its own connection (live capture, the issue-140 live-capture record (kept in the local development archive)
  FINDING 1; the repo's own operation builders state "Boomi binds the connection at the process
  connector step, not in the operation XML"), so the operation→connection edge is a fact of the
  **component plan**. The compiler receives it as resolution context on
  `ComponentSymbolV1.connection_ref` (ADR-001 §6). Authoring it in IR would recreate the
  duplicate-authority split ADR-001 exists to remove — and `extra="forbid"` rejects the attempt.
- **`action` is an assertion, never an override.** The family and action that reach the wire always
  come from the resolved operation symbol. A supplied `action` is compared case-insensitively against
  the authoritative one and can only ever *reject*; omitting it is fully supported.
- Multiple calls may appear anywhere in the sequence, in any supported family. Which call becomes the
  `connectoraction_source` shape and which become `connectoraction_target` shapes is **derived from
  position**, never authored.
- Everything else stays forbidden by the existing strictness: no config dict, XML, layout, shape id,
  CFG edge, connector family, profile, credential, or header.

### 3b. Rich Branch/Decision bodies — the #141 body matrix

A Branch leg / Decision arm is `steps` + one `terminal`. Which node kinds each slot admits is a
**closed allowlist**, published as data in `compiler/process_ir/body_capabilities.py` and pinned
against the model unions in both directions. **Absence is denial** — there is no wildcard and no
"known kind" fallback, so every future node kind is rejected until a row is deliberately added.

| Slot | Admitted kinds |
|---|---|
| `branch_leg.step` | the linear set, `connector_call` |
| `branch_leg.terminal` | `target`, `cache_put`, `stop`, `process_call`, `decision` |
| `decision_true_arm.step` | the linear set, `connector_call` |
| `decision_true_arm.terminal` | `target`, `stop`, `exception`, `process_call`, `branch`, `decision` |
| `decision_false_arm.step` | the linear set, `connector_call` |
| `decision_false_arm.terminal` | `stop`, `exception`, `branch`, `decision` |

Every admitted placement is live-attested in the issue-141 live-capture record (kept in the local development archive).
Deliberate exclusions, all fail-closed on absent evidence: **`branch` as a Branch-leg terminal**
(nested control in a leg is attested only as a *Decision*), **`process_call` on a FALSE arm**
(attested on TRUE outcomes only, in EITHER slot), and `return_documents` anywhere in a body.

**ProcessCall terminal form (#141 path mode, amended by #175 and #184).** A `process_call` is a
body's TERMINAL, **and no connector may run anywhere upstream on its root-to-leaf path**. A step
prefix before it is admitted only on the whole #184 evidence key — a branch leg or decision true
arm, a direct predecessor live captures attest, a Data Passthrough child whose entry contract the
server derives, and `wait=true` — and every call discharges its child's contract on its own (§3e).

#141 admitted the call as a *step* and required the body to end in `stop`. That generalised past
its evidence: the capture attests a control edge landing ON a call, and the trailing `stop` was an
inference. Boomi projects a call's outbound connection from the CALLED process's Return Documents
shapes — four of the five Process Calls in the capture declare none and carry no outgoing edge at
all — so the call IS the end of the leg, and the `stop` #141 required was a shape the platform
never connected. Authoring a call as a step, or a call terminal with any prefix, now raises
`PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED`.

The mixing halves are both still required: the body-local rule keeps the body connector-free, but
a body cannot see its ancestors. Checking only the ROOT is not enough either — a connector can sit
in an outer control body while the `process_call` sits in a nested one, both on one path — so the
document is walked carrying whether a connector has run above. Moving the call into the terminal
slot made `steps=[connector_call], terminal=process_call` representable for the first time, so
both the body-local check and the ancestor walk read the TERMINAL as well as the steps; without
that, widening the slot would have silently reopened the very path #141 gated. Sibling legs are
independent paths, not a mix.

**Bare Stop.** A Decision FALSE arm may be a bare `stop` with no steps. #141 removed the old "reject
path is never a bare Stop" rule: it was legacy *builder* parity, and a real production Decision
routes its false outcome straight to a Stop (capture §2.1). The legacy `flow_sequence` surface still
rejects it — only the direct IR accepts it. A Branch leg / TRUE arm still requires at least one step
before a `stop` terminal, because the empty-leg question is explicitly UNPROVEN (capture §2.4).

**Nesting.** `PROCESS_IR_V1_MAX_CONTROL_DEPTH = 2` counts only `branch`/`decision` on one
root-to-leaf path. This is a **ProcessIR v1 compiler bound chosen on test cost, NOT a Boomi platform
limit** — the platform imposes no observed cap and real production processes exceed it (capture §2.1
records a Decision chain six deep inside one Branch leg). It is enforced three times from two
different representations: on the authored tree at parse, again on the parsed model in
`body_capabilities`, and re-derived from the lowered graph in `check_cfg_invariants`.

**No convergence.** Every leg/outcome terminates independently. There is no join, merge, or
post-control continuation: a second predecessor fails with `PROCESS_IR_SEMANTIC_JOIN_UNSUPPORTED`
and a leg reaching no terminal with `PROCESS_IR_SEMANTIC_UNTERMINATED_PATH`. The evidence is
*negative* — no shape in either captured production process (71 shapes) has two inbound edges, and
the KB documents no merge step for integration processes — so the diagnostics say only that
ProcessIR v1 **does not emit** these, never that Boomi would reject them. Examples in this document
must not visually imply convergence.

**Decision operands (#197).** Each side of a Decision is one operand:

| `value_type` | Fields | Reads | Emitted as |
|---|---|---|---|
| `static` | `static_value` (may be empty) | a literal | `<decisionvalue valueType="static"><staticparameter staticproperty="…"/></decisionvalue>` |
| `track` | `property_id`, optional `property_name`, `default_value` | a tracked or dynamic document property by its full id (`dynamicdocument.NAME`, a platform tracked id) | `<decisionvalue valueType="track"><trackparameter defaultValue="…" propertyId="…" propertyName="…"/></decisionvalue>` |
| `process` | `name` (bare, the `set_dpp` name rule), optional `default_value` | a dynamic process property | `<decisionvalue valueType="process"><processparameter processproperty="NAME" processpropertydefaultvalue="…"/></decisionvalue>` |

The `process` form is byte-exact against the two UI-built captures
(`tests/fixtures/live_xml/m11/process_dpp_profile_decision_flow.xml`,
`process_doccacheretrieve_loadalldoc_variant.xml`); an omitted `default_value` emits the empty
default, and both attributes are XML-escaped. It shares its `<processparameter/>` fragment with the
`set_dpp`/`set_ddp` `dpp` property source.

**The refused spellings.** A `track` operand whose `property_id` lies in a dynamic process property
namespace — the text before its first `.`, after `strip()`, compared case-insensitively, is `process`
or `dynamicprocess` — is refused with `PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED` at
`…/left/property_id` or `…/right/property_id`. The set is closed and every member is a live
measurement: `process.K` (before #197, and again in #197 QA r1), `dynamicprocess.K` and `PROCESS.K`
(#197 QA r1) each compiled clean and the runtime then always took the FALSE arm — the decision log
recorded an empty first value — while a DDP-mirror control took the TRUE arm in the same session. It
is deliberately not an allowlist: other `track` families are admitted unless measured otherwise. The refusal is raised by
the parser; direct compilation re-parses (#178), so it serves the same code, pointer, message and
remediation. It never rewrites the operand. Only the Decision `track` operand is affected: the
`process.NAME` id of a `set_dpp` write target is unchanged. The prefix is one constant,
`models.process_ir_tokens.DPP_PROPERTY_PREFIX`, and the refused namespaces are
`DECISION_TRACK_REFUSED_NAMESPACES` beside it, from which the served remediation and contract text
are generated. The flat legacy `flow_sequence` shape gains no
`process` operand: its converter forwards a `track` id into the model, so the same refusal covers it,
and the reverse codec refuses a `process` operand as unrepresentable.

**Keys are whitespace-free.** Every surface that READS a property key — a `track` operand's
`property_id`, a `dpp`/`ddp` property source's `property_name`, a `process` operand's `name`, a path
binding — refuses internal whitespace with `PROCESS_IR_SCHEMA_INVALID_CARDINALITY` at that field
(surrounding whitespace is stripped and admitted), the rule `set_dpp`/`set_ddp` names already follow. A
key containing a tab, newline or space is ambiguous across writers: one written through an XML attribute
is normalized by the platform's parser, one supplied in an execution request or set by a script is kept
exactly, so no reader could name the property every writer means. VALUES are different: static literals
and every default are emitted with tab, newline and carriage return as character references, so they
reach the runtime exactly as authored.

**Lineage.** A `process` operand is a NON-STRICT `(DPP, name)` read, the same read the refused
`track process.NAME` spelling registered: a property nothing writes compares as its default, while a
writer that exists but can never be seen (a later Branch leg, a caller or called child the read cannot
observe) is refused when the operand has no `default_value`, with the code and pointer the `track`
form produced in the same cell. A `track` operand reads authored state only for a
`dynamicdocument.` id (a DDP read); any other family — a platform tracked property such as
`meta.base.*`, or an unprefixed id — registers no read. Before #197 such an id was keyed as the DPP
named by its `property_name` (or by the whole id), so a writer of that DPP on a later Branch leg
refused a Decision the runtime never connects to it.

### 3c. Scoped error handling — the #142 Try/Catch node

`try_catch` protects a region of the flow and routes a failed document to a recovery path. It is
authored as `{scope, try_body, catch_body, retry?}`; both bodies are `steps` + one `terminal`, and
both terminate independently — there is no join.

**#156 amended what may follow one.** A connector-scoped handler may be followed by another
connector-scoped handler, forming a SERIALIZED REGION CHAIN: `handler (map_ref? handler)*`, optionally
preceded by the ordinary root prefix of connector calls and linear steps. Every handler but the last
ends its protected path in `continue` — a terminal that emits no shape and states that the documents
go on to the next region rather than ending here; the last handler ends on a real terminal. A
`continue` anywhere else (on the last handler, on a lone handler, or as a root step) has no next
region to reach and is refused. Outside such a chain the original rule stands: nothing may follow a
`try_catch`, and a recovery path always terminates.

The chain is the shape the legacy double-guard capture emits — `catcherrors → connector → map →
catcherrors → connector → stop`, with both recovery legs forking off and terminating independently —
and it is what makes `connector_scoped_trycatch_notify_dlq_document_cache.xml` reproducible from
canonical IR: that graph's first protected path has no closing shape at all.

**Recovery vocabulary (#156).** A catch body additionally admits `notify` as a step — one line to the
platform's execution log, carrying the caught error — and `process_call` as its TERMINAL, handing the
caught document to a recovery process. A recovery call must be authored `wait=true` and
`abort_on_error=true`: `abort_on_error` defaults to false, so it is written explicitly, and the
default is refused rather than silently rewritten. Only `notify` steps may precede the call.

**Placement is part of the contract.** `scope` is not a free-form label: each value names a topology
the compiler has a verified emitter shape for.

| Scope | Where it may sit | What its try body must be |
|---|---|---|
| `process` | the **sole root step** | begins with the `connector_call` that produces the flow's documents |
| `connector` | the **last step** of a `connector_call` sequence | optional `set_ddp`/`set_dpp` preparation, then exactly the one `connector_call` it protects |

Both placements are re-checked independently of the parsed model in `body_capabilities`, because
`ProcessIRV1` is exported and mutable — a gate only `parse_process_ir_v1` enforces is not a gate.

**Body matrix.** Both bodies share one step vocabulary; the terminal sets differ.

| Slot | Admitted kinds |
|---|---|
| `try_body.step` | the linear set minus `flow_control`/`data_process`, plus `connector_call` |
| `try_body.terminal` | `stop` |
| `catch_body.step` | same as `try_body.step` |
| `catch_body.terminal` | `stop`, `exception`, `cache_put` (staging sink) |

The asymmetry is deliberate: an `exception` raised inside a protected path would be caught by that
same path's own handler and no evidence covers the loop, while a staging `cache_put` is a recovery
shape rather than a success one. `catch_body` is **mandatory and must terminate** — a caught document
that reaches no terminal is one the process silently drops. For the same reason a catch body whose
terminal is a bare `stop` must contain at least one step: a catch that only stops swallows the
document, that shape is unattested, and the rule reuses the helper #141 applies to a Branch leg for
the same fail-closed-on-unproven reason. A bare `exception` or staging `cache_put` terminal needs no
steps — both do something on their own.

**Retry.** `retry.count` is an integer `0..5`, and that bound is the platform's own: the Try/Catch
step documents exactly that range together with a fixed wait schedule — `0` none, `1` immediate,
then 10s / 30s / 60s / 120s — and auto-retries are skipped entirely in test runs
(the issue-142 live-capture record (kept in the local development archive) §G1). **The schedule is platform-owned and not
authorable**; there is no wire field for a delay or a backoff curve, so `retry_backoff_authoring` is
`unsupported` rather than gated. An absent `retry` and an explicit `{"count": 0}` are the same thing
and compile to identical bytes.

**Retry is bounded by SAFETY, not only by range.** Two rules run before anything is emitted:

1. *Source isolation.* A positive count is rejected when the protected region would re-run whatever
   produced the flow's documents (`PROCESS_IR_SEMANTIC_RETRY_SOURCE_REEXECUTION`). This is derived
   **structurally from the graph** — "is there a producing call strictly upstream of the handler?" —
   not read off the authored `scope`, so a mutated document whose scope disagrees with its shape
   cannot smuggle an unsafe region through. Live evidence: a real process with process-wide retry 2
   reran its entire Get→Map→Send chain on each attempt
   (the issue-91 capstone recipe evidence, kept in the local development archive), and official guidance
   independently advises against a Try/Catch at the start of a process or before a query
   (capture §G7). In practice this means **positive retry is a connector-scope construct**.
2. *Replay safety.* Every retried `connector_call` must sit on a connector-registry row whose
   `retry_safety` permits replay. The registry decides; authored evidence never overrides it.

**Typed idempotency evidence.** `connector_call.idempotency` is a discriminated union, never a
boolean:

- `{"kind": "verified_action"}` — required by an `idempotent_write` row.
- `{"kind": "key_reference", "contract_ref": "$ref:KEY"}` — required by a `conditionally_idempotent`
  row. The reference must resolve in the symbol table **and name the same operation** as the call;
  a contract for a different operation is not evidence about this one.

`contract_ref` accepts an exact `$ref:KEY` token **only** — deliberately stricter than an ordinary
component reference, which also admits a literal id. That is what makes the acceptance criterion
"cannot be satisfied by an unverified free-form Boolean" hold: with a literal-id escape hatch,
`"yes"` would parse as evidence. No key material is ever authored, stored, or emitted.

**Catch always means all errors in V1.** The emitted shape carries exactly two settings — an
all-errors flag and the retry count — and there is **no error-type or error-code list on the wire at
all**, which is why `catch_error_type_lists` is `unsupported` rather than gated: there is nothing to
research later. The flag itself has a documented second value (the platform's default catches only
document-level errors), but the shared renderer fixes the all-errors form together with a matching
label, and changing either would alter bytes for already-shipped processes. That omission is
therefore recorded as `catch_failure_trigger_selection: gated` — a deliberate V1 surface decision
with the semantics fully known (capture §G2/§G3), not an unknown.

**Nesting is gated.** A `try_catch` admits no control node in either body and may not nest. Official
documentation shows that composing two Try/Catch steps silently rewrites the OUTER step's effective
error selection, and that the rule differs depending on whether the two are adjacent (capture §G6) —
so a single deterministic semantic cannot be derived from the authored fields alone.

### 3d. `listener` — the #158 inbound-HTTP entry

A listener process is started by inbound HTTP requests instead of a schedule. It is authored as a
ProcessIR root whose first step is the `listener` node:

```json
{"kind": "listener", "operation_ref": "$ref:listener_operation",
 "label": "Receive orders", "inbound_validation": {"mode": "profile_bound"}}
```

- **Operation-only.** The node names the Web Services Server Listen operation and nothing else. A
  listener has no connection — the platform binds the inbound endpoint to the operation — so
  `connection_ref` is refused rather than ignored, the exact inverse of `SourceEndpointV1`. Family and
  action are read from the resolved operation symbol, which must be a WSS spelling the WSS builder
  accepts (`wss`, `web_services`, `web_services_server`), the `Listen` action, and no connection
  (`PROCESS_IR_REFERENCE_LISTENER_OPERATION_INVALID` otherwise). A native WSS operation authored
  with `operation_mode="listen"` derives `Listen` with no caller-authored `action_type`.
- **Fused entry.** The compiler's entry policy fuses the listener with the process Start: the
  emission plan carries exactly one compiler-synthesized entry shape at `shape1`, in one of two
  admitted forms — `start_noaction` for a scheduled root, `start_listen` for a listener root — and the
  listener node has no shape of its own. Geometry, wiring and the Start's input stay compiler-owned
  and are re-derived by the plan invariants for both forms.
- **Derived options.** The process execution profile (`listener` vs `scheduled`) is derived from the
  entry node by the same entry policy, recorded on the materialization plan, and mapped to the
  6-attribute listener `<process>` option bytes by the materializer. No independent listener flag
  exists that could contradict the graph.
- **`inbound_validation`** with mode `profile_bound` is a build-time check that the resolved
  operation accepts JSON or XML input bound to a request profile
  (`PROCESS_IR_SEMANTIC_LISTENER_INBOUND_CONTRACT_UNSATISFIED` otherwise). Nothing is emitted for it
  and no payload is validated at run time. Absent, it adds no requirement.
- **Composition** is linear only (see the sequence rules above). Reliability composition stays
  gated as `listener_error_scope`.

### 3e. Child entry contracts — #184 amendment 3 §8

The server derives, for every process in a request that another process calls, what an invocation
must supply. No effect declaration is needed and none is trusted: a contract states what a caller
OWES, never what the child establishes for it.

| Child entry | What reaches it | What each call must supply |
|---|---|---|
| Data Passthrough (`passthrough` entry) | the documents reaching the call, as one group, in one execution | the profile each consumer of those documents requires (`PROCESS_IR_SEMANTIC_PROFILE_MISMATCH` at the call's `/process_ref`); a validated writer for every bound request path that composes from them (the dynamic-path codes at `/process_ref`); `wait=true` (`PROCESS_IR_CAPABILITY_ENTRY_CONTEXT_UNSUPPORTED` at `/wait`) |
| No Data (no explicit entry) | one empty document of its own per arriving document | nothing from the parent's documents; where several documents can reach the call, a child is refused (`PROCESS_IR_CAPABILITY_PROCESS_CALL_REPEATED_RUN_UNSTABLE` at `/…/terminal`) when it requires something of a cache it may also add to or empty — it reads the cache before writing it, or it uses the profile or properties of what it retrieves while a run may end with what it stored still there (its last write is not followed by a whole-cache removal, or a call that may write that cache stands after the removal, or one it does not wait for may write it anywhere — its own call or one inside a process it calls, or the request declares an outside writer of that cache and a retrieve of it authors `external_writer`, since such a writer may refill it between runs — a declaration no retrieve names establishes nothing and withholds nothing) or the call does not both wait and abort on error — or when it reads state first while its own effects are unknown. Whether a call may write the cache is the derived contract's answer: a call whose ProcessIR the request carries may write it when that contract says so, a call the request cannot derive may write any cache the calling process can observe, and the first cause — reading the cache before writing it — has no removal that exempts it. A process apply binds to an existing process instead of writing it (`conflict_policy='reuse'` with an existing id or a matching name) is one the request cannot derive: the existing process runs, not the ProcessIR submitted for it |
| either | the calling execution's process properties and caches | every state key the child reads before writing it, classified like any read at the call; and, for a cache its callers' documents may share — whether or not the child also writes it — the one profile its consumers require and every document property it uses of the retrieved documents, checked against the caller's own writes there (`PROCESS_IR_SEMANTIC_PROFILE_MISMATCH` and the lineage and dynamic-path codes at the call) |

A step prefix needs a derived Data Passthrough contract and `wait=true`; a child whose entry cannot
be derived (not in the request, a listener) and a No Data child refuse a prefix with
`PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED` at `/…/terminal`. A member of a call
cycle, and a process that calls into one directly or through other children, is not in that set: its
entry form and its requirements are derived against the fail-closed seed every such process starts
from, so a prefix into one is admitted only where those derived
requirements are provable, and refused wherever what it consumes stays unknown. An empty-prefix call
keeps its compatibility placement. A call with `wait=true` and `abort_on_error=true` into a child
submitted in the same request that is not part of a call cycle and calls into none, directly or
through other children, with no cache write still in flight (the caller's own unwaited calls or the
child's), leaves in the caches exactly what the child's own walk
leaves there when run from the caller's caches and the documents arriving at the call (#187): removals,
joins, copies and grandchildren included, in the order they run. Which caches a later step may read
and whether the caller's own documents can still be in them are that walk's too. A profile that walk
refuses only because of the caller's documents is refused at the call's `/process_ref`; a refusal the
child earns whatever its caller stores is reported at the child's own pointer, once, and not repeated
at its calls. The child's contract is derived from the same walk, so a write of its documents that
only its callers can judge is judged at each of its calls. That is in-process availability, not an
every-completion guarantee: a write behind a step that may hand on no documents makes the cache
readable after such a call, while a call that falls back to the child's contract establishes only
what every normal completion of the child writes. It holds however deeply such calls nest, and
whether or not a declared `subprocess_effects` entry is bound in or describes the process. Every other call
adds unknown content to the caches its child may write.

A document cache is shared with every caller and Add to Cache appends, so a child's own writes to a
cache never take its callers' documents out of it: the cache obligations travel to each caller that
stores documents there, and a caller that stores nothing satisfies them vacuously. They end at the first
process on the call chain — the child, or a caller between it and the call — that the walk proves removed
the whole cache before the use (or before its own call leading to it) and refilled it only from its own
writes since, in every run that reaches the use — a removal on a path that provably carries documents, or one whose
Branch leg hands on unchanged the documents that Branch received, since every later leg of that Branch
runs only on those same documents. A removal behind a step of its own leg that may hand on no documents
may be skipped while a later leg runs, so what was stored before it may still be read there. A called child is validated under its callers' obligations, and a passthrough root that
needs a caller is refused a direct test run or schedule before deployment mutates anything, because
run directly it starts as No Data (capture `cap184-passthrough-standalone`).

**Conditional reads (#186).** A Decision operand with no default is not a requirement: it tolerates
absence. It still fails where a writer exists that it can never see, and a caller's writer is one, so
the child exports each such read it cannot fail itself and every inspectable call judges it with the
in-process rule against its own writers, exactly as the flattened twin's walk would:

| Child read | What the call checks | Code at the call |
|---|---|---|
| a document property off its entry documents, `inherits` (Data Passthrough, nothing between drops it) | discharged where the handed documents carry it; otherwise a writer elsewhere in the caller | `PROCESS_IR_SEMANTIC_LINEAGE_DDP_SCOPE_INVALID`, or the read-before-write code when the caller's own path dropped it |
| the same read behind a step that drops what the documents carried, `drops` | a carried property dropped on the way; a writer elsewhere otherwise | `PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE` / `…_DDP_SCOPE_INVALID` |
| a No Data child's own empty document, `fresh` | any writer of the property in the caller | `PROCESS_IR_SEMANTIC_LINEAGE_DDP_SCOPE_INVALID` |
| a process property | an establishing writer in the caller (waited children's included, conditional ones too) when the property is not established before the call | `PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID` when a writer sits on a later Branch leg — of the caller's Branch, or inside the child or a process between — else `…_PROPERTY_READ_BEFORE_WRITE` |

A Data Passthrough child's read whose code the arriving documents decide — a step between its entry
and the read drops what they carried, while a writer of its own sits on another document copy — is a
`drops` row too, judged at each call and not by the child, which is validated once and cannot serve a
code that differs per caller: `…_PROPERTY_READ_BEFORE_WRITE` where the caller's documents carried the
property, `…_DDP_SCOPE_INVALID` where they did not (ARCH-186-e1-04).

A call whose process writes the property nowhere passes the read on, in kind, to its own callers. A
strict requirement passes on its leg order the same way (`required_read_leg_orders`), and a Data
Passthrough child asks its callers for a document property only where seeding it on the entry
documents repairs one of its reads.

**Stored cache profiles (#186).** A document cache apply reuses (a declared id, or a name the
component plan binds under `conflict_policy='reuse'`) or names only by reference is described by the
profile its STORED component declares, read from the account on every route that holds one — the
typed plan and compile, and the raw and typed apply's pre-write pass — before any write. A stored
profile other than the documents' is `PROCESS_IR_SEMANTIC_PROFILE_MISMATCH` at the write's
`/cache_ref` (or the call's `/process_ref` for a passthrough child staging its caller's documents); a
stored cache proved unprofiled (`profileType="profile.none"`) declares none; one whose stored profile
could not be read is unknown and matches no proved profile. A route with no account reads none and
states that limit: the cache declares no profile there, and apply judges it.

A child's Add to Cache of documents it retrieved from a cache its callers' documents may share is
judged at each call by the retrieve's own proof rule over everything the retrieve hands on: what that
caller stored in the cache AND what the child's own writes stored there before the retrieve. It is
refused (`PROCESS_IR_SEMANTIC_PROFILE_MISMATCH` at the call's `/process_ref`) only where the two
together prove one profile other than the target's — any proved profile, for a target of unknown
profile; a mixture of profiles, or one beside documents nothing proves, proves none and is admitted,
as the flattened twin's write is. A called process leaves the judgment to its own callers wherever
theirs may be in the cache too. Where the child goes on to USE what it restaged (a later retrieve
of the target feeding a typed consumer), and only a proved profile repairs that use, the callers
must have stored exactly that profile.

## 4. Alias normalization (private codec)

The public model has ONE canonical spelling per node. Legacy spellings are normalized only in
the `_process_ir_compat` codec (unexported; since #139A its FORWARD core is REUSED in production
by the flow_sequence legacy adapter, while its reverse codec + strict frozen-scope policy stay
test-only — its compatibility-only machinery, e.g. the `fallback_target` reconstruction of the
legacy-required-but-unemitted root target, carries an M12 removal gate in #147):

| Legacy | IR |
|---|---|
| `dataprocess` | `data_process` |
| `doccacheload` | `cache_put` |
| `doccacheretrieve` | `document_cache_retrieve` |
| `doccacheremove` | `cache_remove` |

The codec's equivalence contract is **canonical-IR equality** (`canonical(legacy→IR) ==
canonical(legacy→IR→legacy→IR)`) with defaults expanded — legacy spelling identity is
explicitly not a goal. The decision true-arm target is the hoisted legacy root target (its
emitted fallthrough); a root target made dead by a branch/exception/return_documents
terminal is not represented in IR (the codec re-synthesizes it from `fallback_target` on
the reverse path). Legacy endpoint `label`s ride through both directions.

## 5. Canonical serialization and goldens

`canonical_process_ir_json(ir)`: `model_dump(mode="json")` (defaults and `None`s included) then
`json.dumps(sort_keys=True, separators=(",", ":"), ensure_ascii=True)`; list order preserved.
`canonical_process_ir_schema_json()` serializes `ProcessIRV1.model_json_schema()` the same way.
Committed goldens: `tests/fixtures/process_ir/process_ir_v1.json` (three full-vocabulary
documents) and `process_ir_v1.schema.json`, pinned byte-equal twice per test run.

**Golden regeneration:** the schema golden is pinned to the current pydantic (2.12.x). A
pydantic upgrade that changes schema output forces a **reviewed** regeneration of
`process_ir_v1.schema.json` — never a silent refresh.

## 6. Diagnostics (ADR-001 §7)

`parse_process_ir_v1` raises `ProcessIRValidationError` carrying `ProcessIRDiagnostic` entries
sorted by `(path, code)`:

| Code | Meaning |
|---|---|
| `PROCESS_IR_SCHEMA_UNKNOWN_NODE` | unknown `kind`/discriminator tag |
| `PROCESS_IR_SCHEMA_UNKNOWN_FIELD` | extra field on a strict node |
| `PROCESS_IR_SCHEMA_INVALID_CARDINALITY` | list bound / ordering / terminal rule violated |
| `PROCESS_IR_SCHEMA_VERSION_UNSUPPORTED` | missing/unsupported `version` |
| `PROCESS_IR_SCHEMA_INVALID` | any other strict-schema mismatch |
| `PROCESS_IR_REFERENCE_INVALID_FORMAT` | malformed opaque reference |
| `PROCESS_IR_CAPABILITY_UNSUPPORTED` | gated/unsupported construct (keyed cache, `definedparameter`, secret carriage, process-call mixing, a `connector_call` sequence that also authors `source`/`target` or a non-`map_ref` linear step) |
| `PROCESS_IR_SCHEMA_BRANCH_CARDINALITY` | **#141** — a Branch outside the documented 2–25 bound |
| `PROCESS_IR_SEMANTIC_CONTROL_CONTINUATION_UNSUPPORTED` | **#141** — a node authored after a Branch/Decision |
| `PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY` | **#141** — a known kind in a body slot the matrix does not admit |
| `PROCESS_IR_SEMANTIC_NESTING_LIMIT` | **#141** — control nesting past the compiler depth bound |
| `PROCESS_IR_SEMANTIC_JOIN_UNSUPPORTED` | **#141** — two paths converge on one node |
| `PROCESS_IR_SEMANTIC_UNTERMINATED_PATH` | **#141** — a leg/outcome reaches no terminal |
| `PROCESS_IR_COMPILE_CONTROL_WIRING_INVALID` | **#141** — compiler-derived control wiring is wrong (a compiler defect) |
| `PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED` | **#197** — a Decision `track` operand names a dynamic process property (`process.NAME`); use the `process` operand |

All seven are **new distinct codes**, not aliases. #140 set that precedent one slice earlier by
registering `PROCESS_IR_SEMANTIC_CARDINALITY_MISMATCH` alongside the older
`PROCESS_IR_SCHEMA_INVALID_CARDINALITY` and `PROCESS_IR_COMPILE_CONNECTOR_BINDING_INVALID` alongside
`PROCESS_IR_COMPILE_EMISSION_PLAN_INVALID`; ADR-001 §7's "later introducers ADD codes" rule is what
permits it. Every pre-existing code keeps every raise site it already had.

Every diagnostic carries a stable code, an RFC 6901 JSON pointer into the **authored** payload,
and static remediation text. Raw Pydantic `input`/`ctx` values are never propagated; messages
never echo authored values. The code constants live in the shared `boomi_mcp.errors` registry
(ADR-001 §7: one registry per family; #140–#143 add codes, never rename these).

## 7. Security (ADR-001 §11)

- A pre-parse scan rejects secret-shaped keys (same substring semantics as the builders'
  `FORBIDDEN_SECRET_FIELDS`, pinned equal by test) with `PROCESS_IR_CAPABILITY_UNSUPPORTED`,
  naming the JSON path but **never the value**.
- Model `repr`/`str` suppress every authored value (only discriminators and the version render).
- Fixtures and goldens use sentinel refs/values only.

## 8. Capability states

Published as the immutable `PROCESS_IR_V1_CAPABILITIES` manifest (not an authored field):

| Capability | State | Owner |
|---|---|---|
| `generalized_connector_call` — the `connector_call` node | **supported** | #140 (shipped) |
| `mixed_connector_execution` — multiple connector calls, several families, in one linear path | **supported** | #140 (shipped) |
| `process_call_connector_mixing` — mixing `process_call` with connector execution **on one root-to-leaf path** | gated | still gated after #141/#175 (see §3b) |
| `terminal_process_call` — a `process_call` as the end of its path: empty return paths, no outgoing connection, no trailing `stop` | **supported** | #175 (shipped) |
| `process_call_return_path_binding` — binding a RETURNING child's return-document shapes so a call may hand control onward | gated | #176 — needs the child's compiled shapes (a cross-component late binding) |
| `connector_call_in_control_body` — a `connector_call` inside a Branch leg or Decision arm | **supported** | #141 (shipped) |
| `rich_branch_decision_bodies` — the §3b body matrix, nested Decision, bare false Stop | **supported** | #141 (shipped) |
| `decision_process_operand` — a Decision reading a dynamic process property through the `process` operand (§3b) | **supported** | #197 |
| `continuation_after_branch_or_decision` | gated | #141 — terminal fan-out only |
| `scoped_try_catch` — the §3c `try_catch` node, both verified scopes | **supported** | #142 (shipped) |
| `bounded_retry` — `retry.count` 0–5 | **supported** | #142 (shipped) |
| `typed_idempotency_evidence` — the §3c evidence union | **supported** | #142 (shipped) |
| `catch_notify` — a `notify` step on a Try/Catch recovery path | **supported** | #156 (shipped) |
| `recovery_process_call` — a terminal `process_call` on a recovery path, `wait`/`abort_on_error` both true | **supported** | #156 (shipped) |
| `serialized_connector_regions` — connector-scoped handlers in sequence, each non-final one ending its protected path in `continue` | **supported** | #156 (shipped) |
| `catch_error_type_lists` — catching named error types/codes | **unsupported (permanent)** | #142 — no wire representation exists (capture §G2) |
| `retry_backoff_authoring` — authoring the retry wait schedule | **unsupported (permanent)** | #142 — platform-owned, no wire field (capture §G1) |
| `queue_topology` — creating queues / Event Streams objects | **unsupported** | #142 — out of scope; zero live queue components (capture §G5) |
| `catch_failure_trigger_selection` — choosing document-errors vs all-errors | gated | #142 — semantics known, emitter fixed (capture §G2/§G3) |
| `verified_write_replay_safety` — a stock write action classified replay-safe | supported | #155 — classified by OBSERVATION: seven attested REST captures and one account-scoped operation contract record from a live double execution. To USE it, author the operation as reference-only reuse so its live identity can be read, and name a contract reference the packaged registry corroborates; a component being created or changed mints nothing, and a retried write with no evidence refuses as before |
| `dynamic_path` — binding a connector call's per-document request path to a dynamic document property | **supported** | #155 (shipped) — the family publishes which locations it binds; the writer composing the path is checked on every reaching path |
| `source_replay_policy` — explicitly accepting that a retried process-scope region replays its own document producer | **supported** | #155 (shipped) — an acknowledgement, never a relaxation: the write-safety rules are checked independently and unchanged |
| `listener_entry` — the §3d `listener` node: an operation-only inbound-HTTP entry the compiler fuses with the process Start | **supported** | #158 (shipped) |
| `passthrough_entry` — the `passthrough` node: a label-only Data Passthrough entry the compiler fuses with the process Start, deriving the six-attribute passthrough `<process>` options of a UI-built capture | **supported** | #184 |
| `listener_error_scope` | gated | #142 — a listener flow still refuses reliability composition (#158 ships the entry, not its error scope) |
| `nested_try_catch` | gated | #142 — composition rewrites the outer error selection (capture §G6) |
| `parallel_branch_execution` — Branch legs executing concurrently | **unsupported** | #146 — legs are ordered and sequential by construction; concurrency is different semantics, not more speed |
| `flow_control_parallel_chunks` — authoring a parallel-chunk flow-control setting | **unsupported** | #146 — the platform has the setting; this contract authors no field for it |
| `keyed_cache` — `doc_cache_index`/`cache_key_values`/keyed `load_all_documents` | gated | no live-captured wire shape (#119) |
| `definedparameter_property_source` — the `definedparameter` property source | gated | no verified wire shape |
| `joins` | gated | ADR-001 §8 |
| `loops` | gated | ADR-001 §8 |
| `caller_authored_cfg_edges` | unsupported (permanent) | ADR-001 §12 |
| `xml_or_layout_or_shape_ids` | unsupported (permanent) | ADR-001 §12 |
| `secret_values` | unsupported (permanent) | ADR-001 §12 |

**`unsupported` means "never", `gated` means "not yet".** #142 uses both deliberately: marking an
impossibility as gated promises follow-up research that cannot conclude, and marking a deliberate
omission as unsupported forecloses a decision that is still open.

`mixed_connector_execution` was **overloaded** before #140: ADR-001 §8 lists it as "multiple
connector calls per path" (which #140 ships), while this document's sequence rules used the same name
for `process_call` × connector mixing (which #140 does not). #140 split the two constructs into two
names rather than pick one meaning and silently redefine the flag.

## 9. Ownership boundaries (#137–#143)

- **#137** owns the compiler CFG + lowering contracts consuming these models (shipped dark —
  see [PROCESS_IR_COMPILER_V1](PROCESS_IR_COMPILER_V1.md); it adds the `PROCESS_IR_SEMANTIC_*`
  and `PROCESS_IR_COMPILE_*` families and rejected listener entry with #136's
  `PROCESS_IR_CAPABILITY_UNSUPPORTED` until #158 added the `listener` node — a Listen operation
  arriving as a `source` is still refused, since #189 under
  `PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED` at its `operation_ref`, because no Listen action
  has a capability row); **#138** the
  verified emitter registry; **#139** the production legacy adapters (including the legacy
  config-root leniency — inventory §2.7 — which #136 deliberately does NOT tighten); **#141/#142**
  the gated control-flow/error-handling capabilities; **#143** CFG-aware semantic validation.
- Strictness applies to the **new** IR surface only. No existing request contract is removed,
  reinterpreted, or tightened by #136; the #135 freeze suite runs unchanged.

## #138 M12.3 update — EmissionPlanV1 has a verified internal consumer

`EmissionPlanV1`'s consumer is the process-emitter registry (#138,
`compiler/process_ir/emitter_registry.py`, `emit_process`) — test-only at #138, and since #139A a
PRODUCTION consumer too (the wrapper + flow_sequence legacy adapters drive it via
`legacy_adapters/emission.py`). It reuses the byte-proven shape
serializers extracted into `process_emitters/` and emits XML byte-identical to the legacy builder for
all 17 pre-#142 emitter kinds (`catcherrors`, key 18, is covered by #142's own anchors — see §3c).
There is still **no MCP/runtime adapter** — the registry is imported directly,
never exported, and invoked by no tool or production builder; #139 owns the production cutover. See
`specs/PROCESS_EMITTER_REGISTRY_V1.md`.
