"""ConnectorCall reference resolution and flow semantics (issue #140, M12.5).

Two passes over the lowered CFG, both running BEFORE any emission plan exists —
so a rejected payload never reaches an emitter, let alone a component mutation:

1. :func:`resolve_connector_call_bindings` — turn each ``connector_call`` node
   into a fully-resolved :class:`ConnectorCallBindingV1` (operation symbol,
   derived connection symbol, canonical family/action, capability row, profile
   refs). Reference/capability failures land here.
2. :func:`validate_connector_call_semantics` — check the *flow*: document
   cardinality across the ordered calls, and profile continuity around every
   ``map_ref``.

Why the binding table is not threaded into the emission plan: the emitter input
for a connector call is derived from the CFG node plus the symbol index by
``lowering._emitter_input_for``, and ``invariants.check_emission_plan_invariants``
RE-DERIVES every emitter input through that same function and compares exactly.
That recomputation is what makes the plan check total. Carrying a second,
separately-built copy of the same facts into the plan would give the checker
something to compare against itself instead of against the symbol table, which is
strictly weaker. So the bindings live here, in the validation phase, and nothing
downstream depends on them.

Security (ADR-001 §11): every message is a static string selected by code. No
ref, component id, family, action, or profile value is ever interpolated — an
error names the authored JSON path and nothing else.
"""

from __future__ import annotations

from contextlib import contextmanager
from contextvars import ContextVar
from typing import Any, List, Mapping, Optional, Tuple

from pydantic import Field

from ...errors import (
    PROCESS_IR_COMPILE_INTERNAL,
    PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_DYNAMIC_PATH_UNSUPPORTED,
    PROCESS_IR_SEMANTIC_DYNAMIC_PATH_REQUIRED,
    PROCESS_IR_REFERENCE_CONNECTION_MISMATCH,
    PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND,
    PROCESS_IR_REFERENCE_LISTENER_OPERATION_INVALID,
    PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND,
    PROCESS_IR_SEMANTIC_CARDINALITY_MISMATCH,
    PROCESS_IR_SEMANTIC_LISTENER_INBOUND_CONTRACT_UNSATISFIED,
    PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
)
from .connector_capabilities import (
    CONNECTOR_CALL_CAPABILITIES_V1,
    ConnectorCapabilityV1,
    canonicalize_connector_metadata,
    endpoint_roles_for,
    lookup_capability,
    lookup_connector_family_capability,
)
from ...models.process_ir_document_semantics import (
    TRIGGERED_REPLACEMENT_SEMANTIC_KINDS,
    ZERO_EMISSION_SEMANTIC_KINDS,
)
from .contracts import ComponentSymbolV1, SemanticCfgV1, SymbolTableV1, _CompilerModel
from .diagnostics import ProcessIRCompileError, raise_compile_error
from .error_handling import validate_error_handling

CONNECTOR_ACTION_COMPONENT_TYPE = "connector-action"
CONNECTOR_SETTINGS_COMPONENT_TYPE = "connector-settings"

#: The component type the legacy flow-sequence adapter gives EVERY symbol of the
#: alias table it lowers with (``legacy_adapters/flow_sequence.py``): its aliases
#: carry real operation metadata but no component kind.
LEGACY_ADAPTER_SENTINEL_COMPONENT_TYPE = "sentinel"

#: Set ONLY while that adapter lowers its alias table (:func:`legacy_alias_lowering`).
#: The exemption from the endpoint connection-kind check is scoped to that call, not
#: to the type value: a public request can name any component type, so a value-keyed
#: exemption let a request type its "connection" ``sentinel`` and pass the check.
_LEGACY_ALIAS_LOWERING: ContextVar[bool] = ContextVar("_LEGACY_ALIAS_LOWERING", default=False)


@contextmanager
def legacy_alias_lowering():
    """Lower the legacy adapter's sentinel alias table (its only caller)."""
    token = _LEGACY_ALIAS_LOWERING.set(True)
    try:
        yield
    finally:
        _LEGACY_ALIAS_LOWERING.reset(token)
MAP_COMPONENT_TYPE = "transform.map"

#: Boomi's profile component types. A profile REFERENCE must resolve to one of
#: these or it is not a profile identity at all — without this, two refs both
#: pointing at (say) a connection component would compare equal and the map
#: continuity check would "pass" having verified nothing.
#:
#: A closed set rather than a ``profile.`` prefix test: fail-closed is the rule
#: everywhere else in this module, and a new profile kind should be a deliberate
#: addition. All five documented kinds are listed, not just the three the emitter
#: registry validates for Data Process steps — a map may legitimately read an EDI
#: or flat-file profile, and narrowing here would falsely reject a valid flow.
PROFILE_COMPONENT_TYPES = frozenset(
    {"profile.db", "profile.edi", "profile.flatfile", "profile.json", "profile.xml"}
)


class ConnectorCallBindingV1(_CompilerModel):
    """One fully-resolved connector call. Compiler-internal; never serialized out."""

    node_id: str = Field(..., min_length=1)
    source_path: str = Field(..., min_length=1)
    ordinal: int = Field(..., ge=1)
    role: str = Field(..., min_length=1)
    operation_ref: str = Field(..., min_length=1)
    connection_ref: str = Field(..., min_length=1)
    family: str = Field(..., min_length=1)
    action: str = Field(..., min_length=1)
    capability: ConnectorCapabilityV1
    input_profile_ref: Optional[str] = None
    output_profile_ref: Optional[str] = None


def _symbol(index: Mapping[str, Any], ref: Optional[str]) -> Optional[ComponentSymbolV1]:
    if not ref:
        return None
    return index.get(ref)


# ---------------------------------------------------------------------------
# #158: the listener entry
# ---------------------------------------------------------------------------

#: The action a Web Services Server operation must resolve to for it to be a
#: listener's operation, case-folded for comparison only.
LISTENER_ACTION = "Listen"


def is_listener_operation_symbol(symbol: Optional[ComponentSymbolV1]) -> bool:
    """Does this resolved symbol name an operation a ``listener`` may bind to?

    A connector-action whose family is a Web Services Server spelling the
    builder ACCEPTS, whose action is Listen, and which carries no connection.
    The accepted spellings come from ``connector_builder`` — the resolver the
    WSS builder itself routes on — rather than from ``LISTENER_CONNECTOR_TYPES``,
    which is a broader REFUSAL set: ``wssserver`` and ``listener`` are refused
    as an ordinary connector and accepted nowhere. A connection on the symbol is
    refused rather than ignored — a listener has none, and one arriving through
    the symbol table is an invented binding.
    """
    from ...categories.components.builders.connector_builder import (
        _resolve_wss_connector_type,
    )

    if symbol is None or _canonical_type(symbol) != CONNECTOR_ACTION_COMPONENT_TYPE:
        return False
    if _resolve_wss_connector_type(symbol.connector_type) is None:
        return False
    if str(symbol.action_type or "").strip().casefold() != LISTENER_ACTION.casefold():
        return False
    return symbol.connection_ref is None


def profile_bound_input_types() -> frozenset:
    """The listener input types that carry a profile-bindable document.

    Read from the WSS operation builder, which validates ``input_type`` against
    the same set when it binds a request profile — one authority for "this input
    type can be bound to a profile", not a copy kept beside it.
    """
    from ...categories.components.builders.connector_builder import (
        _WSS_JSON_XML_TYPES,
    )

    return frozenset(_WSS_JSON_XML_TYPES)


def _inbound_profile_bound(index: Mapping[str, Any], ref: Optional[str]) -> bool:
    """Is the listener's request profile bound to something that can be a profile?

    Absent or blank is unbound. A ``$ref:`` naming a symbol must name a PROFILE
    component — a map or a connection is not a weaker binding, it is none. A
    literal component id outside the table cannot be classified offline and is
    accepted, exactly as the listener builder's own contract accepts it.
    """
    if not isinstance(ref, str) or not ref.strip():
        return False
    symbol = index.get(ref)
    if symbol is not None:
        return _profile_kind(symbol) in PROFILE_COMPONENT_TYPES
    return not ref.startswith("$ref:")


def listener_operation_symbol(
    symbols: SymbolTableV1, operation_ref: str
) -> Optional[ComponentSymbolV1]:
    """The symbol a listener's operation ref names — the listener entry's ONE lookup.

    Through the table's own index, keyed on the reference it was asked about, so
    the answer cannot depend on how many other symbols the table holds or where
    they sit. Pinned structurally to exactly this expression by
    ``test_the_family_lookup_cannot_depend_on_table_size``.
    """
    return symbols.build_index().get(operation_ref)


def validate_listener_entry(cfg: SemanticCfgV1, symbols: SymbolTableV1) -> None:
    """Resolve the listener entry's operation and its requested inbound contract.

    Operation-only, the inverse of a ``connector_call``: the listener names an
    operation and NO connection, so there is no connection to resolve and a
    connection-carrying symbol is refused. Nothing here mints endpoint, path or
    replay facts for the listener; the outbound checks for the calls downstream
    of it run unchanged in the passes after this one.
    """
    index = symbols.build_index()
    for node in cfg.nodes:
        semantic = node.semantic
        if semantic.semantic_kind != "listener":
            continue
        path = node.source_path
        operation_path = "{0}/operation_ref".format(path)
        operation = (
            listener_operation_symbol(symbols, semantic.operation_ref)
            if semantic.operation_ref
            else None
        )
        if operation is None or _canonical_type(operation) != CONNECTOR_ACTION_COMPONENT_TYPE:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )
        if not is_listener_operation_symbol(operation):
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_LISTENER_OPERATION_INVALID,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )
        if semantic.inbound_validation == "profile_bound":
            input_type = str(operation.input_document_type or "").strip().casefold()
            if input_type not in profile_bound_input_types() or not _inbound_profile_bound(
                index, operation.input_profile_ref
            ):
                raise raise_compile_error(
                    PROCESS_IR_SEMANTIC_LISTENER_INBOUND_CONTRACT_UNSATISFIED,
                    "reference_resolution",
                    "{0}/inbound_validation".format(path),
                    internal_node_id=node.node_id,
                )


def _canonical_type(symbol: ComponentSymbolV1) -> str:
    """The symbol's kind under the EMITTER's rule: exact (ARC-189-r3-3).

    The emitter resolves a requirement by ``component_type in req.component_types``
    — an exact match — so a case-folded comparison here admitted
    ``Connector-Action`` and the refusal moved to emission as SYMBOL_UNRESOLVED.
    Surrounding whitespace is already refused by ``ComponentSymbolV1``.
    """
    return str(symbol.component_type or "")


def _profile_kind(symbol: ComponentSymbolV1) -> str:
    """A PROFILE symbol's kind where the emitter never resolves it (L3C-189-r14-1).

    The exact rule above is the emitter's, so it applies only where the emitter
    resolves the symbol: connector-settings, connector-action, transform.map. The
    listener's request profile and a map's continuity profiles are read here and
    nowhere in emission (no ``SymbolRequirement`` names them), so they keep the
    case-folded comparison they always had; exact matching there refused a
    ``Profile.JSON`` request profile that compiles and emits.
    """
    return str(symbol.component_type or "").strip().casefold()


def resolve_connector_call_bindings(
    cfg: SemanticCfgV1, symbols: SymbolTableV1
) -> Tuple[ConnectorCallBindingV1, ...]:
    """Resolve every ``connector_call`` node, in CFG order.

    The index is built ONCE: a per-reference scan would make this
    O(nodes x symbols), and ``SequenceNodeV1.steps`` has no upper bound.
    """
    index = symbols.build_index()
    bindings: List[ConnectorCallBindingV1] = []

    for ordinal, node in enumerate(cfg.nodes, start=1):
        semantic = node.semantic
        if semantic.semantic_kind != "connector_call":
            continue
        path = node.source_path
        operation_path = "{0}/operation_ref".format(path)

        operation = _symbol(index, semantic.operation_ref)
        if operation is None or _canonical_type(operation) != CONNECTOR_ACTION_COMPONENT_TYPE:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )

        # ORDER MATTERS. The capability gate is settled first, from the operation
        # alone, because it is the coarser question: if the family/action is not
        # supported at all, complaining about the connection sends the reader to
        # fix something that was never the problem. Connection resolution then
        # refines a call whose family/action IS supported.
        if not operation.connector_type or not operation.action_type:
            # Without a family/action there is nothing to look a capability up
            # by. Reported as unsupported rather than as a compiler defect: the
            # symbol table is caller-supplied context, so this is a defect in
            # what was supplied, not in the compiler.
            raise raise_compile_error(
                PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )

        family, action = canonicalize_connector_metadata(
            operation.connector_type, operation.action_type
        )
        if not family or not action:
            raise raise_compile_error(
                PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )

        capability = lookup_capability(family, action)
        if capability is None:
            # Point at the field the caller can actually act on. Blaming
            # ``/action`` merely because one was authored is misleading when the
            # FAMILY is the unsupported half — the action may be perfectly valid
            # and the caller would "fix" a correct field. Only claim the action
            # when the same family supports some OTHER action; otherwise the
            # operation reference (i.e. the whole connector) is the problem.
            family_has_any_action = any(
                key_family == family for key_family, _ in CONNECTOR_CALL_CAPABILITIES_V1
            )
            blame_action = semantic.action_intent is not None and family_has_any_action
            raise raise_compile_error(
                PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
                "reference_resolution",
                "{0}/action".format(path) if blame_action else operation_path,
                internal_node_id=node.node_id,
            )

        # The authored action is an ASSERTION, never an override: it is compared
        # against the authoritative action and can only ever reject.
        if semantic.action_intent is not None:
            asserted = semantic.action_intent.strip().casefold()
            if asserted != action.casefold():
                raise raise_compile_error(
                    PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
                    "reference_resolution",
                    "{0}/action".format(path),
                    internal_node_id=node.node_id,
                )

        # The operation->connection edge is a fact of the COMPONENT PLAN, carried
        # on the operation symbol: no connector-action component declares its own
        # connection (see the #140 capture ledger), so there is nothing to infer
        # from and a missing binding is a hard error rather than a guess.
        connection = _symbol(index, operation.connection_ref)
        if connection is None:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )

        if _canonical_type(connection) != CONNECTOR_SETTINGS_COMPONENT_TYPE:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_CONNECTION_MISMATCH,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )
        # The connection MUST declare its family, and it must agree canonically
        # with the operation's. Treating an omitted family as "nothing to check"
        # would be fail-OPEN: the emitted shape carries the OPERATION's family
        # next to this connection's id, so a mis-wired plan would serialise
        # `connectorType="<rest>"` pointing at a database connection and nothing
        # would have objected. The emitter does not need the connection's family,
        # but this verification does, and #140's contract is that the binding is
        # *verified* — not merely resolved.
        #
        # This tightens nothing that exists: #139's adapters put connector
        # metadata only on the OPERATION requirement, and their symbols carry no
        # `connection_ref`, so no pre-#140 symbol reaches this path at all.
        if not connection.connector_type:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_CONNECTION_MISMATCH,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )
        connection_family, _ = canonicalize_connector_metadata(
            connection.connector_type, ""
        )
        if connection_family != family:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_CONNECTION_MISMATCH,
                "reference_resolution",
                operation_path,
                internal_node_id=node.node_id,
            )

        bindings.append(
            ConnectorCallBindingV1(
                node_id=node.node_id,
                source_path=path,
                ordinal=ordinal,
                role=semantic.role,
                operation_ref=semantic.operation_ref,
                connection_ref=operation.connection_ref,
                family=family,
                action=action,
                capability=capability,
                input_profile_ref=operation.input_profile_ref,
                output_profile_ref=operation.output_profile_ref,
            )
        )

    return tuple(bindings)


def _profile_identity(
    index: Mapping[str, Any], ref: Optional[str]
) -> Optional[Tuple[str, str]]:
    """``(component id, normalized profile type)`` for a profile reference.

    Compares by COMPONENT IDENTITY (``contracts.component_identity``), not by ref
    token: two different refs may legitimately name one component (that is exactly
    what #139B's occurrence-scoped aliases do, and what two plan keys binding one
    existing component do, #184), and rejecting that would be wrong.

    ``None`` for anything that is not a real profile component. Returning an
    identity for an arbitrary component type would make the continuity check
    self-fulfilling: two refs both pointing at the same *connection* (or map, or
    process) would compare equal and the map would "match" while neither side is
    a profile at all.
    """
    symbol = _symbol(index, ref)
    if symbol is None:
        return None
    component_type = _profile_kind(symbol)
    if component_type not in PROFILE_COMPONENT_TYPES:
        return None
    from .contracts import component_identity

    return (component_identity(symbol), component_type)


def validate_connector_call_semantics(
    cfg: SemanticCfgV1,
    bindings: Tuple[ConnectorCallBindingV1, ...],
    symbols: SymbolTableV1,
) -> None:
    """Check document cardinality across the calls and profiles around each map.

    Walks EVERY document, including one with no connector-call binding (#184 A4).
    Before #184 a binding-free document returned here, which left a map or a cache
    write on an absent stream — a call-free Branch leg, a Decision arm under a
    control-only root — unchecked, while the same consumer after a producing call
    was checked. The per-binding profile loop below has nothing to do for such a
    document, and the walk's legacy map rules key on whether a connector call ran
    on the path, so a pure legacy source/target flow keeps its unchecked maps.
    """
    index = symbols.build_index()
    binding_by_node = {binding.node_id: binding for binding in bindings}

    # Every DECLARED profile reference must resolve to a real profile component,
    # on every call — not only on the two calls that happen to sit beside a map.
    # This is distinct from profile EQUALITY, which stays MapRef-only because the
    # platform documents connector profiles as non-validating: a ref that names a
    # connection or a map is not a weaker match, it is not a profile at all, and
    # accepting it would let the compiler claim it "verified profiles" (an
    # acceptance criterion) having verified nothing.
    #
    # An ABSENT ref is deliberately NOT an error here: official documentation
    # describes connector profiles as optional ("Request Profile … when
    # provided"), and per-family/action required-vs-optional evidence does not
    # exist in this checkout. Where a profile IS required — the two sides of a
    # map boundary — absence is already a mismatch in the map pass below.
    for binding in bindings:
        for ref in (binding.input_profile_ref, binding.output_profile_ref):
            if ref is None:
                continue
            if _profile_identity(index, ref) is None:
                raise raise_compile_error(
                    PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
                    "semantic_lowering",
                    "{0}/operation_ref".format(binding.source_path),
                    internal_node_id=binding.node_id,
                )

    _walk_paths(cfg, index, binding_by_node)


# ---------------------------------------------------------------------------
# Per-path dataflow (#141 M12.6)
# ---------------------------------------------------------------------------

#: The only kind that may follow a call which produces no documents: a plain
#: ``stop``, the inert termination convention of the legacy ``[target, stop]``
#: shape. It is not evidence that the Stop executes. #184 amendment 3 removed the
#: cache reads from this set: a read runs only when a document ARRIVES
#: (the document-emission authority), so after a Send it would never run.
#: `cap184-send-then-read` stays OPEN, and the refusal is conservative.
_MAY_FOLLOW_NON_PRODUCER = frozenset({"stop"})

#: Kinds that do NOT break a map's pairing with its upstream call. A connector
#: call sets the pairing; Branch/Decision merely route the documents onward
#: without altering them, so they carry it through into each body.
#: #142 adds ``try_catch`` for the same reason: it routes documents down one of
#: two paths without altering them, so a `call -> try_catch -> [map, call]` shape
#: stays profile-checkable. The CATCH edge is handled separately below — it does
#: not inherit the protected path's state.
_MAP_PAIRING_TRANSPARENT = frozenset(
    {"connector_call", "branch", "decision", "try_catch"}
)

#: Kinds a PENDING map may cross before the call that answers it.
#:
#: Deliberately narrower than `_MAP_PAIRING_TRANSPARENT`. That set answers "does
#: this node still leave the upstream call feeding the map"; this one answers
#: "may the map's consumer still be further down the path". Only `try_catch`
#: qualifies (#156): a chain's map is answered by the call inside the next
#: handler's protected body. `branch`/`decision` are NOT here — `[call, map,
#: branch]` has been refused since #141 and no evidence widens it, and a map
#: whose consumer sat in one leg but not another would have no single answer.
_MAP_CONSUMER_TRANSPARENT = frozenset({"connector_call", "try_catch"})


class _PathState:
    """Document state carried down ONE root-to-leaf path.

    Copied — never shared — across a control edge. That copy IS the sibling
    isolation: before #141 the checker walked a single flattened list of every
    call and map in CFG order, which is only correct while the flow is linear.
    With calls inside Branch legs that list interleaves independent paths, so leg
    2's first call would be judged against leg 1's last one.
    """

    __slots__ = (
        "producer", "producer_binding", "blocked_by", "pending_map", "map_upstream", "saw_call",
        "error_context", "exhausted",
    )

    def __init__(
        self,
        producer=None,
        producer_binding=None,
        blocked_by=None,
        pending_map=None,
        map_upstream=None,
        saw_call=False,
        error_context=False,
        exhausted=False,
    ):
        #: truthy when SOMETHING upstream on this path yields usable payload — a
        #: producing connector_call, a legacy source endpoint, an entry that
        #: supplies documents, or a TRIGGERED cache read.
        #: Used only for the usable-payload checks, which do not care which.
        self.producer = producer
        #: the upstream producer WHEN it is a connector-call binding. Kept apart
        #: from ``producer`` because only a binding carries profile refs: a legacy
        #: source endpoint produces documents but has no ``output_profile_ref``,
        #: and treating it as a map's upstream would crash the profile compare.
        self.producer_binding = producer_binding
        #: a non-producing call seen on this path, which nothing may follow
        self.blocked_by = blocked_by
        #: a map awaiting its downstream call, so its profiles can be compared
        self.pending_map = pending_map
        #: the call binding immediately upstream of ``pending_map``
        self.map_upstream = map_upstream
        #: whether ANY connector call has run on this path. Distinguishes a
        #: connector flow (where an unbracketed map is a real continuity hole)
        #: from a pure legacy source/target flow (where a map never had a
        #: call-to-call profile pair to check and never did before #141).
        self.saw_call = saw_call
        #: #184 D11: whether this path has passed a ``try_catch``. The map
        #: bracketing rule below is kept verbatim for protected and recovery bodies
        #: only. Everywhere else a map's profiles are proved by the stream-profile
        #: fact the lineage controller carries down the path, which checks each
        #: map against what actually reaches it rather than demanding that a
        #: connector call sit on both sides.
        self.error_context = error_context
        #: #184 amendment 3: a step that hands on zero documents (Add to Cache, an
        #: all-document Remove from Cache) ran on this path, so NO document arrives
        #: at anything after it — not even a trigger. Distinct from ``producer is
        #: None``: a scheduled start supplies no usable payload, but its single
        #: empty document still triggers a cache read.
        self.exhausted = exhausted

    def copy(self) -> "_PathState":
        return _PathState(
            self.producer,
            self.producer_binding,
            self.blocked_by,
            self.pending_map,
            self.map_upstream,
            self.saw_call,
            self.error_context,
            self.exhausted,
        )


def _cardinality_failure(path: str, node_id: str):
    raise raise_compile_error(
        PROCESS_IR_SEMANTIC_CARDINALITY_MISMATCH,
        "semantic_lowering",
        path,
        internal_node_id=node_id,
    )


def _profile_failure(path: str, node_id: str):
    raise raise_compile_error(
        PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
        "semantic_lowering",
        path,
        internal_node_id=node_id,
    )


def _check_map_pair(index, map_node, before, after) -> None:
    """Profile continuity across one map, between two connector calls."""
    map_path = "{0}/map_ref".format(map_node.source_path)
    map_symbol = _symbol(index, getattr(map_node.semantic, "map_ref", None))
    if map_symbol is None or _canonical_type(map_symbol) != MAP_COMPONENT_TYPE:
        _profile_failure(map_path, map_node.node_id)

    upstream = _profile_identity(index, before.output_profile_ref)
    map_source = _profile_identity(index, map_symbol.input_profile_ref)
    map_target = _profile_identity(index, map_symbol.output_profile_ref)
    downstream = _profile_identity(index, after.input_profile_ref)

    # A map's source/destination profiles are hard component requirements
    # (unlike connector request/response profiles, which the platform documents
    # as non-validating), so an ABSENT profile on either side is a mismatch too —
    # there is nothing to satisfy the requirement with.
    if map_source is None or map_target is None or upstream is None or downstream is None:
        _profile_failure(map_path, map_node.node_id)
    if map_source != upstream or map_target != downstream:
        _profile_failure(map_path, map_node.node_id)


def _walk_paths(cfg: SemanticCfgV1, index, binding_by_node) -> None:
    """Depth-first walk of the CFG, carrying independent state down each path.

    The CFG is a tree here (``check_cfg_invariants`` has already rejected joins
    and cycles), so a plain DFS visits every root-to-leaf path exactly once and
    cannot loop.
    """
    by_id = {node.node_id: node for node in cfg.nodes}
    outgoing: dict = {}
    for edge in cfg.edges:
        outgoing.setdefault(edge.source_node_id, []).append(edge)

    stack = [(cfg.entry_node_id, _PathState())]
    while stack:
        node_id, state = stack.pop()
        node = by_id[node_id]
        kind = node.semantic.semantic_kind

        # --- the Send gate, applied to EVERY downstream node ------------------
        # A non-producing call returns no documents to the process, so nothing
        # downstream on this path can run. Before #141 only a call or a map could
        # follow one (the root connector_call sequence admits nothing else), so
        # checking those two kinds was complete. Rich bodies broke that: a leg may
        # now put a message, a routed target, a nested control or a cache write
        # after a Send, none of which could ever execute.
        #
        # Only a plain ``stop`` may follow — the legacy [target, stop] shape. A
        # cache read is refused here too: it needs an arriving document, so it
        # cannot restart the stream (#184 amendment 3).
        if state.blocked_by is not None and kind not in _MAY_FOLLOW_NON_PRODUCER:
            # Blame the SEND — the node whose position is wrong, since it must be
            # last on its path — EXCEPT for a Return Documents terminal, where
            # #140 shipped the pointer on the terminal itself. That asymmetry is
            # #140's, and #141 has no reason to move a pointer callers already
            # key on; the generalization changes which nodes are caught, never
            # where an already-caught one is reported.
            if node.exit_role == "return_documents":
                _cardinality_failure(node.source_path, node.node_id)
            _cardinality_failure(
                "{0}/operation_ref".format(state.blocked_by.source_path),
                state.blocked_by.node_id,
            )

        # --- a pending map must be answered by the very next call -------------
        # #140 enforces "a map_ref is immediately followed by a connector_call" in
        # the MODEL, but only for a root connector_call sequence. Inside a control
        # body a map is an ordinary linear step, so the model cannot state it and
        # this walk must: without it `[call, mapA, mapB, call]` silently overwrote
        # mapA and validated only mapB, and a map followed by a terminal was
        # dropped unchecked. Either way the compiler would have claimed to verify
        # profiles it never compared.
        # #156: a `try_catch` is pure control flow for this rule, exactly as it
        # already is for `_MAP_PAIRING_TRANSPARENT` above. In a serialized region
        # chain the map sits BETWEEN two handlers, so the call that answers it is
        # the one inside the next handler's protected body — one node further
        # down the try edge, not the handler itself. Refusing here made the
        # advertised `handler(continue) -> map_ref -> handler(stop)` shape
        # uncompilable through the public pipeline even with matching profiles
        # (measured: PROCESS_IR_SEMANTIC_PROFILE_MISMATCH), which is the very
        # shape `golden-000005` encodes.
        #
        # The obligation is CARRIED, not dropped: it still has to be answered by
        # a connector call, and any other kind on the way still fails here. A
        # handler with no call in its protected body cannot occur — the
        # connector-scope rule requires exactly one.
        if state.pending_map is not None and kind not in _MAP_CONSUMER_TRANSPARENT:
            _profile_failure(
                "{0}/map_ref".format(state.pending_map.source_path),
                state.pending_map.node_id,
            )

        # --- #184 A4: a map or a cache write needs usable payload ---------------
        # Only a `documents_required` call was gated on "something upstream on this
        # path produced documents". A map or a cache write with no usable payload —
        # a call-free Branch leg or Decision arm under a control-only root —
        # compiled and emitted, although the empty start document carries nothing
        # to transform or stage. This is the compiler's USABLE-PAYLOAD requirement,
        # not a claim that a scheduled start emits zero documents: its single empty
        # document still triggers what follows. `producer` is fed by a producing
        # call, a legacy source, the listener and passthrough entries, a caught
        # document, and a TRIGGERED cache read (the document-emission authority).
        # A `message` or `data_process` gains no from-zero producer admission.
        # Placed after the Send gate and the pending-map rule so a defect those
        # already own keeps its diagnosis.
        if kind == "map" and state.producer is None:
            _cardinality_failure("{0}/map_ref".format(node.source_path), node.node_id)
        if kind == "cache_put" and state.producer is None:
            _cardinality_failure("{0}/cache_ref".format(node.source_path), node.node_id)

        if kind == "connector_call":
            binding = binding_by_node[node_id]
            capability = binding.capability
            call_path = "{0}/operation_ref".format(binding.source_path)

            # The Send gate already fired above for this node if it was blocked,
            # and it fires BEFORE this rule deliberately: a non-producing
            # predecessor also leaves ``producer`` empty, so checking the other
            # order would blame this follower for a defect that belongs to the
            # Send. Root cause before symptom.
            #
            # Nothing on THIS path produced documents, so the call would receive
            # none and never execute.
            if capability.accepts_input == "documents_required" and state.producer is None:
                _cardinality_failure(call_path, binding.node_id)

            if state.pending_map is not None:
                _check_map_pair(index, state.pending_map, state.map_upstream, binding)
                state.pending_map = None
                state.map_upstream = None

            state.saw_call = True
            state.producer = binding if capability.produces_output else None
            state.producer_binding = binding if capability.produces_output else None
            state.blocked_by = None if capability.produces_output else binding

        elif kind == "map" and state.error_context:
            # #184 D11: only inside a protected or recovery body. Everywhere else
            # the lineage controller proves a map against the profile of the
            # stream that reaches it — a call's output, an earlier map's target, a
            # cache's single reaching content profile — so neither half of the
            # adjacency demanded below is needed there, and the demand refused
            # correctly profiled chains such as two maps in a row or a map that
            # stages into a cache.
            #
            # ``producer_binding`` is cleared below by every non-call node, so
            # reaching here with one set means the map's IMMEDIATE predecessor was
            # a producing call. That immediacy is the contract: without it
            # `call -> message -> map -> call` would be treated as bracketed and
            # the map's source profile compared against a call that no longer
            # feeds it.
            # Only a map BETWEEN two connector CALLS can have its profiles
            # verified: the equality contract compares the upstream call's
            # response profile with the map's source, and the map's target with
            # the downstream call's request profile. A map whose upstream is a
            # legacy source endpoint (or a cache read) carries no such pair — it
            # is left unchecked exactly as it was before #141, because claiming
            # to have "verified profiles" there would be a claim about something
            # that was never compared.
            if state.producer_binding is not None:
                state.pending_map = node
                state.map_upstream = state.producer_binding
            elif state.saw_call:
                # A connector call ran upstream but is no longer this map's
                # immediate predecessor, so nothing can be compared against its
                # source profile — the exact continuity hole map bracketing
                # exists to close, and #140 states it in the model for root
                # sequences. A map in a PURE legacy flow (no call anywhere on the
                # path) stays unchecked, as it was before #141.
                _profile_failure(
                    "{0}/map_ref".format(node.source_path), node.node_id
                )

        elif kind == "connector":
            # A legacy source endpoint genuinely produces documents, so a
            # ``documents_required`` call inside a control body downstream of one
            # is legitimate. Reachable only through #141's new shapes (a root
            # ``[source, branch]`` whose leg holds a call), because a pure legacy
            # flow yields no bindings and returns before this walk.
            if node.semantic.role == "source":
                state.producer = node
                state.producer_binding = None
                state.blocked_by = None

        elif kind in TRIGGERED_REPLACEMENT_SEMANTIC_KINDS:
            # A read replaces the payload ONLY when a document triggers it. On a
            # path a cache write or removal exhausted, nothing arrives and the read
            # never runs; the model refuses that authored successor, so this is the
            # walk agreeing with it rather than inventing a stream.
            if not state.exhausted:
                state.producer = node
                state.producer_binding = None
        elif kind == "listener":
            # #158. The inbound request IS the flow's documents, so a
            # documents-required call downstream of a listener has input. Like a
            # legacy source endpoint it carries no response profile a map could
            # be compared against, so it is a producer but never a binding.
            state.producer = node
            state.producer_binding = None
            state.blocked_by = None
        elif kind == "passthrough":
            # #184 amendment 1. A Data Passthrough root receives its CALLER's
            # documents as one group, so a consumer after the entry has documents
            # to act on. Like the listener it states no profile a map could be
            # compared against here: what the child requires of those documents is
            # recorded by the lineage controller and discharged at each call site.
            state.producer = node
            state.producer_binding = None
            state.blocked_by = None
        elif kind in ZERO_EMISSION_SEMANTIC_KINDS:
            # Add to Cache and an all-document Remove from Cache hand on NO
            # documents, so the path ends here; the model refuses any authored
            # successor at the cache node's `/cache_ref`.
            state.producer = None
            state.producer_binding = None
            state.exhausted = True

        if node.exit_role == "return_documents" and state.blocked_by is not None:
            # ``stop`` merely ends the path, but Return Documents RETURNS the
            # current stream — after a call that produces none it can only ever
            # return nothing.
            _cardinality_failure(node.source_path, node.node_id)

        if kind not in _MAP_PAIRING_TRANSPARENT:
            # A map's upstream must be the call that actually still feeds it.
            # Any node that touches the stream (a Message REPLACES the document,
            # a Data Process rewrites it, a cache write consumes it) breaks the
            # pairing, so `call -> message -> map -> call` is NOT bracketed.
            # Branch/Decision are pure control flow — they route documents
            # without altering them — so they stay transparent; otherwise the
            # ordinary `call -> branch -> [map, call]` shape could never be
            # profile-checked at all. ``producer`` ("do documents exist on this
            # path") is a different question and deliberately survives more.
            state.producer_binding = None

        if kind == "try_catch":
            # #184 D11: both the protected and the recovery body keep the map
            # bracketing rule, and so does whatever a continuing handler chains to.
            state.error_context = True

        successors = outgoing.get(node_id, ())
        for position, edge in enumerate(successors):
            # The LAST successor may reuse this state; every earlier one gets its
            # own copy. Sharing it would let leg 1's producer/blocked flags leak
            # into leg 2.
            child = state if position == len(successors) - 1 else state.copy()
            if edge.kind == "catch":
                # #142. A recovery path forks from the state at SCOPE ENTRY —
                # which is ALREADY what this child holds, and that is the whole
                # reason nothing here clears the producer binding.
                #
                # The DFS pushes both children from the state at the ``try_catch``
                # node itself; the protected path's own mutations happen while
                # walking the TRY subtree, a separate branch of the search that
                # this child never passes through. So a Set Properties inside the
                # try body cannot leak here structurally, without being erased.
                #
                # Erasing it anyway would be actively wrong. For a CONNECTOR
                # scope the upstream call's binding IS the scope-entry binding:
                # the document handed to the recovery path is the one that
                # entered the protected path, i.e. that call's output. Clearing
                # it rejected a legitimate `upstream call -> catch map ->
                # downstream call` flow whose profiles lined up exactly. Left
                # alone, the graph answers correctly on its own: a connector
                # scope keeps its upstream binding, and a PROCESS scope has no
                # upstream producer, so a catch map there still fails closed with
                # nothing to compare against — exactly the split the design asks
                # for, with no scope check needed here.
                #
                # Only one fact must be ADDED: a caught document exists on this
                # path even when nothing upstream produced one, because the
                # platform hands the failed document to the recovery path (live
                # evidence: a retried process routed one error document to its
                # catch leg — the issue-91 capstone recipe evidence in the local record archive).
                # ``saw_call`` additionally keeps an UNBRACKETED catch map failing
                # closed through the existing "a call ran upstream but is not this
                # map's immediate predecessor" rule, rather than being silently
                # skipped the way a pure-legacy map is.
                child = child.copy()
                child.saw_call = True
                if child.producer is None:
                    child.producer = node
                # #156: the recovery path does NOT inherit the successful path's
                # pending map. That obligation belongs to the protected call the
                # map feeds; a caught document reaches this fork without passing
                # through the map at all, so carrying it here would demand the
                # catch leg answer for a pairing it is not part of — and would
                # then blame the map for a defect on a different path.
                child.pending_map = None
                child.map_upstream = None
            stack.append((edge.target_node_id, child))


def validate_dynamic_path_capability(
    cfg: SemanticCfgV1, symbols: SymbolTableV1
) -> None:
    """Refuse a path binding on a family that exposes no bindable location (#155).

    Runs over BOTH connector dialects, and deliberately not inside
    :func:`validate_connector_call_semantics`: that pass returns early when a
    document has no first-class ``connector_call`` bindings, so a legacy
    ``target`` carrying a binding would have been gated by nothing.

    The question is per FAMILY, never per action — the family's connector step
    either exposes a per-document location or it does not — so this needs no
    action row and stays silent about which actions are callable. That is what
    lets a family's verbs be evidenced later without touching this gate.
    """
    index = symbols.build_index()
    for node in cfg.nodes:
        semantic = node.semantic
        if getattr(semantic, "path_binding", None) is None:
            continue
        operation = index.get(semantic.operation_ref)
        # An unresolvable operation is reported by reference resolution with its
        # own code; saying "unsupported family" for it would blame the binding
        # for a missing symbol.
        family = getattr(operation, "connector_type", None) if operation else None
        if not family:
            continue
        canonical, _action = canonicalize_connector_metadata(family, "")
        capability = lookup_connector_family_capability(canonical)
        if capability is None or not capability.bindable_locations:
            raise raise_compile_error(
                PROCESS_IR_CAPABILITY_DYNAMIC_PATH_UNSUPPORTED,
                "reference_resolution",
                node.source_path,
                internal_node_id=node.node_id,
            )


def validate_dynamic_path_required(
    cfg: SemanticCfgV1, symbols: SymbolTableV1
) -> None:
    """Refuse a call on an operation that stores a BLANK path and binds none.

    The mirror of :func:`validate_dynamic_path_capability`. That one refuses a
    binding the family cannot honour; this one refuses the ABSENCE of a binding
    the operation requires. Together they are the two ways a dynamic path can be
    wrong, and neither can be derived from the other.

    ``requires_path_binding`` is tri-state and only ``True`` refuses. ``None``
    means nobody told the compiler — every caller that does not build a
    resolution snapshot, which is most of them — and treating "not told" as
    "does not require one" would be the fail-open reading. Treating it as "does
    require one" would refuse every document that never mentioned a path, so
    silence is silence and only an explicit ``True`` speaks.

    Runs over BOTH dialects for the same reason its sibling does: a legacy
    ``target`` naming a blank-path operation is as broken as a first-class call.
    """
    index = symbols.build_index()
    for node in cfg.nodes:
        semantic = node.semantic
        operation_ref = getattr(semantic, "operation_ref", None)
        if operation_ref is None:
            continue
        if getattr(semantic, "path_binding", None) is not None:
            continue
        operation = index.get(operation_ref)
        if operation is None or operation.requires_path_binding is not True:
            continue
        raise raise_compile_error(
            PROCESS_IR_SEMANTIC_DYNAMIC_PATH_REQUIRED,
            "reference_resolution",
            node.source_path,
            internal_node_id=node.node_id,
        )


def _endpoint_reference(
    index: Mapping[str, Any], semantic: Any, field: str, kind: str,
    path: str, node_id: Optional[str],
) -> ComponentSymbolV1:
    """The component one endpoint reference names, of the kind that field requires.

    ONE rule for both of an endpoint's references (ARC-189-r2-2): a reference
    resolves to a component of its field's kind or is refused at that field. The
    connection was kind-checked alone (QA-189-r8-01), so an ``operation_ref``
    naming a connection planned valid and compiled while apply refused it. An
    unresolved connection serves CONNECTION_NOT_FOUND and one of another kind
    CONNECTION_MISMATCH; an operation serves OPERATION_NOT_FOUND for both — the
    code a ``connector_call`` and a listener serve for the same mistake. Each
    raise names its code literally, so the served-code inventory reads it from
    the call site. The legacy flow-sequence adapter's sentinel-typed
    alias symbols are exempt only inside that adapter's own lowering call.
    """
    symbol = _symbol(index, getattr(semantic, field, None))
    pointer = "{0}/{1}".format(path, field)
    connection_field = field == "connection_ref"
    if symbol is None:
        if connection_field:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND, "reference_resolution", pointer,
                internal_node_id=node_id,
            )
        raise raise_compile_error(
            PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND, "reference_resolution", pointer,
            internal_node_id=node_id,
        )
    # The kind is tested first so a public request's component — always of a real
    # kind — never reads the adapter flag: the revision key holds the modules a
    # replay calls into, and a read here would add `_contextvars` to every replay.
    symbol_kind = _canonical_type(symbol)
    if symbol_kind != kind and not (
        symbol_kind == LEGACY_ADAPTER_SENTINEL_COMPONENT_TYPE and _LEGACY_ALIAS_LOWERING.get()
    ):
        if connection_field:
            raise raise_compile_error(
                PROCESS_IR_REFERENCE_CONNECTION_MISMATCH, "reference_resolution", pointer,
                internal_node_id=node_id,
            )
        raise raise_compile_error(
            PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND, "reference_resolution", pointer,
            internal_node_id=node_id,
        )
    return symbol


def resolve_endpoint_references(
    index: Mapping[str, Any], semantic: Any, path: str, node_id: Optional[str]
) -> Tuple[ComponentSymbolV1, ComponentSymbolV1]:
    """The ``(connection, operation)`` a ``source``/``target`` endpoint names (#189).

    ONE resolution order for the semantic gate and for lowering — connection,
    then operation — so both refuse an unresolved endpoint reference with the
    same code and pointer. An unresolved reference is the caller's omission,
    not a compiler defect: it is ``PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND`` at
    ``/connection_ref`` or ``PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND`` at
    ``/operation_ref``; a connection that resolves to a component of another kind
    is ``PROCESS_IR_REFERENCE_CONNECTION_MISMATCH`` at ``/connection_ref``, and an
    operation_ref that resolves to a component of another kind is
    ``PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND`` at ``/operation_ref``. Before L3c r1 the semantic gate skipped such an endpoint
    and left it to lowering, so typed plan (which never lowers) reported a
    document compile refuses as valid.
    """
    connection = _endpoint_reference(
        index, semantic, "connection_ref", CONNECTOR_SETTINGS_COMPONENT_TYPE, path, node_id,
    )
    operation = _endpoint_reference(
        index, semantic, "operation_ref", CONNECTOR_ACTION_COMPONENT_TYPE, path, node_id,
    )
    return connection, operation


def require_endpoint_connector_capability(
    family: str, action: str, role: str, path: str, node_id: Optional[str]
) -> None:
    """Refuse a ``source``/``target`` endpoint the capability table does not admit (#189).

    ONE authority for both dialects: the same closed allowlist a
    ``connector_call`` is checked against, read through :func:`lookup_capability`
    and the role rule :func:`endpoint_roles_for` derives from the row. A pair
    with no row — an OEM subtype, an unevidenced verb, any Listen action, an
    invented family — and a row whose placement cannot open a process, used as a
    ``source``, are both refused with
    ``PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED`` at the endpoint's
    ``/operation_ref``: the operation is the field the caller can act on.

    ``family`` and ``action`` must already be canonical. Component types are not
    checked here: the legacy adapters lower with sentinel component types and
    real operation metadata, and endpoint connection handling is not this
    rule's concern.
    """
    capability = lookup_capability(family, action)
    if capability is None or role not in endpoint_roles_for(
        capability.accepts_input, capability.produces_output
    ):
        raise raise_compile_error(
            PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
            "reference_resolution",
            "{0}/operation_ref".format(path),
            internal_node_id=node_id,
        )


#: THE CLOSED SET of codes endpoint admission may refuse with (L3C-189-9). It is a
#: contract the routine ENFORCES, not a description of it: :func:`admit_endpoint`
#: turns any other code raised anywhere beneath it into a compiler defect
#: (``PROCESS_IR_COMPILE_INTERNAL``), so a refusal added to a helper can never reach
#: a caller with served text nobody checked for an endpoint. Tests pin each code's
#: served message and remediation, and trigger each one through a real endpoint.
ENDPOINT_ADMISSION_CODES = frozenset({
    PROCESS_IR_REFERENCE_CONNECTION_NOT_FOUND,
    PROCESS_IR_REFERENCE_CONNECTION_MISMATCH,
    PROCESS_IR_REFERENCE_OPERATION_NOT_FOUND,
    PROCESS_IR_CAPABILITY_CONNECTOR_ACTION_UNSUPPORTED,
})


def admit_endpoint(
    index: Mapping[str, Any], semantic: Any, path: str, node_id: Optional[str]
) -> Tuple[ComponentSymbolV1, ComponentSymbolV1]:
    """THE endpoint admission routine (#189), for the semantic gate AND lowering.

    Resolve the connection then the operation (:func:`resolve_endpoint_references`),
    canonicalize the operation's metadata with the one admission canonicalizer,
    and check the pair and role against the capability table. Both callers run
    exactly this, in this order, so no entry can serve a different first
    diagnostic for the same endpoint — the defect class two reviews found when
    lowering ran its own resolution and canonicalization ahead of a shared check
    (CDX-189-1, ARC-189-2, L3C-189-1). Lowering's emission canonicalization is
    separate and happens only after admission. Returns the resolved pair.

    Every refusal is one of :data:`ENDPOINT_ADMISSION_CODES`; any other code
    raised beneath this routine is reported as ``PROCESS_IR_COMPILE_INTERNAL``.
    """
    try:
        connection, operation = resolve_endpoint_references(index, semantic, path, node_id)
        family, action = canonicalize_connector_metadata(
            operation.connector_type or "", operation.action_type or ""
        )
        require_endpoint_connector_capability(family, action, semantic.role, path, node_id)
    except ProcessIRCompileError as exc:
        if all(item.code in ENDPOINT_ADMISSION_CODES for item in exc.diagnostics):
            raise
        raise raise_compile_error(
            PROCESS_IR_COMPILE_INTERNAL,
            "reference_resolution",
            path,
            internal_node_id=node_id,
            message="endpoint admission raised a code outside its declared contract",
        ) from exc
    return connection, operation


def validate_endpoint_connector_actions(
    cfg: SemanticCfgV1, symbols: SymbolTableV1
) -> None:
    """Every ``source``/``target`` endpoint against the capability table (#189).

    Before #189 the endpoint dialect was lowered from its operation symbol
    without consulting the allowlist, so what the catalog published as
    unsupported was admitted through ``source``/``target``. Running here — in
    the semantic gate both compile entries and typed plan share — is what makes
    the refusal identical at every public entry point.

    Fail-fast, in CFG order: the first refused endpoint is the one reported.
    Admission needs BOTH references resolved, in the order lowering resolves
    them (:func:`resolve_endpoint_references`, which both call): an unresolved
    connection or operation is refused as the missing reference, so typed plan,
    compile and direct lowering serve one diagnostic for it (ARC-189-2). An operation that resolves but carries no family/action — or
    only blanks — is refused under the action code, exactly as the call path
    refuses it. One
    that resolves but carries no family/action — or only blanks — is refused
    under the action code, exactly as the call path refuses it: the symbol
    table is caller-supplied context, so this is a defect in what was supplied,
    and leaving it to lowering served it as a compiler defect at compile while
    typed plan (which never lowers) admitted it.

    It runs BEFORE the dynamic-path passes (the architect plan's placement): a
    path-bound endpoint on a pair with no row is refused for the pair, at its
    ``/operation_ref``, the code the action-admission contract promises and the
    one direct lowering serves.
    """
    index = symbols.build_index()
    for node in cfg.nodes:
        semantic = node.semantic
        if semantic.semantic_kind != "connector":
            continue
        admit_endpoint(index, semantic, node.source_path, node.node_id)


def validate_connector_calls(cfg: SemanticCfgV1, symbols: SymbolTableV1) -> None:
    """Every pass, in order. The single entry point the pipeline calls.

    #142's retry safety runs HERE, on the bindings resolved once above, rather
    than as its own pipeline step. Two reasons, both structural:

    * the retry check needs the resolved capability row for each call, and
      resolving a second time would let the safety gate and the emitter disagree
      about which action a reference names;
    * a second public entry point that ran the connector gate but not the retry
      gate would be exactly the "a gate only one of two entry points enforces is
      not a gate" failure this module already guards against elsewhere.

    Order matters: retry safety is checked BEFORE the ordinary flow semantics so
    an unsafe retry is reported as an unsafe retry, rather than surfacing as
    whichever cardinality/profile complaint the same payload happens to trip.
    """
    # #158: the listener entry first — it is the flow's entry, so an unusable
    # listener is the root cause of anything downstream that would also fail.
    validate_listener_entry(cfg, symbols)
    # #189: endpoint action admission precedes the dynamic-path passes, so an
    # endpoint on a pair with no row is refused for its pair at every entry —
    # the same answer direct lowering gives (ARC-189-2).
    validate_endpoint_connector_actions(cfg, symbols)
    validate_dynamic_path_capability(cfg, symbols)
    validate_dynamic_path_required(cfg, symbols)
    bindings = resolve_connector_call_bindings(cfg, symbols)
    validate_error_handling(cfg, bindings, symbols)
    validate_connector_call_semantics(cfg, bindings, symbols)


__all__ = [
    "ConnectorCallBindingV1",
    "LISTENER_ACTION",
    # The served revision's listener oracle reads this set through the module
    # (#158 CDX-158-r9-01), so it is part of this module's public surface.
    "PROFILE_COMPONENT_TYPES",
    "is_listener_operation_symbol",
    "listener_operation_symbol",
    "profile_bound_input_types",
    "validate_listener_entry",
    "validate_dynamic_path_capability",
    "ENDPOINT_ADMISSION_CODES",
    "admit_endpoint",
    "require_endpoint_connector_capability",
    "resolve_endpoint_references",
    "validate_endpoint_connector_actions",
    "resolve_connector_call_bindings",
    "validate_connector_call_semantics",
    "validate_connector_calls",
]


def mint_idempotency_grants(
    cfg, symbols, *, process_root_ref: str, registry=None, snapshot=None
):
    """Mint one per-call grant for every retried call whose contract resolves.

    The call paths come from the compiler's OWN binding resolution rather than
    from a second walk of the document: a private walk would be a second graph
    traversal of an already-resolved fact, and the two would disagree the moment
    either learned something the other did not.

    Enumeration failure MINTS NOTHING AND RAISES NOTHING. The resolver this reads
    from raises on genuine defects, and those are the validator's to report — a
    minter that re-raised them would report the same defect twice, from a layer
    whose job is to describe what is already valid.
    """
    from .contracts import IdempotencyGrantSymbolV1


    # A SUPPLIED SNAPSHOT MUST PRESENT ITS SHAPE. Passing the object directly was
    # not the guarantee I claimed: the corroboration reads `identities` and
    # `account_scope` permissively, so a miswired object yielded no identities and
    # no account, and the identity and account checks quietly passed — the very
    # fail-open the direct pass was meant to remove. Asserted, not defaulted: a
    # wrong object is a programming error and says so.
    _require_trusted_snapshot(snapshot)

    contracts = symbols.build_idempotency_index()
    # Built ONCE. Resolving the operation inside the corroboration helper rebuilt
    # the whole index per eligible call, which is O(calls x symbols) over
    # sequences the schema does not bound.
    symbol_index = symbols.build_index()
    # The evidence lives on the CFG node, which is where the retry check reads it
    # from too. Indexed once: a per-binding scan would be O(bindings x nodes).
    evidence_by_node = {
        node.node_id: getattr(node.semantic, "idempotency", None) for node in cfg.nodes
    }
    # The same walk answers the route question, from the node's own semantic — the
    # binding does not carry it and a second traversal to find out would be the
    # duplicate-walk defect this module already refuses.
    dynamic_path_by_node = {
        node.node_id: getattr(node.semantic, "path_binding", None) is not None
        for node in cfg.nodes
    }
    grants = []
    seen = set()
    for binding in resolve_connector_call_bindings(cfg, symbols):
        evidence = evidence_by_node.get(binding.node_id)
        if evidence is None or getattr(evidence, "kind", None) != "key_reference":
            continue
        contract_ref = getattr(evidence, "contract_ref", None)
        if not contract_ref:
            continue
        contract = contracts.get((contract_ref, binding.operation_ref))
        if contract is None:
            # An unresolvable reference is the validator's finding, not a reason
            # to mint a grant for a contract that does not cover this call.
            continue
        # Provenance is REQUIRED. Treating the digest as optional let a caller
        # omit it and mint against an empty registry, which is authorising a
        # retry on no evidence at all — the exact thing the digest exists to
        # prevent. Until evidence is ingested, nothing mints, which is the
        # fail-closed posture the packaged registry already ships in.
        if not _registry_corroborates(
            registry, contract, binding, symbol_index, snapshot
        ):
            continue
        grant = IdempotencyGrantSymbolV1(
            contract_ref=contract_ref,
            operation_ref=binding.operation_ref,
            call_source_path=binding.source_path,
            record_digest=contract.record_digest,
            dynamic_path=dynamic_path_by_node.get(binding.node_id, False),
            # FROM THE RESOLVED BINDING AND THIS CALL'S OWN ROOT, at the one
            # point that holds both. `binding.connection_ref` is the compiler's
            # resolution of which connection this operation runs on — the same
            # value `_registry_corroborates` above just checked the evidence
            # against — so the grant and the check cannot describe different
            # connections.
            process_root_ref=process_root_ref,
            connection_ref=getattr(binding, "connection_ref", None),
        )
        if grant.key in seen:
            continue
        seen.add(grant.key)
        grants.append(grant)
    return symbols.model_copy(
        update={
            "process_root_ref": process_root_ref,
            "idempotency_grants": tuple(grants),
        }
    )


def _require_trusted_snapshot(snapshot) -> None:
    """Refuse anything but the trusted snapshot type.

    A presence check on two attribute names was not validation: an object
    defining both — `SimpleNamespace(identities=(), account_scope=None)` — passed
    it, and the corroboration then read empty identities and no account, fell
    back to the plan's own symbol ids, and skipped the account comparison
    entirely. A shape-compatible impostor is exactly what duck-typing cannot
    tell from the real thing, so the type itself is the authority.

    Imported lazily: the authoring package imports this one, so a module-level
    import would invert the layering.
    """
    if snapshot is None:
        return
    from ...authoring.connector_resolution_snapshot import (
        TrustedConnectorResolutionSnapshotV1,
    )

    if not isinstance(snapshot, TrustedConnectorResolutionSnapshotV1):
        raise TypeError(
            "grant projection requires a TrustedConnectorResolutionSnapshotV1; "
            "got {0!r}. A value that cannot answer the identity and account "
            "questions must not be read as answering them.".format(type(snapshot).__name__)
        )


def _registry_corroborates(
    registry, contract, binding, symbol_index, snapshot=None
) -> bool:
    """Whether the registry holds a record that covers THIS call.

    A digest match alone is not corroboration: a symbol could pair a real
    record's digest with an unrelated contract, connection, family or action,
    and the minter would authorise a replay that record never observed.

    Compared here is everything the COMPILER can know: the contract the record
    covers, the operation and connection components the call's references
    resolve to, and the family and action the binding carries. Component
    VERSIONS, the account scope and route coverage are deliberately not compared
    — the compiler has no live reading of them, and inventing one from the
    record itself would compare the record with itself. Those are the
    apply-boundary recheck's, immediately before the write, where a live reading
    exists.

    A missing registry corroborates NOTHING — it is not an absent constraint.
    """
    digest = getattr(contract, "record_digest", None)
    if not digest:
        return False
    if registry is None:
        try:
            from ...connector_replay.registry import load_registry

            registry = load_registry()
        except Exception:  # noqa: BLE001
            return False

    # The SNAPSHOT is the independent input, and it is preferred over the symbol
    # table wherever it has an answer. A relocatable symbol carries a placeholder
    # id chosen by the plan; the snapshot carries what the ACCOUNT resolved. A
    # record compared against a placeholder is compared against the request, not
    # against the component the evidence was captured from.
    # Keyed by the SYMBOL REFERENCE, because that is the shape both sides can be
    # expressed in: a symbol's reference is the token prefix plus the component
    # key the snapshot records. Keying on `component_key` alone never matched a
    # symbol — the reference carries the prefix — so the snapshot would have been
    # consulted and found nothing, silently falling back to the placeholder.
    observed = {}
    for identity in getattr(snapshot, "identities", ()) or ():
        key = getattr(identity, "component_key", None)
        if key:
            observed[key] = identity
            observed["$ref:{0}".format(key)] = identity

    def _observed(ref):
        return observed.get(ref) if ref else None

    def _component(ref):
        seen = _observed(ref)
        if seen is not None and getattr(seen, "component_id", None):
            return seen.component_id
        symbol = symbol_index.get(ref) if ref else None
        return getattr(symbol, "component_id", None)

    operation_component_id = _component(getattr(binding, "operation_ref", None))
    connection_component_id = _component(getattr(binding, "connection_ref", None))
    operation_observed = _observed(getattr(binding, "operation_ref", None))
    connection_observed = _observed(getattr(binding, "connection_ref", None))
    account_id = getattr(snapshot, "account_scope", None) or getattr(
        operation_observed, "account_id", None
    )

    # TWO NAMESPACES, mapped through the registry that owns the mapping. The
    # binding carries the canonical PLATFORM connector type; a record carries the
    # portable vocabulary family, whose own schema forbids the platform form. So
    # comparing them directly could never match a real record — the check was
    # refusing all genuine evidence while the tests, which fabricated records
    # using the platform type, agreed with it. An unmapped type corroborates
    # nothing: the registry returns None rather than guessing, because inventing
    # a family would let evidence captured for one connector authorise another.
    portable_family = None
    try:
        portable_family = registry.family_for(getattr(binding, "family", None))
    except Exception:  # noqa: BLE001
        portable_family = None
    if portable_family is None:
        return False

    for record in getattr(registry, "operation_records", ()):
        if getattr(record, "record_digest", None) != digest:
            continue
        if getattr(record, "contract_ref", None) != contract.ref:
            continue
        if operation_component_id is not None and (
            getattr(getattr(record, "operation_identity", None), "component_id", None)
            != operation_component_id
        ):
            continue
        if connection_component_id is not None and (
            getattr(getattr(record, "connection_identity", None), "component_id", None)
            != connection_component_id
        ):
            continue
        if getattr(record, "family", None) != portable_family:
            continue
        if getattr(record, "action", None) != getattr(binding, "action", None):
            continue
        # Version and configuration are compared ONLY where the snapshot observed
        # them. Taking them from the record instead would compare the record with
        # itself; absent an observation there is nothing to compare, and the
        # apply-boundary recheck is where a fresh reading exists.
        if not _matches_observation(
            getattr(record, "operation_identity", None), operation_observed
        ):
            continue
        if not _matches_observation(
            getattr(record, "connection_identity", None), connection_observed
        ):
            continue
        # AN ACCOUNT-BOUND RECORD REQUIRES AN ACCOUNT, and a missing one refuses.
        # This read `if account_id and record.account_scope_hash`, which made a
        # MISSING account skip the comparison rather than fail it: matching
        # account granted, foreign account refused, and no account granted — the
        # one ordering an authorization check must never have. The plan is
        # explicit that no actual account identity means no grant, and a record
        # that names an account scope is making a claim about WHICH account it
        # was observed in; nothing can satisfy that claim when the account is
        # unknown.
        scope = getattr(record, "account_scope_hash", None)
        if scope:
            if not account_id or not _account_matches(scope, account_id):
                continue
        return True
    return False


def _matches_observation(recorded, observed) -> bool:
    """Whether a recorded identity agrees with what the account was observed to hold.

    Only fields the observation actually carries are compared. A snapshot that
    could not read a version says nothing about it, and treating silence as
    agreement OR as disagreement would both be inventions — the first fails
    open, the second refuses evidence for a fact nobody measured.
    """
    if observed is None:
        return True
    seen_version = getattr(observed, "component_version", None)
    if seen_version is not None:
        recorded_version = getattr(recorded, "version", None)
        if recorded_version is not None and str(recorded_version) != str(seen_version):
            return False
    seen_digest = getattr(observed, "config_digest", None)
    if seen_digest:
        recorded_digest = getattr(recorded, "config_digest", None)
        if recorded_digest and recorded_digest != seen_digest:
            return False
    return True


def _account_matches(record_scope_hash: str, account_id: str) -> bool:
    """Whether a record's account scope hash is the one this account hashes to."""
    # FAILS CLOSED. The previous form imported a helper that did not exist, so
    # the import raised on every machine, the broad handler answered True, and a
    # foreign-account record corroborated whenever the other fields matched —
    # this check had never once run. The comment justifying that fallback argued
    # it would otherwise "reject every record on a machine missing the helper";
    # the helper was missing on ALL of them, which is precisely why an
    # unanswerable account question must refuse rather than wave through.
    from ...connector_replay.digests import account_scope_hash

    try:
        computed = account_scope_hash(account_id)
    except ValueError:
        return False
    return computed == record_scope_hash


def project_idempotency_contracts(symbols, *, registry=None, snapshot=None):
    """Mint contract symbols for registry records the snapshot can PLACE (#155 F).

    Slice D built the grant minter and the discovery surface and left this gap
    recorded rather than filled: no production path constructed a contract
    symbol, so an author could discover the right reference and planning would
    still refuse it. This is that path.

    THE DIVISION OF LABOUR IS DELIBERATE, and it is what keeps this from becoming
    a second authority on whether evidence covers a call. This function only
    PROPOSES: for each operation record, it asks the trusted snapshot which
    component symbol carries the identity the record names, and mints a contract
    binding that record's reference to that operation. Whether the proposal
    survives is decided by the corroboration the grant minter already owns, which
    compares the contract, connection, family and action — and the compile gate
    requires BOTH a resolvable contract AND a per-call grant, so a contract this
    function proposes wrongly yields no grant and the call still refuses.

    Identity is the PAIR of component and version on both sides, which is the
    same rule discovery applies: a record minted against version 2 does not
    describe a component the account now serves at version 9.
    """
    from .contracts import IdempotencyContractSymbolV1

    if registry is None:
        from ...connector_replay.registry import load_registry

        registry = load_registry()
    records = tuple(getattr(registry, "operation_records", ()) or ())
    if not records:
        # The packaged state until evidence is ingested. Returning the table
        # unchanged is not a fallback: there is nothing to propose.
        return symbols
    _require_trusted_snapshot(snapshot)
    identities = tuple(getattr(snapshot, "identities", ()) or ())
    if not identities:
        return symbols

    by_component = {}
    for identity in identities:
        component_id = getattr(identity, "component_id", None)
        version = getattr(identity, "component_version", None)
        if not component_id or version is None:
            continue
        # A COMPLETE, UNCHANGED, REUSED reading or nothing. An identity carrying
        # an id and a version but no readable configuration says the component
        # exists, not that this plan will run the component the record observed —
        # and the downstream matcher compares configuration digests only when
        # they are present, so an incomplete reading could carry a grant on the
        # id alone. `mode` must be reuse for the same reason: a component being
        # created or updated is not the one the record was minted against.
        if getattr(identity, "live_read_failed", None):
            continue
        if getattr(identity, "mode", None) != "reuse":
            continue
        if not getattr(identity, "config_digest", None):
            continue
        # ALL aliases, not the last one to be seen. Two authored keys may name
        # the same live operation, and overwriting left the record projected onto
        # only the surviving alias — so a retried call through the other legal
        # name failed for missing evidence while both resolved to one operation.
        by_component.setdefault((str(component_id), str(version)), []).append(identity)

    symbol_index = symbols.build_index()
    existing = {(c.ref, c.operation_ref) for c in symbols.idempotency_contracts}
    minted = []
    for record in records:
        operation = getattr(record, "operation_identity", None)
        connection = getattr(record, "connection_identity", None)
        if operation is None or connection is None:
            continue
        placed_all = by_component.get(
            (str(getattr(operation, "component_id", "")),
             str(getattr(operation, "version", "")))
        )
        if not placed_all:
            # The account does not serve this component at this version, or the
            # snapshot never observed it. Silence is the honest answer: a record
            # nobody can place is not evidence about anything in this plan.
            continue
        # The CONNECTION must be placed too. Without it a record minted against
        # one connection would be proposed for an operation now pointing at
        # another, and the corroboration would be asked to reject something this
        # function should never have offered.
        if (str(getattr(connection, "component_id", "")),
                str(getattr(connection, "version", ""))) not in by_component:
            continue
        for placed in placed_all:
            operation_ref = "$ref:{0}".format(getattr(placed, "component_key", ""))
            if operation_ref not in symbol_index:
                continue
            key = (record.contract_ref, operation_ref)
            if key in existing:
                continue
            existing.add(key)
            minted.append(
                IdempotencyContractSymbolV1(
                    ref=record.contract_ref,
                    operation_ref=operation_ref,
                    record_digest=record.record_digest,
                )
            )
    if not minted:
        return symbols
    return symbols.model_copy(
        update={
            "idempotency_contracts": tuple(symbols.idempotency_contracts) + tuple(minted)
        }
    )


def project_grants_for_root(
    root_ir, symbols, *, process_root_ref: str, registry=None, snapshot=None
):
    """The production entry: lower this root, mint against it, return the table.

    The minter needs a control-flow graph and the graph comes from lowering, so a
    caller that has only the IR cannot mint. This does the lowering itself, from
    the compiler's own lowerer, so there is one description of a call's position
    rather than a private walk that can disagree with it.

    Returns the table UNCHANGED when the root cannot be lowered. Lowering failures
    are the validator's to report, and a projection helper that raised them would
    report one defect from two layers — the same rule the minter follows.
    """
    # Imported HERE, not at module scope: `lowering` imports from this module's
    # siblings and a top-level import inverts that. Verified by resolving the name
    # rather than by inference — the previous edit left it undefined, every
    # projection raised, and the broad handler silently restored the grant-free
    # table, so the gate stayed inert while looking wired.
    from .lowering import lower_process_ir_to_cfg

    # VALIDATED BEFORE THE GUARDED REGION. Raised inside it, the type error was
    # swallowed by the handler below and returned as a zero-grant table, so
    # production reported "missing idempotency evidence" for a valid write while
    # the real fault was a server-side miswire — and the unit test asserting the
    # raise passed because it called the minter directly, below this wrapper.
    _require_trusted_snapshot(snapshot)

    # CONTRACTS FIRST, HERE rather than at each caller. A grant is a contract's
    # coverage of one call, so the minter below reads the contract index and can
    # mint nothing without it. Folding the projection in means every production
    # path that already projects a root gets contracts by construction; adding
    # the call at each of the five call sites instead would be a hand-list of
    # exactly the kind this issue has recorded thirty-one instances of, and the
    # sixth caller written next year would silently get no contracts.
    symbols = project_idempotency_contracts(
        symbols, registry=registry, snapshot=snapshot
    )

    projected = symbols.model_copy(
        update={"process_root_ref": process_root_ref, "idempotency_grants": ()}
    )
    try:
        cfg = lower_process_ir_to_cfg(root_ir)
    except Exception:  # noqa: BLE001
        # A root that cannot be lowered is the validator's finding. The table is
        # still PROJECTED, with no grants: falling back to the rootless table
        # would switch grant checking off entirely, so a lowering failure would
        # silently restore the weaker per-operation authorisation.
        return projected
    try:
        return mint_idempotency_grants(
            cfg, symbols, process_root_ref=process_root_ref, registry=registry,
            snapshot=snapshot,
        )
    except Exception:  # noqa: BLE001
        return projected

