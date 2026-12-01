"""State lineage over the CFG: what is established where (#143). DARK in slice 4.

The state model
---------------
Two scopes, and conflating them is the defect this module exists to prevent:

``ddp`` — dynamic DOCUMENT property. Travels WITH a document. Every Branch leg
    receives its own copies, so a DDP written inside leg 0 does not exist on
    leg 1's documents. Pre-Branch writes DO reach every leg, because every leg's
    copies descend from the same pre-Branch documents.

``dpp`` / ``cache`` — execution-scoped. One store for the whole execution, so an
    earlier Branch leg's write IS visible to a later leg — legs run sequentially,
    not in parallel. This is the fact the issue calls out explicitly, and it is
    the opposite of what a naive "branches are independent" model would say.

Why unknown effects never establish state
-----------------------------------------
The legacy walker in ``cache_property_lineage`` treats a map or script as a
WILDCARD writer: it may satisfy any read. That is deliberately permissive and it
is why the issue says lineage there "sacrifices precision". This module inverts
the default: an undeclared map/script contributes *uncertainty*
(``…LINEAGE_EFFECT_UNKNOWN``), never proof. A typed contract — bound to the map
component, or to a script's language plus the SHA-256 of its exact source —
contributes exact reads and writes.

That inversion is the whole point, so it is worth being blunt about the
trade-off: strict ProcessIR validation will reject some payloads the legacy
walker accepted. Those cases are exactly what the named, registry-owned
``LEGACY_ADAPTER_EXEMPTION_*`` advisories in slice 7 cover — the legacy surface
keeps its behavior, and the exemption is recorded rather than silently applied.

This module does NOT import ``cache_property_lineage``. The legacy walker stays
adapter-only per the migration matrix; importing it would drag the wildcard
default back in through the side door.
"""

from __future__ import annotations

import threading
from types import MappingProxyType
from typing import Any, Dict, FrozenSet, List, Mapping, NamedTuple, Optional, Set, Tuple

from ....errors import (
    PROCESS_IR_CAPABILITY_ENTRY_CONTEXT_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_PROCESS_CALL_REPEATED_RUN_UNSTABLE,
    PROCESS_IR_COMPILE_INTERNAL,
    PROCESS_IR_SEMANTIC_DYNAMIC_PATH_DDP_NOT_ESTABLISHED,
    PROCESS_IR_SEMANTIC_DYNAMIC_PATH_NO_DYNAMIC_SEGMENT,
    PROCESS_IR_SEMANTIC_DYNAMIC_PATH_PROFILE_BINDING_MISMATCH,
    PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID,
    PROCESS_IR_SEMANTIC_LINEAGE_CACHE_WRITER_MISSING,
    PROCESS_IR_SEMANTIC_LINEAGE_DDP_SCOPE_INVALID,
    PROCESS_IR_SEMANTIC_LINEAGE_EFFECT_UNKNOWN,
    PROCESS_IR_SEMANTIC_LINEAGE_EXTERNAL_WRITER_ASSUMED,
    PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE,
    PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
)
from ..connector_resolution import (
    MAP_COMPONENT_TYPE,
    _canonical_type,
    _profile_identity as _resolved_profile_identity,
    resolve_connector_call_bindings,
)
from ....models.process_ir import process_call_prefix_admitted
from ....models.process_ir_tokens import DPP_PROPERTY_PREFIX
from ....models.process_ir_document_semantics import (
    TRIGGERED_REPLACEMENT_SEMANTIC_KINDS,
    ZERO_EMISSION_SEMANTIC_KINDS,
)
from ..diagnostics import ProcessIRCompileError, diagnostic
from ..entry_policy import FUSED_ENTRY_SEMANTIC_KINDS, PASSTHROUGH, classify_entry
from ..invariants import _CONTROL_KINDS
from .contracts import (
    DEFAULT_VALIDATION_CAPABILITIES,
    PROCESS_CALL_REPEAT_CAUSES,
    ProcessIRValidationCapabilitiesV1,
    StateEffectV1,
    ValidationDiagnosticV1,
)
from .context import (
    PreparedProcessValidationV1,
    canonical_cache_capabilities,
    canonical_cache_profiles,
    canonical_cache_refs,
    canonical_unknown_profile_caches,
)
from .findings import finding

_LINEAGE_PHASE = "lineage"
#: #184: the stream-profile proof reports #140's profile code, under the phase the
#: flow collector already files that code under, so the two sort together.
_PROFILE_PHASE = "profile"
#: #184 amendment 3 §8: a call's admission against its child's entry contract.
_CAPABILITY_PHASE = "capability"

#: Scope tokens. Kept as plain strings (not an enum) because they are also
#: evidence values, and the evidence vocabulary is lowercase tokens.
DDP = "ddp"
DPP = "dpp"
CACHE = "cache"

#: A key identifying one piece of state: its scope plus its name.
StateKey = Tuple[str, str]

#: ``(cache_ref, profile identity or None, legacy source)``: one thing a document cache may
#: hold. The third part is True when the write that stored it ran inside the named legacy
#: exemption's scope — documents a legacy ``source`` endpoint last produced (`_advance_stream`'s
#: ``legacy``) — and False for every other write this walk sees: a first-class producer's
#: documents, a child's or a contract's possible write, an outside writer's. None marks a CALLER's
#: seeded content: documents this walk cannot see, which every call judges against exactly the
#: requirement the child's consumer stated, so they neither prove nor disprove the legacy source
#: (correction batch 30, QA-184-s1-r29-02).
CacheContentFact = Tuple[str, Optional[Tuple[str, str]], Optional[bool]]

#: #184 amendment 3 §7. A writer TOKEN: the id of the authored property node that
#: wrote a key, or ``UNKNOWN_WRITER`` when nothing validated establishes who wrote it
#: (a caller's entry declaration, a contract, an opaque step, an external writer).
UNKNOWN_WRITER = "unknown-writer"
#: How many documents a path is PROVED to carry. Only ``one`` licenses the attested
#: one-current/one-cached overlay; anything else is ``unknown`` and fails closed.
COUNT_ONE = "one"
COUNT_UNKNOWN = "unknown"
#: Carried in a path's ``invalidated`` set once a triggered cache read ran on it. The
#: documents past that read are the cached ones, so a document property the read does
#: not guarantee lacks TRANSFER proof there — a read-before-write on the reader's own
#: path, never a different-copy scope error, even when the only write sits in a
#: sibling leg or on a cached document a whole-cache removal later cleared. Its name
#: is ``None``, which no authored property can spell — which is also why a cohort uses it as
#: the key of its ORIGIN alternative (`_cohort_at_write`): "any property these documents carry
#: may have come from that cache", for the properties no key in this process names.
CACHE_TRANSFER_UNPROVED = (DDP, None)
#: #184 amendment 3 §8. The writer token of a document property a CALLED passthrough
#: child's caller composes. Its record is ``None``: that writer is checked at every
#: call, against this child's binding, and never here.
CALLER_WRITER = "caller-writer"
#: #184 amendment 3 §7-§8 (correction batch 21a). The prefix of the writer token that stands
#: for a CALLER of this process who may have stored documents in one cache, spelled
#: ``CALLER_CACHE_WRITER + cache_ref``: one alternative per cache. A retrieve adds it to
#: every document property it hands on when `_caller_owes_a_cached_property` says the
#: callers owe it, and it then travels with the property exactly as far as the lattice
#: carries writers — past a Message, a map or a connector call, and into the cohort of a
#: re-cache. Its record is ``None`` like ``CALLER_WRITER``'s: each call checks that writer.
#: A use of the property that PROVES itself records what it owes that cache's callers,
#: which is how a use the process's own writes satisfy still charges the callers whose
#: documents share the cache. Under `CACHE_TRANSFER_UNPROVED`, the key no authored property
#: can spell, the same token says it of the documents rather than of one property: a cohort
#: stored from what a retrieve handed on carries the caches they came out of, so a use of a
#: property NOTHING here writes still has those caches to name (correction batch 21a round 3).
#: Node ids are ``n<k>``, so no token collides with one.
CALLER_CACHE_WRITER = "caller-cache:"
#: #186: the requirement a passthrough child states for documents it stages into a document cache
#: whose profile is UNKNOWN (`contracts.profiles_unknown`). Not None — None is a consumption nothing
#: states, which every call skips — and not a profile ref: it resolves to no profile, so documents a
#: caller proves to carry any profile contradict it, exactly as the flattened twin's Add to Cache
#: refuses a proved profile into that cache. Documents whose profile nothing proves satisfy it, as
#: they satisfy the twin.
UNKNOWN_PROFILE_REQUIREMENT = "urn:boomi:unknown-profile"
#: #186 (wave integration review r4): the prefix a child contract's `document_requirements` entry carries when it is
#: the requirement of a cache WRITE of the handed documents into a cache declaring (or storing) the profile the ref
#: names — never a consumer's. A write refuses only documents of a PROVED other profile, as the twin's Add to Cache
#: does, while a consumer needs the profile itself; one channel for both made every call read a write as exact.
#: `UNKNOWN_PROFILE_REQUIREMENT` is the write requirement of a cache of unknown profile.
CACHE_WRITE_REQUIREMENT_PREFIX = "urn:boomi:cache-write:"


def written_profile_ref(ref: Optional[str]) -> Optional[str]:
    """The profile ref a cache-write requirement names, or None for a consumer's requirement (#186)."""
    if isinstance(ref, str) and ref.startswith(CACHE_WRITE_REQUIREMENT_PREFIX):
        return ref[len(CACHE_WRITE_REQUIREMENT_PREFIX):]
    return None


class _InheritedBinding(NamedTuple):
    """A passthrough child's bound request path, as a caller checks it (#184 amendment 3 §8)."""

    property_name: str
    request_profile_ref: Optional[str]


def _authored_at(ir, pointer: str):
    """The authored node a CFG ``source_path`` names, or None when it names none."""
    current = ir
    for token in pointer.split("/")[1:]:
        try:
            if isinstance(current, (list, tuple)):
                current = current[int(token)]
            else:
                current = getattr(current, token)
        except (AttributeError, IndexError, ValueError, TypeError):
            return None
    return current


def _call_prefix(ir, call_path: str) -> Tuple[Optional[str], Optional[str]]:
    """``(body context, own predecessor kind)`` of a terminal call.

    The context is the prefix context the call's OWN body names (a Branch leg or a
    Decision true arm), or None for any other body, which admits no prefix at all.
    The predecessor is the step that body authors right before the call, or None when
    the body authors none. An empty body still names its context: whether native work
    before an interposed Branch or Decision keeps the call's prefix obligation is the
    path's native-work marker, never this body (`_prefix_predecessor`).
    """
    if not call_path.endswith("/terminal"):
        return None, None
    body_path = call_path[: -len("/terminal")]
    tokens = body_path.split("/")
    if len(tokens) >= 2 and tokens[-2] == "legs":
        context = "branch_leg"
    elif tokens[-1] == "true_arm":
        context = "decision_true_arm"
    else:
        return None, None
    steps = list(getattr(_authored_at(ir, body_path), "steps", ()) or ())
    if not steps:
        return context, None
    return context, getattr(steps[-1], "kind", None)


def _native_work_marker(
    incoming: Optional[str], semantic_kind: str, authored_kind: Optional[str]
) -> Optional[str]:
    """The native-work marker a path carries past one node (#184 amendment 1 rule 3).

    The authored kind of the last step that worked on the path's documents. An explicit
    entry is the Start itself, and a control (the CFG invariants' own set) only routes
    the documents on, so both hand on the marker that reached them: an interposed Branch
    or Decision does not reset the obligation. Every other node is a step and becomes
    the marker. A terminal has no successor, so what it would carry is never read.
    """
    if semantic_kind in FUSED_ENTRY_SEMANTIC_KINDS or semantic_kind in _CONTROL_KINDS:
        return incoming
    return authored_kind


def _prefix_predecessor(
    context: Optional[str], own: Optional[str], marker: Optional[str], parent_form: str
) -> Optional[str]:
    """The predecessor a terminal call's prefix evidence key is looked up with (#184).

    The step the call's own body authors before it, when there is one. When that body is
    empty, a Data Passthrough parent keys the call on the path's native-work marker, so
    native work before an interposed Branch or Decision still needs the attested key and
    a child that states what it consumes (amendment 1 rules 3 and 4: newly authored
    passthrough entry cannot use the compatibility path). Every other parent keeps the
    legacy empty-prefix placement (rule 4; the #141 capture attests ``decision -> true ->
    processcall`` after a leg step). Outside a prefix context (a root call, a catch
    body's recovery call) there is no key, so no marker stands in for one.
    """
    if own is not None:
        return own
    if context is None or parent_form != PASSTHROUGH:
        return None
    return marker


def _handed_document_requirements(contract, wait) -> Tuple[Optional[str], ...]:
    """What a call's child requires of the documents the call hands it (#184 amendment 1 §2).

    - A child whose entry cannot be derived (no contract, or an ``unknown`` form) may
      consume them in a way nothing states, whatever the call's wait: one None, because
      an unstated consumption never becomes a requirement of nothing.
    - A waited Data Passthrough child receives them as one group and requires every
      consumer its contract records, None included.
    - A No Data child receives none of them, only one empty document per run, so it
      requires nothing. A passthrough call that does not wait is refused at ``/wait``.
    """
    if contract is None or contract.entry_form == "unknown":
        return (None,)
    if contract.entry_form == "passthrough" and wait:
        return tuple(contract.document_requirements)
    return ()


class _Cohort(NamedTuple):
    """What the documents ONE executing Add to Cache stored carry (#184 amendment 3 §7).

    Frozen when the write runs, because a cached document keeps the properties it
    had then. ``possible`` is ``None`` when something on the writing path could have
    set a property nothing here names, and ``alternatives`` records, per key, the
    writer tokens of the ORIGINAL cached document. They are never re-evaluated
    against another document.
    """

    guaranteed: FrozenSet[StateKey]
    possible: Optional[FrozenSet[StateKey]]
    alternatives: FrozenSet[Tuple[StateKey, str]]
    count: str


def _cohort(guaranteed, possible, alternatives, count, origins=()) -> "_Cohort":
    """THE way a cohort is built (#184 amendment 3 §7, correction batch 21a round 5).

    One checked constructor, taking the ORIGINS explicitly — the caches these documents were
    retrieved from before this write stored them — and turning them into the alternative the
    rest of the module reads them back through: any property such a document carries may have
    come from that cache, under the key no authored property can spell
    (`CACHE_TRANSFER_UNPROVED`) and the same `CALLER_CACHE_WRITER` carrier every other
    caller-cache obligation travels on. Each origin was filtered through
    `_caller_documents_may_reach` where the documents were taken out, and is never re-asked.

    Why a factory rather than three `_Cohort(...)` calls: the origin channel is the one a
    caller obligation rides on, and a guard that swept for the NamedTuple's name alone could
    not see `_replace`/`_make`, so a cohort built that way would have dropped the origins with
    nothing failing (B21A-R4-TI-03). Now the origins have one gate, and every builder names it.

    Exactly: every WRITE goes through this factory. The NamedTuple itself survives at one
    justified non-write site — the served revision's retrieve-overlay oracle hand-builds
    cohorts as INPUTS to `_overlay_cache_read` — which the sibling sweep in
    `test_issue_184_child_state_transfer.py` lists rather than forbids (V5-04).
    """
    return _Cohort(
        guaranteed=guaranteed,
        possible=possible,
        alternatives=frozenset(alternatives) | frozenset(
            (CACHE_TRANSFER_UNPROVED, CALLER_CACHE_WRITER + cache_ref) for cache_ref in origins),
        count=count,
    )


#: A cache write nothing here can inspect: a contract, a child, an outside writer.
UNKNOWN_COHORT = _cohort(frozenset(), None, frozenset(), COUNT_UNKNOWN)


def _caller_cohort(names) -> _Cohort:
    """What a CALLED child's callers stored in a cache it reads first (#184 amendment 3 §7-§8).

    One cohort per cache. The document properties the child's contract needs of it are
    guaranteed, each written by the caller (``CALLER_WRITER``), and every call proves
    them against each cohort its own writes left there. Nothing else is known: another
    property may be set (``possible`` is None), and the number of documents is not
    proved, so it never licenses the one-current/one-cached overlay.
    """
    keys = frozenset((DDP, name) for name in names)
    return _cohort(keys, None, frozenset((key, CALLER_WRITER) for key in keys), COUNT_UNKNOWN)


# ---------------------------------------------------------------------------
# #184 D2: the profile of the documents on one path
# ---------------------------------------------------------------------------
#
# Carried per path beside the property lattice, never merged: control nodes end
# the path they sit on, so a Branch leg or Decision arm inherits the stream that
# reached the control and nothing flows back out of it. USABLE PAYLOAD is a
# separate fact owned by connector resolution (`_walk_paths.producer`); the states
# here are chosen so the two agree — the three no-producer states below are
# exactly the points at which that walk has no producer.
#
# #184 amendment 3 separates that from the TRIGGER. The two entry states still
# deliver one document that makes the next step run; only `absent` delivers
# nothing at all. What each step hands on is read from the document-emission
# authority.

#: The single empty document a scheduled (No Data) start supplies. It can trigger
#: one execution of what follows, but it carries no payload: nothing can be read
#: out of it by profile.
STREAM_EMPTY_ENTRY = "empty_entry"
#: That same document after a per-document step (a Message, a Data Process)
#: rewrote it without any from-nothing producer running. Still no producer, but
#: its content is no longer provably empty.
STREAM_TOUCHED_ENTRY = "touched_entry"
#: No documents at all, not even a trigger: a cache write or an all-document
#: removal handed on none, or a call returned none.
STREAM_ABSENT = "absent"
#: Documents of one resolved profile identity, with the node that established it.
STREAM_KNOWN = "known"
#: Documents whose profile nothing proves.
STREAM_UNKNOWN = "unknown"
#: A Data Passthrough root's entry: its caller's documents, as one group (#184
#: amendment 1). Documents exist, but their profile is whatever each CALLER hands
#: over. A consumer here therefore does not fail against it; it records what the
#: child REQUIRES of its callers (``LineageWalkV1.entry_requirements``), and each
#: call site discharges that requirement. ``identity`` holds the first requirement
#: recorded on the path, so a later consumer naming another profile on the same
#: untouched documents is a contradiction inside the child itself.
STREAM_CALLER_ENTRY = "caller_entry"

#: Stream states in which no from-nothing producer has run on the path.
NO_PRODUCER_STREAMS: FrozenSet[str] = frozenset(
    {STREAM_EMPTY_ENTRY, STREAM_TOUCHED_ENTRY, STREAM_ABSENT}
)


class _Stream(NamedTuple):
    state: str
    #: ``(component id, profile type)`` when ``state`` is known, else None.
    identity: Optional[Tuple[str, str]] = None
    #: ``call``, ``listener``, ``map`` or ``cache`` for a known stream; a reason
    #: token (``undeclared``, ``opaque``, ``legacy``, ``cache``, ``catch``) otherwise.
    origin: Optional[str] = None
    #: The CFG node that established a known stream — a map's own pointer is
    #: where a mismatch with the call it feeds is reported.
    origin_node: object = None
    #: #184 amendment 3 §7: ``one`` only when this path provably carries exactly one
    #: document. Set by the controller after every step, never inferred from a
    #: profile, a connector operation or a sample run.
    count: str = COUNT_UNKNOWN
    #: #184 amendment 3 §7: True when a step on this path could have set a document
    #: property nothing in this process names (an uncontracted map or script, or
    #: documents a caller handed over), so a cached copy's property set is not known.
    properties_unknown: bool = False
    #: #184 amendment 1 rule 6, amendment 3 §7: the cache these documents were read from
    #: when documents this process did not write may be in it at the read
    #: (`_caller_documents_may_reach`), so a caller may have stored some of them. A CONTENT
    #: consumer of them (a profile requirement, `_requires`) records what it needs of that
    #: cache's callers. Dropped by every step that rebuilds the stream: past one the payload
    #: is no longer the cached one. A PROPERTY use never reads it — it reads `retrieved_from`,
    #: which the same steps keep while the documents keep their properties (correction batch
    #: 29, QA-184-s1-r28-01; pinned by the marker-channel sweep in
    #: `test_issue_184_child_state_transfer`).
    #:
    #: Keyed on "no write of this process reached the read" until correction batch 21a. A
    #: shared cache appends, so a process's own write never takes a caller's documents out
    #: of it, and a child that filled the cache itself admitted a caller whose documents in
    #: the same cache broke the child's use of them (amendment 3 §7: "Append possible
    #: cohorts; do not treat the last cache write as replacing earlier contents").
    caller_cache: Optional[str] = None
    #: #184 amendment 1 rule 3: the authored kind of the last native step on this path
    #: (`_native_work_marker`). Carried across every Branch leg and Decision arm, and
    #: never merged; the catch edge starts without one, because recovery keeps its own
    #: notify-only prefix rule.
    native_kind: Optional[str] = None
    #: #184 amendment 3 §7-§8: the cache these documents were RETRIEVED from, whoever
    #: filled it, when documents this process did not write may be in it at the read —
    #: the same answer `caller_cache` carries, asked once at the retrieve. A bound path
    #: riding on them is a bound use of THIS cache, which is not always the cache the
    #: property came from: a child that re-caches what it read binds on documents its
    #: caller may also have stored in the second cache. A PROPERTY-channel marker: every
    #: consumer reads it for a use of a document property (a bound path, a DDP read, a
    #: re-cache's property cohort), never for the payload. Unlike `caller_cache`, the
    #: payload-channel marker, it therefore survives every step whose documents keep their
    #: properties — the measured authority `_discards_document_properties`, the same
    #: predicate the in-process walk drops document keys by — including a connector call,
    #: whose output is a new payload carrying the properties of the documents it received
    #: (correction batch 28, QA-184-s1-r27-01).
    #:
    #: None where the walk proved this path emptied the cache and refilled it only from its
    #: own writes: no caller's document is there for the binding to ride on, so crediting
    #: the binding to that cache charged a caller for documents the removal had already
    #: discarded (CDX-184-r20-01).
    retrieved_from: Optional[str] = None
    #: #184 amendment 3 §7-§8 (correction batch 21a round 3): the OTHER caches these documents
    #: came out of before the retrieve that handed them on — the ones the retrieved cohort
    #: carries from a re-cache (`_cohort_at_write`). A caller's documents may be in each of
    #: them, so a use of a property of these documents is a use of those caches' documents too,
    #: and its obligation is recorded against each. Carried beside `retrieved_from` and by the
    #: same steps (the property authority, `_handed_on`), and never re-filtered: the authority
    #: was asked where each cache's documents were taken out of it.
    retrieved_origins: Tuple[str, ...] = ()
    #: #184 amendment 1 rule 7: True when this path provably carries AT LEAST ONE document,
    #: whatever their number — the question a write behind a step asks, which `count` can
    #: only answer for the proved singleton.
    #:
    #: Set where non-emptiness is PROVED and nowhere else: a Data Passthrough entry, whose
    #: caller's group the gate at that call already proved non-empty, and a retrieve of a
    #: cache this path's own proved write filled (`_retrieve_of_a_proved_cache`). Carried
    #: across steps that hand on exactly the documents they received
    #: (`_COUNT_PRESERVING_KINDS`) and dropped by every other step, so a producer that may
    #: return no rows ends it — and so does a retrieve of a cache nothing here proved
    #: filled. Defaults to False, the fail-closed direction: a stream channel added later
    #: proves nothing until someone states that its documents exist.
    #:
    #: Separate from `count` because a passthrough entry is not count-preserving — its group
    #: is of a size no child can know — so the marker WAS the proof, and any stream-replacing
    #: step destroyed it. A Message then withdrew a guarantee for a Data Passthrough child
    #: while its No Data twin, whose proof rides `count`, kept it (round r19b).
    provably_nonempty: bool = False
    #: #184 amendment 3 §7-§8 (correction batch 21a follow-up): True while these documents are
    #: exactly the documents the enclosing Branch handed this leg — set where a Branch hands
    #: its documents to its legs, carried across a step that hands on exactly the documents it
    #: received (`_COUNT_PRESERVING_KINDS`, less the controls, which route documents to one arm
    #: or to recovery), dropped by every other step. It proves nothing about whether the leg
    #: runs; it proves that a step here runs whenever ANY leg of that Branch runs, because
    #: every leg receives the same documents and a leg with none runs nothing
    #: (`_removal_runs_before_anything_after_it`). Defaults to False, the fail-closed side.
    leg_input: bool = False
    #: #186 (architect evaluation 2): beside `caller_cache`, and set and dropped with it, what THIS
    #: process's own writes stored in that cache before the retrieve — the profiles, or None for
    #: documents nothing proves. The retrieved documents are those AND whatever a caller stored, so a
    #: cache write of them is refused, as the twin's write is, only where the two together hold one
    #: proved profile: a caller's documents of another profile, or of none, leave nothing proved.
    retrieved_own: Optional[FrozenSet[Optional[Tuple[str, str]]]] = None


def cache_content_judgement(stream: "_Stream", identity) -> Optional[bool]:
    """Whether documents read from a cache satisfy a typed consumer of ``identity`` (#184).

    One rule for every typed consumer of a stream, so none can judge a hand-picked
    subset of what a cache read hands on (ARCH-184-r1-01, ARCH-184-r1-02).

    - ``None``: the documents were not read from a cache, and the consumer judges them
      by its own rule.
    - ``True``: every cache write reaching the read stored exactly ``identity``. A read
      hands on a known stream only when the cache holds one proved profile, so this is
      the exact equality a call applies when it discharges a child's cache requirement.
    - ``False``: anything else. Another profile; writes that disagree, or one that
      stored documents whose profile nothing states; what an external writer may have
      stored (D6); or a cache only a caller can have filled, in a process validated on
      its own. Amendment 3 A3: "disagreeing or unknown content cannot satisfy a typed
      consumer".

    Asked by a map, a profile-valued property source and a connector call that declares
    an input. A waited Data Passthrough child call reaches the same verdict by its own
    comparison. A cache write is not a consumer: it records what it stores.
    """
    if stream.origin != "cache":
        return None
    return stream.state == STREAM_KNOWN and identity is not None and stream.identity == identity


#: The visibility model this module ENFORCES, stated once as data (#146).
#:
#: LOAD-BEARING, not documentation: ``_State`` reads ``lifetime`` from here to
#: decide which compartment a write lands in, so the served contract and the
#: traversal cannot disagree. An earlier draft kept this as a separate table
#: beside a hard-coded ``key[0] == DDP`` test, which is precisely the
#: second-copy-of-one-rule shape #146 exists to remove — the copy would go stale
#: the first time the traversal changed and nothing would fail.
#:
#: ``processproperty`` is deliberately ABSENT. A process property is a
#: component-backed deploy-time value, not execution state this module tracks,
#: and asserting it here would be a false claim of ownership. Its scope
#: descriptor lives with the model that does own it
#: (``models.cache_property_models.PROCESS_PROPERTY_SCOPE_V1``).
STATE_VISIBILITY_V1: "Mapping[str, Mapping[str, object]]" = MappingProxyType(
    {
        DDP: MappingProxyType(
            {
                "scope": "document_copy",
                "lifetime": "document",
                # Each Branch leg gets its own copy of the SAME pre-Branch
                # documents, so a value written before the Branch is on every
                # copy — but a value written INSIDE one leg is on that leg's
                # copies only.
                "survives_branch_path_entry": True,
                "visible_across_sibling_paths": False,
                "convergence": "intersection",
                "read_before_write": "rejected",
            }
        ),
        DPP: MappingProxyType(
            {
                "scope": "execution",
                "lifetime": "execution",
                "survives_branch_path_entry": True,
                # The asymmetry that makes leg ORDER matter: execution state
                # accumulates across legs, so leg 1 sees what leg 0 wrote.
                "visible_across_sibling_paths": True,
                "convergence": "intersection",
                "read_before_write": "rejected",
            }
        ),
        CACHE: MappingProxyType(
            {
                "scope": "execution",
                "lifetime": "execution",
                "survives_branch_path_entry": True,
                "visible_across_sibling_paths": True,
                "convergence": "intersection",
                # A cache may legitimately be populated outside this process,
                # but a DECLARATION alone never buys that: the node must author
                # `external_writer` AND a verified capability must vouch for the
                # writer. The served token said "declared", which described a
                # free-form trust assertion this module deliberately refuses.
                "read_before_write": (
                    "rejected_unless_external_writer_authored_and_verified"
                ),
            }
        ),
    }
)

#: Scopes whose state lives on the DOCUMENT copy rather than the execution.
#: Derived from the descriptor above so there is exactly one statement of it.
_DOCUMENT_LIFETIME_SCOPES: FrozenSet[str] = frozenset(
    scope for scope, row in STATE_VISIBILITY_V1.items() if row["lifetime"] == "document"
)


def state_visibility_rows() -> Tuple["Mapping[str, object]", ...]:
    """The visibility model as sorted public data, for the #146 projection."""
    return tuple(
        MappingProxyType({"state_scope": scope, **dict(row)})
        for scope, row in sorted(STATE_VISIBILITY_V1.items())
    )


class _Staged(NamedTuple):
    """The provenance of a content fact an Add to Cache of the HANDED documents recorded (#186, review r16): its
    identity is the cache's declared profile, which only an exact requirement on the caller makes true. Truthy exactly
    as the ``legacy_source`` flag it stands in for (`holds_only_legacy_source_documents`)."""

    legacy: bool
    #: The cache the handed documents were staged in — kept through every re-cache of them (review r19), so a consumer
    #: of a copy relies on the original staging write.
    source: str = ""

    def __bool__(self) -> bool:
        return self.legacy


class _State:
    """What is established at one program point.

    ``document`` holds keys whose lifetime is the document copy (DDP), which are
    discarded when documents are re-copied into Branch legs. ``execution`` holds
    DPP and cache keys, which are not. Which compartment a scope uses is read
    from :data:`STATE_VISIBILITY_V1`, not restated here.
    """

    __slots__ = ("document", "execution", "content", "cohorts", "sealed", "proved")

    def __init__(
        self,
        document: Optional[FrozenSet[StateKey]] = None,
        execution: Optional[FrozenSet[StateKey]] = None,
        content: "Optional[FrozenSet[CacheContentFact]]" = None,
        cohorts: "Optional[FrozenSet[Tuple[str, _Cohort]]]" = None,
        sealed: "Optional[FrozenSet[str]]" = None,
        proved: "Optional[FrozenSet[StateKey]]" = None,
    ) -> None:
        self.document: FrozenSet[StateKey] = document or frozenset()
        self.execution: FrozenSet[StateKey] = execution or frozenset()
        #: #184 D5: what each document cache MAY contain, as
        #: ``(cache_ref, profile identity)`` pairs, where an identity of ``None``
        #: marks content of unknown profile. Execution-scoped like the cache
        #: itself, but a MAY set, not a must set: Add to Cache appends, so every
        #: write adds and nothing but a whole-cache removal takes away. It
        #: therefore converges by UNION — the opposite of the two compartments
        #: above — because a write on one Decision arm may have happened, and a
        #: read after the merge must not claim that write's profile is absent.
        self.content: "FrozenSet[CacheContentFact]" = content or frozenset()
        #: #184 amendment 3 §7: the property cohorts each cache MAY hold. A MAY set
        #: exactly like ``content`` — Add to Cache appends, whole-cache removal
        #: clears, convergence unions — and read by the retrieve overlay.
        self.cohorts: "FrozenSet[Tuple[str, _Cohort]]" = cohorts or frozenset()
        #: #184 amendment 3 §7-§8: the caches this PATH emptied outright and has refilled
        #: only from its own writes since. A MUST set — the only one about a cache — so it
        #: converges by INTERSECTION and a removal on one Decision arm never counts.
        #:
        #: It answers one question, and only `_caller_documents_may_reach` asks it: can a
        #: document this process did not write still be in that cache? Normally nothing inside a
        #: process can rule that out, because the cache is shared with every caller. A
        #: proved whole-cache removal on this path CAN: it took the caller's documents
        #: away, and every write since is one this process's own call-side check judges.
        #: Anything that lets a foreign document back in — a child that may write the
        #: cache, a declared external writer, an unknown cohort an opaque contract stores —
        #: clears the mark again, which is why this is set in exactly one place and
        #: cleared wherever a cohort nobody in this process wrote enters.
        self.sealed: "FrozenSet[str]" = sealed or frozenset()
        #: #184 amendment 1 rule 7: the execution-scoped keys this PATH established with a
        #: write the walk proved would RUN (`_path_provably_runs`). A MUST set, a subset of
        #: ``execution``, converging by INTERSECTION exactly like it.
        #:
        #: ``execution`` answers the in-process question — may a later step read this key —
        #: and a write behind a step that may hand on zero documents answers it yes, because
        #: within one process a read is assumed to produce documents for the steps behind it.
        #: This set answers the BOUNDARY question instead: did every normal completion
        #: actually make the write. A completion that skipped the writer is still normal, so
        #: a key established only by such a write is one no caller may be promised.
        #:
        #: Kept as a separate compartment rather than by narrowing ``execution`` because the
        #: two answers genuinely differ and the in-process stance does not move. Kept per
        #: PATH rather than as one union over paths because the guarantee is a meet: a key
        #: every completion proves is guaranteed even where another path also writes it
        #: behind a possibly-empty step, and a key only one arm proves is not (round r19).
        self.proved: FrozenSet[StateKey] = proved or frozenset()

    def with_write(self, key: StateKey, proved: bool = False) -> "_State":
        """``proved``: the walk proved the documents in front of this write reach it.

        Defaulting to False is the fail-closed direction — a write channel added later
        promises nothing across the boundary until someone states that its path runs.
        """
        if key[0] in _DOCUMENT_LIFETIME_SCOPES:
            return _State(self.document | {key}, self.execution, self.content, self.cohorts,
                          self.sealed, self.proved)
        return _State(self.document, self.execution | {key}, self.content, self.cohorts,
                      self.sealed, (self.proved | {key}) if proved else self.proved)

    def with_content(self, cache_ref: str, identity, *, legacy_source: Optional[bool],
                     staged: Optional[str] = None) -> "_State":
        """This cache may now also hold documents of ``identity`` (None: unknown).

        ``legacy_source`` says whether the write stored documents a legacy ``source`` endpoint
        last produced, or None for a caller's seeded content (`CacheContentFact`). Keyword-only
        with no default, so a content channel added later states it rather than inheriting the
        exemption by omission.
        """
        provenance = None if legacy_source is None else bool(legacy_source)
        if staged and provenance is not None:
            provenance = _Staged(provenance, staged)
        return _State(
            self.document, self.execution, self.content | {(cache_ref, identity, provenance)},
            self.cohorts, self.sealed, self.proved,
        )

    def with_cohort(self, cache_ref: str, cohort: "_Cohort", ours: bool = False) -> "_State":
        """This cache may now also hold documents carrying ``cohort``'s properties.

        ``ours`` marks a cohort THIS process's own executing Add to Cache froze. Any other
        cohort — a child's possible write, a contracted effect's, a caller's seed — is a
        document nobody here wrote, so it ends any proof that a removal on this path left
        the cache holding this process's own documents alone (`sealed`). Defaulting to
        False is the fail-closed direction: a cohort channel added later ends the proof
        until someone states that the write is this process's.
        """
        return _State(self.document, self.execution, self.content,
                      self.cohorts | {(cache_ref, cohort)},
                      self.sealed if ours else self.sealed - {cache_ref},
                      self.proved)

    def cohorts_of(self, cache_ref: str) -> "FrozenSet[_Cohort]":
        return frozenset(fact[1] for fact in self.cohorts if fact[0] == cache_ref)

    def with_sealed_cache(self, cache_ref: str) -> "_State":
        """This path emptied the cache: nothing a caller stored in it is still there (§7-§8)."""
        return _State(self.document, self.execution, self.content, self.cohorts,
                      self.sealed | {cache_ref}, self.proved)

    def without_content(self, cache_ref: str) -> "_State":
        """A whole-cache removal: nothing written before it is still there."""
        return _State(
            self.document,
            self.execution,
            frozenset(fact for fact in self.content if fact[0] != cache_ref),
            frozenset(fact for fact in self.cohorts if fact[0] != cache_ref),
            self.sealed,
            self.proved,
        )

    def content_of(self, cache_ref: str) -> "FrozenSet[Optional[Tuple[str, str]]]":
        return frozenset(fact[1] for fact in self.content if fact[0] == cache_ref)

    def holds_only_legacy_source_documents(self, cache_ref: str) -> bool:
        """Whether every write that may have stored documents in this cache stored documents a
        legacy ``source`` endpoint last produced (#184, correction batch 30, QA-184-s1-r29-02).

        Read off the content facts, which record that for each write. A caller's seeded content
        is set aside: each call judges those documents against the very requirement the consumer
        stated, so whether they were a legacy source's is the CALLER's question. False when no
        write this walk sees reaches the cache: whatever a retrieve then hands on — a caller's
        documents, an outside writer's — nothing here shows the legacy source produced it.
        """
        own = [fact for fact in self.content if fact[0] == cache_ref and fact[2] is not None]
        return bool(own) and all(fact[2] for fact in own)

    def establishes(self, key: StateKey) -> bool:
        compartment = (
            self.document if key[0] in _DOCUMENT_LIFETIME_SCOPES else self.execution
        )
        return key in compartment

    def entering_branch_leg(self) -> "_State":
        """State a Branch leg starts from.

        Document state SURVIVES: each leg gets its own copies of the SAME
        pre-Branch documents, so a DDP written before the branch is present on
        every copy. Execution state survives too, and additionally accumulates
        across legs — see ``collect_lineage_findings``.
        """
        return _State(self.document, self.execution, self.content, self.cohorts, self.sealed,
                      self.proved)

    def merged_with(self, other: "_State") -> "_State":
        """Meet over converging paths: only what BOTH establish survives.

        Intersection, not union. A Decision writes a property on the true arm
        only; after the merge that property is established on one path and not
        the other, so it is not established at all. Union here would be the
        single easiest way to make this whole module unsound.

        Cache CONTENT is the exception and merges by union (see ``content``):
        it records what a read may hand on, and dropping a possibility is the
        unsound direction there.

        ``sealed`` is a MUST set like the two compartments and intersects with them: a
        whole-cache removal on ONE Decision arm proves nothing about the path that took
        the other, so it never survives the meet.

        ``proved`` intersects for the same reason, and it is what makes the guarantee a
        MEET rather than a global subtraction: a key one arm establishes with a proved
        write and the other only behind a possibly-empty step is established after the
        merge and guaranteed to nobody.
        """
        return _State(
            self.document & other.document,
            self.execution & other.execution,
            self.content | other.content,
            self.cohorts | other.cohorts,
            self.sealed & other.sealed,
            self.proved & other.proved,
        )


#: Wire prefixes that identify a tracked property's SCOPE. A Decision operand
#: carries a fully-qualified ``property_id`` rather than a bare name plus a
#: scope field, so the scope has to be read off the prefix. Assuming DPP here
#: would misclassify every ``dynamicdocument.*`` operand and produce confident,
#: wrong DDP diagnostics.
_DDP_PROPERTY_PREFIX = "dynamicdocument."
_DPP_PROPERTY_PREFIX = DPP_PROPERTY_PREFIX


def _tracked_property_key(property_id: str, fallback_name) -> Optional[StateKey]:
    """The authored state a Decision ``track`` operand reads, or ``None``.

    #197: only a ``dynamicdocument.`` id reads authored state the walk models. A
    ``track`` operand never reads a dynamic PROCESS property at runtime — the
    ``process.`` spelling is refused at the parser, and the branch below is kept
    only for a caller that bypasses it — so any OTHER id (a platform tracked
    property such as ``meta.base.*``, or an unprefixed id) is no read of authored
    state. Before #197 such an id was keyed as a read of the DPP named by its
    ``property_name`` (or the whole id), so a writer of that DPP on a later Branch
    leg refused a Decision that never reads it.
    """
    if property_id.startswith(_DDP_PROPERTY_PREFIX):
        return (DDP, property_id[len(_DDP_PROPERTY_PREFIX) :])
    if property_id.startswith(_DPP_PROPERTY_PREFIX):
        return (DPP, property_id[len(_DPP_PROPERTY_PREFIX) :])
    return None


def _reads_of(semantic) -> Tuple[Tuple[StateKey, bool, bool], ...]:
    """``((scope, name), has_default, strict)`` triples a node reads.

    ``has_default`` — a read with a default cannot fail, because the default
    establishes the value. Treating a defaulted read as a hard dependency is how
    a validator rejects a payload that runs perfectly well.

    ``strict`` — whether MERE ABSENCE of a writer is a defect. Decision operands
    are deliberately NON-strict, and this is not a concession: they emit
    ``defaultValue=""`` on the wire, so an unwritten property is a well-defined
    empty string at runtime, not an error. The legacy walker encodes the same
    rule (``cache_property_lineage.LineageEvent.strict``), and the shipped
    ``control_flow`` golden depends on it — its router reads
    ``dynamicdocument.DDP_S`` that nothing writes.

    A non-strict read still fails when a writer EXISTS but is provably invisible
    (wrong document copy, later Branch leg). That case is a real authoring
    mistake: the author clearly intended the value to come from that write.
    """
    reads: List[Tuple[StateKey, bool, bool]] = []
    kind = semantic.semantic_kind

    if kind == "set_property":
        for source in semantic.source_values:
            value_type = getattr(source, "value_type", None)
            if value_type in (DDP, DPP):
                reads.append(
                    (
                        (value_type, source.property_name),
                        getattr(source, "default_value", None) is not None,
                        True,
                    )
                )
    elif kind == "decision":
        for operand in (semantic.left, semantic.right):
            value_type = getattr(operand, "value_type", None)
            if value_type == "track":
                key = _tracked_property_key(
                    operand.property_id, getattr(operand, "property_name", None)
                )
                if key is not None:
                    reads.append(
                        (key, getattr(operand, "default_value", None) is not None, False)
                    )
            elif value_type == "process":
                # #197: the process operand reads a DPP by its bare name — the same
                # non-strict Decision read the ``track process.K`` spelling
                # registered before it was refused. Without this branch the
                # operand would register NO read, and an invisible writer would
                # pass vacuously.
                reads.append(
                    ((DPP, operand.name), operand.default_value is not None, False)
                )
            elif value_type != "static":
                raise ValueError(f"unknown Decision operand value_type {value_type!r}")
    elif kind in ("cache_get", "document_cache_retrieve"):
        reads.append(((CACHE, semantic.cache_ref), False, True))

    return tuple(reads)


#: Semantic kinds that hand downstream steps DIFFERENT documents than they
#: received (#155). ONE authority, stated as data.
#:
#: LOAD-BEARING, exactly as :data:`STATE_VISIBILITY_V1` above is: the dynamic-path
#: rule reads this and nothing else, and
#: ``test_the_stream_replacing_authority_matches_the_served_contract`` asserts it
#: equals the set the served authoring contract publishes as
#: ``output_documents == "stream_replacing"``, in BOTH directions. So the rule and
#: the published answer cannot disagree — a kind added to one and not the other
#: fails that test rather than silently changing behaviour.
#:
#: Membership is UNQUALIFIED, and that is deliberate. The first version of this
#: rule qualified two entries — ``data_process`` only for split/combine, the cache
#: reads only for an all-documents load — and QA measured both qualifications
#: wrong: ``CacheGetSemanticV1`` carries no ``load_all_documents`` field at all, so
#: that branch was dead and the canonical cache read fell through fail-OPEN; and a
#: ``data_process`` running only a custom script can emit different documents just
#: as a split can. The published contract states the kinds unqualified; a
#: qualification is a second model of the same fact, and it was wrong twice in one
#: change.
DOCUMENT_STREAM_REPLACING_KINDS: FrozenSet[str] = frozenset(
    {"data_process", "message", "cache_get", "document_cache_retrieve"}
)


#: What the PLATFORM does to a document property at each step that replaces the
#: document stream — MEASURED, and keyed by `(semantic kind, step operation)`
#: because the answer is not a property of the node kind.
#:
#: The bound-path rule used to key on :data:`DOCUMENT_STREAM_REPLACING_KINDS`,
#: which answers a DIFFERENT question: does this step replace the document
#: CONTENT. That is the served contract's own question and is correctly answered
#: there. Whether the documents keep their PROPERTIES is a separate fact, and the
#: two sets differ — a Message replaces the stream and keeps the properties. The
#: rule was refusing documents the platform runs.
#:
#: Measured live before the account roll (capture `cap155-r17-ddp-survival`),
#: read off the WIRE rather than out of the emitted graph: every cell ends in a
#: connector call whose path is bound to the property, so "survives" means the
#: platform issued the request with the value in the path. One invariant held in
#: all six cells — survives iff two outbound documents iff the bound call issued
#: a request; when the property is lost the call emits nothing at all.
#:
#: `document_cache_retrieve` is not inferred from `cache_get`: both kinds lower
#: to the SAME pair of platform steps, so they cannot differ.
PROPERTY_SURVIVAL_V1: Mapping[Tuple[str, Optional[str]], str] = MappingProxyType({
    ("message", None): "survives",
    # #184 amendment 3 §7 replaced the two "lost" read cells. The r17 capture that
    # measured them wired the cache load straight into the retrieve, so the retrieve
    # never ran (ledger row E0-184-02). Measured with a separately triggered retrieve
    # (capture `cap184-retrieve-ddp-replacement` R1–R4, capture rule
    # `cache_retrieve.ddp_overlay_one_current_one_cached`): the retrieved document carries
    # the cached document's properties overlaid on the current one's, cached winning a
    # collision; `_overlay_cache_read` owns these reads, bounded to 1×1. N×M is OPEN.
    ("cache_get", None): "cache_overlay",
    ("document_cache_retrieve", None): "cache_overlay",
    # Relabelled from "lost": the r17 split cell's capture never independently
    # proved that the split and its successor executed. Still fail-closed.
    ("data_process", "split_documents"): "unproved",
    # Measured to SURVIVE for the one script exercised — which stored a brand-new
    # stream with an empty properties object and kept the property anyway, so it
    # is not carried the obvious way. Whether another script can drop it is
    # unmeasured, so the rule treats it as not surviving: a wrong "survives"
    # sends a request to the wrong resource, a wrong "lost" refuses a document
    # that runs, and only one of those is silent.
    ("data_process", "custom_scripting"): "script_dependent",
    ("data_process", "combine_documents"): "unmeasured",
})

#: Only a MEASURED survival preserves the carried set.
_PROPERTIES_SURVIVE = "survives"
#: The cache reads' verdict: neither survival nor loss, but the bounded overlay.
_CACHE_OVERLAY = "cache_overlay"


def _replacing_step_operation(semantic) -> Optional[str]:
    """The step operation this kind's answer depends on, or None if it does not.

    A node whose steps disagree yields None, which lands on "not measured to
    survive" — the fail-closed side — without needing a case of its own.
    """
    steps = getattr(semantic, "steps", None) or ()
    operations = {getattr(step, "operation", None) for step in steps}
    return next(iter(operations)) if len(operations) == 1 else None


def _discards_document_properties(semantic) -> bool:
    """Do the documents leaving this step lose their document properties?

    The question the bound-path rule needs, as opposed to the adjacent one it
    used to ask. Anything not measured to survive discards, so a kind or
    operation nobody has measured is refused rather than trusted.
    """
    if not _replaces_document_stream(semantic):
        return False
    verdict = PROPERTY_SURVIVAL_V1.get(
        (semantic.semantic_kind, _replacing_step_operation(semantic))
    )
    if verdict == _CACHE_OVERLAY:
        # Not a discard: `_overlay_cache_read` decides what the retrieved documents carry.
        return False
    return verdict != _PROPERTIES_SURVIVE


def _drop_replaced_document_keys(state: "_State", keep) -> "Tuple[_State, FrozenSet[StateKey]]":
    """The lattice state after a step whose documents do not carry the old properties (#184 A5).

    Returns ``(state without the dropped document-scoped keys, the dropped DDP keys)``.
    ``keep`` is what the replacing node itself established on the documents it emits,
    which survives its own replacement — the same exception the carried set applies.

    Before #184 only the reaching-writer map and the carried set were emptied at such
    a step; the general lattice was left alone, so an ORDINARY read of a property the
    new documents never carried validated silently and only a bound request path was
    refused. Which steps invalidate is not decided here: the caller asks
    ``_discards_document_properties``, which reads the measured property-survival
    table. A named function rather than inline code so the drop has one definition a
    test can disable to prove it is load-bearing.
    """
    dropped = frozenset(key for key in state.document if key not in keep)
    return (
        _State(state.document - dropped, state.execution, state.content, state.cohorts,
               state.sealed, state.proved),
        frozenset(key for key in dropped if key[0] == DDP),
    )


def _replaces_document_stream(semantic) -> bool:
    """Does this node hand downstream steps DIFFERENT documents than it received? (#155)

    A dynamic-path binding promises that the writer composing the path wrote it on
    the SAME document the call then sends. A step that replaces the stream breaks
    that promise silently: the new documents carry no per-document property the old
    ones had, so the request path resolves empty and addresses the wrong resource.

    Consulted ONLY by the dynamic-path rule, never by ``_State``: the general
    lineage model's treatment of document replacement is #154's and is not changed
    here, because widening it would move every DDP read in the repo rather than the
    one case whose consequence is a wrong request URL.
    """
    return semantic.semantic_kind in DOCUMENT_STREAM_REPLACING_KINDS


#: Steps that hand on exactly the documents they received, one for one. A path's
#: proved count survives them; every other step makes it unknown.
_COUNT_PRESERVING_KINDS = frozenset({
    "set_property", "message", "map", "flow_control", "notify",
    "branch", "decision", "try_catch", "stop", "return_documents", "exception",
})


# --- what a stream a step hands on keeps of the stream it received (#184 correction batches 27-28) ---
#
# ARCH-184-r3-01. `_advance_stream` builds a fresh `_Stream` in several branches, and a field the
# fresh stream does not name silently takes its default. Correction batch 20 added the carry of
# the retrieve's cache markers to ONE of those branches; the map's own branch returned first and
# dropped them, so a bound use behind a map on documents retrieved from a cache a caller shares
# was never charged to that cache, and a caller's literal path segment escaped while the
# flattened twin was refused. The carry is therefore not a line in a branch: every field of
# `_Stream` is classified here, once, and every stream a step builds from the documents it
# received goes through `_handed_on`, which applies the classification. Asserted at import that
# the classes partition `_Stream._fields`, so a field added later cannot default silently, and
# swept from the source by `test_issue_184_child_state_transfer` so a branch cannot bypass it.
#
# QA-184-s1-r27-01 (correction batch 28), the third instance of the same escape. Each class reads
# ONE of the two authorities this module holds about a step, and batch 27 keyed the carried class
# on the wrong one:
#
# - what the documents ARE — `DOCUMENT_STREAM_REPLACING_KINDS` (content) and
#   `_COUNT_PRESERVING_KINDS` (identity: exactly the documents received, one for one);
# - what the documents CARRY — `PROPERTY_SURVIVAL_V1`, measured live, read through
#   `_discards_document_properties` (the property question).
#
# The retrieved-cache markers serve property uses only, so they follow the property authority —
# the same predicate the in-process walk drops document-scoped keys by
# (`_drop_replaced_document_keys`). Keyed on identity, a connector call (not count-preserving, yet
# a step whose documents keep their properties) dropped them while the flattened twin kept the
# caller's writer across it, and a caller's literal path segment escaped again.

#: What the step itself decides: which documents it hands on and what proves their profile.
#: Authority: the step's own branch in `_advance_stream`.
_STREAM_SET_BY_THE_STEP = frozenset({"state", "identity", "origin", "origin_node"})
#: Re-applied by the walk's controller after every step from the INCOMING stream, whatever the
#: step built (`_walk_lineage`, the `stream._replace` after `_advance_stream`): the proved count,
#: the property knowledge, the native-work marker and the leg-input proof. `provably_nonempty` is
#: OR-ed there with what the step built, which is how a Data Passthrough entry establishes it, so
#: the step's own value is kept rather than the received one: carrying the received value here
#: would keep it past a producer that may return no rows. The test pins this class to the
#: keywords of that `_replace`, both ways.
#:
#: Authorities, per field. The counted fields — `count`, `provably_nonempty`, `leg_input` — read
#: the IDENTITY question (how many documents, and which ones), so they survive exactly the
#: `_COUNT_PRESERVING_KINDS` (`leg_input` less the controls) and nothing about a step's
#: properties moves them. `properties_unknown` is carried from the incoming stream and only ever
#: SET by the controller (a passthrough entry, an opaque map or script) or re-derived at a
#: retrieve, so no step can lose it. `native_kind` is amendment 1 rule 3's marker. Correction
#: batch 28 left this class and the controller unchanged.
_STREAM_SET_BY_THE_CONTROLLER = frozenset(
    {"count", "properties_unknown", "native_kind", "provably_nonempty", "leg_input"})
#: The cache the documents were retrieved from, and the caches they came out of before it —
#: the PROPERTY-channel markers. Every consumer reads them for a use of a document property: a
#: bound path riding on the documents, a DDP read, the property cohort a re-cache stores. A
#: caller's value of such a property travels on the documents exactly as far as the platform
#: keeps their properties, so these survive a step exactly when its documents keep their
#: properties — authority: `_discards_document_properties` (the measured
#: `PROPERTY_SURVIVAL_V1`), the ONE predicate the in-process walk also drops document-scoped keys
#: by, so the child's contract and its flattened twin agree on this channel by construction.
#: Dropping them past such a step discards a writer alternative (amendment 3 §7).
#:
#: Until correction batch 28 they were keyed on the identity authority (`_COUNT_PRESERVING_KINDS`)
#: on the ground that a producer's documents are not the retrieved ones and crediting a caller
#: for them would charge it for the producer's output (B21A-R3-OR-01, recorded as fail-closed).
#: That is a CONTENT argument, and the content markers (`caller_cache`, and the identity the step
#: builds) are rightly dropped there. For properties it was measured false twice: behind a map
#: (ARCH-184-r3-01) and behind a connector call (QA-184-s1-r27-01), each an escape the flattened
#: twin refused.
_STREAM_CARRIED_WITH_THE_PROPERTIES = frozenset({"retrieved_from", "retrieved_origins"})
#: The cache a CONSUMER of the retrieved payload owes: past any step that rebuilds the stream the
#: payload is no longer the cached one a caller stored (its own docstring). Only the retrieve sets
#: it; a step that hands on the stream it received UNCHANGED keeps it by not rebuilding.
#: Authority: the CONTENT question — a rebuild is a new payload, whatever its properties.
#:
#: The READ side follows the same split (correction batch 29, QA-184-s1-r28-01): this marker is
#: read only by a site that records a content (profile) requirement, and the property-channel
#: markers only by a site that answers a property question. `_caller_cached_origin` answers a
#: DDP question and read `caller_cache`, so a property use behind a Message, a map or a connector
#: call — documents that keep their properties — was reported as the child's own defect while the
#: flattened twin charged the caller. The test module sweeps every read of the three markers.
_STREAM_DROPPED_BY_A_REBUILD = frozenset({"caller_cache", "retrieved_own"})

_STREAM_FIELD_CLASSES = (
    _STREAM_SET_BY_THE_STEP,
    _STREAM_SET_BY_THE_CONTROLLER,
    _STREAM_CARRIED_WITH_THE_PROPERTIES,
    _STREAM_DROPPED_BY_A_REBUILD,
)


def _unclassified_stream_fields(fields, classes) -> Tuple[str, ...]:
    """The fields of ``fields`` that ``classes`` does not name exactly once (empty when sound)."""
    named = [name for group in classes for name in group]
    return tuple(sorted(
        {name for name in fields if named.count(name) != 1} | (set(named) - set(fields))))


if _unclassified_stream_fields(_Stream._fields, _STREAM_FIELD_CLASSES):  # pragma: no cover
    raise RuntimeError("_Stream fields not classified exactly once: {0!r}".format(
        _unclassified_stream_fields(_Stream._fields, _STREAM_FIELD_CLASSES)))


def _handed_on(semantic, received: "_Stream", built: "_Stream") -> "_Stream":
    """The stream the step ``semantic`` hands on, built as ``built`` from the ``received`` one.

    The ONE construction path for a stream a step rebuilds from the documents it received
    (ARCH-184-r3-01). The step's own fields and the controller's are ``built``'s; the
    property-channel markers are ``received``'s across a step whose documents keep their
    properties and their default across any other; the fields no rebuild keeps take their
    default.

    Takes the step's SEMANTIC, not its kind: the property authority answers per
    ``(kind, step operation)`` — a ``data_process`` is decided by what it runs — and it is the
    predicate the in-process walk drops document-scoped keys by, so the markers a child's
    contract exports and the writers its flattened twin keeps cannot disagree (correction batch
    28, QA-184-s1-r27-01). Batch 27 keyed this on `_COUNT_PRESERVING_KINDS`, the identity
    authority, and a connector call dropped the markers its own documents' properties kept.
    """
    keeps = not _discards_document_properties(semantic)
    defaults = _Stream._field_defaults
    fields = built._asdict()
    for name in _STREAM_CARRIED_WITH_THE_PROPERTIES:
        fields[name] = getattr(received, name) if keeps else defaults[name]
    for name in _STREAM_DROPPED_BY_A_REBUILD:
        fields[name] = defaults[name]
    return _Stream(**fields)


def _cohort_at_write(on_documents, writers, stream) -> "_Cohort":
    """The property cohort an executing Add to Cache stores (#184 amendment 3 §7).

    A re-cache stores documents this path RETRIEVED from another cache, and a caller of this
    process may have stored some of them there. Whatever property those documents carry may
    therefore be a caller's, including one this process never writes and so has no key for —
    and a later retrieve of THIS cache hands exactly those documents on. The attribution
    travels on the same carrier every other caller-cache obligation uses, the
    `CALLER_CACHE_WRITER` alternative, under the key no authored property can spell
    (`CACHE_TRANSFER_UNPROVED`): "any property these documents carry may have come from that
    cache". Recorded per cache the documents came out of, the immediate one and the ones it
    inherited, each already filtered through `_caller_documents_may_reach` at the retrieve
    that took them out.

    Without it a use of a property off the re-cache had no cache to name: the child that
    re-caches its caller's documents without reading the property first was refused for every
    caller with a contract naming nothing to satisfy (W21A-01), and its twin that empties the
    re-cache target first admitted a caller whose documents lacked the property (B21A-R2-FO-01).
    """
    guaranteed = frozenset(key for key in on_documents if key[0] == DDP)
    named = guaranteed | frozenset(key for key in writers if key[0] == DDP)
    return _cohort(
        guaranteed=guaranteed,
        possible=None if stream.properties_unknown else named,
        alternatives=frozenset(
            (key, token)
            for key in named
            for token in (writers.get(key) or (UNKNOWN_WRITER,))
        ),
        count=stream.count,
        # The caches THESE documents came out of: the retrieve that handed them on, and the ones
        # it inherited from the cohort it read. Each was filtered through
        # `_caller_documents_may_reach` where the documents were taken out of that cache, and is
        # never re-asked afterwards — a removal after a retrieve takes nothing out of documents
        # already retrieved. The factory turns them into the alternative they are read back on.
        origins=(
            ({stream.retrieved_from} - {None}) | set(stream.retrieved_origins)
            if stream is not None else ()
        ),
    )


def _overlay_cache_read(semantic, state, writers, on_documents, invalidated, stream):
    """A TRIGGERED all-document retrieve, over every cohort the cache may hold (#184 amendment 3 §7).

    For the attested one-current/one-cached case the retrieved document is the cached
    payload, carrying the cached properties overlaid on the current ones: cached wins
    a collision, and a current-only name survives. Beyond that bound, measured only as
    1×1, a current property is NOT carried. Returns ``(state, writers, on_documents,
    invalidated, count)``.

    - Guarantees: the meet over every possible cohort. A current key joins only
      under the proved singleton.
    - Writer alternatives: definite cached presence selects the cached writers,
      definite absence selects the current ones, and possible presence keeps both
      plus unknown provenance. A bound path must pass for EVERY alternative.
    - Invalidation: every document property the path carried and the read does not
      guarantee, plus ``CACHE_TRANSFER_UNPROVED`` — an unmet read past a retrieve is
      missing transfer proof, never sibling-scope leakage.
    """
    cohorts = set(state.cohorts_of(semantic.cache_ref))
    if getattr(semantic, "external_writer", False):
        cohorts.add(UNKNOWN_COHORT)
    current = frozenset(key for key in on_documents if key[0] == DDP)
    singleton = (
        stream.count == COUNT_ONE
        and len(cohorts) == 1
        and next(iter(cohorts)).count == COUNT_ONE
    )
    carried_current = current if singleton else frozenset()
    if cohorts:
        guaranteed = frozenset.intersection(*(c.guaranteed | carried_current for c in cohorts))
    else:
        guaranteed = frozenset()

    def cached_tokens(cohort, key):
        tokens = {token for held, token in cohort.alternatives if held == key}
        return tokens or {UNKNOWN_WRITER}

    def current_tokens(key):
        return set(writers.get(key) or (UNKNOWN_WRITER,))

    carried_writers = {}
    for key in guaranteed:
        tokens = set()
        for cohort in cohorts:
            if key in cohort.guaranteed:
                tokens |= cached_tokens(cohort, key)
            elif cohort.possible is None or key in cohort.possible:
                # possible presence: the cached value may or may not override
                tokens |= cached_tokens(cohort, key) | current_tokens(key) | {UNKNOWN_WRITER}
            else:
                # definite cached absence: the current value survives the overlay
                tokens |= current_tokens(key)
        carried_writers[key] = tuple(sorted(tokens))

    writers = {key: value for key, value in writers.items() if key[0] != DDP}
    writers.update(carried_writers)
    before = current | frozenset(key for key in state.document if key[0] == DDP)
    state = _State(
        frozenset(key for key in state.document if key[0] != DDP) | guaranteed,
        state.execution,
        state.content,
        state.cohorts,
        # A retrieve READS the cache. It stores nothing, so it lets no foreign document
        # into one this path emptied: the seal crosses it like the execution state does.
        state.sealed,
        # ... and so does the proof behind each execution-scoped key: a retrieve un-writes
        # nothing, so a write that already ran on this path still ran.
        state.proved,
    )
    count = next(iter(cohorts)).count if len(cohorts) == 1 else COUNT_UNKNOWN
    invalidated = invalidated | (before - guaranteed) | {CACHE_TRANSFER_UNPROVED}
    return state, writers, guaranteed, invalidated, count


def _writes_of(semantic) -> Tuple[StateKey, ...]:
    """State keys a node definitely establishes."""
    kind = semantic.semantic_kind
    if kind == "set_property":
        return ((semantic.scope, semantic.name),)
    if kind == "cache_put":
        return ((CACHE, semantic.cache_ref),)
    return ()


def _trusted_effects(
    semantic, capabilities: ProcessIRValidationCapabilitiesV1
) -> Tuple[StateEffectV1, ...]:
    """Typed contracts covering this node, if the caller supplied any."""
    kind = semantic.semantic_kind
    found: List[StateEffectV1] = []
    if kind == "map":
        effect = capabilities.map_effect(semantic.map_ref)
        if effect is not None:
            found.append(effect)
    elif kind == "process_call":
        effect = capabilities.subprocess_effect(semantic.process_ref)
        if effect is not None:
            found.append(effect)
    elif kind == "data_process":
        for step in semantic.steps:
            if getattr(step, "operation", None) != "custom_scripting":
                continue
            effect = capabilities.script_effect(step.language, step.script)
            if effect is not None:
                found.append(effect)
    return tuple(found)


def _establishes_downstream(semantic) -> bool:
    """Whether this node's contract writes prove anything to a later reader.

    False for a fire-and-forget `process_call`: it may still be running. The
    predicate lives HERE, on its own, because THREE consumers ask the question
    and a rule applied to only one of them is not a rule.

    It first shipped inside the main traversal alone. `_leg_write_index` and
    `_written_anywhere` kept counting the async write, and because both feed the
    diagnostic CHOICE, a non-strict Decision operand — clean on its own, since an
    unwritten `track` operand is a defined empty string on the wire — became a
    BLOCKING `…BRANCH_ORDER_INVALID` the moment a summary was attached to an
    unrelated `wait=False` child. Adding a contract that establishes nothing
    turned a valid payload into a rejected one.
    """
    return not (
        semantic.semantic_kind == "process_call"
        and not getattr(semantic, "wait", True)
    )


#: The entry forms the server derives a contract for: only they can guarantee anything.
_DERIVED_ENTRY_FORMS = frozenset({"scheduled", "passthrough"})


def _awaited_guarantee(semantic, contract) -> Tuple[StateKey, ...]:
    """What a call's derived child contract guarantees, asked without a path (#184 amendment 1 rule 7).

    A waited, successfully completed child establishes its guarantees. A call that does
    not wait, or that continues after the child fails (``abort_on_error`` false), only
    possibly wrote them. The two indexes, which have no path, ask this half; the
    traversal asks `_child_guarantee`, which adds the path's proof that the child ran.
    """
    if contract is None or contract.entry_form not in _DERIVED_ENTRY_FORMS:
        return ()
    if not _waits_and_aborts(semantic):
        return ()
    return tuple((key[0], key[1]) for key in contract.guaranteed_state)


def _waits_and_aborts(semantic) -> bool:
    """Whether the caller runs on only after the child completed NORMALLY (#184 amendment 1 rule 7).

    The one predicate behind both the awaited guarantee and the #187 replay gate: a call that does not
    wait may still be running, and one that continues after the child fails may have left anything the
    child wrote before failing."""
    return bool(getattr(semantic, "wait", False) and getattr(semantic, "abort_on_error", False))


class _ReplaySession:
    """#187: one validation run's replay state — a plain container, so a source mutant's walk uses it as is.

    ``programs``: program id -> `ChildLineageProgramV1`, off the walked root's capabilities. ``loaded``: program id
    -> (prepared child, its own validation context in canonical cache spelling). ``standalone``: program id -> the
    dedup keys of the profile findings the child's own validation reports. ``results``: a completed replay, by its
    complete input. No program calls back into one being replayed: programs exist only for roots outside every call
    cycle (`process_ir_effects._call_graph`). ``depth``: how many child walks this run is inside; every
    `_REPLAY_LEVELS_PER_STACK`-th one runs on a fresh stack (`_nested_walk`), so no depth is cut short.
    """

    __slots__ = ("programs", "loaded", "standalone", "results", "depth")

    def __init__(self, capabilities) -> None:
        self.programs = {item.program_id: item for item in capabilities.child_lineage_programs}
        self.loaded: Dict[str, tuple] = {}
        self.standalone: Dict[str, FrozenSet] = {}
        self.results: Dict[tuple, object] = {}
        self.depth = 0


#: #187: how many nested replay walks share one thread's stack. Each level is a nested Python walk (about five
#: frames), so a chain of covered calls would otherwise raise RecursionError (CDX-187-r1-02); a depth BOUND that
#: fell back to the contract past it admitted, past it, what the twin refuses (QA-187-r3-02). Python counts
#: recursion per thread, so each block of levels continues on a fresh one and every depth replays.
_REPLAY_LEVELS_PER_STACK = 24


def _nested_walk(session, *args, **kwargs) -> "LineageWalkV1":
    """#187: one child walk a level deeper in ``session`` — on this stack, or on a fresh thread's at every
    `_REPLAY_LEVELS_PER_STACK`-th level. The caller waits for it, so the session is never used concurrently."""
    session.depth += 1
    try:
        if session.depth % _REPLAY_LEVELS_PER_STACK:
            return _walk_lineage(*args, **kwargs)
        outcome: Dict[str, object] = {}

        def _run() -> None:
            try:
                outcome["walk"] = _walk_lineage(*args, **kwargs)
            except BaseException as exc:  # re-raised on the caller's stack below
                outcome["error"] = exc

        worker = threading.Thread(target=_run, name="process-ir-replay", daemon=True)
        worker.start()
        worker.join()
        if "error" in outcome:
            raise outcome["error"]
        return outcome["walk"]
    finally:
        session.depth -= 1


class _ReplayOutcome(NamedTuple):
    """What one covered call adds (#187): the state the child's walk left, and whether that walk found a
    profile mismatch its own validation does not report — one that exists because of THIS caller's facts."""

    after: "_State"
    new_profile_mismatch: bool


#: #187: the caller-assumption seeds a replay context clears — a replay starts from the caller's actual state.
_CALLER_SEEDS = ("established_at_entry", "caller_supplied_writers", "caller_cache_contents",
                 "caller_cache_cohorts", "caller_judged_read_sites")


def _load_replay_program(session: "_ReplaySession", program_id: str, symbols) -> Optional[tuple]:
    """``(prepared child, its own validation context)`` for a program, prepared against the WALKED table, or None.

    None — the call falls back to its contract — when a reference of the child does not resolve in that table:
    a replay never guesses an identity."""
    if program_id in session.loaded:
        return session.loaded[program_id]
    import json

    from ....models.process_ir import iter_component_refs, parse_process_ir_v1
    from .context import prepare_validation_context

    program = session.programs[program_id]
    loaded = None
    child_ir = parse_process_ir_v1(json.loads(program.ir_canonical_json))
    known = {symbol.ref for symbol in symbols.symbols}
    if all(ref in known for _path, ref in iter_component_refs(child_ir, "process_ir") if ref.startswith("$ref:")):
        child = prepare_validation_context(child_ir, symbols)
        own = ProcessIRValidationCapabilitiesV1.model_validate_json(program.capabilities_canonical_json)
        loaded = (child, canonical_cache_capabilities(own, canonical_cache_refs(child.symbols)))
    session.loaded[program_id] = loaded
    return loaded


def _apply_replay(state: "_State", after: "_State") -> "_State":
    """The caller's state after a covered call (#187): its caches HOLD what the child's walk left in them.

    ``content`` is the child continuation's — REPLACED, not unioned, so a removal the child proved runs is seen
    exactly as the twin sees it. The property cohorts a cache may hold stay the contract's, applied by
    `_discharge_child_contract` exactly as for a call that is not replayed — a child's cohorts name writers by node
    ids of its own walk, and a cohort cannot tell a child's write from the caller's entry. Which caches a later step
    may read and whether this path sealed them are the walk's too, taken after the contract's removals
    (`_with_replayed_walk_facts`)."""
    return _State(state.document, state.execution, after.content, state.cohorts, state.sealed, state.proved)


def _with_replayed_walk_facts(state: "_State", after: "_State") -> "_State":
    """A covered call's cache AVAILABILITY and SEAL are the child walk's (#187, architect evaluation 1).

    ``execution`` answers the in-process question — may a later step read this cache — and the replayed walk IS
    the in-process walk the flattened twin runs, so which caches a later step here may read is exactly what the
    child's continuation left readable: a write behind a step that may hand on no documents makes a cache
    readable in-process, and a removal the walk saw makes it unreadable. Only cache keys: a child's DPP keys
    keep the contract's establishment. ``proved`` — what every normal completion guaranteed (#184 amendment 1
    rule 7) — stays the contract's, applied after this; a proved key is kept readable, since a guarantee is a
    write that ran.

    ``sealed`` — this path emptied the cache and only documents of THIS execution entered it since — is the
    walk's for the same reason: the replay starts from this caller's seal, and the twin's single walk never
    withdraws it for a write the child makes, since the child's documents are this execution's, not a caller's.
    Keeping the contract's withdrawal handed the judgment of a copy after a proved removal and a covered refill
    to callers that cannot see the removal: an unwaited caller admitted what the twin refuses (#187 blast radius,
    `c187_deferral`)."""
    return _State(
        state.document,
        frozenset(key for key in state.execution if key[0] != CACHE)
        | frozenset(key for key in after.execution if key[0] == CACHE)
        | frozenset(key for key in state.proved if key[0] == CACHE),
        state.content, state.cohorts, after.sealed, state.proved)


def _after_zero_or_more_runs(current: "_State", after: "_State") -> "_State":
    """One step of a No Data child's repeated runs (#187): ``current`` (no further run) joined with one more run.

    The same rule the single walk applies to a step that may run on no documents, so the iterated replay hands the
    boundary the walk's facts exactly as one run does (`_with_replayed_walk_facts`). CACHE availability is the
    run's: a write that may run makes a cache readable in-process and a removal that may run unestablishes it —
    so meeting it with the zero-run arm withdrew every cache the child writes (#187 Stage-2 fix-only round,
    `CDX-187-r7-01`). Content is the union of the runs; the seal and the every-completion proofs are MUST sets and
    meet with the zero-run arm, since a run that may not happen proves nothing."""
    joined = current.merged_with(_State(current.document, after.execution, after.content, current.cohorts,
                                        after.sealed, after.proved))
    return _State(
        joined.document,
        frozenset(key for key in joined.execution if key[0] != CACHE)
        | frozenset(key for key in after.execution if key[0] == CACHE),
        joined.content, joined.cohorts, joined.sealed, joined.proved)


def _replay_once(session, program_id, child, replay_capabilities, state, stream, legacy, standalone):
    """One run of a child's walk from the caller's state, memoized on its complete input; None when the run is
    not one a caller may trust (#187 post-gate): its profile proof stood down, or it left a write in flight."""
    key = None
    try:
        key = (program_id, replay_capabilities.called_by_a_root, state.execution, state.proved, state.content,
               state.cohorts, state.sealed, stream, legacy)
        hash(key)
    except TypeError:
        key = None
    if key is not None and key in session.results:
        return session.results[key]
    continuation: List[_State] = []
    walk = _nested_walk(session, child, replay_capabilities, _session=session, _entry=(state, stream, legacy),
                        _continuation=continuation)
    outcome = None
    if walk.profile_proof and not walk.unwaited_cache_writes and not walk.unwaited_writes_of_an_unknown_cache:
        outcome = _ReplayOutcome(continuation[-1], any(
            item.code == PROCESS_IR_SEMANTIC_PROFILE_MISMATCH and item.dedup_key() not in standalone
            for item in walk.findings))
    if key is not None:
        session.results[key] = outcome
    return outcome


def _standalone_profile_keys(session, program_id, child, own_capabilities) -> FrozenSet:
    """The profile findings the child's OWN validation reports (#187): a replay reports at the call only what it
    finds beyond these, so a child's intrinsic finding is never repeated at its callers."""
    if program_id not in session.standalone:
        walk = _nested_walk(session, child, own_capabilities, _session=session)
        session.standalone[program_id] = frozenset(
            item.dedup_key() for item in walk.findings if item.code == PROCESS_IR_SEMANTIC_PROFILE_MISMATCH)
    return session.standalone[program_id]


def _child_guarantee(semantic, contract, stream) -> Tuple[StateKey, ...]:
    """What a call on THIS path establishes for later paths (#184 amendment 1 rule 7, amendment 3 §8).

    The awaited guarantee, and only on a path that provably runs the child: exactly one
    document reaches the call. A path that may carry none runs a No Data child zero
    times and may never run a passthrough child, so its completion promises nothing.
    """
    if stream.state == STREAM_ABSENT or stream.count != COUNT_ONE:
        return ()
    return _awaited_guarantee(semantic, contract)


def _path_provably_runs(stream) -> bool:
    """Whether a write on THIS path is proved to execute at all (#184 amendment 1 rule 7).

    What a child GUARANTEES its caller is what every normal completion establishes, and a
    completion that skipped the writer establishes nothing. A step whose documents may be
    zero — a connector call that returns no rows, a retrieve of a cache that may be empty —
    hands the steps behind it nothing to run on, so the process still completes normally
    with the write never made. Amendment 1 rule 7 heads its paragraph "Child state changes
    need conservative transfer" and says a waited child MAY establish guarantees; exporting
    one the path cannot prove is not conservative, so those writes are withheld.

    Deliberately NOT the same predicate as `_child_guarantee`'s, which asks the CALLER's
    path for exactly one document. The two ask different questions and the answers differ
    for one state: at a call, `count == one` is what proves the child runs at all, because a
    No Data child runs once per arriving document and a passthrough child needs a non-empty
    group. INSIDE a process the question is only whether documents reach the step, so the
    caller's group — proved non-empty by the very gate at that call, and of a size no child
    can know — runs everything behind the entry. Answering the inside question with the call
    gate would withhold every passthrough child's guarantee, which capture
    `cap184-dpp-both-ways` measures crossing the boundary for BOTH entry forms.

    Asked of what it is ABOUT — may the documents in front of this write be zero — and not
    of the stream's STATE. Reading the state named the passthrough entry itself, so any
    stream-replacing step destroyed the proof: a Message, which `_COUNT_PRESERVING_KINDS`
    declares hands on exactly the documents it received and so cannot reduce a group to
    zero, withdrew the guarantee for a Data Passthrough child while its No Data twin kept it
    — same steps, same write, opposite answers, and the caller of the passthrough form was
    refused a composition that always sets the key at runtime (round r19b). Both carriers of
    non-emptiness are therefore read here: the proved singleton, and `provably_nonempty`,
    which the controller carries across count-preserving steps and no other kind.
    """
    if stream.state == STREAM_ABSENT:
        return False
    return stream.count == COUNT_ONE or stream.provably_nonempty


def _removal_runs_before_anything_after_it(stream) -> bool:
    """Whether a whole-cache removal on THIS path has run whenever anything that can observe it runs (#184 amendment 3 §7-§8).

    THE proof a removal's permissive half rests on — clearing what the cache may hold, and
    sealing it — asked once per removal and threaded to both places the removal is applied.
    It is a different question from `_path_provably_runs`, which asks whether EVERY NORMAL
    COMPLETION made a write and so decides what crosses the boundary. A removal's MAY-set
    clear and its seal cross no boundary; they are read only by what executes AFTER the
    removal in the same run, so the removal needs to be proved only relative to that.

    What can execute after a removal is bounded by the model itself. A whole-cache removal is
    only ever the terminal of a Branch leg; nothing follows a Branch (no continuation after a
    control node), and no Branch sits inside another (the nesting bound refuses a Branch below
    a Branch at any depth). So the only steps a removal's effect can reach are the LATER legs
    of its own Branch. Every leg of a Branch receives the same documents, a leg that receives
    none runs nothing, and the legs run in order. Hence:

    - where the walk proves the removal runs at all (`_path_provably_runs`), it has run before
      every later leg; and
    - where the documents reaching it are still exactly the Branch's input to its leg
      (`_Stream.leg_input`: nothing on the leg but steps that hand on exactly the documents
      they received), it runs whenever that input is non-empty — which is exactly when any
      later leg runs at all.

    Without the second half a removal behind a producer that feeds the WHOLE Branch — a GET in
    front of it, on a scheduled root, a passthrough root or a Decision arm — was read as
    possibly skipped, so a document stored in an earlier leg was kept as possibly reaching a
    later leg's use, and the use was refused although the runtime cannot reach it
    (correction batch 21a's own over-refusal). A removal behind a producer OF ITS OWN leg is
    still unproved: that producer may return no rows while the later legs run.
    """
    return _path_provably_runs(stream) or stream.leg_input


def _retrieve_of_a_proved_cache(semantic, state: "_State") -> bool:
    """Whether a retrieve hands on AT LEAST ONE document (#184 amendment 1 rule 7).

    A retrieve is the other step this path can prove non-empty, and the walk already holds
    the proof: ``_State.proved`` carries ``(CACHE, ref)`` exactly when an Add to Cache the
    walk proved would RUN stored documents in that cache and nothing since has taken them
    away. A removal on this path drops the key (`_without_cache_establishment`), a call that
    MAY remove the cache drops it at the call, and the meet intersects it — so the key is
    there only while this path's own proved fill still stands.

    Asked because the general rule — a step that is not count-preserving ends the
    proof — is right for a PRODUCER, whose rows may be zero, and wrong here. A write behind
    a retrieve of a cache an earlier leg provably filled runs on every normal completion, so
    withholding its guarantee refused a composition the server admitted before the carry
    existed, in the Data Passthrough form only: the No Data twin's proof rides ``count``,
    which a passthrough entry never sets to ``COUNT_ONE`` — the same one-rule-both-entry-
    forms asymmetry the carry was added to remove, reappearing on the cache channel
    (round r19c). A retrieve of a cache NOTHING proved filled still proves nothing: only a
    caller may have stored documents there, and the served sentence's "a retrieve of a cache
    that may be empty" is exactly that case.

    Not narrowed further for a declared external writer. That channel states cache WRITES,
    never removals, so it can only add documents to the cache this path proved it filled;
    a remover this walk cannot see is outside the model for every cache alike, and the
    establishment compartment beside this one already rests on the same stance.
    """
    if semantic.semantic_kind not in TRIGGERED_REPLACEMENT_SEMANTIC_KINDS:
        return False
    cache_ref = getattr(semantic, "cache_ref", None)
    return cache_ref is not None and (CACHE, cache_ref) in state.proved


def _caller_cached_origin(key, stream, invalidated) -> Optional[str]:
    """The cache a caller may have filled that an UNMET document property read here depends on (#184 amendment 3 §7-§8).

    Past a triggered retrieve the documents are the cached ones, so a document property
    the retrieve did not guarantee can come only from what was stored with them. When a
    caller's documents may be in that cache (the stream's `retrieved_from`, set from
    `_caller_documents_may_reach` at the retrieve), the read is a cached-property requirement
    of that caller, proved at each call, and never a read of the caller's own state or
    documents. None for any other read. A read the retrieve DID prove owes its callers
    through the `CALLER_CACHE_WRITER` alternative instead.

    A PROPERTY question — a DDP key, asked for a binding, an ordinary read, a child's required
    read, a declared read, or a non-strict read no writer here can fail (correction batch 30) —
    so it reads the PROPERTY-channel marker, which survives exactly the
    steps whose documents keep their properties (`_handed_on`, the measured property authority).
    Until correction batch 29 it read `caller_cache`, the CONTENT marker every rebuild drops: past
    a Message, a map or a connector call the property still rode on the caller's documents, but
    the use was reported as the child's own defect — a dynamic-X caller was refused in the child
    and a literal one was blamed on the child's binding, while the flattened twin admitted the
    first and refused the second at the caller's literal segment (QA-184-s1-r28-01). Both markers
    carry the same `_caller_documents_may_reach` answer at the retrieve, so this is not a
    fallback between them: the property channel is the one authority for this question.

    The caches the documents came out of BEFORE that retrieve (`retrieved_origins`) are not part
    of the answer: every caller of this function passes them on as ``origins``, and each consumer
    already records the same cached-property row per origin (`_classify_unmet_read`,
    `_check_bound_key`, `_check_one_writer`), so naming them here would only repeat those rows.
    """
    if key[0] != DDP or stream is None or stream.retrieved_from is None:
        return None
    if CACHE_TRANSFER_UNPROVED not in invalidated:
        return None
    return stream.retrieved_from


def _nonstrict_read_can_fail(
    prepared: PreparedProcessValidationV1,
    key: StateKey,
    capabilities: ProcessIRValidationCapabilitiesV1,
) -> bool:
    """Whether a NON-strict read can fail at all, given who writes the key.

    A non-strict reader (a Decision operand) tolerates ABSENCE — the wire
    carries `defaultValue=""` — but not a writer that exists somewhere it can
    never see. Which writers count depends on the scope, and conflating the two
    is what made an async summary reject a valid payload:

    * **DDP** — a write on a DIFFERENT document copy can never reach this
      reader. That is not absence, it is a structural mistake, and it holds
      whether or not the writer is fire-and-forget. ANY write counts.
    * **DPP / cache** — execution-scoped. A fire-and-forget child may or may not
      have run, which is indistinguishable from absence, and absence is exactly
      what this reader tolerates. Only ESTABLISHING writes count.

    Asked of the process the read is in AND, for a called child's non-strict cached read, of
    each caller at its call (correction batch 30, QA-184-s1-r29-01): the child's contract carries
    the read (`ChildEntryContractV1.nonstrict_cached_reads`), and the call asks THIS predicate of
    its own process, which is the writer set the flattened twin's walk would ask it of.
    """
    if key[0] == DDP:
        return _written_anywhere(prepared, key, capabilities)
    return _established_anywhere(prepared, key, capabilities)


def _established_anywhere(
    prepared: PreparedProcessValidationV1,
    key: StateKey,
    capabilities: ProcessIRValidationCapabilitiesV1,
) -> bool:
    """Whether any node writes ``key`` in a way that can ESTABLISH it.

    Differs from `_written_anywhere` in excluding a fire-and-forget
    `process_call`'s declared writes — it may still be running, so it proves
    nothing to a reader — and in counting what a derived child contract guarantees
    a call that waits and aborts on error (#184 amendment 1 rule 7). Read off
    `_keys_established_anywhere`, the one establishing-writer set.
    """
    return key in _keys_established_anywhere(prepared, capabilities)


def _keys_established_anywhere(
    prepared: PreparedProcessValidationV1,
    capabilities: ProcessIRValidationCapabilitiesV1 = DEFAULT_VALIDATION_CAPABILITIES,
) -> FrozenSet[StateKey]:
    """Every key some node of this process — or a process it waits for — writes in a way that can ESTABLISH it.

    THE writer set the execution-scoped "an establishing writer exists" rule is asked of
    (`_established_anywhere`), and the one a child contract exports as its establishing
    execution-state writes (`ChildEntryContractV1.establishing_execution_state_writes`), so a
    caller and its flattened twin count the same writers by construction (#186). A waited call to
    a derived child counts the child's own establishing execution-state writes, conditional ones
    included — the twin holds those writers as its own nodes, which count wherever they stand —
    and what the child guarantees a call that also aborts on error. A call nobody waits for counts
    nothing: it may still be running.
    """
    established: Set[StateKey] = set()
    for node in prepared.cfg.nodes:
        established.update(_writes_of(node.semantic))
        if not _establishes_downstream(node.semantic):
            continue
        for effect in _trusted_effects(node.semantic, capabilities):
            established.update((k[0], k[1]) for k in effect.writes)
        if node.semantic.semantic_kind == "process_call":
            contract = capabilities.child_entry_contract(node.semantic.process_ref)
            established.update(_awaited_guarantee(node.semantic, contract))
            if contract is not None:
                established.update((key[0], key[1]) for key in contract.establishing_execution_state_writes)
    return frozenset(established)


def _opaque_reason(
    semantic, capabilities: ProcessIRValidationCapabilitiesV1
) -> Optional[str]:
    """Why a node's state effects are unknown, if they are.

    A node covered by a typed contract is NOT opaque — that is the entire point
    of the contract. Returned as a closed evidence token, never as the map ref
    or the script text.
    """
    kind = semantic.semantic_kind
    if kind == "map":
        return None if capabilities.map_effect(semantic.map_ref) else "map"
    if kind == "process_call":
        if capabilities.subprocess_effect(semantic.process_ref):
            return None
        # #184 amendment 3 §8: a derived child whose every state effect is known is not
        # opaque either: its contract states what it may change and what it guarantees.
        contract = capabilities.child_entry_contract(semantic.process_ref)
        return None if contract is not None and contract.state_known else "subprocess"
    if kind == "data_process":
        for step in semantic.steps:
            if getattr(step, "operation", None) != "custom_scripting":
                continue
            if capabilities.script_effect(step.language, step.script) is None:
                return "script"
    return None


def _relied_on_writes_exact(refs, staged, read_caches) -> List[Optional[str]]:
    """``refs`` with each write requirement of a staged cache this walk reads again made exact (#186, review r16).

    The write records the declared profile as the cache's content, so a later read of the cache proves it; that proof
    holds only if the handed documents carried that profile, so a read cache keeps the exact requirement it had before
    the write marker existed. A cache never read is a write the twin judges by the write rule alone.
    """
    refs = list(refs)
    for position, cache_ref, declared_ref in staged:
        if cache_ref in read_caches and refs[position] == CACHE_WRITE_REQUIREMENT_PREFIX + declared_ref:
            refs[position] = declared_ref
    return refs


def _caches_a_call_may_write(cache_refs, contract) -> Tuple[str, ...]:
    """The caches one call may leave holding content this process cannot see (#184).

    A child whose cache writes are known names every cache it writes, its own children's
    included, and each is marked whether or not this process names it: a forwarding
    process that names no cache still hands a later call a cache an earlier call appended
    to (Stage-2 review round r2). Only a cache step writes a cache, so a child whose
    other effects are unknown still names them all. Any other child may write every cache
    this process can observe. Cache refs are canonical here, one spelling per component,
    so equality is identity.
    """
    if contract is not None and (contract.state_known or contract.cache_writes_known):
        return tuple(sorted({key[1] for key in contract.mutated_state if key[0] == CACHE}))
    return tuple(cache_refs)


def _without_cache_establishment(state: "_State", cache_ref: str) -> "_State":
    """The state with this cache no longer ESTABLISHED (#184 amendment 3 §8).

    A cache is established by a write that put documents in it. Once they can all be
    gone, a later read of it is a read of a cache nothing this path filled, whatever was
    written before — so the establishment goes and `CACHE_WRITER_MISSING` stands again.

    Content and cohorts are deliberately untouched: they are MAY sets, and a removal that
    only MAY have happened leaves the cache possibly holding exactly what it held. That is
    the removal a CALL may have made, and equally one on this path the walk does not prove
    runs; `_after_a_whole_cache_removal` clears the two MAY sets only for a proved one.
    """
    return _State(
        state.document,
        frozenset(key for key in state.execution if key != (CACHE, cache_ref)),
        state.content,
        state.cohorts,
        state.sealed,
        # The proof goes with the establishment it was a proof OF. Keeping it would let a
        # path that filled the cache on a proved path, emptied it, and refilled it behind a
        # possibly-empty step guarantee a cache that may be empty at exit.
        frozenset(key for key in state.proved if key != (CACHE, cache_ref)),
    )


def _after_a_whole_cache_removal(state: "_State", cache_ref: str, proved_to_run: bool) -> "_State":
    """A whole-cache removal on THIS path: what it takes away depends on whether it runs.

    The establishment always goes. Clearing only content and cohorts left the cache
    established by a write the removal had already undone, so a later read of it was
    admitted — and, once a child's contract carried what it guarantees, a parent's read of
    a cache its child's own final leg removed was admitted too (amendment 3 §8: a terminal
    remove invalidates execution-cache guarantees even though it emits no documents). The
    walk's meet over normal exits then answers both: a path that removes ends with the
    cache unestablished, so no guarantee crosses the boundary for it.

    Content and cohorts go, and the cache is SEALED on this path (amendment 3 §7-§8), ONLY
    when the walk proves the removal runs. Then every document stored in it before is gone
    — a caller's included — so until something lets a foreign one back in, the only
    documents it can hold are this process's own writes, which each call of this process
    judges for itself. That is the one way the walk can answer "can a document this process
    did not write reach that cache" with no.

    A guarantee and a possibility take OPPOSITE directions from the same doubt, which is
    why one proof gates exactly the permissive half. A removal standing behind a step that
    may hand on zero documents never executes on that run while the process still completes
    normally (round r19), so after it the cache is the meet of "it ran" and "it was
    skipped". Its GUARANTEES clear either way: a removal that may run may empty the cache.
    Its POSSIBILITIES survive: content and cohorts are MAY sets, converge by union, and the
    skipped run still holds every document written before — amendment 3 §7: "Never discard
    an inconvenient writer alternative". Clearing them at an unproved removal admitted a
    literal path segment stored before it, in one process, while the same legs without the
    removal were refused (correction batch 21a). And the seal is the most permissive consumer
    of all — it stops charging a caller for documents it says are gone — so it needs the
    same proof.

    ``proved_to_run`` is `_removal_runs_before_anything_after_it`: proved relative to what can
    observe the removal, which is only ever the later legs of its own Branch. A removal behind
    a producer feeding the whole Branch runs whenever any later leg does; one behind a producer
    of its own leg does not.
    """
    if not proved_to_run:
        return _without_cache_establishment(state, cache_ref)
    after = _without_cache_establishment(state.without_content(cache_ref), cache_ref)
    return after.with_sealed_cache(cache_ref)


def _seeds_an_unknown_cohort(cache_ref: str, cohort_names) -> bool:
    """Whether a caller-filled cache enters the child with an UNKNOWN cohort (#184 §7-§8).

    A caller's cache seeds one cohort per cache. When the child's own contract names
    properties of that cache, the seeded cohort IS those properties and an unknown one
    beside it would be a second, weaker possibility the retrieve overlay then meets with
    — un-proving what the contract just proved, because cohorts are a MAY set and
    `_State.with_cohort` unions. A cache the contract states no property of keeps the
    unknown cohort: nothing says what a caller stored there.

    Load-bearing for a cache carrying BOTH a content requirement and a cached-property
    requirement: the content seed alone would otherwise leave the stale unknown cohort
    behind and refuse the child's bound path.
    """
    return cache_ref not in cohort_names


def proved_removals(contract) -> Tuple[str, ...]:
    """Every whole-cache removal ONE child contract PROVES (#184 amendment 3 §8).

    THE rule, and the only place the compiler reads `removed_caches`: a removal list is an
    EXISTENCE claim — the walk proved these happen — while `mutated_state` beside it is a
    COMPLETENESS claim — nothing else is written. The two fail in OPPOSITE directions, so
    what a call cannot know blanks the second and must never blank the first. Gated on the
    contract existing and on nothing else: a child with no derivable contract proves no
    removal, and unknowability is answered on the write side, where
    `_caches_a_call_may_write` records it as an unknown possibility.

    Stated once because the same defect class was patched per site. The child's own body
    was ungated first (correction batch 18); the INHERITANCE hop in
    `derive_child_entry_facts` stayed inside the write-completeness gate, so a process that
    only FORWARDED the call dropped a removal its own child proved — and a parent that
    filled that cache, called the forwarder and read the cache afterwards was admitted,
    while the identical composition one hop closer was refused (Stage-2 review round r18).
    Every site now asks this function, so there is no site left to gate differently.
    """
    if contract is None:
        return ()
    return tuple(contract.removed_caches)


def _caches_a_call_may_remove(cache_refs, contract) -> Tuple[str, ...]:
    """The caches one call may leave EMPTY, however they were filled (#184 amendment 3 §8).

    The removal counterpart of `_caches_a_call_may_write`: a child whose cache writes are
    known names every cache it or its own children may remove.

    A child whose cache writes are NOT all known names none — a removal is un-established
    only where the walk proves one. Unknowability is answered on the write side instead,
    as the plan states for these summaries: "Whole-cache removal clears these summaries.
    Possible opaque/external/child writes introduce unknown possibilities" (amendment 3,
    cache state and meet). `_caches_a_call_may_write` therefore records an unknown child's
    writes as an unknown possibility and leaves the establishment alone, and this answers
    the same way — including for the call this function is not even reached for, a child
    with no derivable contract, whose caches the discharge leaves established. Returning
    every observable cache here refused a parent that filled a cache, called a derived
    child that merely calls a process nothing derives, and read its own cache afterwards,
    while the identical unknowability called DIRECTLY stayed admitted (correction batch 18).

    Not gated on ``wait`` or ``abort_on_error``, which is what a GUARANTEE is gated on:
    those decide whether a child's writes can be relied upon, never whether its removal
    can be ruled out. A child that is not waited for, or that the caller continues past,
    may have emptied the cache all the same.
    """
    return proved_removals(contract)


def _caller_documents_may_reach(state: "_State", cache_ref: str) -> bool:
    """May documents THIS process did not write still be in that cache here? (#184 amendment 3 §7-§8)

    THE authority, and the only decision that reads `_State.sealed` (the lattice's own
    transfers only carry, withdraw and intersect it). Every site that turns a cache
    attribution into an obligation of this process's callers asks it, at the program point
    where the documents are taken out of the cache: a retrieve (the markers `caller_cache`
    and `retrieved_from`, and the `CALLER_CACHE_WRITER` alternative the overlay's properties
    carry on), and a call that retrieves on a child's behalf (`_caller_owes_a_cached_property`,
    and the content rows a call inherits).

    TRUE unless the walk PROVED this path emptied the whole cache and has refilled it only
    from this process's own writes since. A document cache is execution-scoped and shared
    with every caller (capture `cap184-shared-cache`), and Add to Cache appends, so nothing
    else inside a process rules a caller's documents out — least of all this process's own
    writes to the same cache, which add documents and take none away (amendment 3 §7:
    "Append possible cohorts; do not treat the last cache write as replacing earlier
    contents"). The proof is the seal: granted only where the removal provably runs
    (`_after_a_whole_cache_removal`), withdrawn wherever a cohort nobody here wrote enters
    (`_State.with_cohort`), intersected at the meet.

    Two proxies stood in for it, and both were wrong. "No write of this process reached the
    cache" admitted a caller whose documents shared a cache the child also filled, because
    the child's own write was read as replacing them (correction batch 21a). And a bound
    use's ride-on cache was charged to every caller without asking at all, so a caller whose
    literal segment a proved removal had discarded was refused (CDX-184-r20-01).
    """
    return cache_ref not in state.sealed


def _call_stores_nothing_in(state: "_State", cache_ref: str, external_writer: bool) -> bool:
    """Whether NO document this process can see is in that cache when the call runs (#184 §7-§8).

    A call proves a child's cached-property requirement against the documents THIS process
    put in the cache — what a retrieve at the call would find of them (`_RetrieveAtCall`).
    Where there are none there is nothing to prove and nothing to violate: a caller that
    stores nothing in the shared cache satisfies the row vacuously, exactly as it does at
    runtime, where every document the grandchild retrieves came from deeper in the chain and
    was proved at the call that stored it. Reading that empty cache as an unmet requirement
    instead refused every pure forwarder of a cache-writing chain — at every ancestor, to any
    depth — while the flattened graph of the same legs compiled (correction batch 18).

    A cohort is what a write leaves behind, so `cohorts_of` is the whole question for this
    process's own writes, its caller's seeded cohort and a child's or an opaque step's
    unproved one alike; a declared external writer stores documents no cohort records. Any of
    them means documents are there to judge, so none of them is vacuous.
    """
    return not (state.cohorts_of(cache_ref) or external_writer)


def _caller_owes_a_cached_property(cache_ref: str, name: str, capabilities, state: "_State") -> bool:
    """Whether a child's cached-property row travels on to THIS process's callers (#184 §7-§8).

    The question is never "did this call prove the row" but "can documents this process did
    not write reach that cache". A document cache is execution-scoped and shared with every
    caller (capture `cap184-shared-cache`), and usually nothing inside the process rules that
    out: its own caller may have filled the cache before it ran, a declared external writer
    may fill it, a child it calls may write it, and an unproved cohort says one did. So the
    row travels up — fail closed — and each caller proves it against its own writes.

    TWO exceptions. The first is bookkeeping rather than a proof of exclusivity: when a
    caller cohort for that (cache, property) is already seeded, the obligation is already
    somebody's row. `_caller_cached_properties` measures which rows a seeded cohort clears by
    walking twice and comparing, so recording it again under the seed would erase the very
    measurement that keeps it.

    The second IS a proof, and it is `_caller_documents_may_reach` answering no: this path
    emptied the WHOLE cache and only this process's own writes have refilled it since. Then
    no document of a caller's is in that cache to prove anything about, and every document
    that IS in it was stored by a write this same call already judged. The invariant is
    unchanged — documents this process did not write may reach that cache — with one more
    way to know the answer.

    Asked at the point the documents are taken out of the cache: a call retrieving on its
    child's behalf, and a retrieve deciding whether the properties it hands on carry a
    `CALLER_CACHE_WRITER` alternative. Never at a later use of those documents: a removal
    after the retrieve takes nothing out of documents already retrieved, so asking there
    would drop an obligation the documents still carry.

    A declared external writer is NOT excepted here, because it never reaches here. Its
    documents are stored by nobody this walk can see, but the question is decided one step
    earlier and more strictly: `_call_stores_nothing_in` is false for such a cache, so the
    call takes the overlay branch, `_RetrieveAtCall(external=True)` seeds `UNKNOWN_COHORT`,
    the meet at the retrieve is empty, and no key at that call is ever `proved` — so this
    gate is not consulted and the composition is refused at the call itself. An escape
    clause here read as the reason the seal was safe against an outside writer while being
    unable to fire: measured, the only (sealed, external) pairs this gate is ever asked are
    (false, false) and (true, false) (round r19b).

    Without it a parent was refused at its call while the process it called, the grandchild
    and the flattened equivalent all validated: the middle emptied the cache, staged
    replacements carrying the property and forwarded, so the parent's own documents could not
    reach the grandchild at all (Stage-2 review round r18).

    Recording only a REFUSAL instead admitted a grandparent that stored X-LESS documents in
    the same cache: the middle process that staged the property proved the row against the
    writes that reached its own call, which were its own, and asked nobody else. Inheriting
    unconditionally, without the vacuous case above, refused the forwarder that stores
    nothing. Both shapes are decided here and in `_call_stores_nothing_in`, one each.
    """
    if (cache_ref, name) in capabilities.caller_cache_cohorts:
        return False
    return _caller_documents_may_reach(state, cache_ref)


def _repetition_unstable_caches(contract, cache_refs, semantic) -> Tuple[Tuple[str, str], ...]:
    """The caches one No Data run may change before the next run needs them (#184 amendment 1 rule 8).

    Returned as ``(cause, cache_ref)`` pairs, one for each way a cache is unstable, the cause
    a value of `PROCESS_CALL_REPEAT_CAUSES`: the refusal and the causes it serves are decided
    by these same predicates, so the finding cannot name a cause that did not decide it
    (QA-184-s1-r24-01). The cache references never leave this module.

    A No Data child runs once per arriving document, so every run after the first starts
    from the state the earlier runs left, and the lattice answers that per component. A
    process property is never un-established, so a run that rewrites one leaves it
    established for the next: stable after one step, and checked for establishment
    only. A cache the child requires anything of (a read before writing it, a profile, a
    cached property) and may also add to or empty is not, with ONE exception the plan's
    "analyze possible subsequent invocations using the same finite state/profile lattice
    until stable" proves stable after one step.

    A cache the child requires only of its callers' DOCUMENTS — the profile or the
    properties of what a retrieve hands on, never its establishment — is stable when no
    completion of the child leaves in it anything stored during the run
    (`required_caches_retain_nothing_it_stored`, read off `LineageWalkV1.may_hold_at_exit`).
    Every later run then starts from a cache holding no document an earlier run stored, so
    what its uses retrieve is only what the callers stored, which the call already proved,
    or nothing at all. A cache the child reads before writing it stays unstable: an earlier
    run may have emptied it, and the establishment the call proved for the first run is gone.

    Only for a call that WAITS and ABORTS ON ERROR, the gate every normal-exit fact a call
    relies on carries (amendment 1 rule 7: "An asynchronous call or a call allowed to
    continue after child failure must not establish normal-exit guarantees"). A run that
    fails between its write and its removal leaves the write behind, and a call that
    continues past the failure starts the next run from it; a call that does not wait may
    start the next run before the removal.
    """
    required = {
        (PROCESS_CALL_REPEAT_CAUSES.cache_read_before_write, key[1])
        for key in contract.required_reads if key[0] == CACHE
    }
    waits_and_aborts = bool(getattr(semantic, "wait", False) and getattr(semantic, "abort_on_error", False))
    if not (contract.required_caches_retain_nothing_it_stored and waits_and_aborts):
        required |= {
            (PROCESS_CALL_REPEAT_CAUSES.cache_retained_content, ref)
            for ref in {row[0] for row in contract.cache_requirements}
            | {row[0] for row in contract.cache_write_requirements}
            | {row[0] for row in contract.cache_property_requirements}
        }
    if not (contract.state_known or contract.cache_writes_known):
        # A child whose cache writes are NOT all known may write any of them, and which
        # caches those are is a fact about the CHILD. `_caches_a_call_may_write` answers
        # such a child with the caller's own observable caches, which is right for what a
        # call leaves behind for its own later steps and wrong here: intersecting with it
        # made a repeated run's stability depend on whether the caller happens to name the
        # cache — a cleanup child that calls an underivable process was admitted under a
        # caller that names no cache and refused under one that does, and appending that
        # call to an otherwise refused child turned the refusal into an admission
        # (R8-SOUND-01). Everything the child requires is the fail-closed answer, and it is
        # the child's own vocabulary.
        return tuple(sorted(required))
    may_write = set(_caches_a_call_may_write(cache_refs, contract))
    return tuple(sorted(pair for pair in required if pair[1] in may_write))


class _RetrieveAtCall(NamedTuple):
    """A child's retrieve of a cache its caller filled, as each call judges it (#184 amendment 3 §7-§8)."""

    cache_ref: str
    external_writer: bool


class LineageWalkV1(NamedTuple):
    """Everything ONE lineage walk establishes about a process.

    The three fields answer three different questions off the SAME traversal,
    so a caller never has to re-derive path reachability with a scan of its
    own — the failure this type exists to make unavailable.

    ``unestablished_reads`` is a MAY set: a key read on ANY path before that
    path writes it. ``established_at_exit`` is a MUST set: the meet over
    converging paths, so a key written on only one Decision arm is absent.
    The two approximate in OPPOSITE directions on purpose — a caller-facing
    dependency must never be under-reported, and a guarantee must never be
    over-reported.
    """

    findings: Tuple[ValidationDiagnosticV1, ...]
    unestablished_reads: Tuple[StateKey, ...]
    established_at_exit: Tuple[StateKey, ...]
    #: #184: what a Data Passthrough root requires of the documents its callers
    #: hand over — one entry per consumer of those documents, in walk order, each a
    #: resolved ``(component id, profile type)`` or ``None`` for a consumption whose
    #: profile nothing states. Empty for every other entry form, and for a
    #: passthrough root whose paths all replace the caller's documents before
    #: consuming them. The child contract is derived from it; this walk only
    #: records it.
    entry_requirements: Tuple[Optional[Tuple[str, str]], ...] = ()
    #: #184 amendment 3 §8: the same consumers as the AUTHORED profile refs (None
    #: where nothing names one), which is what a child contract carries.
    entry_requirement_refs: Tuple[Optional[str], ...] = ()
    #: False when the stream-profile proof was skipped because a connector binding
    #: did not resolve: then neither requirement list is complete.
    profile_proof: bool = True
    #: #184 amendment 1 rule 6: ``(cache ref, AUTHORED profile ref or None)`` for each
    #: consumer of documents read from a cache no write in this process reached.
    cache_requirement_refs: Tuple[Tuple[str, Optional[str]], ...] = ()
    #: #186 (ARCH-186-e1-01, CDX-186-r3-01): ``(cache ref, profile ref or the unknown-profile requirement)``
    #: for each cache write of documents retrieved from a cache only a caller can have filled — the
    #: target cache's declared (or UNKNOWN) profile, which the documents the callers stored there must
    #: not be PROVED to contradict. Unlike `cache_requirement_refs`, content whose profile nothing
    #: states satisfies it, as it satisfies the write itself.
    cache_write_requirement_refs: Tuple[Tuple[str, str, Optional[str]], ...] = ()
    #: #184: ``(pointer, property name, request profile ref)`` for each bound request
    #: path the binding rule found no writer for: this process's own binding at its
    #: ``/path_binding``, or one a call inherits from its passthrough child at the call's
    #: ``/process_ref``. One row per PROPERTY where the diagnostic is one per pointer, so a
    #: caller obligation is derived per property, never by expanding a pointer to every
    #: binding behind it (Stage-2 review round r2).
    unestablished_bindings: Tuple[Tuple[str, str, Optional[str]], ...] = ()
    #: #184 amendment 3 §7-§8: ``(pointer, cache ref, property name, request profile ref,
    #: bound)`` for each document property found unestablished on documents retrieved
    #: from a cache only a caller can have filled: a read or bound path of this process,
    #: or a called child's cached-property requirement at the call. A child contract keeps
    #: the rows a seeded caller cohort clears.
    unestablished_cached_keys: Tuple[Tuple[str, str, str, Optional[str], bool], ...] = ()
    #: #184 amendment 3 §7-§8: ``(pointer, cache ref)`` for each unestablished binding whose
    #: documents were RETRIEVED from a cache, whoever filled it. The cache a bound use rides
    #: on is not always the one the property came from — a child that re-caches what it read
    #: binds on documents its caller may also have stored in the second cache — so the
    #: obligation a seeded cohort produces is credited to both.
    binding_cache_origins: Tuple[Tuple[str, str], ...] = ()
    #: #184 amendment 3 §7-§8 (correction batch 21a): ``(pointer, property name, cache ref)``
    #: for each unestablished document property READ whose documents were retrieved from a
    #: cache a caller's documents may share — the ordinary-read twin of
    #: `binding_cache_origins`, carried past a step that hands on exactly the documents it
    #: received. A read a seeded caller cohort clears is a use of that cache's documents too.
    read_cache_origins: Tuple[Tuple[str, str, str], ...] = ()
    #: #184 amendment 1 rule 7: the execution-scoped keys EVERY normal completion
    #: established with a write the walk proved would run (`_State.proved`). A MUST set and
    #: a subset of `established_at_exit`, computed by the same meet over normal exits.
    #:
    #: This is the boundary's half of `established_at_exit`'s question. That set says a key
    #: is established however the process finishes; this one adds that every finish actually
    #: made the write, rather than completing normally with a possibly-empty step in front
    #: of it. Only this set may cross a call.
    #:
    #: Derived per PATH and met, never by subtracting a union over paths from the meet:
    #: subtracting withheld keys every completion establishes, because one other path wrote
    #: the same key behind a possibly-empty step (round r19). The meet keeps those and still
    #: withholds a key no path proves, which is the finding r18 raised.
    guaranteed_at_exit: Tuple[StateKey, ...] = ()
    #: #184 amendment 1 rule 8: the document caches a completion of this process may leave
    #: holding a document the walk records there — its own Add to Cache, a called child's or
    #: a contracted effect's possible write, a declared external writer's — read off the
    #: traversal's own continuation, where content and cohorts are MAY sets that union over
    #: every way the process can finish. A cache absent from it is one no completion leaves
    #: holding anything stored during the run: nothing was stored in it, or a whole-cache
    #: removal the walk proves ran took it all away with nothing stored after (a removal the
    #: walk does not prove keeps the MAY sets, `_after_a_whole_cache_removal`). What a later
    #: No Data run of the same child starts from is exactly that, which is how the plan's
    #: "until stable" check reads the child's exit.
    may_hold_at_exit: Tuple[str, ...] = ()
    #: #184 amendment 1 rule 7 (correction batch 21a round 5): the caches a completion of this
    #: process may STILL BE WRITING — what it hands to an unwaited call, and what every child it
    #: calls says the same of itself. A caller unions it into its own set whether or not it
    #: waits for this process: a waited call to a process with a write still in flight is the
    #: unwaited case one hop out, and deciding it per process made the identical composition
    #: depend on how deeply it was nested (B21A-R4-SOUND-01).
    unwaited_cache_writes: Tuple[str, ...] = ()
    #: #184 amendment 1 rule 7 (correction batch 21a round 5): True when one of those pending
    #: writes may be to a cache nothing here can name — a call this process does not wait for
    #: whose own cache writes are not all known, or a call it DOES wait for that says the same
    #: of itself, because the flag is inherited across the boundary exactly as the set above is
    #: (so a process that waits for every call it makes can carry it; measured, round 6,
    #: B21A-R5-DOC-01). The set above is then incomplete BY the
    #: caller's vocabulary, not by the child's: a caller reads this and takes its own observable
    #: caches instead, exactly as `_caches_a_call_may_write` does for an underivable call.
    unwaited_writes_of_an_unknown_cache: bool = False
    #: #184 amendment 3 §7-§8 (correction batch 30, QA-184-s1-r29-01): ``(pointer, cache ref or
    #: None, property name)`` for each NON-strict read of a document property — a Decision
    #: operand with no default — on documents a retrieve handed on, unestablished there, in a
    #: process that writes the property nowhere. Such a read tolerates absence, so it is no
    #: finding here; but it fails wherever a writer of the property exists that it can never
    #: see (`_nonstrict_read_can_fail`), and a CALLER's writer is one. The cache names the
    #: documents a caller's writes may have supplied the property on (the same cached-from and
    #: origin caches a strict read records); None says no caller's document can supply it, so any
    #: caller writer makes the read fail. The child contract measures these rows as
    #: `unestablished_cached_keys` are measured (`_caller_nonstrict_reads`).
    nonstrict_cached_reads: Tuple[Tuple[str, Optional[str], str], ...] = ()
    #: #186: ``(pointer, property name, relation, origin)`` for each NON-strict read of a document
    #: property on documents no retrieve handed on, unestablished there, in a process that writes
    #: the property nowhere — the entry-document twin of `nonstrict_cached_reads`. The relation is
    #: what the walk saw of the documents' own properties: ``entry`` — nothing on the path
    #: discarded one the documents carried; ``drops`` — a step on the path discarded the property
    #: the documents carried (only an entry seed can put one there in a process that writes it
    #: nowhere) or a called child's row says it does; ``fresh`` — a called No Data child read it
    #: off its own empty document. The child contract measures ``entry`` rows against an entry
    #: seed (`_caller_entry_document_reads`).
    nonstrict_document_reads: Tuple[Tuple[str, str, str, str], ...] = ()
    #: #186: ``(pointer, property name, later-leg writer)`` for each NON-strict read of a process
    #: property unestablished there, in a process with no establishing writer of it — itself, or a
    #: called child's row passed on. The flag is the in-process later-leg rule's answer at the
    #: read (`_written_in_a_later_leg`), OR the passed-on row's own flag.
    nonstrict_process_reads: Tuple[Tuple[str, str, bool], ...] = ()
    #: #186: ``(pointer, scope, name, later-leg writer)`` for each read recorded in
    #: `unestablished_reads` — the same set, with the site and the in-process later-leg rule's
    #: answer there. A child contract measures its document-property entry requirements against an
    #: entry seed by pointer (`_entry_repairable_reads`), and exports the leg order of its
    #: execution-scoped ones (`ChildEntryContractV1.required_read_leg_orders`).
    unestablished_read_sites: Tuple[Tuple[str, str, str, bool], ...] = ()
    # #184 D12 withdrew ``truncated``. The walk had a depth bound of 256, and a
    # caller trusting the state sets had to treat a walk that hit it as no
    # answer. The controller is now iterative with no depth bound: every node of
    # the tree is visited exactly once, so both sets are always exact and there is
    # no partial walk left to report.


#: Exit roles that NEVER end the process normally. Everything else does.
#:
#: Stated as the EXCLUSION, not the inclusion, because the two fail in opposite
#: directions and only one is safe. Fewer exits in a MEET means a LARGER result
#: — an over-claim — so an inclusion list that forgets a role silently promises
#: writes a path never makes. That is exactly how a routed `target` and then a
#: staging `cache_put` were each missed: both complete normally, neither was
#: listed. An exclusion list fails the other way: a role added to the compiler
#: and not classified here is treated as a normal exit, which can only shrink
#: the guarantee.
#:
#: `exception` ends abnormally, so what it wrote promises nobody anything.
#: `process_call` COMPLETES its path (#184 amendment 1 rule 7): the state at the
#: call holds when the path ends, and the call's own discharge adds what its child
#: guarantees. Excluding it let the meet over-claim: a process with one arm ending
#: in a call that writes nothing still promised what the other arm wrote.
#: `test_the_exit_role_partition_is_total` pins this against `CfgExitRoleV1`.
_ABNORMAL_EXIT_ROLES = frozenset({"exception"})



def _walk_lineage(
    prepared: PreparedProcessValidationV1,
    capabilities: ProcessIRValidationCapabilitiesV1 = DEFAULT_VALIDATION_CAPABILITIES,
    _session: "Optional[_ReplaySession]" = None,
    _entry: "Optional[Tuple[_State, Optional[_Stream], bool]]" = None,
    _continuation: "Optional[List[_State]]" = None,
) -> LineageWalkV1:
    """Walk the CFG, tracking established state, and report unproven reads.

    One ORDERED controller (#184 D12), iterative rather than recursive, with no
    depth bound. Branch legs run in authored order carrying execution state,
    Decision arms meet, and a try_catch returns its scope-entry state with the
    union of both bodies' cache content. The CFG it walks is an invariant-checked
    tree, so each node is visited exactly once. A visit count above the node count
    can only mean a graph that is not a tree reached this walk; that is a compiler
    defect and is raised as one rather than looping.

    The recursive visit it replaced stopped at depth 256 and reported the walk as
    truncated. Its callers then had to treat both state sets as no answer, and a
    late map past the cutoff went unchecked — which mattered once the stream
    profile proof moved into this walk, because the connector walk that used to
    check maps had no depth bound at all.
    """
    findings: List[ValidationDiagnosticV1] = []
    reported: Set[Tuple[str, str, str]] = set()
    # Every unestablished read, recorded BEFORE `_report` dedups by
    # (code, node): two different keys unmet at one node collapse to a single
    # finding, and dropping the second key with the duplicate finding would
    # under-report the dependency set.
    unmet: List[StateKey] = []
    # State at every NORMAL exit — a path ending on `stop` or `return_documents`.
    # A guarantee is what holds however the process finishes, so it is the meet
    # over these, not the state the traversal happens to carry back. An
    # `exception` terminal is excluded: it ends the process abnormally, so what
    # it had written is no promise to anyone. A terminal-less path end (a Branch
    # leg, a cache-staging leg) is not a process exit at all.
    normal_exits: List[_State] = []
    #: Path ends that THREW. A Decision arm that only throws does not carry its
    #: state forward — nothing downstream of the Decision runs for that
    #: document — so meeting it into the continuation drops whatever the other
    #: arm established for everything that DOES continue.
    threw: List[str] = []
    entry_requirements: List[Optional[Tuple[str, str]]] = []
    entry_requirement_refs: List[Optional[str]] = []
    cache_requirement_refs: List[Tuple[str, Optional[str]]] = []
    #: #186: the rows `LineageWalkV1.cache_write_requirement_refs` returns.
    cache_write_requirement_refs: List[Tuple[str, str, Optional[str]]] = []
    #: #186 (Stage-2 review r16, integration review r5): where this walk staged the handed documents in a declaring
    #: cache — the position of that write requirement in `entry_requirement_refs`, the cache and the declared ref — and
    #: the staged caches whose recorded profile something RELIES on: a consumer that needs a profile receiving documents
    #: retrieved over staged content (the retrieve nodes are `staged_retrieves`), or a called process stating a profile
    #: requirement on the cache, or one nothing derives. A relied-on staging write keeps the exact requirement; any
    #: other — a bare retrieve included — is a write requirement.
    entry_staged: List[Tuple[int, str, str]] = []
    staged_retrieves: Dict[Any, Tuple[str, ...]] = {}
    read_caches: set = set()
    unestablished_bindings: List[Tuple[str, str, Optional[str]]] = []
    #: #184 amendment 3 §7-§8: the rows `LineageWalkV1.unestablished_cached_keys` returns.
    unestablished_cached_keys: List[Tuple[str, str, str, Optional[str], bool]] = []
    #: #184 amendment 3 §7-§8: the rows `LineageWalkV1.binding_cache_origins` returns.
    binding_cache_origins: List[Tuple[str, str]] = []
    #: #184 amendment 3 §7-§8: the rows `LineageWalkV1.read_cache_origins` returns.
    read_cache_origins: List[Tuple[str, str, str]] = []
    #: #184 correction batch 30: the rows `LineageWalkV1.nonstrict_cached_reads` returns.
    nonstrict_cached_reads: List[Tuple[str, Optional[str], str]] = []
    #: #186: the rows `LineageWalkV1.nonstrict_document_reads` returns.
    nonstrict_document_reads: List[Tuple[str, str, str, str]] = []
    #: #186: the rows `LineageWalkV1.nonstrict_process_reads` returns.
    nonstrict_process_reads: List[Tuple[str, str, bool]] = []
    #: #186: the rows `LineageWalkV1.unestablished_read_sites` returns.
    unestablished_read_sites: List[Tuple[str, str, str, bool]] = []
    #: #184 amendment 1 rules 7-8 (correction batch 21a round 4): caches a call that is NOT
    #: waited for may write, wherever it stands on the path. The lattice orders a call's
    #: possible writes where the call is authored, which is right for everything that reads
    #: them inside this process and wrong for what the process leaves at exit: an asynchronous
    #: child may still be running when the process finishes, so a removal after the call does
    #: not provably follow its writes. They therefore stay in `may_hold_at_exit` whatever the
    #: removal proves (amendment 1 rule 7: "An asynchronous call ... must not establish
    #: normal-exit guarantees").
    unwaited_cache_writes: Set[str] = set()
    #: ... and whether one of them is to a cache this process cannot name (`LineageWalkV1`).
    unwaited_writes_of_an_unknown_cache = False
    #: #184 amendment 3 §7: writer token -> (the writing node's semantic, its unmet
    #: property reads), captured when the writer ran. The CFG is a tree, so each
    #: writer runs once, and a cached document's writer facts stay facts about it.
    writer_records: Dict[str, Tuple[Any, tuple]] = {}
    leg_writes = _leg_write_index(prepared, capabilities)
    #: Every document cache this process can observe, for a child that may write one: the
    #: caches its own nodes name, the caches its callers filled, and every cache a called
    #: child's contract names. A forwarding process names no cache of its own, yet a child
    #: it calls may append to the cache a later child reads (Stage-2 review round r2).
    cache_refs = sorted(
        {
            node.semantic.cache_ref
            for node in prepared.cfg.nodes
            if isinstance(getattr(node.semantic, "cache_ref", None), str) and node.semantic.cache_ref
        }
        | {cache_ref for cache_ref, _profile in capabilities.caller_cache_contents}
        | {
            key[1]
            for row in capabilities.child_entry_contracts
            for key in tuple(row.required_reads) + tuple(row.mutated_state)
            if key[0] == CACHE
        }
        | {
            cache_ref
            for row in capabilities.child_entry_contracts
            for cache_ref, *_profile in tuple(row.cache_requirements) + tuple(row.cache_write_requirements)
        }
    )
    index = prepared.symbols.build_index()
    from ..contracts import component_identity

    #: #184: every profile a cache component's references declare, by canonical ref.
    cache_profiles = canonical_cache_profiles(prepared.symbols)
    #: QA-184-w-r32-02: the caches whose profile is UNKNOWN (a raw-XML component). An
    #: unknown profile matches nothing, so a write into one is never proved.
    unknown_caches = canonical_unknown_profile_caches(prepared.symbols)
    from ..contracts import profiles_unknown
    # #184: the stream-profile proof needs each call's resolved binding. When a
    # binding does not resolve, connector resolution already reports that defect
    # in the flow phase, and a profile verdict built on a guessed binding would
    # only add noise beside it — so the proof is skipped for the whole document.
    try:
        bindings = {
            binding.node_id: binding
            for binding in resolve_connector_call_bindings(prepared.cfg, prepared.symbols)
        }
        profile_proof = True
    except ProcessIRCompileError:
        bindings = {}
        profile_proof = False
    # A call that DECLARES a profile ref naming something other than a profile
    # component is refused by connector resolution at that call's `/operation_ref`
    # (#140), the symbol that is actually wrong. Judging the map it feeds against
    # the resulting unknown stream would add a second finding downstream for the
    # same wrong symbol, so the proof stands down for the document, exactly as it
    # does for a call that does not resolve.
    if profile_proof and any(
        ref is not None and _resolved_profile_identity(index, ref) is None
        for binding in bindings.values()
        for ref in (binding.input_profile_ref, binding.output_profile_ref)
    ):
        profile_proof = False

    # #184: the named legacy exemption belongs to the DIALECT, and is never inferred
    # from a missing connector call. A consumer is exempt in two cases:
    # - the documents reaching it were last produced by a legacy `source` endpoint
    #   (tracked per path, and cleared by a first-class call, after which the stream
    #   is provable again); or
    # - every document it handles can only end at a legacy `target` endpoint: its
    #   subtree holds a legacy target and no connector call.
    # The second case keeps the shipped listener spine `[listener, map_ref, target,
    # stop]` exactly as #158 shipped it. Goldens 000022/040/041/078 render that
    # spine from adapter symbols that declare no profile at all, so nothing about
    # those maps is provable either way. A sibling leg that runs a connector call
    # stays checked, because the model admits a call leg and a target leg side by
    # side under a control-only root.
    legacy_target_below: Dict[str, bool] = {}
    connector_call_below: Dict[str, bool] = {}
    preorder: List[str] = []
    pending = [prepared.cfg.entry_node_id]
    visited_ids: Set[str] = set()
    while pending:
        current = pending.pop()
        if current in visited_ids or prepared.node(current) is None:
            continue
        visited_ids.add(current)
        preorder.append(current)
        pending.extend(edge.target_node_id for edge in prepared.successors(current))
    # The CFG is a tree, so a reversed pre-order visits every child before its parent.
    for current in reversed(preorder):
        here = prepared.node(current).semantic
        target_here = here.semantic_kind == "connector" and getattr(here, "role", None) == "target"
        call_here = here.semantic_kind == "connector_call"
        for edge in prepared.successors(current):
            target_here = target_here or legacy_target_below.get(edge.target_node_id, False)
            call_here = call_here or connector_call_below.get(edge.target_node_id, False)
        legacy_target_below[current] = target_here
        connector_call_below[current] = call_here

    def _feeds_only_a_legacy_target(node_id: str) -> bool:
        return legacy_target_below.get(node_id, False) and not connector_call_below.get(node_id, False)

    def _report(code: str, node, severity="error", evidence=(), sub_path="",
                phase=_LINEAGE_PHASE) -> None:
        # One finding per (code, node). The report dedups too, but stopping the
        # duplicate here keeps a diamond-shaped graph from generating the same
        # finding once per path.
        #
        # `sub_path` addresses a finding BELOW the node — the dynamic-path rules
        # use `/path_binding`, because every one of them is about the binding and
        # a node carrying several authored fields would otherwise leave the
        # caller guessing which. It is a parameter rather than a second reporter
        # on purpose: the served-text scanner pins how many places construct a
        # finding from a dynamic code, and a second construction site is exactly
        # the drift that pin exists to catch.
        #
        # The dedup key carries `sub_path` (#184): one Set Properties step can
        # hold several profile sources, each mismatching at its own
        # `/source_values/<i>/profile_ref`, and keying on the node alone kept the
        # first and silently dropped the rest.
        key = (code, node.node_id, sub_path)
        if key in reported:
            return
        reported.add(key)
        findings.append(
            finding(
                code,
                severity,
                phase,
                node.source_path + sub_path,
                evidence=evidence,
                internal_node_id=node.node_id,
            )
        )

    def _classify_unmet_read(node, semantic, key, leg, extra=(), invalidated=frozenset(), cached_from=None,
                             rides_on=None, upward=True, origins=(), nonstrict=False, relation=None,
                             later_leg=False) -> None:
        """Report ONE unestablished read under the sharpest code that fits.

        Shared by both read paths. The refinements below are what make a
        lineage finding actionable, and which one applies is a property of the
        READ — its scope, and where its writer sits in the graph — never of who
        declared it. Reporting the flat fallback for a contract's declared read
        while an identical authored read got ``…BRANCH_ORDER_INVALID`` made the
        diagnostic depend on the reader's provenance, which is the mirror image
        of the writer-side asymmetry fixed alongside it.

        ``invalidated`` (#184) holds the document-scoped keys a stream-replacing
        step on THIS path dropped. A read of one is a read before any write the
        current documents carry, and is reported as exactly that: the property WAS
        written in this process, so without this the refinement below would call
        it a different-document-copy scope error, which sends the author looking
        at sibling paths for a defect that sits on their own.

        ``cached_from`` (#184 amendment 3 §7-§8) names the cache a caller may have filled
        when the read is of a property the documents retrieved from it must carry.

        ``rides_on`` names the cache the documents were retrieved from, carried past a step
        whose documents keep their properties (`_Stream.retrieved_from`). A read of
        a document property there is a use of that cache's documents exactly as a binding
        riding on them is, so it is recorded the same way (`read_cache_origins`) and credited
        to that cache wherever a seeded caller cohort clears it. Without it the ordinary read
        answered differently one Message wide: its re-cached twin with no Message charged the
        cache the read rides on, and the same read behind a Message charged nothing, so a
        caller's documents lacking the property escaped it (correction batch 21a).

        ``origins`` names the caches these documents came out of BEFORE the retrieve that handed
        them on — a re-cache of what a caller may have stored elsewhere (`_Stream.retrieved_origins`).
        A caller's documents may be in each, so each is recorded as this read's requirement,
        exactly as `cached_from` is for the cache it was retrieved from directly. Without it a
        property no write of this process names lost its origin at the re-cache, so the child's
        contract could name nothing and no caller could satisfy it (W21A-01).

        ``upward`` False: no caller can discharge the read at all — a call retrieving on its
        child's behalf from a cache no caller's document can reach — so nothing is recorded
        beyond the finding.

        ``nonstrict`` (correction batch 30, QA-184-s1-r29-01): a NON-strict read this process can
        never fail — no writer of the key exists here (`_nonstrict_read_can_fail`) — reaches this
        same recorder instead of being skipped. It is no finding and no unmet read: absence is
        what it tolerates. But a writer it can never see fails it, and a CALLER's writer is one,
        so a document property read on retrieved documents records what the callers must not
        do: one row per cache their documents could have carried it in (``cached_from`` and
        ``origins``, exactly the caches a strict read names), or one cache-less row where no
        caller's document can reach the read — any caller writer then fails it. Past a triggered
        retrieve only: the documents before one are this process's own or its entry's, which the
        cached-property channel does not describe.

        Before a retrieve (#186, SELF-184-73) the same non-strict DOCUMENT read records its
        entry-document row instead (`LineageWalkV1.nonstrict_document_reads`), and a non-strict
        PROCESS-property read records its leg-ordered row (`LineageWalkV1.nonstrict_process_reads`,
        SELF-184-74): the two in-process rules a caller's writer can trip — the
        different-document-copy rule below and the later-leg rule — and neither is a row the
        cached-property channel can carry. ``relation`` is the row kind of a called child's
        document read passed on at the call (None for a read of this process, or an ``inherits``
        row, which reads the documents here exactly as an own read does); ``later_leg`` is a
        passed-on process read's own flag, and decides the code below as the in-process later-leg
        rule does.
        """
        scope, _name = key
        if (not nonstrict and scope == DDP and relation is None and cached_from is None
                and CACHE_TRANSFER_UNPROVED not in invalidated
                and (node.source_path, key[1]) in capabilities.caller_judged_read_sites):
            # #186 (ARCH-186-e1-04): a read whose twin code each caller's documents decide — a
            # writer here makes it fail either way, as a read before write where they carried the
            # property and a scope error where they did not — is recorded as the conditional row
            # every caller judges with its own writer set, and reported by none of this process's
            # own verdicts (`ProcessIRValidationCapabilitiesV1.caller_judged_read_sites`).
            nonstrict = True
        if nonstrict:
            # Which observation this is: the read's own, or the relation of the child row passed on here.
            # Two observations of one property at one call pointer stay two (ARCH-186-e1-05).
            origin = relation or "read"
            if scope == DDP:
                if relation == "fresh":
                    # The child's own empty document: nothing on this path ever reaches it.
                    nonstrict_document_reads.append((node.source_path, key[1], "fresh", origin))
                elif relation == "drops":
                    if CACHE_TRANSFER_UNPROVED in invalidated:
                        # The retrieved documents' properties are discarded before the read, so
                        # no caller's document can supply it: the cache-less row, which any
                        # caller writer fails as a read before write — the twin's code there.
                        nonstrict_cached_reads.append((node.source_path, None, key[1]))
                    else:
                        nonstrict_document_reads.append((node.source_path, key[1], "drops", origin))
                elif CACHE_TRANSFER_UNPROVED in invalidated:
                    named = tuple(dict.fromkeys(
                        ([] if cached_from is None else [cached_from]) + list(origins)))
                    for cache_ref in named or (None,):
                        nonstrict_cached_reads.append((node.source_path, cache_ref, key[1]))
                else:
                    nonstrict_document_reads.append(
                        (node.source_path, key[1], "drops" if key in invalidated else "entry", origin))
            elif scope == DPP:
                nonstrict_process_reads.append(
                    (node.source_path, key[1], bool(later_leg or _written_in_a_later_leg(leg_writes, leg, key))))
            return
        # A read a typed contract vouches for an OUTSIDE writer of is not the
        # caller's obligation — an external system establishes it — so it is
        # reported as a named warning below and must not enter the required set
        # either. Recording it unconditionally demanded that a caller write a
        # cache it does not own.
        externally_satisfied = (
            scope == CACHE
            and getattr(semantic, "external_writer", False)
            and capabilities.writes_cache_externally(
                getattr(semantic, "cache_ref", "")
            )
        )
        if scope == DDP and rides_on is not None:
            read_cache_origins.append((node.source_path, key[1], rides_on))
        for origin in (origins if scope == DDP else ()):
            read_cache_origins.append((node.source_path, key[1], origin))
            unestablished_cached_keys.append((node.source_path, origin, key[1], None, False))
        # A document property read past a triggered retrieve on this path is a read of the
        # retrieved documents: the documents a caller handed this process never reach it, so
        # it is never theirs to carry. What a caller's CACHED documents owe it is recorded
        # through `cached_from` and `rides_on`, which ask `_caller_documents_may_reach`; with
        # neither, no caller discharges it at all. Recording it as an entry requirement asked a
        # Data Passthrough process's callers for the property on documents that never reach the
        # read — every caller of one that re-cached what it read into a cache it had provably
        # emptied was refused, while the flattened graph ran (correction batch 21a round 2).
        of_retrieved_documents = scope == DDP and CACHE_TRANSFER_UNPROVED in invalidated
        later = scope != DDP and bool(later_leg or _written_in_a_later_leg(leg_writes, leg, key))
        if cached_from is not None:
            # No caller state or document discharges it, only what a caller stored in
            # that cache, so it is recorded as the cache's requirement instead.
            unestablished_cached_keys.append((node.source_path, cached_from, key[1], None, False))
        elif not externally_satisfied and upward and not of_retrieved_documents:
            unmet.append(key)
            # #186: where, and in which leg order — what a caller's entry seed is measured
            # against, and the later-leg answer a caller's own report of it must give.
            unestablished_read_sites.append((node.source_path, scope, key[1], later))
        if later:
            # The write exists, in a LATER leg of the same Branch. Legs run
            # in order, so it has not happened yet. Saying "read before
            # write" here would send the author looking for a missing write
            # that is right there — the defect is its position, not its
            # absence.
            _report(
                PROCESS_IR_SEMANTIC_LINEAGE_BRANCH_ORDER_INVALID,
                node,
                evidence=(
                    ("state_scope", scope),
                    ("leg_ordinal", leg[1] if leg else 0),
                )
                + extra,
            )
        elif scope == CACHE:
            # The authored `external_writer` boolean DECLARES the expectation;
            # a typed contract CONFIRMS it. The flag alone used to downgrade a
            # blocking finding to a warning, which is a free-form "trust me"
            # assertion suppressing a fatal safety rule — excluded by name in
            # this issue's own criteria, and the reason capabilities are
            # compiler context no payload can reach.
            #
            # Legacy dialects are unaffected: their compatibility comes from
            # LEGACY_ADAPTER_EXEMPTION_STANDALONE_CACHE_READ, a named
            # registry-owned policy covering this exact code, not from a
            # caller-supplied field.
            if getattr(semantic, "external_writer", False) and (
                capabilities.writes_cache_externally(getattr(semantic, "cache_ref", ""))
            ):
                _report(
                    PROCESS_IR_SEMANTIC_LINEAGE_EXTERNAL_WRITER_ASSUMED,
                    node,
                    severity="warning",
                    evidence=(("state_scope", CACHE), ("external_writer", True))
                    + extra,
                )
            else:
                _report(
                    PROCESS_IR_SEMANTIC_LINEAGE_CACHE_WRITER_MISSING,
                    node,
                    evidence=(("state_scope", CACHE),) + extra,
                )
        elif (
            scope == DDP
            and key not in invalidated
            and CACHE_TRANSFER_UNPROVED not in invalidated
            and _written_anywhere(prepared, key, capabilities)
        ):
            # The property IS written in this process, just not on a path
            # that reaches here. For a DDP that is specifically a scope
            # error — the write landed on a different document copy — and
            # saying so is far more actionable than "read before write".
            _report(
                PROCESS_IR_SEMANTIC_LINEAGE_DDP_SCOPE_INVALID,
                node,
                evidence=(("state_scope", DDP),) + extra,
            )
        else:
            _report(
                PROCESS_IR_SEMANTIC_LINEAGE_PROPERTY_READ_BEFORE_WRITE,
                node,
                evidence=(("state_scope", scope),) + extra,
            )

    def _profile_identity(ref):
        """An authored profile ref as the identity the EMITTER will use.

        The component the ref names (``component_identity``) when the symbol table
        knows the ref, and the ref itself when it does not — an unresolvable ref is
        already reported by the reference phase, and inventing an identity for it
        here would either collapse two unknown refs into one or make a ref unequal
        to itself.
        """
        if ref is None:
            return None
        return component_identity(prepared.symbol(ref)) or ref

    def _check_path_binding(node, semantic, state, writers, stream=None, invalidated=frozenset()) -> None:
        """A bound request path is only as sound as the writer that composes it (#155).

        Runs at the CONNECTOR, against the state and the reaching writer on THIS
        path — not against the meet at exit, which answers a different question
        (what holds when the process finishes) and is both too weak and too
        strong for "established on every path to this call". ``_report`` dedups
        by (code, node), so a violation on any one path is reported once.

        The reaching writer is a singleton per path: the CFG is a tree, so
        ``writers`` carries the LAST writer of each key along the path walked to
        get here. Nothing is merged — a Decision arm that composes the path
        differently is its own path and is checked as one.
        """
        binding = getattr(semantic, "path_binding", None)
        if binding is None:
            return
        _check_bound_key(
            node, binding, state, writers, "/path_binding",
            cached_from=_caller_cached_origin((DDP, binding.property_name), stream, invalidated),
            rides_on=None if stream is None else stream.retrieved_from,
            origins=() if stream is None else stream.retrieved_origins,
        )

    def _check_bound_key(node, binding, state, writers, sub_path, cached_from=None,
                         rides_on=None, origins=(), owes_the_retrieve_on_failure=False) -> bool:
        """The binding rule for ONE bound property, reported at ``sub_path``.

        Shared by a request path bound in this process and by a call discharging a
        passthrough child's bound path (#184 amendment 3 §8). The call reports at its
        own ``/process_ref``, because the binding it checks lives in the child.
        ``cached_from`` names the cache only a caller filled when the property rides on
        documents retrieved from it: a missing writer is then that cache's requirement.
        ``rides_on`` names the cache the documents were RETRIEVED from whoever filled it,
        which is the cache a caller's writes reach this binding through — the same cache
        where nothing re-caches between the retrieve and the binding, and a second one
        where something does. It is None where no caller's document can be in that cache
        (`_caller_documents_may_reach`, asked at the retrieve): the ride-on credit is an
        obligation of the callers, and a proved removal discarded theirs.

        A binding this process PROVES still owes the callers whose documents may share a
        cache the property rode out of: `_owe_the_caches_behind` records one row per
        `CALLER_CACHE_WRITER` alternative, which each call checks like any other writer.

        ``owes_the_retrieve_on_failure`` says this binding reads documents a retrieve made ON
        A CHILD'S BEHALF took out of ``cached_from``: there are no local writers there, so
        HOWEVER the check fails the row is the same one — that cache's callers owe the bound
        property. One rule, fed by the three call sites: the site that retrieves for the child
        sets it, and the two whose documents are this path's own stream do not, because there
        the writers that compose the property are this path's writers and the
        `CALLER_CACHE_WRITER` alternatives on the key already name every cache a caller could
        have supplied it from. Charging the retrieve at those sites over-refuses, measured:
        the writer this path runs sets the property on the very documents the binding reads
        (verification round 4, 24 and 8 cells).

        Recording it on the establishment branch only left a binding whose WRITER failed with
        no row at all, so an inherited row's refusal never reached the middle's callers: the
        middle was served clean while the flattened graph refused (B21A-R4-FO-01, the second
        instance of B21A-R3-FO-01's defect class — hence the one rule rather than a third
        patch). A PROVED binding's row is the call site's own rule, which travels it up
        (`_caller_owes_a_cached_property` there); this is what a FAILED one owes.

        Returns whether this process PROVED the binding — established, and composed
        soundly by every writer that may have reached it — for the callers that ask; the
        ones that only need the finding reported ignore it.
        """
        def owe_the_retrieve_on_failure():
            """THE row of a FAILED binding on documents a call retrieved for its child."""
            if owes_the_retrieve_on_failure and cached_from is not None:
                unestablished_cached_keys.append((
                    node.source_path + sub_path, cached_from, binding.property_name,
                    binding.request_profile_ref, True,
                ))

        # Evidence stays STRUCTURAL. The property name is caller-authored text,
        # and evidence is served — the node's own source_path already points the
        # author at the binding, so naming it here would buy nothing and leak.
        key = (DDP, binding.property_name)
        alternatives = writers.get(key) or ()
        # Established, and established by a writer this process can see. A key
        # the CALLER declares established at entry has no writer here, so its
        # composition cannot be checked at all — which is exactly the case the
        # binding must not be allowed to rest on. #184 amendment 3 §7: after a
        # cache retrieval the key may have SEVERAL possible writers, and the path
        # must be sound for every one; an unknown one proves nothing.
        if not state.establishes(key) or not alternatives or UNKNOWN_WRITER in alternatives:
            unestablished_bindings.append(
                (node.source_path + sub_path, binding.property_name, binding.request_profile_ref)
            )
            if rides_on is not None:
                binding_cache_origins.append((node.source_path + sub_path, rides_on))
            for origin in origins:
                # The same rule as `_classify_unmet_read`'s: a cache these documents came out of
                # before the retrieve is a cache this binding rides on, and its callers owe the
                # property (`_Stream.retrieved_origins`).
                binding_cache_origins.append((node.source_path + sub_path, origin))
                unestablished_cached_keys.append((
                    node.source_path + sub_path, origin, binding.property_name,
                    binding.request_profile_ref, True,
                ))
            if cached_from is not None:
                unestablished_cached_keys.append((
                    node.source_path + sub_path, cached_from, binding.property_name,
                    binding.request_profile_ref, True,
                ))
            owe_the_retrieve_on_failure()
            _report(
                PROCESS_IR_SEMANTIC_DYNAMIC_PATH_DDP_NOT_ESTABLISHED,
                node,
                evidence=(("state_scope", DDP),),
                sub_path=sub_path,
            )
            return False
        for token in alternatives:
            if not _check_one_writer(node, binding, writer_records[token], sub_path):
                # A composition failure is a failure OF THE BINDING, and it owes what a PROVED
                # binding owes: one row per cache whose callers may have supplied this very
                # property, which is what the `CALLER_CACHE_WRITER` alternatives on the bound
                # key say. Recording only the SOURCE property's caches left the cache the
                # binding retrieves from uncharged, so a caller that stored documents there
                # without the bound property was admitted while the flattened graph refused it
                # (B21A-R3-FO-01) — a gap the child's own refusal masked until the re-cache
                # carrier made these children admissible. Asked of the same alternatives, so a
                # property this process writes on the documents it binds — the writer and the
                # binding on one path — still owes nobody: no caller supplied it.
                _owe_the_caches_behind(
                    node.source_path + sub_path, key, binding.request_profile_ref, True, writers)
                owe_the_retrieve_on_failure()
                return False
        _owe_the_caches_behind(
            node.source_path + sub_path, key, binding.request_profile_ref, True, writers)
        # A writer that composed the path from a DDP source — the property's own `current`
        # value, or another property, defaulted or not — re-used a value its documents may
        # have carried from a caller's cache: that caller's documents must carry the SOURCE
        # property, which is an ordinary (establishment) obligation — the writer's own
        # non-static source already composes the segment.
        for token in alternatives:
            record = writer_records[token]
            for owed, source_name in (record[2] if record is not None else ()):
                unestablished_cached_keys.append((
                    node.source_path + sub_path, owed[len(CALLER_CACHE_WRITER):], source_name,
                    None, False))
        return True

    def _owe_the_caches_behind(pointer, key, request_profile_ref, bound, writers, nonstrict=False) -> None:
        """What a PROVED use of a document property owes callers who share its cache (#184 amendment 3 §7-§8).

        One row per `CALLER_CACHE_WRITER` alternative the property carries: a caller of this
        process may have stored documents in that cache, and they reach this use alongside
        the documents this process wrote. The alternative exists only where the retrieve
        found `_caller_owes_a_cached_property` true, so the seal and the seeded-cohort
        bookkeeping are already decided and nothing here re-derives them.

        Recorded at the pointer a refusal of the same use would carry, so the child contract
        keeps it under the same measurement (`_caller_cached_properties`): the row names a
        pair the seeded walk seeds, and under that seed no alternative is added, so the row
        is never "still" there and is always kept. Called for every use a refusal records a
        cached row for — a bound path of this process, a passthrough child's bound path at
        its call, an ordinary read that would be refused unestablished, a declared read, and a
        child's required or cached read at its call. A writer that composes a bound path from a
        DDP source — its own `current` value or another property, defaulted or not — records
        the same rows for each SOURCE from the alternatives it captured when it ran, at the
        binding it feeds (`_check_bound_key`).

        ``nonstrict`` (correction batch 30): the use is a non-strict read a call passes on to its
        own callers (`_judge_a_cached_property_row`), so each row is a non-strict one.
        """
        if key[0] != DDP:
            return
        for token in writers.get(key) or ():
            if isinstance(token, str) and token.startswith(CALLER_CACHE_WRITER):
                if nonstrict:
                    nonstrict_cached_reads.append((pointer, token[len(CALLER_CACHE_WRITER):], key[1]))
                    continue
                unestablished_cached_keys.append((
                    pointer, token[len(CALLER_CACHE_WRITER):], key[1],
                    request_profile_ref if bound else None, bound,
                ))

    def _check_one_writer(node, binding, writer, sub_path) -> bool:
        """The composition checks for ONE possible writer; False once one is reported.

        What the failure OWES is recorded by the caller of this function, through the same rule
        a proved binding uses: this one reports, and records only what the writer's own unmet
        SOURCES owe (`unmet_origins`).
        """
        if writer is None:
            # CALLER_WRITER: a called passthrough child's caller composes this
            # property, and every call checks that composition against this binding.
            return True
        writer_semantic, unmet_reads, _owed_behind, unmet_origins = writer
        if unmet_reads:
            # The writer itself composes from a property nothing established.
            # A default on that read does NOT discharge it here: for an ordinary
            # read a default is a defined value, but this one becomes the request
            # PATH, so defaulting addresses the wrong resource instead of failing.
            # A source that only a caller's cached documents can supply is recorded exactly
            # as an unmet ordinary read of it is, at the pointer this refusal carries
            # (amendment 3 §7-§8): that cache's requirement where the documents are still
            # the cached ones, and the cache they were retrieved from, which a seeded cohort
            # clearing it credits, past a step that hands them on unchanged.
            for source_name, cache_ref, ridden, origins in unmet_origins:
                if cache_ref is not None:
                    unestablished_cached_keys.append(
                        (node.source_path + sub_path, cache_ref, source_name, None, False))
                if ridden is not None:
                    read_cache_origins.append((node.source_path + sub_path, source_name, ridden))
                for origin in origins:
                    # A cache the documents came out of before the retrieve: its callers owe the
                    # source property exactly as they owe a read of it (`_Stream.retrieved_origins`).
                    read_cache_origins.append((node.source_path + sub_path, source_name, origin))
                    unestablished_cached_keys.append(
                        (node.source_path + sub_path, origin, source_name, None, False))
            _report(
                PROCESS_IR_SEMANTIC_DYNAMIC_PATH_DDP_NOT_ESTABLISHED,
                node,
                evidence=(("state_scope", unmet_reads[0][0]),),
                sub_path=sub_path,
            )
            return False
        sources = tuple(getattr(writer_semantic, "source_values", ()) or ())
        if not any(getattr(s, "value_type", None) != "static" for s in sources):
            _report(
                PROCESS_IR_SEMANTIC_DYNAMIC_PATH_NO_DYNAMIC_SEGMENT,
                node,
                evidence=(("state_scope", DDP),),
                sub_path=sub_path,
            )
            return False
        # The profile pairing is a biconditional, and it is what makes the
        # binding's own ``request_profile_ref`` a pinned fact rather than a
        # second copy: the emitted parameter-profile attribute is meaningful
        # only with a profile element, so the two must agree exactly.
        # Compared by RESOLVED IDENTITY, not by the authored token. What the
        # emitter writes is the resolved component id, so two different refs
        # that name one component are one profile and must agree — comparing
        # tokens reported a mismatch for a pair that emits identically, and
        # rejected several sources aliased to one component as "several
        # profiles". This is the same defect as the whitespace one above, in its
        # other half: a validator whose key is weaker than the runtime's.
        pairs = {
            (_profile_identity(getattr(s, "profile_ref", None)),
             getattr(s, "profile_type", None))
            for s in sources
            if getattr(s, "value_type", None) == "profile"
        }
        if len(pairs) > 1:
            _report(
                PROCESS_IR_SEMANTIC_DYNAMIC_PATH_PROFILE_BINDING_MISMATCH,
                node,
                evidence=(("reader_count", len(pairs)),),
                sub_path=sub_path,
            )
            return False
        declared = _profile_identity(binding.request_profile_ref)
        expected = next(iter(pairs))[0] if pairs else None
        if declared != expected:
            _report(
                PROCESS_IR_SEMANTIC_DYNAMIC_PATH_PROFILE_BINDING_MISMATCH,
                node,
                evidence=(("reader_count", len(pairs)),),
                sub_path=sub_path,
            )
            return False
        return True

    def _identity(ref):
        """A profile ref as the resolved ``(component id, profile type)`` identity.

        The connector module's own resolver, so a map, a call and a cache agree
        about what "the same profile" means — resolved component id, and only for
        a real profile component. The nested ``_profile_identity`` above answers
        the bound-path rule's narrower question and is left as it is.
        """
        return _resolved_profile_identity(index, ref)

    def _proved_profile(content):
        """THE retrieve's proof rule: the one profile documents of ``content`` (identities, None for unknown)
        prove — exactly one, and no unknown beside it — else None (#184 D2).

        One function, read by the retrieve itself and by every judgment of what a retrieve hands on that a
        call makes for its child (#186, architect evaluation 2): the twin's write of retrieved documents
        refuses only a profile this rule proves, over everything the writes reaching the cache stored, so a
        call judging it over the caller's documents and the child's together asks exactly this question."""
        return next(iter(content)) if len(content) == 1 and None not in content else None

    def _completable(content):
        """Whether ``content`` leaves a retrieve's proof to what callers add: nothing stored, or one proved
        profile. Anything else stays unproved whatever they add, so nothing they add is refused (#186)."""
        return content is not None and (not content or _proved_profile(content) is not None)

    def _ref_naming(identity):
        """A profile ref naming ``identity``, or None for none (#186).

        The identities a walk records are resolved from the refs this table names (`_identity`), so one of
        them names it; the least, so the row is deterministic. A caller resolves it with the same table."""
        if identity is None:
            return None
        return min(ref for ref in index if _identity(ref) == identity)

    def _requires(stream, identity, ref):
        """Record what a consumer needs of documents this process cannot prove.

        Documents a caller handed over (a passthrough entry) state a requirement of
        that caller. Documents read from a cache a caller's documents may share state a
        requirement of those callers (`caller_cache`), whatever this process stored there
        beside them: the consumer is still judged against this process's own content, and
        each call judges what it stored. Any other stream records nothing: the consumer is
        checked against it instead.
        """
        if identity is not None and stream.origin_node in staged_retrieves:
            # #186 (integration review r5): a consumer needing a profile of documents retrieved over staged content —
            # directly, or through any re-cache of them (review r19).
            read_caches.update(staged_retrieves[stream.origin_node])
        if stream.state == STREAM_CALLER_ENTRY:
            entry_requirements.append(identity)
            entry_requirement_refs.append(ref)
        elif stream.caller_cache is not None:
            cache_requirement_refs.append((stream.caller_cache, ref))

    def _advance_stream(node, semantic, state, stream, legacy, removal_runs):
        """Check this node's profile consumers against the reaching stream, then step it (#184 D2).

        Returns ``(state, stream, legacy)``; ``state`` changes only in its cache
        content. ``legacy`` is on while the reaching documents were last produced
        by a legacy ``source`` endpoint, and a first-class call turns it off again.
        So does a cache retrieve whose cache may hold documents the legacy source did not
        produce: the retrieved documents are whatever the writes reaching the cache stored,
        and the content facts say, per write, whether that was the legacy source's documents
        (`_State.holds_only_legacy_source_documents`). Until correction batch 30 a retrieve
        handed ``legacy`` on unchanged, so a first-class call's cached documents kept the
        exemption in one process while a called child's caller judged the same consumer's
        requirement (QA-184-s1-r29-02).
        Together with ``_feeds_only_a_legacy_target`` it scopes the named legacy
        exemption. That dialect's maps and property writers were never
        profile-checked, and they keep the exemption rather than being judged
        against a stream a legacy endpoint cannot state.

        A consumer on a no-producer stream is left to connector resolution, which
        refuses it as a cardinality defect (#184 A4). Reporting a profile verdict
        beside that would name a symptom of the same root cause. The one exception
        is a profile-valued source on the untouched scheduled entry: the empty No
        Data document carries no payload, so no element can be read out of it by
        profile (amendment 2 §4). That holds whether or not anything downstream
        needs documents.

        Documents read from a cache are judged by what the writes reaching the read
        stored, with one rule every typed consumer shares
        (``cache_content_judgement``). Each consumer still records its requirement
        first, so a caller-filled cache keeps the obligation every call proves.
        """
        if not profile_proof:
            return state, stream, legacy
        kind = semantic.semantic_kind
        checked = not (legacy or _feeds_only_a_legacy_target(node.node_id))

        def mismatch(at_node, sub_path):
            _report(
                PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
                at_node,
                sub_path=sub_path,
                phase=_PROFILE_PHASE,
            )

        if kind == "set_property":
            if checked:
                for position, source in enumerate(semantic.source_values):
                    if getattr(source, "value_type", None) != "profile":
                        continue
                    # Documents whose producer states no profile (a Message, a Data
                    # Process, a call that declares no output) are not checked: such a
                    # step may build a document of this profile, and the source is
                    # served as not verified (C7). Cache content states one or refuses.
                    sub_path = "/source_values/{0}/profile_ref".format(position)
                    identity = _identity(source.profile_ref)
                    _requires(stream, identity, source.profile_ref)
                    judged = cache_content_judgement(stream, identity)
                    if judged is not None:
                        if not judged:
                            mismatch(node, sub_path)
                    elif stream.state == STREAM_CALLER_ENTRY:
                        if stream.identity is None:
                            stream = _handed_on(semantic, stream, _Stream(
                                STREAM_CALLER_ENTRY, identity,
                                provably_nonempty=stream.provably_nonempty))
                        elif identity != stream.identity:
                            mismatch(node, sub_path)
                    elif stream.state == STREAM_EMPTY_ENTRY or (
                        stream.state == STREAM_KNOWN and identity != stream.identity
                    ):
                        mismatch(node, sub_path)
            return state, stream, legacy

        if kind == "process_call":
            # #184 amendment 3 §8: a waiting call hands a Data Passthrough child the
            # documents reaching it, so every consumer its contract records is a
            # requirement of THIS stream. Amendment 1 §2: a consumption nothing states
            # never becomes NONE. A consumer the child's contract leaves unstated, and a
            # child whose entry cannot be derived, record an unknown requirement of this
            # stream too, so a forwarder hands its caller its child's unknown.
            contract = capabilities.child_entry_contract(semantic.process_ref)
            # The documents as they ARRIVE at the call: a stated requirement below narrows a caller's
            # documents to the profile it names, but the child's Branch hands every leg the arriving
            # documents, so a requirement stated on another leg proves nothing to this one (#186,
            # CDX-186-r1-01).
            arriving = stream
            if checked:
                for ref in _handed_document_requirements(contract, semantic.wait):
                    if ref is None:
                        _requires(stream, None, None)
                        continue
                    written = written_profile_ref(ref)
                    if ref == UNKNOWN_PROFILE_REQUIREMENT or written is not None:
                        # #186: a cache WRITE's requirement — into a cache of unknown profile, or one declaring
                        # or storing ``written`` (wave integration review r4). Refused where the ARRIVING
                        # documents' profile is proved and is not the target's, as the twin's Add to Cache is;
                        # passed on unchanged where a caller's documents arrive, and never a narrowing of the
                        # stream — a write consumes no profile.
                        target = None if written is None else _identity(written)
                        contradicted = arriving.identity is not None and (written is None or arriving.identity != target)
                        if arriving.caller_cache is not None:
                            # Documents retrieved from a cache a caller's documents may share: the
                            # child's write of them is a cache WRITE of retrieved documents, judged as
                            # the cache_put arm judges one — the retrieve's proof over everything the
                            # writes there stored, refusing only a proved profile — never the exact
                            # content requirement a consumer states (wave integration review r3).
                            if checked and contradicted and not capabilities.called_by_a_root:
                                mismatch(node, "/process_ref")
                            if checked and _completable(arriving.retrieved_own):
                                cache_write_requirement_refs.append((
                                    arriving.caller_cache, UNKNOWN_PROFILE_REQUIREMENT if written is None else written,
                                    _ref_naming(_proved_profile(arriving.retrieved_own))))
                            continue
                        _requires(arriving, None, ref)
                        if contradicted and arriving.state in (STREAM_KNOWN, STREAM_CALLER_ENTRY):
                            mismatch(node, "/process_ref")
                        continue
                    required = _identity(ref)
                    _requires(stream, required, ref)
                    if stream.state == STREAM_CALLER_ENTRY:
                        if stream.identity is None:
                            stream = _handed_on(semantic, stream, _Stream(
                                STREAM_CALLER_ENTRY, required,
                                provably_nonempty=stream.provably_nonempty))
                        elif required != stream.identity:
                            mismatch(node, "/process_ref")
                    elif stream.state != STREAM_KNOWN or required is None or required != stream.identity:
                        mismatch(node, "/process_ref")
            return state, stream, legacy

        if kind == "passthrough":
            if _entry is not None and _entry[1] is not None:
                # #187: a replay receives the documents as they ARRIVE at the call — what the flattened
                # twin's next step sees — so a staging write stores their actual profile, not the one its
                # cache declares (CDX-186-w7-01).
                return state, _entry[1], legacy
            # The caller's documents, as one group the gate at that call proved non-empty:
            # the one place non-emptiness is established rather than carried.
            return state, _Stream(STREAM_CALLER_ENTRY, provably_nonempty=True), legacy

        if kind == "connector":
            if semantic.role == "source":
                return state, _Stream(STREAM_UNKNOWN, origin="legacy"), True
            return state, stream, legacy

        if kind == "listener":
            operation = index.get(semantic.operation_ref) if semantic.operation_ref else None
            identity = _identity(getattr(operation, "input_profile_ref", None))
            if identity is None:
                return state, _Stream(STREAM_UNKNOWN, origin="undeclared"), legacy
            return state, _Stream(STREAM_KNOWN, identity, "listener", node), legacy

        if kind == "connector_call":
            binding = bindings[node.node_id]
            # QA-184-w-r32-02: a raw-XML operation's profiles are UNKNOWN. Its input is judged
            # wherever a declared one would be, and an unknown one satisfies nothing.
            input_unknown = profiles_unknown(index.get(binding.operation_ref))
            # A map's target must be what the call it feeds declares it accepts. The
            # mismatch is reported at the map, which is where #140 always reported it.
            # Direct call-to-call equality stays unchecked (D4): connector request and
            # response profiles are documented as non-validating, and amendment 1 keeps
            # that exemption for ordinary connector-to-connector metadata only.
            if checked and stream.state == STREAM_KNOWN and stream.origin == "map":
                declared = _identity(binding.input_profile_ref)
                if declared is None or declared != stream.identity:
                    mismatch(stream.origin_node, "/map_ref")
            if (
                binding.capability.accepts_input == "documents_required"
                or binding.input_profile_ref is not None
                or input_unknown
            ):
                # The call consumes the documents: on a caller's documents it requires
                # its declared input profile of them, and an undeclared one states
                # nothing a caller could discharge.
                _requires(
                    stream,
                    _identity(binding.input_profile_ref)
                    if binding.input_profile_ref is not None
                    else None,
                    binding.input_profile_ref,
                )
            # Documents read from a cache are not call-to-call metadata: a declared
            # input is judged against what the reaching writes stored, as every typed
            # consumer judges them, even when a call's output is what was stored. A child
            # boundary already applies the same obligation to the same content at its
            # call (ARCH-184-r1-02). Reported at the call's own operation, the base plan's
            # pointer for a typed call; an undeclared input states nothing to compare (D2).
            if checked and (binding.input_profile_ref is not None or input_unknown):
                if cache_content_judgement(stream, _identity(binding.input_profile_ref)) is False:
                    mismatch(node, "/operation_ref")
            # A first-class call's output is what flows on, so whatever a legacy
            # source produced upstream no longer reaches the next consumer.
            if not binding.capability.produces_output:
                return state, _Stream(STREAM_ABSENT), False
            # Its output is a NEW payload — the call builds the identity and origin, and the
            # payload marker `caller_cache` is dropped — but the documents keep the properties
            # of the ones it received (the property authority: a connector call is not a step
            # `_discards_document_properties` names, and the in-process walk keeps every
            # document-scoped key across it). So the property-channel markers travel on through
            # `_handed_on`: a bound use behind the call rides on the cache the documents were
            # retrieved from exactly as the flattened twin's binding keeps that cache's writer
            # (correction batch 28, QA-184-s1-r27-01).
            output = _identity(binding.output_profile_ref)
            if output is None:
                return state, _handed_on(semantic, stream, _Stream(STREAM_UNKNOWN, origin="undeclared")), False
            return state, _handed_on(semantic, stream, _Stream(STREAM_KNOWN, output, "call", node)), False

        if kind == "map":
            if stream.state in NO_PRODUCER_STREAMS:
                return state, stream, legacy
            symbol = index.get(semantic.map_ref) if semantic.map_ref else None
            is_map = symbol is not None and _canonical_type(symbol) == MAP_COMPONENT_TYPE
            source = _identity(symbol.input_profile_ref) if is_map else None
            target = _identity(symbol.output_profile_ref) if is_map else None
            # A map's source and target profiles are hard component requirements,
            # so an absent one is a mismatch, and so is a stream nothing proves.
            _requires(stream, source, symbol.input_profile_ref if is_map else None)
            judged = cache_content_judgement(stream, source)
            if judged is not None:
                # Documents read from a cache: the rule every typed consumer shares.
                contradicted = target is None or not judged
            elif stream.state == STREAM_CALLER_ENTRY:
                # On the caller's documents the map's source IS the requirement;
                # only a contradiction with an earlier requirement on this path is
                # provable inside the child.
                contradicted = (
                    source is None
                    or target is None
                    or (stream.identity is not None and source != stream.identity)
                )
            else:
                contradicted = (
                    source is None
                    or target is None
                    or stream.state != STREAM_KNOWN
                    or source != stream.identity
                )
            if checked and contradicted:
                mismatch(node, "/map_ref")
            # The map owns its own input mismatch. Downstream consumers are judged
            # against what it declares it emits, so one wrong map is reported once. Its
            # documents keep their properties, so the caches they were retrieved from travel
            # on with them (`_handed_on`, ARCH-184-r3-01).
            if target is None:
                return state, _handed_on(semantic, stream, _Stream(STREAM_UNKNOWN, origin="map")), legacy
            return state, _handed_on(semantic, stream, _Stream(STREAM_KNOWN, target, "map", node)), legacy

        if kind == "cache_put" and stream.state == STREAM_CALLER_ENTRY:
            # Staging the caller's documents: the cache's declared profile is what
            # the child requires of them, and an undeclared cache states nothing.
            declared_refs = cache_profiles.get(semantic.cache_ref, ())
            identities = {_identity(ref) for ref in declared_refs}
            unknown = semantic.cache_ref in unknown_caches
            # Declarations that disagree state no single profile the child requires, and
            # the staged documents are checked against each of them. An UNKNOWN profile
            # (QA-184-w-r32-02) states none either, and contradicts any the caller proves.
            declared_ref = declared_refs[0] if len(identities) == 1 and not unknown else None
            declared = _identity(declared_ref) if declared_ref is not None else None
            # #186: an UNKNOWN cache states a requirement every proved profile contradicts — None
            # would be skipped by every call, admitting a caller the twin refuses. A declared (or
            # stored) profile is the requirement of a WRITE, which refuses only a proved other profile,
            # so it is marked as one (wave integration review r4) — unless the cache is read again
            # (resolved at the walk's end, Stage-2 review r16); an undeclared cache states nothing.
            if declared_ref is not None and not unknown and stream.state == STREAM_CALLER_ENTRY:
                entry_staged.append((len(entry_requirement_refs), semantic.cache_ref, declared_ref))
            _requires(stream, declared, UNKNOWN_PROFILE_REQUIREMENT if unknown else (
                None if declared_ref is None else CACHE_WRITE_REQUIREMENT_PREFIX + declared_ref))
            if checked and stream.identity is not None and (unknown or any(
                identity is not None and identity != stream.identity for identity in identities
            )):
                mismatch(node, "/cache_ref")
            # What the step hands on is the document-emission authority's, as for a removal.
            return (
                state.with_content(semantic.cache_ref, declared, legacy_source=legacy,
                                   staged=semantic.cache_ref if declared_ref is not None and not unknown else None),
                _Stream(STREAM_ABSENT) if kind in ZERO_EMISSION_SEMANTIC_KINDS else stream,
                legacy,
            )

        if kind == "cache_put":
            identity = stream.identity if stream.state == STREAM_KNOWN else None
            # An UNKNOWN cache profile (QA-184-w-r32-02) matches nothing: the documents are
            # checked against it exactly as against a declared profile, and never prove it.
            # #186 (architect evaluation 2): in a CALLED process, documents retrieved from a cache a
            # caller's documents may share are judged at each call instead — beside a caller's
            # documents of another profile, or of none, the twin's retrieve proves nothing and its
            # write refuses nothing. A top-level process has no caller to add any, and is judged here.
            deferred = stream.caller_cache is not None and capabilities.called_by_a_root
            if checked and identity is not None and not deferred and (semantic.cache_ref in unknown_caches or any(
                _identity(declared_ref) != identity
                for declared_ref in cache_profiles.get(semantic.cache_ref, ())
            )):
                mismatch(node, "/cache_ref")
            if checked and stream.caller_cache is not None and _completable(stream.retrieved_own):
                # #186 (ARCH-186-e1-01): a cache write consumes the documents that reach it. Where those
                # were retrieved from a cache a caller's documents may share, the profile the target
                # cache declares — or the UNKNOWN one — is what the callers' writes to that cache must
                # not CONTRADICT, judged at each call as the twin's write is judged here: only a proved
                # profile is refused, so documents whose profile nothing states pass (CDX-186-r3-01).
                # Its own channel, `cache_write_requirement_refs`, because a map or a declared input
                # needs the profile and a write needs only no other one. The row names what this
                # process's own writes stored there, which the retrieve hands on beside a caller's
                # (architect evaluation 2); own documents of no single proved profile leave nothing
                # any caller could make proved, so they record none.
                for declared_ref in cache_profiles.get(semantic.cache_ref, ()):
                    cache_write_requirement_refs.append(
                        (stream.caller_cache, declared_ref, _ref_naming(_proved_profile(stream.retrieved_own))))
                if semantic.cache_ref in unknown_caches:
                    cache_write_requirement_refs.append(
                        (stream.caller_cache, UNKNOWN_PROFILE_REQUIREMENT, _ref_naming(_proved_profile(stream.retrieved_own))))
            # Add to Cache hands on no documents, as the document-emission authority
            # states: the path ends here.
            # #186 (review r19): a re-cache of documents retrieved over staged content keeps the staging write each
            # came from, so a later consumer of the copy relies on it.
            restaged = staged_retrieves.get(stream.origin_node, ())
            state = state.with_content(semantic.cache_ref, identity, legacy_source=legacy)
            for source in restaged:
                state = state.with_content(semantic.cache_ref, identity, legacy_source=legacy, staged=source)
            return (
                state,
                _Stream(STREAM_ABSENT) if kind in ZERO_EMISSION_SEMANTIC_KINDS else stream,
                legacy,
            )

        cache_reads = [key[1] for key, _default, _strict in _reads_of(semantic) if key[0] == CACHE]
        if cache_reads and kind in TRIGGERED_REPLACEMENT_SEMANTIC_KINDS:
            if stream.state == STREAM_ABSENT:
                # Nothing arrives, so the read never runs: it cannot invent a
                # stream after a path its documents were consumed on.
                return state, stream, legacy
            if getattr(semantic, "external_writer", False):
                # An outside writer's content has no profile this process can see
                # (D6); the declared cache profile is not a substitute for it.
                state = state.with_content(cache_reads[0], None, legacy_source=False)
            staged_sources = sorted({fact[2].source for fact in state.content
                                     if fact[0] == cache_reads[0] and isinstance(fact[2], _Staged)})
            if staged_sources:
                staged_retrieves[node] = tuple(staged_sources)
            contents = state.content_of(cache_reads[0])
            # Whether a caller's documents may be among the ones retrieved, asked ONCE, here,
            # of the one authority. Both markers carry the same answer: a consumer records
            # what it needs of that cache's callers (amendment 1 rule 6), and a bound use
            # rides on it. Never "no write of this process reached the read": the cache
            # appends, so this process's own content sits BESIDE a caller's, and a consumer
            # the own content satisfies is still judged here while every call judges what it
            # stored (amendment 3 §7).
            shared = cache_reads[0] if _caller_documents_may_reach(state, cache_reads[0]) else None
            # #186: what this process's OWN writes stored there — a caller's seeded content is not
            # one (`legacy_source` None) — for a cache write of the retrieved documents, judged at
            # each call against what that caller stored beside them (architect evaluation 2).
            own = frozenset(fact[1] for fact in state.content if fact[0] == cache_reads[0] and fact[2] is not None) \
                if shared is not None else None
            # ... and the caches the RETRIEVED documents came out of before this one, which the
            # cohorts stored here carry. They travel with the documents; this read neither adds
            # to them nor re-judges them.
            inherited = tuple(sorted({
                token[len(CALLER_CACHE_WRITER):]
                for cohort in state.cohorts_of(cache_reads[0])
                for held, token in cohort.alternatives
                if held == CACHE_TRANSFER_UNPROVED and token.startswith(CALLER_CACHE_WRITER)
            }))
            # The named legacy exemption covers documents a legacy `source` last produced, and
            # the retrieved documents are the ones the writes reaching this cache stored: the
            # exemption crosses the retrieve only when every such write stored the legacy
            # source's own documents. A first-class producer's documents, a child's or an
            # outside writer's, or a caller's (no write of this walk reaches the cache) end it,
            # so the consumer behind is judged exactly as a called child's caller judges the
            # requirement it records (correction batch 30, QA-184-s1-r29-02). Never turned ON
            # here: a path outside the scope stays outside it.
            legacy = legacy and state.holds_only_legacy_source_documents(cache_reads[0])
            if _proved_profile(contents) is not None:
                return state, _Stream(STREAM_KNOWN, _proved_profile(contents), "cache", node,
                                      caller_cache=shared, retrieved_from=shared,
                                      retrieved_origins=inherited, retrieved_own=own), legacy
            # Nothing here proves one profile: no write reaches the read, writes disagree, or
            # an outside writer's content is unknown. The consumer is refused here either way.
            return state, _Stream(STREAM_UNKNOWN, origin="cache", caller_cache=shared,
                                  retrieved_from=shared, retrieved_origins=inherited, retrieved_own=own), legacy

        if kind == "cache_remove":
            # Whole-cache removal clears the cache's content, its cohorts and its
            # establishment, and hands on no documents: the path ends here, exactly as
            # after a cache write.
            if getattr(semantic, "remove_all_documents", False):
                # The SAME proof the transfer above applied, threaded rather than re-derived:
                # two sites apply this one rule, so one of them answering the question
                # differently is exactly how the seal came to be granted for a removal the
                # walk marks as possibly skipped (round r19).
                state = _after_a_whole_cache_removal(state, semantic.cache_ref, removal_runs)
            if kind in ZERO_EMISSION_SEMANTIC_KINDS:
                return state, _Stream(STREAM_ABSENT), legacy
            return state, stream, legacy

        if _replaces_document_stream(semantic):
            if kind == "data_process":
                # A data process reads unproved documents in a way nothing states, so
                # it cannot be recorded as requiring nothing of them. A Message ignores
                # its input's content and records no requirement.
                _requires(stream, None, None)
            if stream.state in (STREAM_EMPTY_ENTRY, STREAM_TOUCHED_ENTRY):
                return state, _handed_on(semantic, stream, _Stream(STREAM_TOUCHED_ENTRY)), legacy
            if stream.state == STREAM_ABSENT:
                return state, stream, legacy
            # The cache the documents were RETRIEVED from survives a step whose documents keep
            # their properties, whichever branch rebuilds the stream: `_handed_on` is the one
            # construction path, and `_discards_document_properties` — the measured property
            # authority the in-process walk drops document keys by — decides. A Message keeps
            # the properties, so a binding behind it is still a bound use of that cache, and the
            # caller that filled it is still one of the writers the path must pass for:
            # amendment 3 §7 requires a bound path to pass for every possible selected writer
            # and never to discard an inconvenient writer alternative. Dropping it admitted a
            # caller whose LITERAL path segment reached the request path, while the flattened
            # twin of the same legs was refused (ARCH-184-r2-01). A data process the authority
            # does not measure to keep them drops them, exactly as the in-process walk drops the
            # writers there.
            #
            # This comment once recorded that the steps which build their own stream — a map,
            # then a connector call — dropped both markers, calling the direction fail-closed
            # because crediting the caller would charge it for the step's output
            # (B21A-R3-OR-01). Measured false twice: behind a map (ARCH-184-r3-01) and behind a
            # connector call (QA-184-s1-r27-01) a bound use on documents retrieved from a cache a
            # caller shares was never charged to that cache, and the caller's literal path
            # segment escaped both compiler entry points while the flattened twin was refused.
            # The argument is about the PAYLOAD, and the payload marker is what a rebuild drops.
            #
            # `caller_cache` stays withheld: past a step that rebuilds the stream the payload is
            # no longer the cached one a caller stored, so no CONTENT requirement is recorded
            # against it. A PROPERTY use behind the step still records the cached-property row
            # itself, through the property marker (`_caller_cached_origin`, correction batch 29,
            # QA-184-s1-r28-01) — not only where a cohort seed clears it. Both markers already
            # carry the retrieve's own answer to `_caller_documents_may_reach`, so nothing
            # re-asks it here.
            return state, _handed_on(semantic, stream, _Stream(STREAM_UNKNOWN, origin="opaque")), legacy

        return state, stream, legacy

    def _child_may_write_caches(state, contract):
        """What a child's cache writes may leave in this execution's caches.

        A child shares its caller's document caches (capture `cap184-shared-cache`),
        and what it stores carries a profile and a property cohort this process cannot
        see. Which caches those are is `_caches_a_call_may_write`.

        A child that may write one also ends any proof that a removal on this path left it
        holding this process's own documents alone (amendment 3 §7-§8).
        """
        for ref in _caches_a_call_may_write(cache_refs, contract):
            state = state.with_content(ref, None, legacy_source=False).with_cohort(ref, UNKNOWN_COHORT)
        return state

    def _judge_a_cached_property_row(node, semantic, state, leg, invalidated, cache_ref, name,
                                     request_profile_ref, bound, nonstrict=False):
        """ONE cached-property row of a called child, judged at the call (#184 amendment 3 §7-§8).

        The call retrieves on the child's behalf, so the row is judged as the child's own retrieve
        judges it: the stored cohorts meet, and a bound path must pass for every writer
        alternative. ``nonstrict`` (correction batch 30) judges a non-strict row no writer here can
        fail the same way and records every row it would owe as a non-strict one: the refusal is
        not this call's to make, so a failed retrieve is passed on rather than reported.
        """
        external = capabilities.writes_cache_externally(cache_ref)
        shared = _caller_documents_may_reach(state, cache_ref)
        # This call retrieves on the child's behalf, so it is one more place documents come
        # out of a cache: the ones this process re-cached there carry the caches they came
        # out of first, and what the child needs of them is owed to those caches too
        # (`_cohort_at_write`'s origin alternative). Read off the same cohorts the overlay
        # below reads, so the call and an in-process use of the same documents name one set.
        origins = tuple(sorted({
            token[len(CALLER_CACHE_WRITER):]
            for cohort in state.cohorts_of(cache_ref)
            for held, token in cohort.alternatives
            if held == CACHE_TRANSFER_UNPROVED and token.startswith(CALLER_CACHE_WRITER)
        }))
        if _call_stores_nothing_in(state, cache_ref, external):
            proved = True
        else:
            retrieved, carried, _documents, _dropped, _count = _overlay_cache_read(
                _RetrieveAtCall(cache_ref, external),
                state, {}, frozenset(), invalidated, _Stream(STREAM_UNKNOWN),
            )
            if bound:
                # The retrieve this call makes on the child's behalf IS where these
                # documents come out of the cache, so the binding's own row is recorded
                # inside the check, on whichever outcome it reaches.
                proved = _check_bound_key(
                    node, _InheritedBinding(name, request_profile_ref), retrieved, carried,
                    "/process_ref", cached_from=cache_ref if shared else None, origins=origins,
                    owes_the_retrieve_on_failure=True,
                )
            else:
                proved = retrieved.establishes((DDP, name))
                if proved:
                    # The documents this process stored there may carry a value its OWN
                    # caller stored in another cache before a re-cache: owed to that one.
                    _owe_the_caches_behind(node.source_path, (DDP, name), None, False, carried,
                                           nonstrict=nonstrict)
                else:
                    # Unshared, the refusal is this process's own defect: no caller's
                    # state, entry documents or cached documents can discharge it.
                    _classify_unmet_read(
                        node, semantic, (DDP, name), leg,
                        extra=(("effect_kind", "subprocess"),),
                        invalidated=invalidated | {CACHE_TRANSFER_UNPROVED},
                        cached_from=cache_ref if shared else None,
                        upward=shared, origins=origins, nonstrict=nonstrict,
                    )
        if proved and _caller_owes_a_cached_property(cache_ref, name, capabilities, state):
            if nonstrict:
                nonstrict_cached_reads.append((node.source_path, cache_ref, name))
            else:
                unestablished_cached_keys.append((
                    node.source_path + ("/process_ref" if bound else ""),
                    cache_ref, name, request_profile_ref if bound else None, bound,
                ))

    def _discharge_child_contract(node, semantic, state, leg, writers, invalidated, stream, replay=None):
        """Everything ONE call owes its child's entry contract (#184 amendment 3 §8).

        Each call discharges its own row, so two parents' facts never combine. The
        document-profile half is checked with the stream proof, in `_advance_stream`.
        Returns the state after the call: what the child may have put in a cache, and
        what it guarantees a call that provably ran it.
        """
        contract = capabilities.child_entry_contract(semantic.process_ref)
        form = contract.entry_form if contract is not None else None
        # #186 (review r16, integration review r5): the caches whose profile this child relies on — a stated profile
        # requirement, or every cache where nothing derives the child.
        if contract is None or contract.entry_form == "unknown":
            read_caches.update(cache_refs)
        else:
            relied = {row[0] for row in contract.cache_requirements if row[1] is not None}
            read_caches.update(relied)
            # ... and the staging writes those caches' documents came from, through any re-cache (integration r6).
            read_caches.update(fact[2].source for fact in state.content
                               if fact[0] in relied and isinstance(fact[2], _Staged))
        context, own = _call_prefix(prepared.ir, node.source_path)
        # Keyed on this parent's own entry form, read off its own CFG and never off a caller.
        predecessor = _prefix_predecessor(context, own, stream.native_kind, classify_entry(prepared.cfg))
        if form == "passthrough" and not semantic.wait:
            _report(
                PROCESS_IR_CAPABILITY_ENTRY_CONTEXT_UNSUPPORTED,
                node,
                sub_path="/wait",
                phase=_CAPABILITY_PHASE,
            )
        elif predecessor is not None and (
            not process_call_prefix_admitted(context, predecessor, form, semantic.wait)
            or None in contract.document_requirements
            or UNKNOWN_PROFILE_REQUIREMENT in contract.document_requirements
        ):
            # Native work before a call is a verified hand-off: admitted only for an
            # attested evidence key, into a child that states everything it consumes.
            _report(
                PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED,
                node,
                phase=_CAPABILITY_PHASE,
            )
        if contract is None or form == "unknown":
            return _child_may_write_caches(state, None)
        if form == "passthrough":
            for name, request_profile_ref in contract.required_writers:
                _check_bound_key(
                    node, _InheritedBinding(name, request_profile_ref), state, writers,
                    "/process_ref",
                    cached_from=_caller_cached_origin((DDP, name), stream, invalidated),
                    rides_on=None if stream is None else stream.retrieved_from,
                    origins=() if stream is None else stream.retrieved_origins,
                )
        # #186: the leg order each execution-scoped requirement was found in, so the call reports
        # the code the flattened twin's walk reports at the read: a later-leg writer the child or a
        # process between it and the read holds is a Branch-order error there, whoever calls.
        orders: Dict[StateKey, Set[bool]] = {}
        for scope_, name_, later_ in contract.required_read_leg_orders:
            orders.setdefault((scope_, name_), set()).add(bool(later_))
        for raw in contract.required_reads:
            key = (raw[0], raw[1])
            if state.establishes(key):
                # Proved on documents that may carry a caller's cached value: still owed.
                _owe_the_caches_behind(node.source_path, key, None, False, writers)
                continue
            for later_ in sorted(orders.get(key, {False})):
                _classify_unmet_read(
                    node, semantic, key, leg, extra=(("effect_kind", "subprocess"),),
                    invalidated=invalidated, cached_from=_caller_cached_origin(key, stream, invalidated),
                    rides_on=stream.retrieved_from, origins=stream.retrieved_origins, later_leg=later_,
                )
        # #186 (SELF-184-73): the child's NON-strict reads of a document property off documents no
        # retrieve handed on, which it cannot fail itself, judged HERE by the in-process rule asked
        # of THIS process (`_nonstrict_read_can_fail`) — the writer set the flattened twin's walk
        # asks it of. The relation says which documents the twin's read sees:
        #   - ``inherits``: the ones handed over, so the read is judged exactly as a read at the call;
        #   - ``drops``: those, after a step discarded what they carried — a read before write when
        #     the property is established on them, else what invalidation this path already holds;
        #   - ``fresh``: a No Data child's own empty document, which nothing here reaches — a
        #     different-document-copy scope error wherever a writer exists.
        # Where nothing here writes the property the row passes on, in kind, to this process's
        # callers. A scheduled child's rows are all ``fresh`` by derivation; the override keeps a
        # call into one from reading the handed documents whatever a row says.
        for name, relation in contract.nonstrict_document_reads:
            key = (DDP, name)
            relation = "fresh" if form == "scheduled" else relation
            can_fail = _nonstrict_read_can_fail(prepared, key, capabilities)
            if relation == "inherits":
                if state.establishes(key):
                    if can_fail:
                        _owe_the_caches_behind(node.source_path, key, None, False, writers)
                    continue
                # Read off the handed documents as an own read at the call is: past a retrieve its
                # passed-on form is the cached-property row a retrieved read records.
                _classify_unmet_read(
                    node, semantic, key, leg, extra=(("effect_kind", "subprocess"),) if can_fail else (),
                    invalidated=invalidated, cached_from=_caller_cached_origin(key, stream, invalidated),
                    rides_on=stream.retrieved_from, origins=stream.retrieved_origins,
                    nonstrict=not can_fail,
                )
            elif not can_fail:
                _classify_unmet_read(node, semantic, key, leg, invalidated=invalidated, nonstrict=True,
                                     relation=relation)
            elif relation == "drops":
                # Only a property the handed documents carried can be dropped; one they never
                # carried keeps whatever this path already says of it.
                _classify_unmet_read(
                    node, semantic, key, leg, extra=(("effect_kind", "subprocess"),),
                    invalidated=invalidated | ({key} if state.establishes(key) else frozenset()),
                )
            else:
                _classify_unmet_read(node, semantic, key, leg, extra=(("effect_kind", "subprocess"),))
        # #186 (SELF-184-74): the child's NON-strict reads of a process property it cannot fail
        # itself. Established before the call, the twin's read is satisfied; otherwise a call whose
        # process ESTABLISHES the property anywhere fails it as the twin does — a Branch-order error
        # where a writer sits on a later leg (the row's own flag, or a later leg of this process's
        # Branch than the one holding the call), else a read before write. Nothing establishing it
        # here: the row passes on with the combined flag.
        for name, child_later_leg in contract.nonstrict_process_reads:
            key = (DPP, name)
            if state.establishes(key):
                continue
            if _nonstrict_read_can_fail(prepared, key, capabilities):
                _classify_unmet_read(node, semantic, key, leg, extra=(("effect_kind", "subprocess"),),
                                     invalidated=invalidated, later_leg=child_later_leg)
            else:
                _classify_unmet_read(node, semantic, key, leg, invalidated=invalidated, nonstrict=True,
                                     later_leg=child_later_leg)
        if profile_proof:
            # A cache the child reads holds what THIS execution stored there (capture
            # `cap184-shared-cache`), so the profile the child's consumers need must be
            # exactly what this process's writes that reach the call stored (amendment 1
            # rule 6).
            for cache_ref, profile_ref in contract.cache_requirements:
                contents = state.content_of(cache_ref)
                if _caller_documents_may_reach(state, cache_ref):
                    # This process's caller may have stored documents in the same cache,
                    # beside whatever this process stored there: a write appends and takes
                    # none of the caller's away (amendment 3 §7). The obligation is inherited
                    # and recorded exactly as a consumer of that cache records it. Keyed on
                    # "no write of this process reaches the call" until correction batch 21a,
                    # so a middle that staged the profile itself admitted a caller whose
                    # documents of another profile shared the cache (SELF-184-43's limit).
                    cache_requirement_refs.append((cache_ref, profile_ref))
                if profile_ref is None:
                    continue
                if not contents and _call_stores_nothing_in(
                    state, cache_ref, capabilities.writes_cache_externally(cache_ref)
                ):
                    # What this call CHECKS is the documents this process put in the cache,
                    # and it put none there: nothing it stored is of the wrong profile. The
                    # vacuous-row rule the cached-property rows below already apply, and the
                    # other half of inheriting the row whenever a caller's documents may be
                    # there — without it every caller storing nothing in a cache the child
                    # fills itself was refused. A child that reads the cache BEFORE filling it
                    # still refuses such a caller, for the cache it never established.
                    continue
                if replay is None and contents != frozenset({_identity(profile_ref)}):
                    _report(
                        PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
                        node,
                        sub_path="/process_ref",
                        phase=_PROFILE_PHASE,
                    )
            # #186 (CDX-186-r3-01): a write of what the child retrieves from a cache a caller fills is
            # refused where THIS process's writes there stored documents of a PROVED profile other than
            # the one the target cache declares (or any proved profile, for an UNKNOWN target) — the
            # twin's write refuses only a proved profile — and passed on where a caller's own documents
            # may be in the cache too.
            #
            # Architect evaluation 2: the documents the child retrieved are what THIS process stored
            # there AND what the child's own writes stored before its retrieve (the row's third part).
            # The twin's retrieve proves a profile only where the two together hold exactly one, so a
            # mixture — of two profiles, or of one and documents nothing proves — is refused nowhere.
            # Where documents of this process's callers may be there too, the row travels on with
            # what this process adds, and a CALLED process leaves the judgment to its callers.
            for cache_ref, profile_ref, own_ref in contract.cache_write_requirements:
                together = state.content_of(cache_ref) | (
                    frozenset() if own_ref is None else frozenset({_identity(own_ref)}))
                if not _completable(together):
                    continue
                if _caller_documents_may_reach(state, cache_ref):
                    cache_write_requirement_refs.append((cache_ref, profile_ref, _ref_naming(_proved_profile(together))))
                    if capabilities.called_by_a_root:
                        continue
                required = None if profile_ref == UNKNOWN_PROFILE_REQUIREMENT else _identity(profile_ref)
                if replay is None and together and _proved_profile(together) != required:
                    _report(
                        PROCESS_IR_SEMANTIC_PROFILE_MISMATCH,
                        node,
                        sub_path="/process_ref",
                        phase=_PROFILE_PHASE,
                    )
        # Amendment 3 §7-§8: the documents the child retrieves carry what every write that
        # reached the cache stored with them, the caller cohort included when this process
        # is itself called. Each row is judged as the child's own retrieve judges it,
        # never as a current-document overlay: the stored cohorts meet, and a bound path
        # must pass for every writer alternative.
        #
        # TWO questions, and correction batch 18 swung between two rules that conflated them:
        #   - what this call can CHECK is the documents THIS process put in the cache
        #     (`_call_stores_nothing_in`). A caller that stores none stores none wrong.
        #   - what this call OWES its own callers is `_caller_owes_a_cached_property`: the
        #     cache is shared, so documents this process did not write may reach it whatever
        #     this call proved, and the row travels up until a seeded caller cohort carries
        #     it. A refusal records it through `cached_from`; a row this call proved or
        #     answered vacuously is recorded here, with no finding, at the pointer that
        #     refusal would have used, so the contract keeps it under the same measurement.
        #
        # Both channels ask `_caller_documents_may_reach` of the state at the call, which is
        # where this call retrieves on its child's behalf. A refusal recorded `cached_from`
        # unconditionally until correction batch 21a, so a middle that provably emptied the
        # cache, re-cached what its caller stored ELSEWHERE and failed only for the want of
        # that other cache's seed charged the caller for the emptied cache too — while the
        # proved-row channel below, asked the same question, already stopped charging it.
        #
        # Correction batch 30 (QA-184-s1-r29-01): a NON-strict row of the child — a Decision operand
        # with no default, on documents it retrieved, that it writes nowhere — is decided HERE by
        # the in-process rule itself, `_nonstrict_read_can_fail`, asked of THIS process: a read
        # tolerates absence, not a writer it can never see. Where this process writes the property
        # anywhere, the flattened twin holds that writer too, so the row is this call's
        # cached-property requirement exactly as a strict one is (and travels up as one); a
        # cache-less row — the documents' properties were discarded, or no caller's document can
        # reach the read — fails outright, READ_BEFORE_WRITE as the twin serves it. Where nothing
        # here writes it, the row passes on unchanged in kind, judged by the same retrieve on the
        # child's behalf, to be decided by whichever caller holds a writer.
        applied, passed_on = [], []
        for cache_ref, name in contract.nonstrict_cached_reads:
            if not _nonstrict_read_can_fail(prepared, (DDP, name), capabilities):
                passed_on.append((cache_ref, name))
            elif cache_ref is None:
                _classify_unmet_read(
                    node, semantic, (DDP, name), leg, extra=(("effect_kind", "subprocess"),),
                    invalidated=invalidated | {CACHE_TRANSFER_UNPROVED}, upward=False,
                )
            elif (cache_ref, name, None, False) not in contract.cache_property_requirements:
                applied.append((cache_ref, name, None, False))
        if applied:
            # The effective contract of THIS call: the repeated-run question below asks it too.
            contract = contract.model_copy(update={"cache_property_requirements": tuple(
                contract.cache_property_requirements) + tuple(applied)})
        for cache_ref, name, request_profile_ref, bound in contract.cache_property_requirements:
            _judge_a_cached_property_row(node, semantic, state, leg, invalidated, cache_ref, name,
                                         request_profile_ref, bound)
        for cache_ref, name in passed_on:
            if cache_ref is None:
                nonstrict_cached_reads.append((node.source_path, None, name))
                continue
            _judge_a_cached_property_row(node, semantic, state, leg, invalidated, cache_ref, name,
                                         None, False, nonstrict=True)
        if form == "scheduled" and stream.count != COUNT_ONE:
            unstable_caches = _repetition_unstable_caches(contract, cache_refs, semantic)
            causes = {cause for cause, _cache_ref in unstable_caches}
            if contract.required_reads and not contract.state_known:
                causes.add(PROCESS_CALL_REPEAT_CAUSES.unknown_effects)
            if causes:
                # A No Data child runs once per arriving document, so a later run may
                # find a cache an earlier run changed (amendment 1 rule 8); a process
                # property it rewrites stays established for the next run.
                #
                # Its own code since QA-184-s1-r21-01. The evidence's `state_scope` names the
                # scope of the state involved — `cache` for an unstable cache, else the scope
                # of the first state the child reads before writing — and alone does not tell
                # the causes apart: a child with unknown effects whose first read is a cache
                # serves `cache` too. So the finding also carries one `repeat_cause` entry for
                # EVERY cause that holds, read off the predicates that decided the refusal
                # above, and the served remediation keys one answer to each value
                # (QA-184-s1-r24-01, the second instance of a remediation that branched on a
                # cause the finding did not carry). No cache reference is served — findings
                # carry no authored text.
                scope = CACHE if unstable_caches else sorted(
                    key[0] for key in contract.required_reads)[0]
                _report(
                    PROCESS_IR_CAPABILITY_PROCESS_CALL_REPEATED_RUN_UNSTABLE,
                    node,
                    evidence=(("state_scope", scope),) + tuple(
                        ("repeat_cause", cause) for cause in sorted(causes)),
                    phase=_CAPABILITY_PHASE,
                )
        if replay is not None:
            # #187: the caches HOLD what the child's own walk left in them, run from this caller's — its
            # removals, joins, copies and grandchildren included, in the order they run. A profile mismatch
            # that walk found and the child's own validation does not report exists because of THIS caller's
            # documents, and is reported here, once.
            state = _apply_replay(state, replay.after)
            if profile_proof and replay.new_profile_mismatch:
                _report(PROCESS_IR_SEMANTIC_PROFILE_MISMATCH, node, sub_path="/process_ref", phase=_PROFILE_PHASE)
            # What the child may store carries properties and writers this process cannot see, as for any call.
            for ref in _caches_a_call_may_write(cache_refs, contract):
                state = state.with_cohort(ref, UNKNOWN_COHORT)
        else:
            state = _child_may_write_caches(state, contract)
        # Amendment 3 §8: a cache this child may have emptied is no longer established,
        # whatever filled it before the call — a later read of it would retrieve nothing.
        # Applied BEFORE the guarantee below, so a child that removes a cache and then
        # fills it again on every normal completion still establishes it.
        for removed_ref in _caches_a_call_may_remove(cache_refs, contract):
            state = _without_cache_establishment(state, removed_ref)
        if replay is not None:
            state = _with_replayed_walk_facts(state, replay.after)
        # Amendment 1 rule 7: a waited child that completed normally established what its
        # contract guarantees. Execution state only: a child's document properties never
        # land on this process's sibling copies.
        # `proved`: `_child_guarantee` returns nothing unless exactly one document reaches
        # this call, which is strictly stronger than `_path_provably_runs` asks of a write
        # here — so a guarantee that crosses at all crossed on a path that runs, and a
        # process that forwards one keeps it. What it guarantees is already only what its
        # OWN every-completion proof allowed, so the proof composes rather than restarting.
        for key in _child_guarantee(semantic, contract, stream):
            state = state.with_write(key, proved=True)
        return state

    def _replay_call(semantic, state, stream, legacy) -> "Optional[_ReplayOutcome]":
        """#187: what a call leaves in this execution's caches, by running its child's own walk from them.

        The ONE decision whether a call is covered, taken before anything the call does is applied, so a
        covered call never also applies the summary channels it replaces. Covered: a walk whose context binds
        the call a program — a validation, or the derivation of the contract it is judged against, which bind
        the same ones (CDX-187-r1-01); a submitted child outside every call cycle; a derived entry form; a call that waits and aborts on error, on a path that
        carries documents; profile proof standing on both sides; and no cache write still in flight — this
        process's own earlier unwaited calls here, or the child's, which its replayed walk itself reports
        (`_replay_once`). Otherwise None, and the call falls back to its contract exactly as before.

        A Data Passthrough child runs once over the arriving group, so ONE run from the arriving stream. A
        No Data child runs once per arriving document: one run where exactly one arrives, else the runs are
        iterated to a fixed point from the joined state — zero runs included, since the join keeps the state
        before the call."""
        if _session is None or semantic.semantic_kind != "process_call":
            return None
        program_id = capabilities.child_lineage_program(semantic.process_ref)
        if program_id is None or program_id not in _session.programs:
            return None
        contract = capabilities.child_entry_contract(semantic.process_ref)
        if contract is None or contract.entry_form not in _DERIVED_ENTRY_FORMS:
            return None
        if not (_waits_and_aborts(semantic) and stream.state != STREAM_ABSENT and profile_proof):
            return None
        if unwaited_cache_writes or unwaited_writes_of_an_unknown_cache:
            return None
        loaded = _load_replay_program(_session, program_id, prepared.symbols)
        if loaded is None:
            return None
        child, own = loaded
        replay_capabilities = own.model_copy(update=dict(
            {name: () for name in _CALLER_SEEDS}, called_by_a_root=capabilities.called_by_a_root))
        standalone = _standalone_profile_keys(_session, program_id, child, own)
        if contract.entry_form == "passthrough":
            return _replay_once(_session, program_id, child, replay_capabilities, state, stream, legacy, standalone)
        if stream.count == COUNT_ONE:
            return _replay_once(_session, program_id, child, replay_capabilities, state, None, False, standalone)
        current, mismatch_found = state, False
        for _round in range(len(child.cfg.nodes) * (len(cache_refs) + 1) + 2):
            outcome = _replay_once(_session, program_id, child, replay_capabilities, current, None, False, standalone)
            if outcome is None:
                return None
            mismatch_found = mismatch_found or outcome.new_profile_mismatch
            joined = _after_zero_or_more_runs(current, outcome.after)
            if (joined.execution, joined.proved, joined.content, joined.cohorts, joined.sealed) == (
                    current.execution, current.proved, current.content, current.cohorts, current.sealed):
                return _ReplayOutcome(joined, mismatch_found)
            current = joined
        return None

    def _transfer(node, state, leg, writers, on_documents, invalidated, stream, legacy):
        """Everything ONE node does to the facts carried on its path, in order.

        Lifted unchanged out of the recursive visit (#184 D12), so the controller
        below is pure control flow and the transfer rules keep a single statement.
        Returns the facts the node's successors start from.
        """
        # The one fact this transfer records about the WHOLE process rather than about the
        # path: whether an unwaited call may still be writing a cache nothing here can name.
        # Its companion `unwaited_cache_writes` is a set mutated in place; a bool is rebound,
        # so it needs the declaration or the walk keeps its initial False (measured: the
        # nested underivable-async cell stayed admitted without this line).
        nonlocal unwaited_writes_of_an_unknown_cache
        # Per-path, copy-on-write, and deliberately NOT part of `_State`: it is
        # never merged, so it cannot perturb the meet the whole module rests on.
        writers = writers if writers is not None else {}
        # Document-scoped keys whose value the documents AT THIS POINT carry.
        # One notion, fed by every channel that establishes a key and emptied
        # by the one event that invalidates them — see `_check_path_binding`.
        on_documents = on_documents if on_documents is not None else frozenset()
        # #184: document-scoped keys a stream-replacing step on THIS path dropped
        # and nothing has re-written since. Per path and never merged, like
        # `writers`; it only decides how an unmet read of such a key is reported.
        invalidated = invalidated if invalidated is not None else frozenset()
        # #184 D2: the profile of the documents reaching this node, per path and
        # never merged. A scheduled root starts from the empty No Data document.
        stream = stream if stream is not None else _Stream(STREAM_EMPTY_ENTRY, count=COUNT_ONE)
        # #184 amendment 1 rule 3: the marker that reached this node. The profile step
        # below rebuilds the stream, so the tail re-applies it.
        incoming_native = stream.native_kind
        # ... and whether the documents reaching it are still the enclosing Branch's input to
        # this leg, which the tail below re-applies for the same reason.
        incoming_leg_input = stream.leg_input
        # What THIS node establishes, kept separately: a node that replaces the
        # stream still writes onto the documents it emits, so its own writes
        # must survive its own replacement.
        established_here = set()
        # #184 amendment 1 rule 7: whether the documents reaching this node prove its
        # writes run at all. Read from the INCOMING stream, before the tail below rebuilds
        # it, so a write is judged against what was in front of it.
        provably_runs = _path_provably_runs(stream)
        # The proof a whole-cache removal's permissive half rests on, asked ONCE of the same
        # incoming stream and threaded to both places the removal is applied.
        removal_runs = _removal_runs_before_anything_after_it(stream)

        semantic = node.semantic
        # #187: whether this call's cache effect is its child's replayed walk, decided once, before the reads
        # below and every channel that would otherwise add what the child may store as unknown.
        replay = _replay_call(semantic, state, stream, legacy)

        # --- reads, checked against what is established HERE ----------------
        for key, has_default, strict in _reads_of(semantic):
            if has_default:
                continue
            if state.establishes(key):
                if strict or _nonstrict_read_can_fail(prepared, key, capabilities):
                    # A read that would be refused unestablished, proved on documents a caller
                    # may have stored beside this process's own: what it proved, each caller's
                    # documents must carry too. The same test the refusal below applies decides
                    # it — a defaulted read, and a non-strict one no writer here can fail, owe
                    # nothing, exactly as their refusals record nothing. (A defaulted SOURCE of a
                    # writer that composes a bound path is owed at that binding instead, where a
                    # default discharges nothing: see the writer capture below.) A non-strict read of a
                    # property this process writes somewhere is refused unestablished, so it
                    # owes: recording nothing there left the cache unnamed, a content seed then
                    # met the child's own cohort with an unknown one, and the called child was
                    # refused under callers that store nothing at all (correction batch 21a).
                    _owe_the_caches_behind(node.source_path, key, None, False, writers)
                continue
            # A non-strict reader tolerates ABSENCE (the wire carries a defined
            # empty default) but not a writer that exists somewhere unreachable.
            #
            # Where no writer exists HERE, the read is no finding of this process — but a caller's
            # writer is a writer it can never see, so it reaches the same recorder as every other
            # read and records what the callers must not do (correction batch 30,
            # QA-184-s1-r29-01). Skipping it before the recorder left a called child's Decision on
            # a property its caller writes with no row at all: the composition was admitted while
            # its flattened twin, whose process holds that writer, refused the read.
            if not strict and not _nonstrict_read_can_fail(
                prepared, key, capabilities
            ):
                _classify_unmet_read(
                    node, semantic, key, leg, invalidated=invalidated,
                    cached_from=_caller_cached_origin(key, stream, invalidated),
                    rides_on=stream.retrieved_from, origins=stream.retrieved_origins,
                    nonstrict=True,
                )
                continue
            _classify_unmet_read(
                node, semantic, key, leg, invalidated=invalidated,
                cached_from=_caller_cached_origin(key, stream, invalidated),
                rides_on=stream.retrieved_from, origins=stream.retrieved_origins,
            )

        # --- a trusted contract's declared READS are dependencies -----------
        # Applying only its writes made a contract that READS unwritten state
        # produce a valid report: the contract says the map consumes a key, and
        # nothing checked that anything establishes it.
        #
        # A declared read is always STRICT: the contract asserts the effect
        # consumes the key, so there is no wire default to fall back to.
        #
        # Reads and writes are interleaved IN STEP ORDER, one contract at a
        # time. One data_process node can carry several contracted scripts, and
        # they run in sequence — checking every read against the state from
        # before the whole node reported a script's read of what the PREVIOUS
        # script in the same node just wrote as read-before-write. The effects
        # are ordered, so the walk over them has to be too.
        # A FIRE-AND-FORGET child establishes nothing downstream. Its reads are
        # still dependencies — it consumes state when it is launched — but its
        # writes are unordered with respect to everything after the call, so
        # applying them proves a downstream read that may run first.
        #
        # This has to hold HERE, in the lattice, not only in the ordering
        # collector. That collector deliberately skips DDP (document scope is
        # not what an async race is about), so a DDP write applied here fell
        # through both checks and a `wait=False` child's declared DDP write
        # silently established a downstream read. DPP and cache only looked
        # correct because the ordering phase happened to cover them.
        establishes = _establishes_downstream(semantic)
        for effect in _trusted_effects(semantic, capabilities):
            for raw in effect.reads:
                key = (raw[0], raw[1])
                if state.establishes(key):
                    # Strict, like every declared read: owed where a caller's documents
                    # may carry the value this process's own writes proved.
                    _owe_the_caches_behind(node.source_path, key, None, False, writers)
                    continue
                _classify_unmet_read(
                    node, semantic, key, leg, extra=(("effect_kind", "declared_read"),),
                    invalidated=invalidated,
                    cached_from=_caller_cached_origin(key, stream, invalidated),
                    rides_on=stream.retrieved_from, origins=stream.retrieved_origins,
                )
            # A trusted contract contributes EXACT writes, visible to the next
            # contract ON THIS NODE — one data_process can carry several
            # contracted scripts and they run in sequence, so the walk over
            # them has to be sequential too.
            # #184 D5: a contract that writes a cache declares WHICH cache, never
            # the profile of what it stores, so that cache may now hold content of
            # unknown profile. Recorded whether or not the effect establishes
            # downstream: a fire-and-forget child may still have written by the
            # time a later read runs, and this is a MAY set.
            for key in effect.writes:
                if key[0] == CACHE and replay is None:
                    state = state.with_content(key[1], None, legacy_source=False)
                    # Not `ours`: documents this walk cannot see enter the cache here, so a
                    # removal before it no longer proves the cache holds this process's own.
                    state = state.with_cohort(key[1], UNKNOWN_COHORT)
            if not establishes:
                continue
            # #187 (CDX-187-r2-01): a subprocess summary's writes are the child's established-at-exit set, which
            # does not ask whether documents reach its writers, so they establish here but prove nothing: what a
            # call proves is what its child's contract guarantees, applied by `_discharge_child_contract` below.
            # A map or script runs in THIS process, where the path's own proof is the proof.
            effect_proved = provably_runs and semantic.semantic_kind != "process_call"
            for key in effect.writes:
                state = state.with_write((key[0], key[1]), proved=effect_proved)
                if key[0] == DDP:
                    on_documents = on_documents | {(key[0], key[1])}
                    established_here.add((key[0], key[1]))
                    invalidated = invalidated - {(key[0], key[1])}

        # --- opaque effects contribute uncertainty, never proof -------------
        opaque = _opaque_reason(semantic, capabilities)
        if opaque is not None:
            _report(
                PROCESS_IR_SEMANTIC_LINEAGE_EFFECT_UNKNOWN,
                node,
                severity="warning",
                evidence=(("effect_kind", opaque),),
            )

        # --- writes ---------------------------------------------------------
        # Contract writes are applied above, interleaved with their own reads.
        # Only the node's AUTHORED writes remain, and the two sets never meet
        # on one node: `_writes_of` covers set_property / cache_put, while
        # `_trusted_effects` covers map / process_call / data_process.
        for key in _writes_of(semantic):
            # Record WHICH node established the key on this path, along with any
            # of its own property reads that nothing had established yet (#155).
            # Both are captured HERE, against the state the writer actually ran
            # under — recovering them at the consumer would mean re-walking.
            if key[0] == DDP:
                # DDP sources only, and a default does NOT discharge them: a
                # document property has no source outside this process, so a
                # defaulted one composes the request path from a value nothing
                # wrote. A DPP source is deliberately NOT included — an
                # execution supplies dynamic process properties with the run
                # request, which is how the live-attested source-role path is
                # driven (capture `cap155-e1-source-dynamic-path`, where the
                # path's `key` segment arrives with the execution), so requiring
                # an in-process writer for it would refuse a shape the platform
                # runs green.
                unmet_here = tuple(
                    read_key
                    for read_key, _has_default, _strict in _reads_of(semantic)
                    if read_key[0] == DDP and not state.establishes(read_key)
                )
                # A `current` source re-uses the property's OWN value. The
                # served model calls that a read, but `_reads_of` does not record
                # one, and deliberately: the LEGACY chain accepts a `current`
                # composition with no earlier write and the shipped parity golden
                # freezes that shape, so teaching the general lineage model to
                # refuse it would break the oracle this compiler is measured
                # against. The read is recognised HERE, where it is decided only
                # for a bound request path — an ordinary property composed from
                # an unset `current` is an empty string the platform runs, while
                # the same value as a request PATH addresses the wrong resource
                # and does so silently.
                #
                # Asked of `on_documents`, and the choice of key IS the rule.
                # Two weaker keys were tried and both were wrong, in opposite
                # directions: `state` answers "was this written anywhere on this
                # path" and stays true across a document replacement, so it was
                # fail-open for a value written before one and appended to after;
                # `writers` holds only AUTHORED property nodes, so it discarded
                # writes a trusted contract or the caller had truthfully
                # declared, and was fail-closed for those. `on_documents` is
                # neither proxy but the fact itself — which document-scoped keys
                # the documents at this point carry — fed by every channel that
                # establishes one and emptied by the event that invalidates them.
                recomposes = any(
                    getattr(source, "value_type", None) == "current"
                    for source in getattr(semantic, "source_values", ()) or ()
                )
                if key not in on_documents and recomposes:
                    unmet_here = unmet_here + (key,)
                # Every DDP SOURCE the writer composes from — each `ddp` source, defaulted or
                # not, and the property itself for a `current` one — may carry a value a caller
                # stored in a shared cache the documents came from. A default discharges an
                # ordinary read, never one that becomes a request path (`DdpPropertySourceV1`),
                # and `unmet_here` above already ignores it; the obligation to the callers that
                # share the cache follows the same rule, and is owed per SOURCE property, not
                # per the property the path binds. Captured here, with the rest of the writer's
                # facts, against the state the writer ran under:
                #   - `owed_behind`: `(CALLER_CACHE_WRITER token, source name)` for a source the
                #     writer proved, recorded at the binding when every writer passes;
                #   - `unmet_origins`: `(source name, cache or None, retrieved-from or None)` for
                #     a source nothing established, recorded where the binding is refused exactly
                #     as an unmet ordinary read of it records (`_classify_unmet_read`), so the
                #     child contract measures it like any other cached-property requirement.
                # Recording the `current` recomposition alone let a defaulted source of another
                # name through: X-less documents a caller stored beside the child's own reached
                # the request path as the default (SOUND-21a-01).
                sources = {read_key for read_key, _has_default, _strict in _reads_of(semantic)
                           if read_key[0] == DDP}
                if recomposes:
                    sources.add(key)
                owed_behind = tuple(sorted(
                    (token, source[1])
                    for source in sources
                    for token in (writers.get(source) or ())
                    if token.startswith(CALLER_CACHE_WRITER)
                ))
                unmet_origins = tuple(
                    (read_key[1], _caller_cached_origin(read_key, stream, invalidated),
                     stream.retrieved_from, stream.retrieved_origins)
                    for read_key in unmet_here
                    if read_key[0] == DDP
                )
                writer_records[node.node_id] = (semantic, unmet_here, owed_behind, unmet_origins)
                writers = {**writers, key: (node.node_id,)}
            state = state.with_write(key, proved=provably_runs)
            if key[0] == DDP:
                on_documents = on_documents | {key}
                established_here.add(key)
                invalidated = invalidated - {key}

        # --- a bound request path, against this path's reaching writer -------
        _check_path_binding(node, semantic, state, writers, stream, invalidated)

        # --- a child's entry contract, discharged by THIS call (#184 amendment 3 §8)
        if semantic.semantic_kind == "process_call":
            state = _discharge_child_contract(node, semantic, state, leg, writers, invalidated, stream, replay)
            called = capabilities.child_entry_contract(semantic.process_ref)
            if not getattr(semantic, "wait", False) and not (
                    called is not None and (called.state_known or called.cache_writes_known)):
                # Not waited for, and what it writes is not all known: the caches it may still
                # be writing are not this process's to enumerate, and its own callers must use
                # their vocabulary rather than this one's silence (B21A-R4-SOUND-01's third
                # cell, where the middle that fires the underivable call names no cache at all).
                unwaited_writes_of_an_unknown_cache = True
            if not getattr(semantic, "wait", False):
                # Not waited for: its writes are unordered with respect to everything after the
                # call, this process's own whole-cache removal included. `abort_on_error` is a
                # different question and deliberately not asked here — a child this process
                # continues past has still finished, so a removal after it still follows it.
                unwaited_cache_writes.update(_caches_a_call_may_write(cache_refs, called))
            if called is not None:
                # ... and whatever the child says IT may still be writing is still in flight when
                # the child returns, so waiting for the child does not order it either. A child
                # whose entry nothing derives states nothing here: its own unwaited calls are
                # invisible, which is the bound this carry has (recorded, round 5).
                unwaited_cache_writes.update(called.unwaited_cache_writes)
                if called.unwaited_writes_of_an_unknown_cache:
                    # It cannot name them; this process can name its own, and any of them may be
                    # what that pending write lands in.
                    unwaited_cache_writes.update(cache_refs)
                    unwaited_writes_of_an_unknown_cache = True

        # A step that replaces the document stream ends every reaching writer's
        # claim: the documents leaving it never carried those properties. Applied
        # AFTER the check above so a binding ON the replacing node still sees the
        # writer that reached it, and only to `writers` — `_State` keeps #154's
        # model untouched.
        kind = semantic.semantic_kind
        count = stream.count
        properties_unknown = stream.properties_unknown
        if kind == "cache_put" and stream.state != STREAM_ABSENT:
            # #184 amendment 3 §7: the cohort the executing write stores, frozen now.
            state = state.with_cohort(
                semantic.cache_ref, _cohort_at_write(on_documents, writers, stream), ours=True
            )
        if kind == "cache_remove" and getattr(semantic, "remove_all_documents", False):
            state = _after_a_whole_cache_removal(state, semantic.cache_ref, removal_runs)
        if kind in TRIGGERED_REPLACEMENT_SEMANTIC_KINDS:
            if stream.state == STREAM_ABSENT:
                count = COUNT_UNKNOWN
            else:
                cohorts = state.cohorts_of(semantic.cache_ref)
                properties_unknown = getattr(semantic, "external_writer", False) or any(
                    cohort.possible is None for cohort in cohorts
                )
                before = state
                state, writers, on_documents, invalidated, count = _overlay_cache_read(
                    semantic, state, writers, on_documents, invalidated, stream
                )
                # Amendment 3 §7: "possible presence retains both alternatives, including
                # unknown provenance". A caller of this process may have stored documents in
                # this cache beside every cohort this walk sees, so each property the overlay
                # hands on may carry the caller's value: that caller is one more writer
                # alternative, owed wherever a use proves itself. Asked of the state BEFORE
                # the retrieve, per property, through the one gate — which also leaves out a
                # pair a seeded caller cohort already carries (its CALLER_WRITER is that
                # writer). Kept out of `_overlay_cache_read`, which answers for the cohorts
                # it is given and is served as such.
                token = CALLER_CACHE_WRITER + semantic.cache_ref
                owed = {
                    key for key in writers
                    if key[0] == DDP and _caller_owes_a_cached_property(
                        semantic.cache_ref, key[1], capabilities, before)
                }
                if owed:
                    writer_records[token] = None
                    writers = {
                        key: tuple(sorted(set(value) | {token})) if key in owed else value
                        for key, value in writers.items()
                    }
        elif _discards_document_properties(semantic):
            writers = {
                key: value for key, value in writers.items() if key[0] != DDP
            }
            # It holds document-scoped keys only, so replacement empties it —
            # EXCEPT what this node itself established. A contracted script that
            # declares it writes a property replaces the stream and writes onto
            # the documents it emits, so discarding its own declaration here
            # refused a document whose value genuinely survives.
            on_documents = frozenset(established_here)
            # #184 A5: the general lattice follows the documents too, with the same
            # exception, and the dropped keys are remembered on this path so an
            # unmet read of one is reported as read-before-write.
            state, dropped = _drop_replaced_document_keys(state, established_here)
            invalidated = invalidated | dropped

        # --- the stream profile (#184 D2) ----------------------------------
        state, stream, legacy = _advance_stream(
            node, semantic, state, stream, legacy, removal_runs)

        # --- the proved count and property knowledge (#184 amendment 3 §7) ---
        # Applied after the profile step, which rebuilds the stream, and independent
        # of whether the profile proof runs at all.
        if kind in _COUNT_PRESERVING_KINDS or kind in TRIGGERED_REPLACEMENT_SEMANTIC_KINDS:
            next_count = count
        else:
            next_count = COUNT_UNKNOWN
        if kind == "passthrough" or _opaque_reason(semantic, capabilities) in ("map", "script"):
            properties_unknown = True
        # #184 amendment 1 rule 7: non-emptiness travels the same way the count does, and
        # for the same reason — a step that hands on exactly the documents it received
        # cannot reduce a non-empty group to zero. `or` rather than a plain assignment
        # because the stream step itself ESTABLISHES the fact at a passthrough entry, whose
        # own kind preserves no count; a producer that may return no rows drops it, which is
        # the fail-closed half.
        #
        # A retrieve is the one other step this path can PROVE non-empty, and only from a
        # fact the walk already holds: a cache this path's own proved write filled
        # (`_retrieve_of_a_proved_cache`). Gated on `provably_runs` exactly as the
        # count-preserving carry is — a retrieve nothing reaches never runs, so what it
        # would hand on is not the question — and on nothing else: a retrieve of a cache
        # that may be empty still ends the proof.
        if kind == "passthrough" and _entry is not None and _entry[1] is not None:
            # #187 (architect evaluation 1): a replayed Data Passthrough entry is where the caller's documents
            # ARRIVE, not a step — the flattened twin has no node here, and its next step sees the caller's stream
            # unchanged. So every fact the caller proved about that stream is handed on as it arrived: its count
            # (a singleton stays a singleton, a possibly absent group never becomes one), its property knowledge,
            # its non-emptiness and whether it is a leg's input.
            return state, writers, on_documents, invalidated, _entry[1], legacy
        stream = stream._replace(
            count=next_count,
            provably_nonempty=(
                stream.provably_nonempty
                or (provably_runs and kind in _COUNT_PRESERVING_KINDS)
                or (provably_runs and _retrieve_of_a_proved_cache(semantic, state))
            ),
            properties_unknown=properties_unknown,
            native_kind=_native_work_marker(
                incoming_native, kind, getattr(_authored_at(prepared.ir, node.source_path), "kind", None)
            ),
            # A Branch hands every leg the same documents, so its own output IS each leg's
            # input. A step that hands on exactly the documents it received keeps it; a
            # control routes documents to one arm or to recovery and a producer replaces them,
            # so either ends it.
            leg_input=(
                kind == "branch"
                or (incoming_leg_input and kind in _COUNT_PRESERVING_KINDS and kind not in _CONTROL_KINDS)
            ),
        )

        return state, writers, on_documents, invalidated, stream, legacy

    def _edge_stream(edge, stream):
        """The stream a try_catch edge starts from.

        The platform hands the caught document to the recovery path, so documents
        exist there whatever reached the scope — the same fact connector
        resolution records — but nothing proves their profile. The catch edge carries
        no native-work marker: recovery keeps its own notify-only prefix rule, so a
        fresh stream starts without one and a caught stream drops it.
        """
        if edge.kind == "catch" and stream.state not in (STREAM_KNOWN, STREAM_UNKNOWN):
            return _Stream(STREAM_UNKNOWN, origin="catch", properties_unknown=stream.properties_unknown)
        if edge.kind == "catch":
            # the caught documents are not proved to be exactly the one that entered
            return stream._replace(count=COUNT_UNKNOWN, native_kind=None)
        return stream

    entry_state = _State()
    if _entry is not None:
        # #187: a replay starts from the CALLER's caches — what the flattened twin's walk holds when the
        # child's first leg runs — and from nothing else: the replay context carries no caller seed.
        caller = _entry[0]
        entry_state = _State(
            execution=frozenset(key for key in caller.execution if key[0] == CACHE),
            content=caller.content,
            # A cohort names its writers by node id, which is local to the walk that ran them, so the caller's
            # cohorts enter as one unknown cohort per cache that holds any: emptiness, the one cohort fact a
            # profile judgment reads (`_call_stores_nothing_in`), survives, and no token is read in a walk that
            # does not own it. Property precision is unchanged (#187 scope).
            cohorts=frozenset((ref, UNKNOWN_COHORT) for ref, _cohort in caller.cohorts),
            sealed=caller.sealed,
            proved=frozenset(key for key in caller.proved if key[0] == CACHE),
        )
    entry_documents = set()
    for key in capabilities.established_at_entry:
        entry_state = entry_state.with_write((key[0], key[1]))
        if key[0] == DDP:
            entry_documents.add((key[0], key[1]))
    # #184 amendment 3 §8: a called passthrough child's caller composes these, and each
    # call proves that writer against this child's binding.
    entry_writers: Dict[StateKey, Tuple[str, ...]] = {}
    for key in capabilities.caller_supplied_writers:
        inherited = (DDP, key[1])
        entry_state = entry_state.with_write(inherited)
        entry_documents.add(inherited)
        entry_writers[inherited] = (CALLER_WRITER,)
    if entry_writers:
        writer_records[CALLER_WRITER] = None
    # #184 amendment 1 rule 6: a called child's first-read caches hold what its callers
    # stored, which every call proves. Amendment 3 §7-§8: so do the document properties
    # stored with them, seeded as ONE caller cohort per cache whatever consumer reads it;
    # a cache the contract states no property of keeps an unknown cohort.
    cohort_names: Dict[str, Set[str]] = {}
    for cache_ref, name in capabilities.caller_cache_cohorts:
        cohort_names.setdefault(cache_ref, set()).add(name)
    for cache_ref, profile_ref in capabilities.caller_cache_contents:
        entry_state = entry_state.with_content(cache_ref, _identity(profile_ref), legacy_source=None)
        if _seeds_an_unknown_cohort(cache_ref, cohort_names):
            entry_state = entry_state.with_cohort(cache_ref, UNKNOWN_COHORT)
    for cache_ref in sorted(cohort_names):
        entry_state = entry_state.with_cohort(cache_ref, _caller_cohort(cohort_names[cache_ref]))
    if cohort_names:
        writer_records[CALLER_WRITER] = None

    # --- the controller -----------------------------------------------------------
    # A work stack of frames. A "visit" frame runs one node's transfer and then
    # either records a path end or pushes a continuation frame for its successors
    # followed by the first successor's visit. A continuation frame runs when
    # that successor's whole subtree has been walked, and finds the subtree's
    # returned state in `returned`, exactly where the recursive visit's return
    # value used to arrive. Frames therefore run in the recursive visit's order,
    # and the module-level lists (`normal_exits`, `threw`) see the same sequence
    # of appends and deletions.
    visit_bound = len(prepared.cfg.nodes)
    visits = 0
    returned = entry_state
    work = [("visit", prepared.cfg.entry_node_id, (
        entry_state, None, dict(entry_writers), frozenset(entry_documents), frozenset(),
        _Stream(STREAM_EMPTY_ENTRY, count=COUNT_ONE), False if _entry is None else _entry[2],
    ))]
    while work:
        frame = work.pop()
        tag = frame[0]

        if tag == "visit":
            _tag, node_id, carried_facts = frame
            state, leg, writers, on_documents, invalidated, stream, legacy = carried_facts
            node = prepared.node(node_id)
            if node is None:
                returned = state
                continue
            visits += 1
            if visits > visit_bound:
                # Unreachable for a tree. Raised as the compiler's own defect code:
                # a report may not carry it, and a loop is not an answer.
                raise ProcessIRCompileError(
                    [diagnostic(PROCESS_IR_COMPILE_INTERNAL, "semantic_lowering", "")]
                )
            state, writers, on_documents, invalidated, stream, legacy = _transfer(
                node, state, leg, writers, on_documents, invalidated, stream, legacy
            )
            edges = prepared.successors(node_id)
            if not edges:
                # EVERY path end that is not abnormal is a completion. Which ones
                # a Branch may meet together is decided at the Branch, per
                # COMPARTMENT — not here, by suppressing some of them.
                role = node.exit_role
                if role is not None and role not in _ABNORMAL_EXIT_ROLES:
                    normal_exits.append(state)
                elif role == "exception":
                    threw.append(node_id)
                returned = state
                continue
            after = (writers, on_documents, invalidated, stream, legacy)
            kind = node.semantic.semantic_kind

            if kind == "branch":
                # Legs run SEQUENTIALLY in local-ordinal order. Execution-scoped
                # writes accumulate from one leg into the next; document state
                # does not, because each leg re-copies the pre-Branch documents.
                entry = state.entering_branch_leg()
                branch = {
                    "node": node, "edges": edges, "index": 0, "entry": entry,
                    "carried": entry, "recorded_before": len(normal_exits),
                    # Per leg: the state its own completions agree on. Collected
                    # here rather than read off `carried`, because `carried` is
                    # built from CONTINUATIONS and a continuation is a meet — a leg
                    # ending in a Decision with one throwing arm hands back a state
                    # missing whatever only the normal arm wrote.
                    "leg_documents": [], "guaranteed": entry.execution,
                    # The proof travels with the guarantee, accumulated leg by leg exactly
                    # like it: every leg runs, so a key an earlier leg proved still holds.
                    "proved": entry.proved,
                    "first": len(normal_exits), "after": after,
                }
                work.append(("branch_leg_done", branch))
                edge = edges[0]
                work.append(("visit", edge.target_node_id, (
                    _State(entry.document, entry.execution, entry.content, entry.cohorts,
                           entry.sealed, entry.proved),
                    (node.node_id, edge.leg_ordinal or edge.local_ordinal),
                ) + after))
                continue

            if kind == "decision":
                # Arms are EXCLUSIVE. Meet, not union — but only over arms that can
                # CONTINUE. An arm that only throws carries nothing forward: nothing
                # downstream runs for the document that took it, so meeting it in
                # dropped whatever the other arm established for every document
                # that does continue. When every arm throws there is nothing to
                # meet and the pre-Decision state stands.
                decision = {
                    "edges": edges, "index": 0, "state": state, "leg": leg,
                    "results": [], "before_normal": len(normal_exits),
                    "before_threw": len(threw), "after": after,
                }
                work.append(("decision_arm_done", decision))
                work.append(("visit", edges[0].target_node_id, (state, leg) + after))
                continue

            if kind == "try_catch":
                # The catch path forks from SCOPE-ENTRY state plus the caught
                # document. A write inside the try body may not have happened when
                # the failure occurred, so it cannot be assumed visible to catch.
                #
                # Cache CONTENT is the exception (#184 D5): either body may have
                # written before the scope ended, so what a cache may hold
                # afterwards is the union of both, never the scope-entry set alone.
                scope = {
                    "edges": edges, "index": 0, "state": state, "leg": leg,
                    "content": state.content, "cohorts": state.cohorts, "after": after,
                    # The MUST set goes the other way: a removal inside either body may not
                    # have happened, and a write inside either may have, so a cache counts
                    # as emptied-and-ours after the scope only where every outcome agrees.
                    "sealed": state.sealed,
                }
                work.append(("try_edge_done", scope))
                work.append(("visit", edges[0].target_node_id, (
                    state, leg, writers, on_documents, invalidated,
                    _edge_stream(edges[0], stream), legacy,
                )))
                continue

            sequence = {"edges": edges, "index": 0, "state": state, "leg": leg, "after": after}
            work.append(("sequential_edge_done", sequence))
            work.append(("visit", edges[0].target_node_id, (state, leg) + after))
            continue

        if tag == "branch_leg_done":
            branch = frame[1]
            leg_end = returned
            # What this leg STARTED from: everything the earlier legs left established.
            seeded = branch["carried"].execution
            seeded_proved = branch["carried"].proved
            completions = normal_exits[branch["first"]:]
            if completions:
                leg_document = completions[0].document
                leg_execution = completions[0].execution
                leg_proved = completions[0].proved
                for other in completions[1:]:
                    leg_document = leg_document & other.document
                    leg_execution = leg_execution & other.execution
                    leg_proved = leg_proved & other.proved
                branch["leg_documents"].append(leg_document)
                # Every leg RUNS, so what a leg guarantees holds afterwards — and what a
                # leg UN-establishes stops holding, however early it was written (#184
                # amendment 3 §8). A key this leg started with that no completion of it
                # still has is one this leg took away: a whole-cache removal, or a call
                # to a child that may have made one. Union alone let an earlier leg's
                # write outlive the removal that undid it, so a process whose last leg
                # emptied a cache still guaranteed it to its caller.
                branch["guaranteed"] = (branch["guaranteed"] | leg_execution) - (seeded - leg_execution)
                # The same accumulation for the proof, against the proved set this leg
                # started from: a key this leg un-established loses its proof with it, and a
                # key this leg proved is proved for every completion after it.
                branch["proved"] = (branch["proved"] | leg_proved) - (seeded_proved - leg_proved)
            # The NEXT leg is seeded from the CONTINUATION, which is throw-aware at
            # the Decision. Seeding it from this leg's normal COMPLETIONS instead
            # broke sequencing: a leg ending in a WAITING `process_call` recorded no
            # completion while that role was excluded from the meet, so the next
            # leg stopped seeing the write the call established. Cache content
            # is taken from the continuation as it stands: it began from `carried`,
            # so it already holds every earlier leg's writes, less anything this
            # leg removed outright.
            carried = branch["carried"]
            carried = _State(
                branch["entry"].document,
                # The continuation's own execution state. It already holds every earlier
                # leg's write that this leg did not undo, so unioning the earlier
                # accumulation back in would restore a key this leg removed. Until a
                # removal could un-establish anything the two sets were equal, so this
                # differs only where a leg takes a cache away (#184 amendment 3 §8).
                leg_end.execution,
                leg_end.content,
                leg_end.cohorts,
                # Legs run in order, so a cache an earlier leg emptied and refilled from its
                # own writes is still that at the next leg's call (amendment 3 §7-§8).
                leg_end.sealed,
                # Read off the continuation for the same reason its execution state is: it
                # already holds every earlier leg's proof that this leg did not undo.
                leg_end.proved,
            )
            branch["carried"] = carried
            branch["index"] += 1
            if branch["index"] < len(branch["edges"]):
                edge = branch["edges"][branch["index"]]
                branch["first"] = len(normal_exits)
                work.append(("branch_leg_done", branch))
                work.append(("visit", edge.target_node_id, (
                    _State(branch["entry"].document, carried.execution, carried.content,
                           carried.cohorts, carried.sealed, carried.proved),
                    (branch["node"].node_id, edge.leg_ordinal or edge.local_ordinal),
                ) + branch["after"]))
                continue
            # ONE completion per leg that can finish: its own document copies, and
            # the execution state every leg together guarantees. A leg with no
            # normal end contributes none, so an all-throwing branch promises
            # nothing rather than promising the meet of abnormal paths.
            del normal_exits[branch["recorded_before"]:]
            for leg_document in branch["leg_documents"]:
                normal_exits.append(
                    _State(leg_document, branch["guaranteed"], proved=branch["proved"]))
            returned = carried
            continue

        if tag == "decision_arm_done":
            decision = frame[1]
            only_threw = (
                len(threw) > decision["before_threw"]
                and len(normal_exits) == decision["before_normal"]
            )
            if not only_threw:
                decision["results"].append(returned)
            decision["index"] += 1
            if decision["index"] < len(decision["edges"]):
                decision["before_normal"] = len(normal_exits)
                decision["before_threw"] = len(threw)
                work.append(("decision_arm_done", decision))
                work.append(("visit", decision["edges"][decision["index"]].target_node_id,
                             (decision["state"], decision["leg"]) + decision["after"]))
                continue
            if not decision["results"]:
                returned = decision["state"]
                continue
            merged = decision["results"][0]
            for item in decision["results"][1:]:
                merged = merged.merged_with(item)
            returned = merged
            continue

        if tag == "try_edge_done":
            scope = frame[1]
            scope["content"] = scope["content"] | returned.content
            scope["cohorts"] = scope["cohorts"] | returned.cohorts
            scope["sealed"] = scope["sealed"] & returned.sealed
            scope["index"] += 1
            if scope["index"] < len(scope["edges"]):
                edge = scope["edges"][scope["index"]]
                writers, on_documents, invalidated, stream, legacy = scope["after"]
                work.append(("try_edge_done", scope))
                work.append(("visit", edge.target_node_id, (
                    scope["state"], scope["leg"], writers, on_documents, invalidated,
                    _edge_stream(edge, stream), legacy,
                )))
                continue
            returned = _State(
                scope["state"].document, scope["state"].execution, scope["content"],
                scope["cohorts"], scope["sealed"],
                # Scope-entry, like the execution state beside it: a write inside either
                # body may not have happened, so neither may its proof.
                scope["state"].proved,
            )
            continue

        if tag == "sequential_edge_done":
            sequence = frame[1]
            sequence["index"] += 1
            if sequence["index"] < len(sequence["edges"]):
                work.append(("sequential_edge_done", sequence))
                work.append(("visit", sequence["edges"][sequence["index"]].target_node_id,
                             (sequence["state"], sequence["leg"]) + sequence["after"]))
                continue
            # The last successor's returned state stands, as it did in the recursion.
            continue

        raise AssertionError("unknown lineage controller frame")  # pragma: no cover

    # The MEET over normal exits. Using the traversal's returned state instead
    # answered a different question: `try_catch` hands back its SCOPE-ENTRY
    # state, so a key written on the try path AND on the catch path — a genuine
    # guarantee under any outcome — was reported as established by neither.
    # With no normal exit at all there is nothing to promise.
    established = None
    for at_exit in normal_exits:
        established = at_exit if established is None else established.merged_with(at_exit)
    # #186 (review r16): a staging write of a cache this walk reads again keeps its exact requirement.
    entry_requirement_refs[:] = _relied_on_writes_exact(entry_requirement_refs, entry_staged, read_caches)
    if _continuation is not None:
        _continuation.append(returned)
    return LineageWalkV1(
        findings=tuple(findings),
        unestablished_reads=tuple(sorted(set(unmet))),
        established_at_exit=(
            ()
            if established is None
            else tuple(sorted(established.document | established.execution))
        ),
        entry_requirements=tuple(entry_requirements),
        entry_requirement_refs=tuple(entry_requirement_refs),
        cache_requirement_refs=tuple(cache_requirement_refs),
        cache_write_requirement_refs=tuple(sorted(
            set(cache_write_requirement_refs), key=lambda row: (row[0], row[1], row[2] is not None, row[2] or ""))),
        unestablished_bindings=tuple(sorted(
            set(unestablished_bindings), key=lambda row: (row[0], row[1], row[2] or "")
        )),
        unestablished_cached_keys=tuple(sorted(
            set(unestablished_cached_keys),
            key=lambda row: (row[0], row[1], row[2], row[3] or "", row[4]),
        )),
        binding_cache_origins=tuple(sorted(set(binding_cache_origins))),
        read_cache_origins=tuple(sorted(set(read_cache_origins))),
        nonstrict_cached_reads=tuple(sorted(
            set(nonstrict_cached_reads), key=lambda row: (row[0], row[1] or "", row[2]))),
        nonstrict_document_reads=tuple(sorted(set(nonstrict_document_reads))),
        nonstrict_process_reads=tuple(sorted(set(nonstrict_process_reads))),
        unestablished_read_sites=tuple(sorted(set(unestablished_read_sites))),
        # The same meet, over the same exits, asked of the proof rather than the
        # establishment — so a key survives only where EVERY normal completion made the
        # write, and where one completion's write sat behind a possibly-empty step it does
        # not (round r19). `_State.proved` is execution-scoped, so this is already free of
        # document properties.
        guaranteed_at_exit=(
            () if established is None else tuple(sorted(established.proved))
        ),
        # The CONTINUATION, not the meet over normal exits: that meet's per-leg completions
        # carry no cache compartments, and a MAY set wants every way the run can end — a
        # Decision's arms and a try scope's bodies union into it, and a Branch's continuation
        # is the state after its last leg. A cache an outside writer fills may hold documents
        # whatever the walk saw.
        may_hold_at_exit=tuple(sorted(
            {fact[0] for fact in returned.content}
            | {fact[0] for fact in returned.cohorts}
            | {ref for ref in cache_refs if capabilities.writes_cache_externally(ref)}
            | unwaited_cache_writes
        )),
        unwaited_cache_writes=tuple(sorted(unwaited_cache_writes)),
        unwaited_writes_of_an_unknown_cache=unwaited_writes_of_an_unknown_cache,
        profile_proof=profile_proof,
    )


def collect_lineage_findings(
    prepared: PreparedProcessValidationV1,
    capabilities: ProcessIRValidationCapabilitiesV1 = DEFAULT_VALIDATION_CAPABILITIES,
) -> Tuple[ValidationDiagnosticV1, ...]:
    """The validation phase's view of the walk: its diagnostics.

    A covered call replays its child (#187) here exactly as in the derivation its contract came from
    (`walk_lineage`): both open a replay session over the same programs (CDX-187-r1-01)."""
    return _walk_lineage(prepared, capabilities, _session=_replay_session(capabilities)).findings


def _replay_session(capabilities) -> "Optional[_ReplaySession]":
    """#187: a replay session for a walk whose context carries programs, else None — one rule for a validation and
    for the derivation of the contract it is judged against."""
    return _ReplaySession(capabilities) if capabilities.child_lineage_programs else None


def walk_lineage(
    prepared: PreparedProcessValidationV1,
    capabilities: ProcessIRValidationCapabilitiesV1 = DEFAULT_VALIDATION_CAPABILITIES,
) -> LineageWalkV1:
    """The whole walk, for a caller that needs the state sets themselves.

    Exposed so a summary of what a process REQUIRES and GUARANTEES is read off
    the traversal that already models Branch leg ordering, Decision meet and
    the catch fork — rather than re-derived by a second, weaker scan.

    The trusted context is put in the prepared graph's canonical cache spelling here,
    because a derivation calls this directly rather than through the validation
    pipeline.
    """
    capabilities = canonical_cache_capabilities(capabilities, canonical_cache_refs(prepared.symbols))
    return _walk_lineage(prepared, capabilities, _session=_replay_session(capabilities))


def _leg_member_index(
    prepared: PreparedProcessValidationV1,
) -> Dict[Tuple[str, int], FrozenSet[str]]:
    """``(branch_node_id, leg_ordinal) -> every node id inside that leg``.

    The single definition of "what is in a leg". Built by walking each leg's
    subtree, which is bounded by the leg's own reachable set — a leg cannot
    re-enter its Branch in a forward-only CFG.

    Both the lineage write index and the ordering phase's execution-order walk
    read it, so the two cannot disagree about leg membership.
    """
    index: Dict[Tuple[str, int], FrozenSet[str]] = {}
    for node in prepared.cfg.nodes:
        if node.semantic.semantic_kind != "branch":
            continue
        for edge in prepared.successors(node.node_id):
            ordinal = edge.leg_ordinal or edge.local_ordinal
            seen: Set[str] = set()
            stack = [edge.target_node_id]
            while stack:
                current = stack.pop()
                if current in seen:
                    continue
                seen.add(current)
                if prepared.node(current) is None:
                    continue
                for out in prepared.successors(current):
                    stack.append(out.target_node_id)
            index[(node.node_id, ordinal)] = frozenset(seen)
    return index


def _leg_write_index(
    prepared: PreparedProcessValidationV1,
    capabilities: ProcessIRValidationCapabilitiesV1 = DEFAULT_VALIDATION_CAPABILITIES,
) -> Dict[Tuple[str, int], FrozenSet[StateKey]]:
    """``(branch_node_id, leg_ordinal) -> keys written anywhere in that leg``."""
    index: Dict[Tuple[str, int], FrozenSet[StateKey]] = {}
    for leg, members in _leg_member_index(prepared).items():
        written: Set[StateKey] = set()
        for node_id in members:
            inner = prepared.node(node_id)
            if inner is None:
                continue
            written.update(_writes_of(inner.semantic))
            # Trusted writes count here too. The main traversal treats them
            # as establishing state, so omitting them made the later-leg
            # check blind to a contract write and silently downgraded a
            # reverse-leg dependency to "not written anywhere".
            # EXACT writes, async included. This index answers "WHERE is the
            # write", and `wait` does not move it: a later-leg write is a
            # later-leg write, so the precise BRANCH_ORDER_INVALID still
            # applies. Filtering here downgraded it to a generic missing-write.
            for effect in _trusted_effects(inner.semantic, capabilities):
                written.update((k[0], k[1]) for k in effect.writes)
            # #184 amendment 1 rule 7: what a derived child contract guarantees is a
            # write in the leg holding the call, asked without a path like the rest.
            if inner.semantic.semantic_kind == "process_call":
                contract = capabilities.child_entry_contract(inner.semantic.process_ref)
                written.update(_awaited_guarantee(inner.semantic, contract))
                # #186: and every execution-state write the child — or a process it calls — makes
                # anywhere, conditional or unwaited: the twin holds those writers in this leg, and
                # this index LOCATES a write, it establishes nothing.
                if contract is not None:
                    written.update((key[0], key[1]) for key in contract.execution_state_writes)
        index[leg] = frozenset(written)
    return index


def _written_in_a_later_leg(
    leg_writes: Dict[Tuple[str, int], FrozenSet[StateKey]],
    leg: Optional[Tuple[str, int]],
    key: StateKey,
) -> bool:
    """Whether ``key`` is written in a leg that runs AFTER the current one."""
    if leg is None:
        return False
    branch_id, ordinal = leg
    return any(
        key in written
        for (other_branch, other_ordinal), written in leg_writes.items()
        if other_branch == branch_id and other_ordinal > ordinal
    )


def _keys_written_anywhere(
    prepared: PreparedProcessValidationV1,
    capabilities: ProcessIRValidationCapabilitiesV1 = DEFAULT_VALIDATION_CAPABILITIES,
) -> FrozenSet[StateKey]:
    """Every key some node of this process — or a process it calls — writes, ignoring reachability.

    THE writer set the "a writer exists that this read can never see" rule is asked of
    (`_written_anywhere`), and the one a child contract exports as its document-property writes
    (`ChildEntryContractV1.document_property_writes`), so a caller and its flattened twin count the
    same writers by construction.

    ANY write, async included: this asks whether an author wrote the key ANYWHERE, not whether it
    establishes downstream state. Filtering here made a cross-copy DDP read validate silently — a
    false NEGATIVE. A called child's document-property writes count too, waited for or not
    (correction batch 30 sibling sweep): the flattened twin holds that child's writer in the same
    process, so a non-strict read beside it can fail, and counting only this process's own nodes
    admitted a Decision on a property a SIBLING child (or its grandchild) writes while the twin
    refused it. A child nothing derives states no writes, exactly as an opaque map or script states
    none here: only what a contract proves is counted.
    """
    written: Set[StateKey] = set()
    for node in prepared.cfg.nodes:
        written.update(_writes_of(node.semantic))
        for effect in _trusted_effects(node.semantic, capabilities):
            written.update((k[0], k[1]) for k in effect.writes)
        if node.semantic.semantic_kind == "process_call":
            contract = capabilities.child_entry_contract(node.semantic.process_ref)
            if contract is not None:
                written.update((DDP, name) for name in contract.document_property_writes)
        # #186: its execution-state writes too, so the contract's `execution_state_writes` is read
        # off this one set, transitively.
        if node.semantic.semantic_kind == "process_call":
            contract = capabilities.child_entry_contract(node.semantic.process_ref)
            if contract is not None:
                written.update((key[0], key[1]) for key in contract.execution_state_writes)
    return frozenset(written)


def _written_anywhere(
    prepared: PreparedProcessValidationV1,
    key: StateKey,
    capabilities: ProcessIRValidationCapabilitiesV1 = DEFAULT_VALIDATION_CAPABILITIES,
) -> bool:
    """Whether any node in the CFG — or a process it calls — writes this key, ignoring reachability.

    Sharpens a DDP diagnostic from "never written" to "written on a different document copy", and
    decides whether a non-strict read can fail at all (`_nonstrict_read_can_fail`). It deliberately
    ignores paths: the question is whether the author wrote it at all, not whether it reaches the
    read. Read off `_keys_written_anywhere`, the one writer set.
    """
    return key in _keys_written_anywhere(prepared, capabilities)


__all__ = ["LineageWalkV1", "collect_lineage_findings", "walk_lineage"]
