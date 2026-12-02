"""M12.1 (issue #136, epic #134): strict ``ProcessIRV1`` semantic process models.

Promotion of the frozen ``flow_sequence`` vocabulary (ADR-001 §4 "semantic seed",
inventory §1.4) into a strict, versioned, discriminated Pydantic model family —
NOT a parallel DSL (ADR-001 §12).

These models were DARK in #136. They are not any more: #146 serves this schema
through ``get_schema_template(schema_name="ProcessIRV1")`` and compiles authored
documents through ``build_integration(action="plan"|"compile")``. What has NOT
changed is the authoring boundary — a caller still writes only semantic nodes and
opaque component references, and never connector metadata, CFG edges, shape or
layout ids, XML, or secrets.

Because the schema is SERVED, every ``description`` in this module is published
contract text read by an LLM caller. Two rules follow, both pinned by tests:

- No description may cite a repository artifact (a ``.codex/`` capture ledger, a
  ``docs/`` or ``specs/`` page, or "the PROCESS_IR_V1_CAPABILITIES manifest").
  None of them is fetchable through any MCP tool, so a caller sent there is sent
  nowhere. Cite a ``process_ir_authoring`` contract entry id instead; the
  evidence pointers stay in comments, which are not served.
- No description may contain a compiler-internal identifier
  (``tests/test_process_ir_compiler_surface.py::FORBIDDEN_NAMES``).

Contract highlights (ADR-001 §6/§7/§9/§11):

- ``ProcessIRV1(version="1", body=SequenceNodeV1(...))`` is the semantic root;
  every authored boundary is ``extra="forbid"``.
- Callers author exactly two things: semantic nodes and opaque component
  references (``$ref:KEY`` tokens or literal component ids). No connector
  family/action metadata, CFG edges, shape/layout ids, XML, or secrets.
- Diagnostics carry a stable ``PROCESS_IR_*`` code (the shared
  ``boomi_mcp.errors`` registry), an RFC 6901 JSON pointer into the authored
  payload, and static remediation text — never authored values, never raw
  Pydantic internals.
- Serialization is canonical (defaults expanded, keys sorted, compact
  separators) so golden JSON/schema tests are byte-stable.

Structural rules encoded here are the LOCAL rules the legacy builder enforces
per steps-list (ordering, terminal position, the terminal cache-action verdict,
branch leg bounds). CFG-aware semantics (reachability, lineage) stay with
#137/#143 per ADR-001 §3.
"""

from __future__ import annotations

import json
from collections.abc import (
    Collection as _ABCCollection,
    Mapping as _ABCMapping,
    Sequence as _ABCSequence,
)
from types import MappingProxyType
from typing import (
    Any,
    Dict,
    ForwardRef,
    FrozenSet,
    List,
    Literal,
    Mapping,
    Optional,
    Tuple,
    TypeVar,
    Union,
    get_args,
    get_origin,
)

from pydantic import (
    BeforeValidator,
    StringConstraints,
    AfterValidator,
    BaseModel,
    ConfigDict,
    Field,
    StrictBool,
    StrictInt,
    ValidationError,
    field_validator,
    model_validator,
)
from pydantic_core import PydanticCustomError
from typing_extensions import Annotated

from ..errors import (
    PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_ERROR_SCOPE_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_LISTENER_COMPOSITION_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY,
    PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED,
    PROCESS_IR_CAPABILITY_UNSUPPORTED,
    PROCESS_IR_REFERENCE_IDEMPOTENCY_CONTRACT_INVALID_FORMAT,
    PROCESS_IR_REFERENCE_INVALID_FORMAT,
    PROCESS_IR_SCHEMA_BRANCH_CARDINALITY,
    PROCESS_IR_SCHEMA_INVALID,
    PROCESS_IR_SCHEMA_INVALID_CARDINALITY,
    PROCESS_IR_SCHEMA_LISTENER_CONNECTION_FORBIDDEN,
    PROCESS_IR_SCHEMA_RETRY_COUNT,
    PROCESS_IR_SCHEMA_UNKNOWN_FIELD,
    PROCESS_IR_SCHEMA_UNKNOWN_NODE,
    PROCESS_IR_SCHEMA_VERSION_UNSUPPORTED,
    PROCESS_IR_SEMANTIC_CATCH_UNTERMINATED,
    PROCESS_IR_SEMANTIC_RECOVERY_PROCESS_CALL_INVALID,
    PROCESS_IR_SEMANTIC_CONTROL_CONTINUATION_UNSUPPORTED,
    PROCESS_IR_SEMANTIC_NESTING_LIMIT,
)
from .process_ir_document_semantics import (
    STEP_DISPLAY_NAMES,
    TRIGGERED_REPLACEMENT_KINDS,
    ZERO_EMISSION_KINDS,
)
from .process_ir_tokens import (
    CAUGHT_ERROR_PROPERTY_ID,
    DPP_PROPERTY_PREFIX,
    NOTIFY_LEVELS,
    decision_track_refused_spellings,
    is_decision_track_process_id,
)

PROCESS_IR_VERSION = "1"

# ---------------------------------------------------------------------------
# Secret boundary (ADR-001 §11)
# ---------------------------------------------------------------------------

# Mirror of ProcessFlowBuilder.FORBIDDEN_SECRET_FIELDS — a COPY, not an import:
# models must not import from categories.* (builders import models; the reverse
# would cycle). tests/test_process_ir_models.py pins tuple equality with the
# builder's list so the two cannot drift silently.
_FORBIDDEN_SECRET_KEY_SUBSTRINGS: Tuple[str, ...] = (
    "password",
    "passcode",
    "secret",
    "private_key",
    "api_key",
    "apikey",
    "api-key",
    "auth_token",
    "access_token",
    "client_secret",
    "token",
    "authorization",
    "bearer",
    "credentials",
)


#: End-of-children marker for the iterative walks below.
_WALK_DONE = object()


def _secret_children(container: Any, path: Tuple[Any, ...]):
    """One container's children for :func:`_find_secret_shaped_key`, in order.

    Yields ``(True, path)`` for a secret-shaped key holding a value, else
    ``(False, (value, path))`` for a child to descend into.
    """
    if isinstance(container, dict):
        for key, value in container.items():
            if isinstance(key, str):
                lowered = key.lower()
                if any(sub in lowered for sub in _FORBIDDEN_SECRET_KEY_SUBSTRINGS):
                    if isinstance(value, str):
                        if value:
                            yield True, path + (key,)
                    elif isinstance(value, (dict, list)):
                        yield True, path + (key,)
                    continue
            yield False, (value, path + (key,))
    else:
        for index, item in enumerate(container):
            yield False, (item, path + (index,))


def _find_secret_shaped_key(payload: Any, _path: Tuple[Any, ...] = ()) -> Optional[Tuple[Any, ...]]:
    """Return the JSON path of the first secret-shaped key, or None.

    Same semantics as ProcessFlowBuilder.scan_forbidden_secret_fields:
    case-insensitive substring match on dict keys; a match flags a non-empty
    string value or any dict/list container value; empty strings and bare
    scalars (None/bool/int) are skipped; non-matching subtrees are recursed.

    Iterative, and a container already on the active path is not re-entered
    (#197, the CDX-197-19/24 sibling sweep): authored input may be arbitrarily
    deep, and a Python caller may hand in a cycle; neither may reach the
    interpreter's recursion limit before the schema refuses the shape.
    """
    if not isinstance(payload, (dict, list)):
        return None
    active = {id(payload)}
    stack = [(_secret_children(payload, _path), id(payload))]
    while stack:
        children, ident = stack[-1]
        step = next(children, _WALK_DONE)
        if step is _WALK_DONE:
            stack.pop()
            active.discard(ident)
            continue
        hit, payload_or_path = step
        if hit:
            return payload_or_path
        value, path = payload_or_path
        if isinstance(value, (dict, list)) and id(value) not in active:
            active.add(id(value))
            stack.append((_secret_children(value, path), id(value)))
    return None


#: The pydantic error type ``ProcessIRV1`` raises for an unencodable string. Its
#: own type, not ``process_ir_schema_invalid``, so the integration routes can name
#: it without renaming every other schema refusal they serve generically today.
PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE = "process_ir_schema_unencodable_string"


def _is_unencodable(text: str) -> bool:
    # ``str.encode`` on the instance, never ``text.encode``: a ``str`` subclass
    # (a string enum, say) may override ``encode``, and the verdict must depend on
    # the text alone (CDX-197-18).
    try:
        str.encode(text, "utf-8")
    except UnicodeEncodeError:
        return True
    return False


def _collect_discriminators(annotation: Any, found: set) -> None:
    discriminator = getattr(annotation, "discriminator", None)
    if isinstance(discriminator, str):
        found.add(discriminator)
    for meta in getattr(annotation, "__metadata__", ()):
        _collect_discriminators(meta, found)
    for arg in get_args(annotation):
        if not isinstance(arg, (str, int, bool)) and arg is not None:
            _collect_discriminators(arg, found)


_DECLARED_DISCRIMINATORS: Optional[Tuple[str, ...]] = None


def _declared_discriminators() -> Tuple[str, ...]:
    """Every ``Field(discriminator=...)`` the ProcessIR models declare, in name order.

    Derived from the models, never listed by hand (QA-197-r13-01 and CDX-197-26
    were one hand-model missing ``operation``): pydantic writes the value of one
    of these into an error ``loc`` after every union position.
    """
    global _DECLARED_DISCRIMINATORS
    if _DECLARED_DISCRIMINATORS is None:
        found: set = set()
        pending = [_ProcessIRBase]
        seen = set()
        while pending:
            model = pending.pop()
            if model in seen:
                continue
            seen.add(model)
            pending.extend(model.__subclasses__())
            for field in model.model_fields.values():
                _collect_discriminators(field, found)
                _collect_discriminators(field.annotation, found)
        _DECLARED_DISCRIMINATORS = tuple(sorted(found))
    return _DECLARED_DISCRIMINATORS


def _union_tag(model: BaseModel) -> Optional[str]:
    for field in _declared_discriminators():
        value = getattr(model, field, None)
        if isinstance(value, str) and value.lower() in _DISCRIMINATOR_TAGS:
            return value
    return None


def _encodable_children(value: Any, loc: Tuple[Any, ...], report: Optional[Tuple[Any, ...]]):
    """One validated value's children for :func:`_find_unencodable_string`, in order."""
    if isinstance(value, Mapping):
        # A mapping's keys are authored: anything inside it is reported AT it.
        at = report if report is not None else loc
        for item in list(value.keys()) + list(value.values()):
            yield item, loc, at
    elif isinstance(value, (list, tuple)):
        for index, item in enumerate(value):
            yield item, loc + (index,), report
    else:
        tag = _union_tag(value)
        if tag is not None and loc and (isinstance(loc[-1], int) or loc[-1] in _UNION_FIELD_NAMES):
            loc = loc + (tag,)
        for name in type(value).model_fields:
            yield getattr(value, name, None), loc + (name,), report


def _find_unencodable_string(
    value: Any,
    _loc: Tuple[Any, ...] = (),
) -> Optional[Tuple[Any, ...]]:
    """The pydantic-style ``loc`` of the first string in a VALIDATED value that no
    UTF-8 document can carry, or None.

    A lone surrogate is a Python ``str`` but not Unicode text: every consumer of
    a parsed document — the canonical hash, the revision binding, the emitted
    XML — encodes it and fails, so :class:`ProcessIRV1` refuses it.

    Only VALIDATED values are walked (CDX-197-21/22): their shape is the
    schema's, so the walk never echoes a key the schema did not accept. The
    location is written the way pydantic writes its own — a union position
    carries its discriminator tag, which :func:`_loc_to_path` strips for the
    authored pointer — so the integration routes serve one location style.
    A string-keyed mapping, should a model ever declare one, is reported at the
    mapping itself, so an authored key is never part of the location.

    Iterative, and a value already on the active path is not re-entered
    (CDX-197-19/24): pydantic reuses a prebuilt node without revalidating it, so
    a Python caller can hand in a cycle or a deep chain the schema never saw.
    """
    if isinstance(value, str):
        return _loc if _is_unencodable(value) else None
    walkable = (Mapping, list, tuple, BaseModel)
    if not isinstance(value, walkable):
        return None
    active = {id(value)}
    stack = [(_encodable_children(value, _loc, None), id(value))]
    while stack:
        children, ident = stack[-1]
        step = next(children, _WALK_DONE)
        if step is _WALK_DONE:
            stack.pop()
            active.discard(ident)
            continue
        child, loc, report = step
        if isinstance(child, str):
            if _is_unencodable(child):
                return report if report is not None else loc
        elif isinstance(child, walkable) and id(child) not in active:
            active.add(id(child))
            stack.append((_encodable_children(child, loc, report), id(child)))
    return None


def _unencodable_error(loc: Tuple[Any, ...]) -> PydanticCustomError:
    """THE refusal for an unencodable string, raised from one place for every path."""
    return PydanticCustomError(  # noqa: EM101
        PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE,
        "string cannot be encoded as UTF-8 (a lone surrogate)",
        {"offending_path": tuple(loc)},
    )


def _line_error(error: Mapping[str, Any]) -> Dict[str, Any]:
    """One pydantic error row as a line error :meth:`ValidationError.from_exception_data` accepts."""
    row: Dict[str, Any] = {"loc": tuple(error.get("loc") or ()), "input": error.get("input")}
    context = error.get("ctx")
    builtin = {"type": error.get("type"), **row}
    if context:
        builtin["ctx"] = context
    try:
        ValidationError.from_exception_data("probe", [builtin])
    except (KeyError, TypeError, ValueError):
        # One of OUR custom types: rebuilt from its own already-rendered message,
        # VERBATIM. pydantic-core substitutes only ``{key}`` for keys present in the
        # context — every one of which the original rendering already replaced — and
        # has no ``{{`` escape, so escaping served ``{{1}}`` for ``{1}`` (CDX-197-31).
        message = str(error.get("msg", ""))
        return {"type": PydanticCustomError(str(error.get("type")), message, context), **row}
    return builtin


def _with_unencodable_refusals(exc: ValidationError) -> Optional[ValidationError]:
    """The same error batch with each unencodable-string row replaced by THE refusal, or None.

    ARCH-197-6: raising the refusal ALONE dropped every sibling error pydantic had
    found in the same pass — a Decision whose other operand is refused lost that
    refusal, its pointer and its remediation. Every other row is kept, in order.
    """
    errors = exc.errors()
    rows: List[Dict[str, Any]] = []
    replaced = False
    for error in errors:
        loc = _unencodable_error_loc(error)
        if loc is None:
            rows.append(_line_error(error))
        else:
            replaced = True
            rows.append({"type": _unencodable_error(loc), "loc": (), "input": error.get("input")})
    if not replaced:
        return None
    return ValidationError.from_exception_data(exc.title, rows)


def _unencodable_error_loc(error: Mapping[str, Any]) -> Optional[Tuple[Any, ...]]:
    """Where a pydantic-core error row is really about an unencodable string, or None.

    Decided on the ORIGINAL authored text only — never on the error type alone:
    pydantic's ``string_unicode`` also covers bytes it cannot decode, which are
    not lone surrogates (CDX-197-27), and it rewrites a bad union tag to U+FFFD
    in ``ctx`` while keeping the original under the declared discriminator in
    ``input`` (CDX-197-25). Reported at the location pydantic validated:
    truncated before an unencodable KEY, extended by the discriminator field for
    a bad tag. An unknown key with an unencodable VALUE stays the schema's own
    unknown-field refusal (QA-197-r14-02): its value was never validated.
    """
    loc = tuple(error.get("loc") or ())
    for index, part in enumerate(loc):
        if isinstance(part, str) and _is_unencodable(part):
            return loc[:index]
    error_type = error.get("type")
    if error_type == "extra_forbidden":
        return None
    authored = error.get("input")
    if isinstance(authored, str):
        return loc if _is_unencodable(authored) else None
    context = error.get("ctx")
    if error_type == "union_tag_invalid" and isinstance(context, Mapping) and isinstance(authored, Mapping):
        field = str(context.get("discriminator", "")).strip("'\"")
        tag = authored.get(field)
        if isinstance(tag, str) and _is_unencodable(tag):
            return loc + (field,)
    return None


# ---------------------------------------------------------------------------
# Diagnostics
# ---------------------------------------------------------------------------


class ProcessIRDiagnostic(BaseModel):
    """One deterministic parse/validation diagnostic (ADR-001 §7).

    ``path`` is an RFC 6901 JSON pointer into the AUTHORED payload; ``message``
    and ``remediation`` are static strings — authored values never appear.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    code: str
    path: str
    message: str
    remediation: str


class ProcessIRValidationError(Exception):
    """Raised by :func:`parse_process_ir_v1` with sorted, secret-free diagnostics."""

    def __init__(self, diagnostics: List[ProcessIRDiagnostic]) -> None:
        self.diagnostics: Tuple[ProcessIRDiagnostic, ...] = tuple(
            sorted(diagnostics, key=lambda d: (d.path, d.code))
        )
        summary = "; ".join(
            f"{d.code} at {d.path or '<root>'}" for d in self.diagnostics
        )
        super().__init__(f"ProcessIRV1 validation failed: {summary}")


def _pointer_escape(token: str) -> str:
    return token.replace("~", "~0").replace("/", "~1")


def _json_pointer(parts: Tuple[Any, ...]) -> str:
    return "".join(f"/{_pointer_escape(str(part))}" for part in parts)


# ---------------------------------------------------------------------------
# Base model + opaque references
# ---------------------------------------------------------------------------

# Fields safe to expose in reprs: discriminators and the version tag only.
_REPR_SAFE_FIELDS = frozenset({"kind", "version", "value_type", "operation"})


class _ProcessIRBase(BaseModel):
    """Shared strict base: unknown fields rejected, authored values repr-suppressed."""

    model_config = ConfigDict(extra="forbid")

    def __repr_args__(self):  # noqa: D105 — pydantic hook
        for key, value in super().__repr_args__():
            if key in _REPR_SAFE_FIELDS:
                yield key, value
            else:
                yield key, "..."


_REF_TOKEN_PREFIX = "$ref:"


def _validate_component_ref(value: str) -> str:
    """Opaque component reference: exact ``$ref:KEY`` token or literal id.

    Mirrors the legacy exactness rules (byte-0 prefix, no surrounding
    whitespace, non-empty whitespace-free key — process_flow_builder
    ``_validate_ref_reachability`` / ``_validate_processcall_entry``). A
    literal id is any other non-blank string with no surrounding whitespace.
    """
    if value != value.strip() or not value:
        raise PydanticCustomError(
            "process_ir_reference_invalid_format",
            "component reference must be a non-blank string without surrounding whitespace",
        )
    if value.startswith(_REF_TOKEN_PREFIX):
        key = value[len(_REF_TOKEN_PREFIX):]
        if not key or any(ch.isspace() for ch in key):
            raise PydanticCustomError(
                "process_ir_reference_invalid_format",
                "'$ref:' token must carry a non-empty, whitespace-free key",
            )
    return value


ComponentRefV1 = Annotated[
    str,
    AfterValidator(_validate_component_ref),
    Field(description="Opaque component reference: exact '$ref:KEY' token or literal component id"),
]


def _validate_component_key(value: str) -> str:
    """A component key: non-blank, untrimmed, control-character free.

    Deliberately NOT normalized. Component keys are the join between a recipe's
    contributions and the private materialization catalog, and a key that is
    silently trimmed here would resolve against a catalog entry it does not
    actually equal — the exact class of near-miss the header verification in
    ``recipes.materialization`` exists to catch. Reject instead.
    """
    if not value or value != value.strip():
        raise PydanticCustomError(
            "recipe_component_key_invalid",
            "component key must be non-blank and carry no surrounding whitespace",
        )
    if any(ord(ch) < 0x20 or ord(ch) == 0x7F for ch in value):
        raise PydanticCustomError(
            "recipe_component_key_invalid",
            "component key must not contain control characters",
        )
    return value


#: Defined HERE, beside :data:`ComponentRefV1`, rather than in
#: ``recipe_contributions`` (issue #159 S1). The process-unit contribution embeds
#: ``ProcessAuthoringUnitV1``, whose envelope is keyed by this alias, so
#: ``recipe_contributions`` must import ``process_component`` — and
#: ``process_component`` importing the alias back from ``recipe_contributions``
#: would be a cycle. ``recipe_contributions`` re-exports this SAME object, so
#: every existing import keeps resolving to one alias and one validator.
RecipeComponentKey = Annotated[
    str,
    AfterValidator(_validate_component_key),
    Field(description="Semantic component key (the ComponentPlan dependency key)"),
]


def _carries_component_ref_validator(metadata) -> bool:
    return any(
        isinstance(meta, AfterValidator) and meta.func is _validate_component_ref
        for meta in metadata or ()
    )


def _is_component_ref_field(field_info) -> bool:
    """Is this field a :data:`ComponentRefV1`? Asked of the ANNOTATION, not the name.

    The discriminator is the validator's own identity. A name list (``*_ref``)
    would be a hand-model of the same fact and would go stale the moment a
    reference field is named anything else.

    An OPTIONAL ref is looked for one level in, because pydantic does not lift a
    ``ComponentRefV1``'s metadata onto ``Optional[ComponentRefV1]`` — the field's
    own ``metadata`` is empty and the validator sits on the non-None arm. Reading
    only the outer metadata therefore answered False for every optional
    reference, silently: #155 shipped ``path_binding.request_profile_ref`` as
    exactly that shape, and every consumer of this predicate — the served
    reference list, the relocatability gate, symbol-slot derivation, the
    dependency preflight — skipped it while reporting success.

    Only a genuine Optional is unwrapped (a union of exactly one type plus
    ``None``). A wider union is left alone: which arm a value took is not
    knowable from the annotation, so claiming the field IS a reference would be
    a guess rather than a schema fact.

    A HOMOGENEOUS COLLECTION of references is unwrapped for the same reason the
    Optional is. ``iter_component_refs`` has always carried a branch for a field
    holding several references, and a comment promising that a future
    ``Tuple[ComponentRefV1, ...]`` would need no edit — but this predicate
    answered False for exactly that shape, so the branch was unreachable and the
    promise was false. That is the same defect as the optional one, one
    container level over: the field would be skipped whole, invisible to every
    consumer, silently. QA found it while grading the optional fix.

    No such field exists today (measured: every component reference in the
    models is bare or optional), so this changes no served output now. It is
    fixed rather than documented away because the alternative is a comment that
    tells the next author the case is handled when it is not.
    """
    return _component_ref_shape(getattr(field_info, "annotation", None)) is not None or \
        _carries_component_ref_validator(getattr(field_info, "metadata", ()))


#: The ONLY shapes a component reference may be declared in. Named rather than
#: implied so the guard below can report which one a field failed to be.
REFERENCE_SHAPES_V1: Tuple[str, ...] = ("reference", "optional_reference", "reference_sequence")


def _component_ref_shape(annotation):
    """Which admitted shape this annotation is, or None if it is not one.

    Three forms, and the closed list is the point. Classifying an OPEN space of
    annotations is what failed four times running here — each version was
    correct about the shapes it had been shown and wrong about the next one,
    because the space of ways to spell "a container of X" has no end: a named
    tuple that inherits, a tuple subclass carrying annotations, a structurally
    typed collection, a set whose iteration order moves between processes.

    So the space is closed instead of chased. These three forms are admitted;
    `assert_component_refs_are_declared_in_supported_shapes` refuses to let a
    model declare a reference any other way. Adding a fourth form is then a
    deliberate act with a failing test in front of it, rather than a silent
    mis-service discovered by whoever reads the served contract next.
    """
    if _annotation_is_component_ref(annotation):
        return "optional_reference" if get_origin(annotation) is Union else "reference"

    # An Optional may wrap the SEQUENCE too, so unwrap once before classifying
    # it. `Optional[ComponentRefV1]` was already answered above.
    optional = False
    if get_origin(annotation) is Union:
        arms = [arm for arm in get_args(annotation) if arm is not type(None)]
        if len(arms) != 1:
            return None
        annotation, optional = arms[0], True
    if not _is_walkable_collection_origin(get_origin(annotation)):
        return None
    arms = [arm for arm in get_args(annotation) if arm is not Ellipsis]
    # Homogeneous only: the walk yields per element with no way to tell a
    # reference position from a plain one.
    if arms and all(_annotation_is_component_ref(arm) for arm in arms):
        return "reference_sequence"
    return None


def _annotation_mentions_component_ref(annotation, _seen=()) -> bool:
    """Does a component reference appear ANYWHERE in this annotation?

    Deliberately over-approximate, and the opposite job from
    :func:`_component_ref_shape`: that one must be exactly right about a closed
    set of forms, this one only has to never MISS a mention. It scans generic
    arguments, annotated metadata, and the member annotations a non-generic
    container carries — so a named tuple of references, a tuple subclass with
    annotations, a set, a mapping and a lazily-validated iterable all answer
    True, and every one of them is then refused a shape and fails the guard.
    """
    if annotation in _seen:
        return False
    _seen = _seen + (annotation,)
    if _carries_component_ref_validator(getattr(annotation, "__metadata__", ())):
        return True
    for arg in get_args(annotation):
        if arg is not Ellipsis and _annotation_mentions_component_ref(arg, _seen):
            return True
    return False


def _is_unreasonable_annotation(annotation) -> bool:
    """Is this annotation one the guard can draw no conclusion from?

    Refused rather than passed, because passing it is the failure mode: the
    field then carries whatever a use site or a later resolution decides, and
    the walk steps past a reference without anyone noticing.
    """
    if isinstance(annotation, TypeVar):
        return True
    if isinstance(annotation, ForwardRef):
        return True
    return annotation is Any


def _is_container_class_annotation(annotation) -> bool:
    """Is this annotation a NON-GENERIC container class?

    Answered from the TYPE alone, deliberately, because reading such a class's
    member annotations is the one thing that cannot be done reliably here: this
    module compiles under postponed annotation evaluation, so a foreign class's
    `__annotations__` hold strings and forward references rather than types.
    Pydantic resolves a FIELD's annotation, which is why every generic shape is
    readable — but it does not resolve the internals of an unrelated class, and
    a scanner that reads them silently saw nothing. QA proved it end to end: the
    same named tuple of references passed the guard when declared in a module
    with postponed evaluation and was refused when declared without it.

    So the members are not consulted at all. A non-generic container is refused
    as a field annotation whether or not it carries a reference, which needs no
    resolution and therefore has no blind axis. Nothing declares one today
    (measured: every bare-class field annotation in these models is a string, a
    bool, an int or a nested model), so the rule costs nothing and closes the
    only axis on which the shape guard could be evaded.
    """
    if not isinstance(annotation, type) or get_origin(annotation) is not None:
        return False
    if issubclass(annotation, (str, bytes, bytearray)) or issubclass(annotation, BaseModel):
        return False
    return issubclass(annotation, _ABCCollection)


def models_reachable_by_the_reference_walk(*roots):
    """Every model the reference walk can reach from ``roots``, transitively.

    The guard's universe is DERIVED from the walk's own reachability rather than
    from a snapshot of a module's contents. QA's counterexamples to the earlier
    design were both universe failures rather than logic failures — a shape the
    guard's rules would have refused, sitting on a model the guard never looked
    at — and a module snapshot has two independent ways to be wrong: it includes
    foreign models that happen to be imported (the framework's own base class
    among them) and it excludes any model reached from elsewhere.

    Reachability is the property that actually matters: a model the walk cannot
    reach cannot contribute a reference to any served answer, and one it can
    reach must be checked wherever it was defined.
    """
    seen, pending = [], list(roots)
    while pending:
        current = pending.pop()
        if not (isinstance(current, type) and issubclass(current, BaseModel)):
            continue
        if current in seen:
            continue
        seen.append(current)
        for field_info in current.model_fields.values():
            pending.extend(_models_reachable_from(getattr(field_info, "annotation", None)))
    return tuple(seen)


def assert_component_refs_are_declared_in_supported_shapes(models) -> None:
    """Refuse any model that declares a reference in a shape the walk mis-serves.

    This is what closes the space. Without it, every consumer of
    :func:`iter_component_refs` — the served reference list, the relocatability
    gate, symbol-slot derivation, the dependency preflight — silently believes
    a field is not a reference, or worse, receives a plain string as one.
    Neither failure has a symptom at the point it is introduced; both surface
    much later as an omission in a served contract.

    Raises :class:`TypeError` naming the field and the shapes it may use, so a
    model author who needs a fourth form gets a failing build and a decision to
    make, rather than a contract that is quietly wrong about their field.
    """
    offenders = []
    for model in models:
        for name, field_info in getattr(model, "model_fields", {}).items():
            annotation = getattr(field_info, "annotation", None)
            where = "{0}.{1}: {2!r}".format(model.__name__, name, annotation)
            # An annotation the guard cannot REASON about at all is refused
            # before any rule is applied to it. QA produced two: an unbound type
            # variable, whose real type is chosen at a use site this guard never
            # sees, and a whole annotation still held as a forward reference,
            # which happens while a model is incomplete because its referent did
            # not exist yet. `Any` joins them because it asserts nothing — a
            # field declared that way could hold a reference the walk would step
            # straight past. None of the three occurs today (measured); refusing
            # them keeps the guard's remaining rules total over what is left.
            if _is_unreasonable_annotation(annotation):
                offenders.append(where)
                continue
            # The SHAPE rule next, and it asks nothing about references: a
            # non-generic container is refused outright, so the guard never has
            # to read member annotations it cannot resolve.
            if _is_container_class_annotation(annotation):
                offenders.append(where)
                continue
            if _annotation_mentions_component_ref(annotation) and (
                _component_ref_shape(annotation) is None
            ):
                offenders.append(where)
    if offenders:
        raise TypeError(
            "component references must be declared as one of {0}, and a "
            "non-generic container may not be a field annotation at all; "
            "offending field(s): {1}".format(
                ", ".join(REFERENCE_SHAPES_V1), "; ".join(sorted(offenders))
            )
        )


def _annotation_is_component_ref(annotation) -> bool:
    """Is this annotation ONE component reference (bare, or a genuine Optional)?

    Never a container: containers are handled one level up, by the field test,
    so that a nested collection of collections cannot be admitted. The walk
    flattens exactly one level, so an annotation the predicate accepted two
    levels deep would be advertised and then never resolved.
    """
    if _carries_component_ref_validator(getattr(annotation, "__metadata__", ())):
        return True
    if get_origin(annotation) is Union:
        arms = [arm for arm in get_args(annotation) if arm is not type(None)]
        # Exactly one non-None arm: a genuine Optional, never a wider union.
        return len(arms) == 1 and _annotation_is_component_ref(arms[0])
    return False


def _is_walkable_collection_origin(origin) -> bool:
    """Would a value of this origin be walked element-wise, IN A STABLE ORDER?

    The floor is SEQUENCE, and the four rounds it took to get here are the
    argument for it. The first version enumerated ``(list, tuple, set,
    frozenset)`` against a walk that tested ``isinstance(value, (list,
    tuple))`` — two spellings of one fact, disagreeing both ways. Deriving the
    rule instead of listing it fixed that but set the floor at ``Iterable``,
    which admitted a lazily-validated field the walk then CONSUMED. Raising it
    to ``Collection`` fixed the consumption and still admitted unordered
    containers — and the walk yields ``<field>/<index>``, so the index IS the
    identity every consumer receives. A set-typed reference field therefore
    produced a different path for the same reference in each process: measured
    across four hash seeds, four different maps, while the list control was
    identical in all four. That varies the served path, the relocatability
    diagnostic, the symbol slot and the dependency preflight by process.

    Ordered re-iteration is the property the walk actually needs, and
    ``Sequence`` is exactly it. A string and a mapping are excluded because
    iterating them yields characters and keys respectively; the walk excludes
    both for the same reason, and their agreement is pinned per shape by a test.

    This test no longer has to be RIGHT about every conceivable annotation,
    which is what made the previous three versions fail: `_component_ref_shape`
    below forbids any other shape from existing, so the space it classifies is
    closed rather than open.
    """
    if not isinstance(origin, type):
        return False
    if issubclass(origin, (str, bytes, bytearray)) or issubclass(origin, _ABCMapping):
        return False
    return issubclass(origin, _ABCSequence)


def _is_walkable_collection_value(value) -> bool:
    """The value-domain mirror of :func:`_is_walkable_collection_origin`.

    Same question, asked of a runtime value instead of an annotation. The two
    cannot share code — one inspects types, the other objects — so a test pins
    them to agree for every admitted shape. That test is the authority; these
    two functions are its two spellings.
    """
    if isinstance(value, (str, bytes, bytearray)) or isinstance(value, _ABCMapping):
        return False
    return isinstance(value, _ABCSequence)


def iter_component_refs(node: Any, path: str = ""):
    """Every COMPONENT REFERENCE in a ProcessIR document, as ``(path, ref)``.

    Walks the typed model and yields only values held by
    :data:`ComponentRefV1`-annotated fields — so what counts as a reference is
    decided by the schema, not by what a string happens to look like.

    **Why this exists.** Three separate consumers were scanning a serialized IR
    (or its emitted XML) for strings starting with ``$ref:``/``id-`` and treating
    every hit as structural. That is a text search standing in for a schema
    question, and it is wrong in both directions: authored ``message`` text,
    script bodies, static values and templates are ordinary caller content that
    can legitimately contain either token, and a caller who writes ``$ref:x`` in
    a message got ``INTEGRATION_DEPENDENCY_REQUIRED`` for a dependency the IR
    does not have. Codex review round 1 found all three.

    Yields nothing for a non-model node, so it is safe to call on any subtree.
    """
    if isinstance(node, BaseModel):
        for name, field_info in type(node).model_fields.items():
            value = getattr(node, name, None)
            child = "{0}/{1}".format(path, name)
            if _is_component_ref_field(field_info):
                # A ref field holds a string, or a collection of them; both are
                # handled so a future `Tuple[ComponentRefV1, ...]` needs no edit.
                if isinstance(value, str):
                    yield child, value
                elif _is_walkable_collection_value(value):
                    for index, item in enumerate(value):
                        if isinstance(item, str):
                            yield "{0}/{1}".format(child, index), item
                continue
            yield from iter_component_refs(value, child)
    elif isinstance(node, (list, tuple)):
        for index, item in enumerate(node):
            yield from iter_component_refs(item, "{0}/{1}".format(path, index))
    elif isinstance(node, Mapping):
        for key, item in node.items():
            yield from iter_component_refs(item, "{0}/{1}".format(path, key))


def _property_name_field(model) -> Optional[str]:
    """The field this model validates as a BARE property name, or None.

    Derived from the shared validator rather than from a list of class names.
    The set of node kinds that write a property is not a fact worth writing
    down twice: a model earns membership by enforcing the rule, and the field
    it enforces it on is read off the same validator. A new property-writing
    kind is therefore picked up with no edit here — the failure mode a
    hand-written pair list has, twice already in this slice, is that it stays
    correct only until someone adds the third entry and forgets this one.

    Detection is by NAME in the validator's code object, which covers the two
    ways a validator reaches the rule: a module-global call and an attribute
    access on the module. A validator that captured the rule as a closure
    variable would be missed — no model does that, and the totality test pins
    the resulting set, so a future one that did would show up as a changed set
    rather than as silence.
    """
    decorators = getattr(model, "__pydantic_decorators__", None)
    if decorators is None:
        return None
    for decorator in decorators.model_validators.values():
        code = getattr(decorator.func, "__code__", None)
        names = getattr(code, "co_names", ())
        if "_validate_bare_property_name" not in names:
            continue
        for field in model.model_fields:
            if field in names:
                return field
    return None


def iter_property_writes(node: Any, path: str = ""):
    """Every canonical PROPERTY WRITE in a ProcessIR document, as ``(path, name)``.

    Yields one entry per occurrence, in document order, walking the whole typed
    tree — Branch legs, both Decision arms and both try/catch bodies included.
    A property writer is authorable in every one of those slots, so a lint that
    looked only at the root would pass a document whose every bad name sits one
    level down.

    Only NODES are yielded. The connector path binding names a property too, but
    it NAMES one another step wrote rather than writing it, so reporting it would
    warn twice about a single authored name in a well-formed document — and
    warn about a name whose spelling the author may not own.

    Yields nothing for a non-model node, so it is safe to call on any subtree.
    """
    if isinstance(node, BaseModel):
        model = type(node)
        if "kind" in model.model_fields:
            field = _property_name_field(model)
            if field is not None:
                value = getattr(node, field, None)
                if isinstance(value, str):
                    yield "{0}/{1}".format(path, field), value
        for name in model.model_fields:
            yield from iter_property_writes(
                getattr(node, name, None), "{0}/{1}".format(path, name)
            )
    elif isinstance(node, (list, tuple)):
        for index, item in enumerate(node):
            yield from iter_property_writes(item, "{0}/{1}".format(path, index))
    elif isinstance(node, Mapping):
        for key, item in node.items():
            yield from iter_property_writes(item, "{0}/{1}".format(path, key))


def _validate_contract_ref(value: str) -> str:
    """#142: idempotency-contract reference — ``$ref:KEY`` token ONLY.

    DELIBERATELY STRICTER than :data:`ComponentRefV1`, which also admits a literal
    id. The issue's acceptance criterion is that idempotency evidence "is typed,
    reference-based, and cannot be satisfied by an unverified free-form Boolean".
    A literal-id escape hatch would reopen exactly that hole: any non-blank string
    would parse, so ``"yes"`` / ``"idempotent"`` / a raw key value would all read
    as evidence. Requiring the token form means the value can only ever NAME a
    contract the symbol table has to resolve — and an unresolvable name is an
    error, not a pass.
    """
    # ASKED, not restated. The grammar lives in `connector_replay.ids`, which owns
    # this repository's identifier forms and imports nothing from the compiler or
    # the categories layer. Re-deriving the rule here is how the authoring surface
    # that ACCEPTS a reference and the compiler symbol that RESOLVES one drift into
    # disagreeing about what a reference is.
    from ..connector_replay.ids import is_authored_contract_ref

    if not is_authored_contract_ref(value):
        raise PydanticCustomError(
            "process_ir_reference_idempotency_contract_invalid_format",
            # SERVED TEXT, kept true. This described the grammar it was written
            # for — "a single key segment", and a further-structured value
            # refused — and the canonical form is now the ONLY legal one, so the
            # sentence told a caller that the correct answer was the wrong one.
            # It names the shape and defers the exact rule to the pattern the
            # schema serves, rather than carrying a second copy to go stale.
            # Angle-bracket placeholders avoided here for the same reason the
            # served remediation avoids them, even though the guard does not
            # scan this string: a shape written with brackets is one a caller
            # can copy literally, and this message is read by the same callers.
            "idempotency contract reference must be the '$ref:' token followed "
            "by a canonical contract identifier: the literal 'icv1' and four "
            "colon-separated segments — family, action, semantics and revision "
            "— the first three lower-case letters, digits or underscore and the "
            "revision a positive integer without a leading zero, as in "
            "'$ref:icv1:rest:patch:resource_identity_upsert_static_route_same_effect:1'. "
            "A literal component id, a free-form assertion, or an identifier in "
            "any other shape is not evidence",
        )
    return value


def _authored_contract_ref_pattern() -> str:
    """The served pattern, read from the authority rather than restated here."""
    from ..connector_replay.ids import AUTHORED_CONTRACT_REF_PATTERN

    return AUTHORED_CONTRACT_REF_PATTERN


IdempotencyContractRefV1 = Annotated[
    str,
    # BEFORE the constraint, deliberately. The constraint exists so the grammar is
    # visible to a machine reading the served schema; the validator exists so a
    # violation is refused BY NAME. Ordered the other way the constraint rejects
    # first with a bare pattern mismatch, which degrades to the generic
    # schema-invalid tail and says nothing about which grammar was broken.
    BeforeValidator(_validate_contract_ref),
    # The pattern is SERVED, not enforced twice. Measured on pydantic 2.12.3: a
    # `BeforeValidator` makes the constraint apply to the validator's OUTPUT, which
    # cannot be expressed in JSON Schema, so pydantic silently drops a
    # `StringConstraints(pattern=...)` placed beside one — the grammar would have
    # been invisible to every machine reading the contract. Carried as schema
    # metadata instead, from the same constant the validator asks, and pinned equal
    # to it by a test so the served text and the refusal cannot drift.
    Field(
        description="Opaque idempotency-contract reference: exact '$ref:KEY' token",
        json_schema_extra={"pattern": _authored_contract_ref_pattern()},
    ),
]


def _cardinality_error(message: str, *, at: Tuple[Any, ...] = ()) -> PydanticCustomError:
    return PydanticCustomError(  # noqa: EM101
        "process_ir_schema_invalid_cardinality",
        message,
        {"offending_path": tuple(at)} if at else None,
    )


def _schema_invalid_error(message: str) -> PydanticCustomError:
    """A field VALUE that does not satisfy its own contract.

    Distinct from `_cardinality_error`, whose code means "list bound or
    step-ordering rule violated". A notify template that is blank, omits the
    caught-error token, or would defeat the binding is none of those — nothing
    about a list or an ordering is wrong — so it serves the schema-invalid
    identity the plan's mapping table names.
    """
    return PydanticCustomError("process_ir_schema_invalid", message)  # noqa: EM101


def _capability_error(message: str, *, at: Tuple[Any, ...] = ()) -> PydanticCustomError:
    return PydanticCustomError(  # noqa: EM101
        "process_ir_capability_unsupported",
        message,
        {"offending_path": tuple(at)} if at else None,
    )


def _decision_track_process_error() -> PydanticCustomError:
    """#197: a Decision ``track`` operand naming a dynamic process property.

    Pointed at the operand's ``property_id``: the id is what the author must
    replace, and the remediation names the operand that reads it correctly.
    """
    return PydanticCustomError(  # noqa: EM101
        "process_ir_capability_decision_track_process_unsupported",
        _MESSAGES_DECISION_TRACK_PROCESS,
        {"offending_path": ("property_id",)},
    )


def _continuation_error(message: str) -> PydanticCustomError:
    """#141: a node authored after a Branch/Decision."""
    return PydanticCustomError(  # noqa: EM101
        "process_ir_semantic_control_continuation_unsupported", message
    )


def _body_kind_error(
    message: str, *, at: Tuple[Any, ...] = ()
) -> PydanticCustomError:
    """#141: a known node kind in a control-body slot that does not admit it.

    ``at`` behaves exactly as it does for :func:`_return_path_binding_error` — the
    offending node's position relative to the model raising this, appended by
    ``_translate_pydantic_error``. Added in #175 round 3: the mixing rule names a
    step index in its MESSAGE ("step 1") while its pointer addressed the whole
    body, so the two halves of one diagnostic disagreed about what to look at.
    """
    return PydanticCustomError(  # noqa: EM101
        "process_ir_capability_node_not_allowed_in_body",
        message,
        {"offending_path": tuple(at)} if at else None,
    )


def _return_path_binding_error(
    message: str, *, at: Tuple[Any, ...] = ()
) -> PydanticCustomError:
    """#175: a process call authored so that execution continues past it.

    Distinct from ``_body_kind_error``: the kind IS admitted here, in the
    terminal position. What is unsupported is the CONTINUATION — which needs the
    called process's return-document shapes and is gated separately.

    ``at`` carries the offending node's position RELATIVE to the model raising
    this. A model-level validator's error is located at the model, so a defect at
    ``/body/steps/1`` would otherwise be served as ``/body`` — a pointer that is
    technically valid and practically useless on a long list. Pydantic passes the
    context through untouched, and ``_translate_pydantic_error`` appends it, so
    the served diagnostic addresses the node the caller has to change.
    """
    return PydanticCustomError(  # noqa: EM101
        "process_ir_capability_process_call_return_path_binding_unsupported",
        message,
        {"offending_path": tuple(at)} if at else None,
    )


def _process_call_placement_error(
    message: str, *, at: Tuple[Any, ...] = ()
) -> PydanticCustomError:
    """#184: a terminal process call placed after a composition that is not admitted.

    Distinct from ``_return_path_binding_error``: the call IS the terminal of its
    path, so nothing is asked to continue past it. What is unsupported is what
    precedes it — a step prefix in a context, or after a direct predecessor, no
    live capture attests, or a prefix before a root call.
    """
    return PydanticCustomError(  # noqa: EM101
        "process_ir_capability_process_call_placement_unsupported",
        message,
        {"offending_path": tuple(at)} if at else None,
    )


def _nesting_error(message: str) -> PydanticCustomError:
    """#141: control nesting deeper than ``PROCESS_IR_V1_MAX_CONTROL_DEPTH``."""
    return PydanticCustomError("process_ir_semantic_nesting_limit", message)  # noqa: EM101


def _error_scope_error(message: str) -> PydanticCustomError:
    """#142: an unknown error scope, or a known scope in an unverified placement."""
    return PydanticCustomError(  # noqa: EM101
        "process_ir_capability_error_scope_unsupported", message
    )


def _listener_composition_error(
    message: str, *, at: Tuple[Any, ...] = ()
) -> PydanticCustomError:
    """#158: a construct a listener flow does not admit.

    Its own code rather than the generic capability one: the caller has not asked
    for an unknown feature, they have combined a supported entry with a construct
    that entry does not compose with, and the fix is to remove that construct.
    ``at`` names the offending step, as for :func:`_body_kind_error`.
    """
    return PydanticCustomError(  # noqa: EM101
        "process_ir_capability_listener_composition_unsupported",
        message,
        {"offending_path": tuple(at)} if at else None,
    )


def _recovery_process_call_error(
    message: str, *, at: Tuple[Any, ...] = ()
) -> PydanticCustomError:
    """#156 T5: a recovery-leg process_call whose flags are not both true.

    Distinct from `_return_path_binding_error`, which says the PLACEMENT is
    unsupported and points at #176. Here the placement is supported and
    evidenced; what is wrong is the authored values. Serving the return-path code
    would tell a caller to wait for a feature when the fix is one field.
    """
    return PydanticCustomError(  # noqa: EM101
        "process_ir_semantic_recovery_process_call_invalid",
        message,
        {"offending_path": tuple(at)} if at else None,
    )


def _catch_unterminated_error(message: str) -> PydanticCustomError:
    """#142: a catch body that does not reach a terminal."""
    return PydanticCustomError("process_ir_semantic_catch_unterminated", message)  # noqa: EM101


def _keyed_cache_true_only(value: bool) -> bool:
    """Legacy parity: only the all-document form is emittable — any non-True
    value is a keyed/indexed cache request, which is capability-gated."""
    if value is not True:
        raise _capability_error("keyed/indexed cache retrieval is capability-gated in ProcessIR v1")
    return value


# Strict boolean (1/1.0 rejected) that must be True; schema keeps `const: true`.
KeyedCacheAllDocsV1 = Annotated[StrictBool, AfterValidator(_keyed_cache_true_only)]


def _use_cache_true_only(value: bool) -> bool:
    if value is not True:
        raise ValueError("use_cache must be true (script compilation caching is required)")
    return value


UseCacheTrueV1 = Annotated[StrictBool, AfterValidator(_use_cache_true_only)]


# ---------------------------------------------------------------------------
# Property sources (Set Properties source_values entries)
# ---------------------------------------------------------------------------


class StaticPropertySourceV1(_ProcessIRBase):
    """A literal string written into the property.

    The value is authored as-is and is not interpreted, templated, or resolved
    against anything at runtime. An empty string is legal and means "write an
    empty value", which is distinct from omitting the source entirely. Secrets
    must never be authored here: the whole document is scanned for
    secret-shaped keys and rejected before compilation.
    """

    value_type: Literal["static"]
    value: str = Field(..., description="Literal value (may be empty)")


class CurrentPropertySourceV1(_ProcessIRBase):
    """Re-uses the property's CURRENT value as the source value.

    Carries no payload — the value is whatever the property already holds at
    this point on the path. Combined with other sources in ``source_values``, it
    is how a set-property step appends to, rather than replaces, what an earlier
    write established.

    It READS the property, so an earlier write on the same path is required
    WHERE THE COMPOSED VALUE BECOMES A REQUEST PATH — a connector path binding
    naming this property. Elsewhere no write is required, and that is not an
    oversight: with nothing established the value is the empty string, which the
    platform runs and which the legacy chain emits, so demanding a writer would
    refuse documents that execute correctly. As a request path the same empty
    value addresses a different resource instead of failing, which is why the
    bound case is strict.
    """

    value_type: Literal["current"]


def _require_non_blank(model: Any, *fields: str) -> None:
    """Legacy parity: required identifier fields stay non-blank after .strip()."""
    for name in fields:
        value = getattr(model, name)
        if not value.strip():
            raise _cardinality_error(f"{name} must be a non-blank string")


class ProfilePropertySourceV1(_ProcessIRBase):
    """Reads a single element out of the current document via a profile.

    The profile is named by an opaque reference; ``element_id`` and
    ``element_name`` address one element inside it. Both are required and
    non-blank — the element is addressed by id, and the name is carried so a
    reader can see which element was meant without resolving the profile.

    Because the value comes from the CURRENT DOCUMENT, this source is
    per-document: on a path where the document stream has been replaced (an
    all-document cache read, a combine operation) it reads from the new stream,
    not the old one.
    """

    value_type: Literal["profile"]
    element_id: str = Field(..., min_length=1)
    element_name: str = Field(..., min_length=1)
    profile_ref: ComponentRefV1
    profile_type: str = Field(..., min_length=1, description="e.g. profile.json")

    @model_validator(mode="after")
    def _non_blank(self) -> "ProfilePropertySourceV1":
        _require_non_blank(self, "element_id", "element_name", "profile_type")
        return self


class DdpPropertySourceV1(_ProcessIRBase):
    """Reads a DYNAMIC DOCUMENT property (per-document scope).

    ``property_name`` is the bare name — the wire prefix is owned by the
    emitter and must not be authored. A dynamic document property travels with
    its own document copy: it is visible to later steps on the same path until a
    step hands them DIFFERENT documents that do not carry it, and it is NOT
    visible across sibling Branch legs, because each leg receives an independent
    copy of the document stream. Which steps drop it is measured per kind — a
    Message keeps the properties, a split and a cache retrieval lose them.

    ``default_value`` supplies a value when the property has not been written,
    and supplying it discharges the ordinary read-before-write rule: for an
    ordinary read the default IS the value. Omit it when you want an unmet read
    reported rather than silently defaulted.

    It does NOT discharge the read when the composed value becomes a connector
    request path. There the default is deliberately ignored, because a defaulted
    path is a well-formed request to the WRONG resource — it succeeds against
    something, silently, instead of failing. So a bound path requires a real
    writer even where a defaulted read would otherwise be satisfied.
    """

    value_type: Literal["ddp"]
    property_name: str = Field(..., min_length=1)
    default_value: Optional[str] = None

    @model_validator(mode="after")
    def _non_blank(self) -> "DdpPropertySourceV1":
        _require_non_blank(self, "property_name")
        return self


class DppPropertySourceV1(_ProcessIRBase):
    """Reads a DYNAMIC PROCESS property (per-execution scope).

    ``property_name`` is the bare name — the wire prefix is owned by the
    emitter. Unlike a dynamic DOCUMENT property, a dynamic PROCESS property is
    scoped to the whole execution, so a value written in an earlier Branch leg
    IS visible in a later leg. That ordering matters: legs run in the authored
    order, so reading in leg 0 what leg 1 writes is rejected rather than
    silently reading nothing.

    ``default_value`` supplies a value when the property is unset, and supplying
    it discharges the ordinary read-before-write rule: a defaulted read cannot
    fail. Omit it when you want an unmet read reported rather than silently
    defaulted.

    UNLIKE the document-scoped source, that holds even where the composed value
    becomes a connector request path: an execution supplies dynamic process
    properties with the run request, so the value genuinely arrives rather than
    defaulting to nothing. This is why a bound path may take a process property
    as its dynamic segment with no in-process writer — the shape the live
    source-role capture exercises — while the same document-scoped read is
    refused.
    """

    value_type: Literal["dpp"]
    property_name: str = Field(..., min_length=1)
    default_value: Optional[str] = None

    @model_validator(mode="after")
    def _non_blank(self) -> "DppPropertySourceV1":
        _require_non_blank(self, "property_name")
        return self


# 'definedparameter' is deliberately absent: it is capability-gated (no
# verified wire shape — #119 census Outcome B). The parse translator maps the
# tag to PROCESS_IR_CAPABILITY_UNSUPPORTED instead of a generic unknown-node.
PropertySourceV1 = Annotated[
    Union[
        StaticPropertySourceV1,
        CurrentPropertySourceV1,
        ProfilePropertySourceV1,
        DdpPropertySourceV1,
        DppPropertySourceV1,
    ],
    Field(discriminator="value_type"),
]


# ---------------------------------------------------------------------------
# Data Process operations
# ---------------------------------------------------------------------------


class CustomScriptingOpV1(_ProcessIRBase):
    """A Groovy 2 custom-scripting operation inside a Data Process step.

    The script body is authored verbatim and is the one place in this contract
    where free-form code is accepted. Its state effects are therefore OPAQUE to
    validation: a script that reads or writes properties cannot be proven safe,
    so lineage reports the effect as unknown unless a typed effect contract
    declares it. Scripts must never embed credentials — the document is scanned
    for secret-shaped keys before compilation.
    """

    operation: Literal["custom_scripting"]
    script: str = Field(..., min_length=1)
    language: Literal["groovy2"] = "groovy2"
    use_cache: UseCacheTrueV1 = Field(default=True, json_schema_extra={"const": True})

    @model_validator(mode="after")
    def _script_non_blank(self) -> "CustomScriptingOpV1":
        if not self.script.strip():
            raise _cardinality_error("script must be a non-blank string")
        return self


class SplitDocumentsOpV1(_ProcessIRBase):
    """Splits each inbound document into many, at a named profile element.

    This is the EXPLICIT way to fan a document out in ProcessIR v1: splitting is
    an authored Data Process operation, never an implicit side effect of another
    node. ``link_element_key``/``link_element_name`` address the repeating
    element inside the referenced profile.

    It REPLACES the document stream: everything downstream on this path sees the
    split documents, not the originals. A per-document property written before
    the split therefore does not carry over unchanged.
    """

    operation: Literal["split_documents"]
    profile_type: Literal["json", "xml"]
    profile_ref: ComponentRefV1
    link_element_key: str = Field(..., min_length=1)
    link_element_name: str = Field(..., min_length=1)

    @model_validator(mode="after")
    def _non_blank(self) -> "SplitDocumentsOpV1":
        _require_non_blank(self, "link_element_key", "link_element_name")
        return self


class CombineDocumentsOpV1(_ProcessIRBase):
    """Combines many inbound documents into one, at a named profile element.

    The counterpart of the split operation, and likewise EXPLICIT: combining is
    something you author, not something a Branch, a Decision, or a batching flow
    control does for you. ProcessIR v1 emits no join or merge of control paths —
    combining documents and rejoining paths are different things, and only the
    first is authorable here.

    ``combine_into_link_element_key`` defaults to ``'null'``, which combines into
    the document root. It REPLACES the document stream, so downstream steps see
    the single combined document.
    """

    operation: Literal["combine_documents"]
    profile_type: Literal["json", "xml"]
    profile_ref: ComponentRefV1
    link_element_key: str = Field(..., min_length=1)
    link_element_name: str = Field(..., min_length=1)
    combine_into_link_element_key: str = Field(
        default="null", min_length=1, description="'null' combines into the document root"
    )

    @model_validator(mode="after")
    def _non_blank(self) -> "CombineDocumentsOpV1":
        _require_non_blank(
            self, "link_element_key", "link_element_name", "combine_into_link_element_key"
        )
        return self


DataProcessOperationV1 = Annotated[
    Union[CustomScriptingOpV1, SplitDocumentsOpV1, CombineDocumentsOpV1],
    Field(discriminator="operation"),
]


# ---------------------------------------------------------------------------
# Decision operands
# ---------------------------------------------------------------------------


class TrackOperandV1(_ProcessIRBase):
    """A Decision operand read from a tracked property.

    ``property_id`` names the property being compared; ``property_name`` is
    optional display text and never changes which property is read.
    ``default_value`` supplies a fallback when the property is unset, which is
    what keeps a comparison total rather than erroring on an absent value.
    """

    value_type: Literal["track"]
    property_id: str = Field(..., min_length=1)
    property_name: Optional[str] = None
    default_value: Optional[str] = None

    @model_validator(mode="after")
    def _property_id_non_blank(self) -> "TrackOperandV1":
        if not self.property_id.strip():
            raise _cardinality_error("property_id must be a non-blank string")
        # #197: an id in a dynamic PROCESS property namespace (``process.``,
        # ``dynamicprocess.``, any letter case — the measured, closed set in
        # ``process_ir_tokens``) never resolves through a tracked read — the
        # Decision would silently take its false arm. Refused, never rewritten:
        # the author must say ``process`` operand, which the platform resolves.
        if is_decision_track_process_id(self.property_id):
            raise _decision_track_process_error()
        return self


class ProcessOperandV1(_ProcessIRBase):
    """A Decision operand read from a dynamic PROCESS property (#197).

    ``name`` is the BARE property name — the same rule as ``set_dpp.name``: no
    wire prefix and no internal whitespace; surrounding whitespace is stripped.
    It is emitted as the platform's process-parameter
    form, the only form under which a Decision resolves a process property.
    ``default_value`` is the value compared when the property is unset; when it
    is omitted the empty default is emitted. Like every Decision operand the read
    is non-strict: a property nothing writes compares as its default.
    """

    value_type: Literal["process"]
    name: str = Field(..., min_length=1)
    default_value: Optional[str] = None

    @field_validator("name")
    @classmethod
    def _name_rules(cls, name: str) -> str:
        _validate_bare_property_name(name)
        return name


class StaticOperandV1(_ProcessIRBase):
    """A Decision operand that is a literal comparison value.

    The value is compared as authored; an empty string is a legal operand and
    compares as the empty value rather than as "no operand". Both sides of a
    Decision are operands, so a static-vs-static comparison is expressible and
    is constant — which is a design smell, not an error, and is not rejected.
    """

    value_type: Literal["static"]
    static_value: str = Field(..., description="Literal comparison value (may be empty)")


DecisionOperandV1 = Annotated[
    Union[TrackOperandV1, StaticOperandV1, ProcessOperandV1],
    Field(discriminator="value_type"),
]


# ---------------------------------------------------------------------------
# Endpoint + linear nodes
# ---------------------------------------------------------------------------


class ConnectorPathBindingV1(_ProcessIRBase):
    """Binds a connector call's per-document request path to a dynamic document property.

    The platform exposes exactly ONE per-document bindable location on a REST call —
    the "Path" dynamic operation property — so this binding names WHICH property feeds
    it and nothing else. Which families offer that location is published per family;
    a family that offers none rejects the binding.

    It deliberately carries NO path segments. The ordered segments live on the
    ``set_ddp`` node that writes ``property_name`` upstream — one authority for the
    path's composition — and duplicating them here would be a second copy of a fact
    the writer already owns. What the emitted shape needs beyond the property name is
    only whether a profile element participates, which is exactly what
    ``request_profile_ref`` records.

    ``request_profile_ref`` is present if and only if the reaching writer contains a
    profile-valued source, and then names that same profile. That biconditional is
    enforced by semantic validation, which is what makes this field a pinned closed
    contract rather than a hand-copy: the emitted ``parameter-profile`` attribute is
    meaningful only with a profile element, and the operation symbol does not carry
    the request profile in a production symbol table.

    FROZEN as well as extra-forbidden, per the design plan. The binding is a
    snapshot the compiler carries into the emission plan and re-derives against
    when it checks that plan's invariants; a value mutated after the snapshot was
    taken would leave the two disagreeing about a request path with nothing to
    notice. It inherits `extra="forbid"` from the base but not immutability, so
    that half is stated here.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    property_name: str = Field(
        ...,
        min_length=1,
        description="Bare dynamic document property name feeding the request path (no wire prefix)",
    )
    request_profile_ref: Optional[ComponentRefV1] = None

    @model_validator(mode="after")
    def _name_rules(self) -> "ConnectorPathBindingV1":
        # Resolved at call time; the shared validator is defined with the property nodes.
        _validate_bare_property_name(self.property_name)
        return self


class SourceEndpointV1(_ProcessIRBase):
    """Current-parity source placeholder. Connector family/action metadata is
    NEVER authored — the compiler derives it from the component symbol table."""

    kind: Literal["source"]
    connection_ref: ComponentRefV1
    operation_ref: ComponentRefV1
    label: Optional[str] = None


class TargetEndpointV1(_ProcessIRBase):
    """Current-parity target placeholder (see SourceEndpointV1).

    ``path_binding`` is the per-document request path (see
    :class:`ConnectorPathBindingV1`). It is offered HERE and on ``connector_call``,
    but never on ``source``: a source endpoint may only be the first step, so no
    ``set_ddp`` can precede it to establish the property the binding reads. The
    source ROLE authors its path through the first generalized ``connector_call``
    instead, which admits a linear prefix.
    """

    kind: Literal["target"]
    connection_ref: ComponentRefV1
    operation_ref: ComponentRefV1
    path_binding: Optional[ConnectorPathBindingV1] = None
    label: Optional[str] = None


class InboundValidationV1(_ProcessIRBase):
    """Build-time inbound contract requested for a listener (#158).

    ``profile_bound`` asks the compiler to prove, from the RESOLVED listener
    operation, that inbound documents arrive as JSON or XML and are bound to a
    request profile. Both facts are read from the operation — never restated
    here — so the request cannot disagree with the operation it describes.

    It is a build-time guarantee only. Nothing is emitted for it and no payload
    is validated at run time.
    """

    mode: Literal["profile_bound"]


class ListenerEntryNodeV1(_ProcessIRBase):
    """The inbound-HTTP entry of a listener process (#158).

    Receives each inbound request as a document and starts the flow with it. It
    is the FIRST root step and appears exactly once; it cannot sit inside a
    control body. The process is started by its inbound requests instead of a
    schedule, and the process-level options that follow from that are derived
    from this node — they are never authored separately.

    Authors only the listener OPERATION. A listener has no connection: the
    platform binds the inbound endpoint to the operation itself, so
    ``connection_ref`` is refused rather than ignored. The connector family and
    action are never authored either — they are read from the resolved operation,
    which must be a Web Services Server Listen operation.

    A listener flow continues with linear steps and then either a ``target`` and
    a ``stop``, or one or more ``connector_call`` steps ending on a call before a
    ``stop``. Error handling, fan-out, flow control, process calls and returning
    documents are not available in a listener flow.
    """

    kind: Literal["listener"]
    operation_ref: ComponentRefV1
    label: Optional[str] = None
    inbound_validation: Optional[InboundValidationV1] = None


class PassthroughEntryNodeV1(_ProcessIRBase):
    """The Data Passthrough entry of a process started by a parent process (#184).

    Marks a process that is started by a parent process's Process Call and works
    on the parent's documents. The documents that reach that Process Call arrive
    together, as ONE group, in a single execution of this process, and the call
    must wait for that execution to finish. Run on its own — on a schedule — the
    same process starts with a single empty document instead, as a process with
    no explicit entry does.

    It is the FIRST root step and appears exactly once; it cannot sit inside a
    control body, and a process cannot have both a passthrough and a listener
    entry. It authors nothing but an optional label: no connector, no profile the
    incoming documents must match, and no process-level options. The options that
    follow from this entry are derived from it and are never authored separately.

    A passthrough process continues with linear and connector_call steps ending in
    a stop or return_documents terminal, or in a branch or decision; or it is
    exactly this entry followed by one process_call. A source, target, try_catch or
    exception step is not available in a passthrough process.
    """

    kind: Literal["passthrough"]
    label: Optional[str] = None


# #142 M12.7. Idempotency evidence for a RETRIED connector call.
#
# Evidence never AUTHORIZES a retry on its own — the connector registry's
# ``retry_safety`` row decides what is replayable, and an ``unverified`` or
# ``non_idempotent`` row rejects the retry no matter what evidence is attached
# (see .codex/plans/issue-142-live-captures.md §G4: no authoritative source
# classifies a stock write action as replay-safe, and the one on-point official
# statement puts the burden on the caller). Evidence only discharges the extra
# obligation a row that IS retry-safe imposes.
class VerifiedActionIdempotencyV1(_ProcessIRBase):
    """The action itself is idempotent, as classified by the connector registry.

    Carries no payload: the claim is entirely about the resolved action, which the
    compiler already knows. Authoring it is an acknowledgement, not an assertion
    the compiler trusts.
    """

    kind: Literal["verified_action"]


class KeyReferenceIdempotencyV1(_ProcessIRBase):
    """An opaque, externally-defined idempotency contract, named by reference.

    ``contract_ref`` names a contract the symbol table must resolve to the SAME
    operation this call targets. It is a name, never key material: the key value
    itself is never authored, never stored, and never reaches a diagnostic or the
    emitted document.
    """

    kind: Literal["key_reference"]
    contract_ref: IdempotencyContractRefV1


IdempotencyEvidenceV1 = Annotated[
    Union[VerifiedActionIdempotencyV1, KeyReferenceIdempotencyV1],
    Field(discriminator="kind"),
]


class ConnectorCallNodeV1(_ProcessIRBase):
    """A first-class connector call (issue #140, M12.5).

    Unlike ``SourceEndpointV1``/``TargetEndpointV1`` — which are position-bound
    placeholders carrying BOTH ids — a ConnectorCall authors only the *operation*
    symbol. The connection is derived by the compiler from its symbol-table
    resolution context, never authored (ADR-001 §6). That is not a stylistic
    choice: no connector-action component declares its connection, because Boomi
    binds the connection at the process connector step rather than in the
    operation configuration. The operation-to-connection edge is therefore a fact
    of the component plan, and letting a caller author it would recreate exactly
    the duplicate-authority split ADR-001 exists to remove.

    ``action`` is an OPTIONAL ASSERTION of caller intent. It never supplies
    emitter metadata: the family and action that reach the wire always come from
    the resolved operation symbol. A supplied value that disagrees with the
    authoritative one is an error, never an override.

    Which family/action pairs are callable, whether each consumes or produces
    documents, and whether each may sit inside a retried region are published
    per pair — fetch ``process_ir_authoring`` entries under the
    ``connector_action`` category, or ``node.connector_call`` for this node.
    """
    # Evidence: .codex/plans/issue-140-live-captures.md FINDING 1. Kept in a
    # comment, not the served description — a caller cannot fetch that path.

    kind: Literal["connector_call"]
    operation_ref: ComponentRefV1
    action: Optional[str] = None
    idempotency: Optional[IdempotencyEvidenceV1] = None
    path_binding: Optional[ConnectorPathBindingV1] = None
    label: Optional[str] = None

    @field_validator("action")
    @classmethod
    def _action_non_blank(cls, value: Optional[str]) -> Optional[str]:
        # Absent is fine (the symbol is authoritative); present-but-blank is not
        # an assertion at all, and silently ignoring it would let a typo read as
        # agreement.
        if value is not None and not value.strip():
            raise _cardinality_error("action, when supplied, must be a non-blank string")
        return value


class FlowControlNodeV1(_ProcessIRBase):
    """Batches the document stream into groups of ``for_each_count`` documents.

    ProcessIR v1 authors exactly ONE flow-control mode: documents-per-batch.
    ``for_each_count`` must be a positive integer and is the batch size —
    downstream steps on this path then run once per batch rather than once per
    document.

    There is no caller-configurable parallel chunking or multiprocess execution:
    those settings are fixed by emission and are not authorable fields, so a
    flow control never makes a path run concurrently. It also does not split or
    combine documents — those are explicit ``data_process`` operations
    (``split_documents`` / ``combine_documents``). Batching regroups the stream;
    it does not change document contents.

    See the ``process_ir_authoring`` entries ``node.flow_control`` and
    ``capability.flow_control_parallel_chunks`` for the published states.
    """

    kind: Literal["flow_control"]
    for_each_count: StrictInt = Field(..., gt=0)
    label: Optional[str] = None


class MessageNodeV1(_ProcessIRBase):
    """Replaces the document stream with one document built from ``text``.

    The text is authored literally. Because the step PRODUCES its own document,
    it does not read the inbound one, and everything downstream on this path
    sees the message document instead of what arrived. That makes it useful as a
    payload shaper and unsuitable as a passthrough.
    """

    kind: Literal["message"]
    text: str = Field(..., min_length=1)
    label: Optional[str] = None


class MapRefNodeV1(_ProcessIRBase):
    """Applies a map component to the document stream.

    The map is named by an opaque reference; its source and destination profiles
    live in the map component and are never authored here. A map transforms each
    document, so the stream shape is preserved while the contents change.

    Like a custom script, a map's property effects are OPAQUE unless a typed
    effect contract declares them, so lineage reports state written only inside
    a map as unknown rather than assuming it.
    """

    kind: Literal["map_ref"]
    map_ref: ComponentRefV1
    label: Optional[str] = None


class DataProcessNodeV1(_ProcessIRBase):
    """One or more explicit data-processing operations, run in authored order.

    ``steps`` is a non-empty ordered list of ``custom_scripting``,
    ``split_documents`` or ``combine_documents`` operations. This node is where
    document fan-out and fan-in are authored EXPLICITLY: nothing else in this
    contract splits or combines documents implicitly.

    The operations run in the order given, and each one's stream effect applies
    to the next — a split followed by a combine is not a no-op, because the
    combine acts on the documents the split produced.
    """

    kind: Literal["data_process"]
    steps: List[DataProcessOperationV1] = Field(..., min_length=1)
    label: Optional[str] = None


class CachePutNodeV1(_ProcessIRBase):
    """Add to Cache: stores the arriving documents in a document cache and hands on NONE.

    Nothing authored after a ``cache_put`` on the same path ever runs — the
    platform skips a step that receives no documents, and the run still reads
    COMPLETE. A ``cache_put`` is therefore authored only in a terminal slot that
    admits it, and the work that reads the cache belongs in a later Branch leg,
    which receives its own copy of the documents. The authoritative, generated
    statement is the ``process_ir_authoring`` entry ``node.cache_put``.
    """

    kind: Literal["cache_put"]
    cache_ref: ComponentRefV1
    label: Optional[str] = None


class DocumentCacheRetrieveNodeV1(_ProcessIRBase):
    """Legacy all-document Document Cache Retrieve (M10.5 parity node).

    Carries NO ``external_writer`` flag, and that is a recorded decision (#154
    item 9) rather than an omission: ``cache_get`` is the canonical spelling for
    a cache this process does not write. Authoring ``external_writer`` here is
    rejected as an unknown field.

    The two nodes lower through the same cache-retrieve emitter, so a second flag
    would buy no new emitted shape — only a second spelling of one assertion, and
    two spellings of the same fact must then be kept in step forever. This node
    exists for exact legacy parity; ``cache_get`` is the authored vocabulary, and
    it already owns the flag.
    """

    kind: Literal["document_cache_retrieve"]
    cache_ref: ComponentRefV1
    empty_cache_behavior: Literal["stopprocess"] = "stopprocess"
    load_all_documents: KeyedCacheAllDocsV1 = Field(default=True, json_schema_extra={"const": True})
    label: Optional[str] = None


class CacheGetNodeV1(_ProcessIRBase):
    """Authored all-document cache read, and the CANONICAL spelling for reading a
    cache this process does not write (#154 item 9).

    A read runs only when a document arrives — a scheduled start's single empty
    document counts — and hands on the cached documents in place of what arrived.
    An empty cache hands on none. A read never restarts a path whose documents were
    consumed.

    ``external_writer`` carries the authored lineage assertion that the cache is
    populated outside this process. It is an ASSERTION, not evidence: an outside
    writer is not present in the artifact, so nothing the compiler can inspect
    could confirm or refute it. Setting it therefore never establishes cache
    state — at most it converts the blocking "no writer for this cache" finding
    into a named warning, so the assumption stays visible in the served record
    instead of passing silently.

    ``document_cache_retrieve`` is the legacy parity spelling and deliberately has
    no such flag.
    """

    kind: Literal["cache_get"]
    cache_ref: ComponentRefV1
    empty_cache_behavior: Literal["stopprocess"] = "stopprocess"
    external_writer: StrictBool = False
    label: Optional[str] = None


class CacheRemoveNodeV1(_ProcessIRBase):
    """Removes ALL documents from a document cache.

    Whole-cache removal is the only supported mode: ``remove_all_documents`` is
    fixed ``true``, and keyed or indexed removal is capability-gated because no
    verified wire shape exists for it (see the ``process_ir_authoring`` entry
    ``capability.keyed_cache``).

    The step hands on NO documents: nothing authored after it on the same path ever
    runs. It is therefore authored only in a terminal slot that admits it.
    """

    kind: Literal["cache_remove"]
    cache_ref: ComponentRefV1
    remove_all_documents: KeyedCacheAllDocsV1 = Field(default=True, json_schema_extra={"const": True})
    label: Optional[str] = None


_PROPERTY_NAME_FORBIDDEN_PREFIXES = (
    "dynamicdocument.",
    DPP_PROPERTY_PREFIX,
    "document.dynamic.userdefined.",
)


def _validate_bare_property_name(name: str) -> None:
    stripped = name.strip()
    if not stripped:
        raise _cardinality_error("property name must be a non-blank string")
    for prefix in _PROPERTY_NAME_FORBIDDEN_PREFIXES:
        if stripped.startswith(prefix):
            raise _capability_error(
                "property name must be bare — the emitter owns the wire prefix"
            )
    if any(ch.isspace() for ch in stripped):
        raise _cardinality_error("property name must not contain whitespace")


class SetDdpNodeV1(_ProcessIRBase):
    """Writes a DYNAMIC DOCUMENT property (per-document scope).

    ``name`` is the BARE property name — the emitter owns the wire prefix, so a
    prefixed name is rejected rather than double-prefixed. ``source_values`` is
    a non-empty ordered list; the sources are concatenated in the authored
    order, which is how ``current`` composes with a literal to append.

    Scope is the document copy, and the value RIDES ON THOSE DOCUMENTS. It is
    visible to later steps on the same path until a step hands downstream steps
    DIFFERENT documents that do not carry it, and it is NOT visible in a sibling
    Branch leg, because each leg gets its own copy of the stream. Where paths
    converge, only state written on EVERY incoming path counts as established.

    Which steps drop it is a measured platform fact, not a consequence of
    replacing the stream: a Message replaces the document stream and KEEPS the
    properties, while a split and a cache retrieval lose them. Naming only the
    Branch exception, as this text used to, reads as a guarantee for the linear
    case that the platform does not give.

    See the ``process_ir_authoring`` entry ``state_visibility.ddp``.
    """

    kind: Literal["set_ddp"]
    name: str = Field(..., min_length=1, description="Bare property name (no wire prefix)")
    source_values: List[PropertySourceV1] = Field(..., min_length=1)
    label: Optional[str] = None

    @model_validator(mode="after")
    def _name_rules(self) -> "SetDdpNodeV1":
        _validate_bare_property_name(self.name)
        return self


class SetDppNodeV1(_ProcessIRBase):
    """Writes a DYNAMIC PROCESS property (per-execution scope).

    ``name`` is the BARE property name — the emitter owns the wire prefix.
    ``source_values`` is a non-empty ordered list concatenated in the authored
    order.

    Scope is the whole execution, not the document copy, so a value written in
    one Branch leg IS visible in a LATER leg. Legs run in the authored order, so
    a leg that reads what a later leg writes is reported rather than silently
    reading nothing — reordering the legs is the fix.

    ``persist`` requests that the value survive beyond the step that set it; it
    changes durability, never scope.

    See the ``process_ir_authoring`` entry ``state_visibility.dpp``.
    """

    kind: Literal["set_dpp"]
    name: str = Field(..., min_length=1, description="Bare property name (no wire prefix)")
    source_values: List[PropertySourceV1] = Field(..., min_length=1)
    persist: StrictBool = False
    label: Optional[str] = None

    @model_validator(mode="after")
    def _name_rules(self) -> "SetDppNodeV1":
        _validate_bare_property_name(self.name)
        return self


class ProcessCallNodeV1(_ProcessIRBase):
    """Invokes another process, and TERMINATES the path it is on.

    ``process_ref`` accepts a '$ref:KEY' in-spec child token or a literal
    existing component id.

    Whether execution continues past a call is not decided by this document: it
    is decided by the called process, which hands control back only through the
    return-document steps it declares. ProcessIR v1 supports the non-returning
    form, where the call is the end of its path — so a call is authored as a
    TERMINAL, with nothing after it and no trailing stop. Authoring a node after
    a call is rejected.

    Binding a RETURNING child's return paths is published separately as the
    gated capability ``process_call_return_path_binding``; see the
    ``process_ir_authoring`` capability entries.
    """

    kind: Literal["process_call"]
    process_ref: ComponentRefV1
    wait: StrictBool = True
    abort_on_error: StrictBool = False
    label: Optional[str] = None


# ---------------------------------------------------------------------------
# Terminal + control nodes
# ---------------------------------------------------------------------------


class StopNodeV1(_ProcessIRBase):
    """Successful-stop terminal (continue semantics are emitter-owned)."""

    kind: Literal["stop"]


class ReturnDocumentsNodeV1(_ProcessIRBase):
    """Terminal that returns the current document batch to the caller.

    Returns whatever documents reach it on this path and TERMINATES the path —
    nothing may follow it. It is the terminal a process invoked by another
    process uses to hand its results back; a plain ``stop`` ends the path
    without returning anything.

    It terminates a ROOT sequence or the protected path of a Try/Catch. It is not
    admitted in a Branch leg, a Decision arm, or a Try/Catch CATCH body: a
    recovery path hands nothing back to the caller.
    """

    kind: Literal["return_documents"]
    label: Optional[str] = None


class ExceptionNodeV1(_ProcessIRBase):
    """Terminal Exception throw. No ``label`` — parity with the legacy
    exception step key set (title/message_template/stop_single_document/
    parameter_source only). ``parameter_source`` binds the ``{1}`` placeholder in the
    message; a message with no binding is not supported, because the platform requires
    the parameter block."""

    kind: Literal["exception"]
    message_template: str = Field(..., min_length=1)
    title: Optional[str] = None
    stop_single_document: StrictBool = False
    parameter_source: Literal["caught_error", "current_document"] = "caught_error"

    @field_validator("parameter_source", mode="before")
    @classmethod
    def _refuse_unbound_exception(cls, value):
        # #184 amendment 3 §9 (ledger row E1-184-02; capture rule
        # `exception.parameter_source_none_refused_on_create`): `none` emitted an Exception
        # with no parameter block, and the platform refuses that component on create (HTTP
        # 400, measured). Refused BY NAME, so the caller learns why a once-accepted value is gone.
        if value == "none":
            raise _capability_error(
                "parameter_source 'none' is not supported: the platform requires an "
                "Exception parameter block — bind {1} to caught_error or current_document"
            )
        return value

    @model_validator(mode="after")
    def _placeholder_rules(self) -> "ExceptionNodeV1":
        if not self.message_template.strip():
            raise _cardinality_error("message_template must be a non-blank string")
        if "{1}" not in self.message_template:
            raise _cardinality_error(
                "message_template must contain the {1} placeholder that parameter_source binds"
            )
        return self


def template_defeats_caught_error_binding(template: str) -> bool:
    """Would this notify template stop the caught error binding?

    TWO shapes, and the first cut of this rule caught only the second:

    * a body the emission escaper reads as JSON is wrapped in single quotes
      whole — by its own docstring, "so its braces are not read as {N} variable
      placeholders" — which also encloses the ``{1}`` substituted for the
      caught-error token, so the platform renders it as literal text and the
      message carries no error. A JSON ARRAY does this with no brace anywhere:
      ``["<token>"]`` emits ``'["{1}"]'`` (measured), which a brace ban misses;
    * any other brace run reaches the pattern unescaped, where ``{id}`` is not a
      valid argument.

    The JSON test is deliberately spelled here rather than imported from the
    legacy renderer: models may not import the emitter layer, and this is the
    AUTHORING rule — a template that cannot carry the caught error — not a
    restatement of how emission escapes one. It is written to be no narrower
    than the escaper's own test (leading ``{`` or ``[`` after stripping), so a
    template it admits is one the escaper leaves alone.
    """
    if "{" in template or "}" in template:
        return True
    # The JSON test, spelled to match the escaper's own: a leading `{`/`[` is
    # NECESSARY but not sufficient — the body must actually parse as an object or
    # array. A cruder "starts with a bracket" rule refused ordinary text such as
    # `[ERROR] caught <token>`, which the escaper leaves alone and which emits
    # `[ERROR] caught {1}` correctly (measured). Over-refusing is not the safe
    # direction here: it removes a legitimate authoring shape and tells the caller
    # their template is unusable when it is not.
    stripped = template.strip()
    if stripped[:1] not in ("{", "["):
        return False
    try:
        parsed = json.loads(stripped)
    except (ValueError, TypeError):
        return False
    return isinstance(parsed, (dict, list))


class ContinueNodeV1(_ProcessIRBase):
    """The protected path of a NON-FINAL connector-scoped handler.

    A structural terminal that emits NOTHING. It occupies the try body's terminal
    slot to say "this protected region succeeded; the flow goes on to the next
    handler" — and it exists because the platform's own shape graph has no closing
    shape there. In the legacy double-guard capture the first handler's protected
    path runs `connector -> map -> the next catcherrors` with no terminal shape
    between them, so every existing terminal is wrong for the position: `stop`
    and `return_documents` each EMIT a shape, and putting one there would add a
    shape the platform never renders.

    It is not a "no-op" and not an alternative spelling of `stop`. `stop` ends a
    document's path; `continue` asserts the opposite — that the path continues —
    and the two are never interchangeable. Lowering therefore produces no CFG
    node, no semantic, no emitter input and no registry key for it: the
    continuation edge it authorises is drawn from the protected subtree's last
    real node to the next handler.

    Admitted ONLY as a non-final connector-scoped try terminal. A `continue` at
    root, in a catch body, on a process-scoped handler, or on the LAST handler of
    a chain is refused — the last one especially, because a chain that continues
    off its own end has no path to continue onto.
    """

    kind: Literal["continue"]


class NotifyNodeV1(_ProcessIRBase):
    """Log the caught error to the process log, on a recovery path.

    Notify writes one message to the platform's own execution log. It is not a
    delivery channel: there is no recipient, no address, no subject and no
    transport, and none of those are fields this version withholds — the shape
    the platform verifies carries a level, a message, and a binding to the
    caught error, and nothing else.

    ``message_template`` must reference the caught-error property by its token,
    the literal text ``meta.base.catcherrorsmessage``. That is not decoration: the
    emitted message always carries a parameter bound to that property, so a
    template that never mentions it declares a parameter it never uses, and logs a
    failure without the failure. The token may appear more than once; every
    occurrence binds the same caught error. The template may not contain a brace —
    the emitted message is a parameter pattern, and an authored brace stops the
    caught error binding.

    Admitted ONLY on a recovery path — see :data:`TryCatchCatchBodyStepV1`. A
    caught error is the only thing this node has to say, and outside a catch body
    there is none.
    """

    kind: Literal["notify"]
    level: Literal[NOTIFY_LEVELS] = Field(
        ...,
        description="Platform log level for the emitted message",
    )
    message_template: str = Field(
        ...,
        min_length=1,
        description=(
            "Message text; must reference the caught-error property token so the "
            "logged message carries the error"
        ),
    )

    @model_validator(mode="after")
    def _notify_rules(self) -> "NotifyNodeV1":
        # Same two checks the legacy validator makes, in the same order, so a
        # graph legal on one surface is legal on the other. The CODE differs by
        # layer and that is deliberate (#156 S22): the legacy builder keeps
        # PROCESS_NOTIFY_CONFIG_INVALID, its own published contract, and the
        # canonical path serves the canonical schema family — the same choice
        # ExceptionNodeV1 already makes for the identical template rule.
        if not self.message_template.strip():
            raise _schema_invalid_error("message_template must be a non-blank string")
        if CAUGHT_ERROR_PROPERTY_ID not in self.message_template:
            raise _schema_invalid_error(
                "message_template must reference the caught-error property token "
                "{0} so the emitted message carries the caught error".format(
                    CAUGHT_ERROR_PROPERTY_ID
                )
            )
        # An authored brace defeats the binding this validator exists to require,
        # in BOTH directions, and neither is visible in the emitted bytes:
        #
        #   * a JSON-shaped body is quote-wrapped by the emission escaper "so its
        #     braces are not read as {N} placeholders" — which also encloses the
        #     {1} substituted for the token, so the platform renders it as the
        #     literal text "{1}" and the message carries no error at all;
        #   * any other brace run (`order {id} failed`) is passed through
        #     unescaped into a MessageFormat pattern, where `{id}` is not a valid
        #     argument.
        #
        # Both were MEASURED on the shipped escaper. Refusing the brace is the
        # fail-closed reading: a template that cannot carry the caught error is
        # exactly what the token rule above forbids, and admitting one would let a
        # caller satisfy that rule and still log a failure without the failure.
        if template_defeats_caught_error_binding(self.message_template):
            raise _schema_invalid_error(
                "message_template must be plain text — a body the platform reads "
                "as a JSON object or array is quoted whole, which turns the "
                "caught-error parameter into literal text, and a brace elsewhere "
                "malforms the parameter pattern"
            )
        return self


# The ROOT/legacy linear vocabulary. Deliberately UNCHANGED by #141: it is what a
# root ``SequenceNodeV1`` admits between its endpoints, and widening it would
# change legacy sequences. The richer control-body vocabularies below are
# separate unions (#141, M12.6).
#: The linear member models, named ONCE. Every alias below is built from this
#: tuple rather than repeating it (#154).
#:
#: Spelling the members out twice — once for the root vocabulary and once for the
#: control-body one — is the duplicate-authority defect this issue exists to
#: remove, and the first version of the fix reproduced it: the two kind SETS were
#: equal, so every derived row and every pin agreed, and a linear kind added to
#: one list would simply not have reached the other. Composition removes the
#: possibility rather than testing for it.
_LINEAR_MEMBERS = (
    FlowControlNodeV1,
    MessageNodeV1,
    MapRefNodeV1,
    DataProcessNodeV1,
    CachePutNodeV1,
    DocumentCacheRetrieveNodeV1,
    CacheGetNodeV1,
    CacheRemoveNodeV1,
    SetDdpNodeV1,
    SetDppNodeV1,
)

LinearNodeV1 = Annotated[
    Union[_LINEAR_MEMBERS],
    Field(discriminator="kind"),
]


# A MODEL DOCSTRING IS PUBLISHED. Pydantic serializes it into the generated JSON
# Schema as the model's ``description``, so a docstring is part of the exported
# surface, not an internal note. It must therefore never name emitter/wire
# vocabulary (dragpoints, coordinates, shape ids/types) — the same prohibition
# the schema itself is under, pinned by
# ``test_schema_carries_no_layout_cfg_or_open_config_vocabulary``. Cite live
# evidence by capture SECTION, never by wire attribute or shape name. Module-level
# comments like this one are not serialized and are the right home for the detail.
def _kinds_of(union_alias: Any) -> Tuple[str, ...]:
    """The ``kind`` discriminator literals of an ``Annotated[Union[...]]`` alias.

    DERIVED, never hand-listed: ``body_capabilities`` keys its registry off these
    sets, and a hand-maintained copy would drift the moment a node kind is added
    to a union — which is exactly the duplicate-authority failure ADR-001 §6
    exists to remove. A coverage test pins union membership against the registry
    in both directions.
    """
    members = get_args(get_args(union_alias)[0])
    return tuple(get_args(member.model_fields["kind"].annotation)[0] for member in members)


#: The exact kind set of :data:`LinearNodeV1`, shared by every control body.
LINEAR_BODY_KINDS: Tuple[str, ...] = _kinds_of(LinearNodeV1)

# #141 M12.6, amended by #175 and #154. The ONE step vocabulary shared by every
# control body: the linear set plus ``connector_call`` (capability
# ``connector_call_in_control_body``).
#
# #154 collapsed FOUR hand-written copies of this union — Branch leg, Decision
# TRUE arm, Decision FALSE arm, Try/Catch body — onto this single alias. Three of
# them were byte-identical; the fourth (Try/Catch) had DRIFTED, silently lacking
# ``flow_control`` and ``data_process`` even though the legacy builder wraps both
# inside a process-scoped try body. That drift is the defect class the collapse
# removes: a hand-copy of a fact whose authority is ``LinearNodeV1`` +
# ``ConnectorCallNodeV1``. Adding a linear kind now propagates to every control
# body at once instead of to three of four.
#
# ``process_call`` is deliberately ABSENT from the step set. #141 admitted it as
# a STEP and required the body to end in a ``stop``, but that generalised past
# the evidence: the captures attest a control edge landing ON a Process Call, not
# a Process Call wired onward to a Stop. The platform keys a call's outbound
# connection on the CALLED process's return-document shapes, so a call whose
# child returns nothing is itself the end of the path — it belongs in the
# TERMINAL slot, which is where #175 moved it.
#
# Nested control is a TERMINAL, never a step: a step is by definition followed by
# something on the same path, and a control node terminalizes its path. A
# ``process_call`` is terminal for the same structural reason.
#: COMPOSED from the linear members plus ``connector_call`` — never respelled.
#: A linear kind added to ``_LINEAR_MEMBERS`` reaches every control body by
#: construction.
ControlBodyStepV1 = Annotated[
    Union[_LINEAR_MEMBERS + (ConnectorCallNodeV1,)],
    Field(discriminator="kind"),
]

#: The exact kind set of :data:`ControlBodyStepV1`, shared by every control body.
CONTROL_BODY_KINDS: Tuple[str, ...] = _kinds_of(ControlBodyStepV1)

# Every control-body step slot IS the shared vocabulary. These names are kept as
# aliases because the placement matrix, the served projection and the diagnostic
# pointers all speak in slot terms; the aliases carry the slot's identity while
# the union above carries its content.
BranchLegStepV1 = ControlBodyStepV1
DecisionTrueArmStepV1 = ControlBodyStepV1
DecisionFalseArmStepV1 = ControlBodyStepV1

def terminal_cache_action_verdict(
    steps: List[Any], *, followed: bool
) -> Optional[Tuple[Tuple[Any, ...], str]]:
    """The ONE continuation verdict for a step that emits zero documents (#184 amendment 3 §2).

    Add to Cache and an all-document Remove from Cache hand on no documents, so
    the platform skips whatever is wired after them and the run still reads
    COMPLETE (ledger rows E0-184-01, E0-184-03, E1-184-01). Such a step may have NO
    authored successor on its path — not a cache read, not a stop or an exception,
    not a connector, a property step, a control or a process call. Its only legal
    placement is a terminal slot whose union admits it.

    It replaces three rules whose premises authorized the dead edge: a cache read
    required straight after a write, a stop or exception tolerated after a
    trailing write, and a remove that passed documents on. Which kinds qualify is
    read from the document-emission authority, never listed here.

    ``followed`` says whether the LAST element of ``steps`` has an authored
    successor on the same path. That is true for a body with its own terminal
    slot, and false for a root sequence, whose last element IS its terminal. The
    pointer is the consuming node's own ``cache_ref``, and one function renders it
    for parsed JSON and for a re-parsed exported or mutated model alike.
    """
    followed_count = len(steps) if followed else len(steps) - 1
    for index in range(followed_count):
        kind = getattr(steps[index], "kind", None)
        if kind in ZERO_EMISSION_KINDS:
            return (("steps", index, "cache_ref"), _zero_emission_message(kind))
    return None


def _zero_emission_message(kind: str) -> str:
    slots = [
        label
        for label, model in _terminal_slot_models()
        if kind in _terminal_kinds_of(model)
    ]
    return (
        "{0} hands on no documents, so nothing authored after it on the same path "
        "ever runs — author the {1} as the terminal of {2}, and put the work that "
        "follows in a later branch leg".format(
            STEP_DISPLAY_NAMES[kind], kind, " or ".join(slots)
        )
    )


def _terminal_slot_models():
    """The body slots with a ``terminal``, named as their placement contexts are.

    Resolved at call time: the models are defined below this verdict.
    """
    return (
        ("a branch leg", BranchLegV1),
        ("a decision true-arm", DecisionTrueArmV1),
        ("a decision false-arm", DecisionFalseArmV1),
        ("a try body", TryCatchTryBodyV1),
        ("a catch body", TryCatchCatchBodyV1),
    )


def _terminal_kinds_of(model: Any) -> FrozenSet[str]:
    """The ``kind`` literals a model's ``terminal`` union admits, read from the union."""
    members = get_args(model.model_fields["terminal"].annotation)
    return frozenset(get_args(member.model_fields["kind"].annotation)[0] for member in members)


def _check_terminal_cache_actions(steps: List[Any], *, followed: bool) -> None:
    verdict = terminal_cache_action_verdict(steps, followed=followed)
    if verdict is not None:
        at, message = verdict
        raise _cardinality_error(message, at=at)


def _check_process_call_terminal_form(
    steps: List[Any], terminal: Any, *, context: str, recovery: bool = False
) -> None:
    """ProcessCall TERMINAL FORM (#141 PATH MODE, amended by #175).

    A process call ends its path. The platform projects a call's outbound
    connection from the CALLED process's return-document shapes, so a call whose
    child returns nothing has no outgoing edge at all — and ProcessIR v1 has no
    field, and no cross-component check, that could establish the child returns
    anything. V1 therefore admits the terminal form ONLY:

    * the call sits in the terminal slot; a step prefix before it is admitted
      only on the #184 evidence key (``process_call_placement_verdict`` for the
      context and predecessor, lineage for the child's entry form and wait);
    * nothing follows it — not a stop, not a nested control node.

    ``process_call_connector_mixing`` stays gated PER ROOT-TO-LEAF PATH. Moving
    the call to the terminal slot makes ``steps=[connector_call], terminal=
    process_call`` representable for the first time, so the mixing rule is
    enforced here against the terminal as well as against the steps — otherwise
    widening the slot would silently open the very hole #141 gated.

    This check is BODY-LOCAL and therefore not sufficient on its own: a body
    cannot see its ancestors. ``_walk_controls`` on the whole document enforces
    the other half — that no connector sits upstream on the same root-to-leaf
    path — and ``body_capabilities`` re-derives both from the compiler side, so a
    mutated model that never re-ran this validator is still refused.
    """
    verdict = process_call_placement_verdict(
        steps, terminal, context=context, recovery=recovery
    )
    if verdict is None:
        return
    reason, at, message = verdict
    if reason == PLACEMENT_CONNECTOR_MIXING:
        raise _body_kind_error(message, at=at)
    if reason == PLACEMENT_RECOVERY_FLAGS:
        raise _recovery_process_call_error(message, at=at)
    if reason == PLACEMENT_PREFIX:
        raise _process_call_placement_error(message, at=at)
    raise _return_path_binding_error(message, at=at)


# The three ways a body can place a ``process_call`` wrongly. Names, not bare
# strings, because both renderers branch on them.
#: The ONE wording for "a process_call sits in a step slot". Both entry points
#: serve it: `_translate_pydantic_error` for the union rejection a caller hits by
#: authoring, and `process_call_placement_verdict` for the mutable-model path.
PROCESS_CALL_STEP_FORM_MESSAGE = (
    "a process_call is the terminal of its path — author it in "
    "this body's terminal slot, with nothing after it"
)

PLACEMENT_CONNECTOR_MIXING = "connector_mixing"
PLACEMENT_STEP_FORM = "step_form"
PLACEMENT_PREFIX = "prefix"
#: #156 T5: a recovery-leg call whose synchronous/abort flags are not both true.
#: A placement reason rather than a separate check, so it travels through the ONE
#: verdict both entry points render — a second checker beside the verdict is the
#: shape #175 spent four rounds removing.
PLACEMENT_RECOVERY_FLAGS = "recovery_flags"

#: The human label each body context contributes to a placement message, keyed by
#: the compiler's body-context name. ONE table: the message text is authored here,
#: and the compiler renders it, so the two entry points cannot drift to
#: "decision true-arm" and "decision true arm" for the same body.
#: ``test_every_body_context_has_a_placement_label`` derives its coverage from the
#: compiler's published context set rather than restating it.
PROCESS_CALL_PLACEMENT_CONTEXT_LABELS: Mapping[str, str] = MappingProxyType({
    "branch_leg": "branch leg",
    "decision_true_arm": "decision true-arm",
    "decision_false_arm": "decision false-arm",
    "try_body": "try body",
    "catch_body": "catch body",
})

#: The body context each placement label names — derived from the one table above,
#: so a verdict that receives the rendered label can recover the context key.
_PROCESS_CALL_CONTEXT_BY_LABEL: Mapping[str, str] = MappingProxyType(
    {label: key for key, label in PROCESS_CALL_PLACEMENT_CONTEXT_LABELS.items()}
)

#: #184 D10. The body contexts in which a step prefix before a terminal process
#: call can be admitted at all: the two slots whose terminal union admits the call
#: and in which the prefix was captured live. The catch body keeps its own
#: notify-only recovery rule; the Decision false arm and the try body admit no call.
PROCESS_CALL_PREFIX_CONTEXTS: FrozenSet[str] = frozenset({"branch_leg", "decision_true_arm"})

#: #184 D10, amendment 3 §8. The ADMITTED prefix compositions, as the whole
#: evidence key `(context, direct predecessor kind, child entry form, wait)`.
#: Evidence, not a guess: every row is a run in
#: `tests/fixtures/boomi/process_ir/issue184/captures/cap184-prefix-predecessors/` whose
#: child request carried the parent's token, bound to that capture in both
#: directions by `tests/test_issue_184_native_sequences.py`. The capture's child is a
#: Data Passthrough child called with wait=true, so only that form and that wait are
#: admitted: a No Data child after a prefix stays unmeasured, and a passthrough call
#: with wait=false is refused under its own entry-context code. The capture's cache
#: retrieve row covers both authored cache-read kinds, which lower to the same
#: platform step. Measured and refused: `cache_remove`, whose successor the platform
#: skips (ledger E0-184-01).
PROCESS_CALL_ATTESTED_PREDECESSORS: FrozenSet[Tuple[str, str, str, bool]] = frozenset({
    ("branch_leg", "map_ref", "passthrough", True),
    ("branch_leg", "set_ddp", "passthrough", True),
    ("branch_leg", "set_dpp", "passthrough", True),
    ("branch_leg", "cache_get", "passthrough", True),
    ("branch_leg", "document_cache_retrieve", "passthrough", True),
    ("branch_leg", "flow_control", "passthrough", True),
    ("branch_leg", "message", "passthrough", True),
    ("branch_leg", "data_process", "passthrough", True),
    ("decision_true_arm", "map_ref", "passthrough", True),
    ("decision_true_arm", "set_ddp", "passthrough", True),
    ("decision_true_arm", "set_dpp", "passthrough", True),
    ("decision_true_arm", "cache_get", "passthrough", True),
    ("decision_true_arm", "document_cache_retrieve", "passthrough", True),
    ("decision_true_arm", "flow_control", "passthrough", True),
    ("decision_true_arm", "message", "passthrough", True),
    ("decision_true_arm", "data_process", "passthrough", True),
})

#: What the PARSER can check: the context and the direct predecessor. The child's
#: entry form needs the child, so lineage checks the whole key against the child's
#: derived entry contract through :func:`process_call_prefix_admitted`.
_ATTESTED_PREFIX_PAIRS: FrozenSet[Tuple[str, str]] = frozenset(
    (context, kind) for context, kind, _form, _wait in PROCESS_CALL_ATTESTED_PREDECESSORS
)


def process_call_prefix_admitted(context, predecessor, entry_form, wait) -> bool:
    """Whether the WHOLE prefix evidence key is attested (#184 amendment 3 §8).

    One lookup for both halves: the parser asks the ``(context, predecessor)``
    projection above, and lineage asks this once the call's child entry form is
    known. A child with no derivable contract (``entry_form=None``) is never admitted.
    """
    return (context, predecessor, entry_form, wait) in PROCESS_CALL_ATTESTED_PREDECESSORS


PLACEMENT_ROOT_CONNECTOR_MIXING = "root_connector_mixing"
PLACEMENT_ROOT_SINGLETON = "root_singleton"
#: #184: a step authored BEFORE a root call. Split from the singleton reason, which
#: keeps the steps authored after the call: a prefix is a placement question with
#: its own code, a successor asks the call to continue.
PLACEMENT_ROOT_PREFIX = "root_prefix"


def process_call_root_verdict(kinds):
    """THE authority on how a ROOT sequence's ``process_call`` placement is
    diagnosed. Same contract as :func:`process_call_placement_verdict`, for the
    slot that function deliberately does not cover.

    It exists for the same reason and was found the same way. The body rule got
    one authority in round 3; the ROOT rule was left as two hand-written copies,
    and live QA's own sibling sweep measured them disagreeing on all five illegal
    root shapes — on the POINTER for `[pc, stop]`, `[set, pc]` and `[pc, set]`
    (one path names the call, the other names the node beside it), and on the
    CODE itself when a connector is present, where one path serves a capability
    refusal at `/body` and the other a return-path refusal at a step index. A
    machine consumer branching on the code took a different branch depending on
    which entry point it called.

    Returns ``(reason, at, message)`` or ``None`` when the root is legal.

    #184: a leading ``passthrough`` entry is NOT a step on the call's path. The
    compiler fuses it with the process start, so ``[passthrough, process_call]``
    is the exact singleton, and every index this verdict names is the AUTHORED
    one — a prefix step after the entry is reported at its own position, never
    shifted onto the entry. Every other root is judged exactly as before.
    """
    entry_offset = 1 if kinds[:1] == ["passthrough"] else 0
    kinds = kinds[entry_offset:]
    if kinds == ["process_call"] or "process_call" not in kinds:
        return None
    # PRECEDENCE, not just a shared implementation. A control node followed by
    # any step is owned by the control-continuation rule, which applies to every
    # kind alike — `[branch, set_dpp]` and `[branch, process_call]` are one
    # defect, and answering the second here made this verdict speak for a
    # document it does not own (round 6: parser served the continuation code at
    # `/body`, this served the return-path code at a step index). Yielding makes
    # a root call behave exactly like any other kind after a control node.
    _CONTROL = ("branch", "decision", "try_catch")
    if any(k in _CONTROL for k in kinds[:-1]):
        return None
    # Connector mixing keeps its own code AND its precedence: it stays gated on
    # its own terms even once return-path binding lands, so a caller must not be
    # told to drop the trailing stop when the real obstacle is the connector.
    if any(kind in _CONNECTOR_KINDS for kind in kinds):
        return (
            PLACEMENT_ROOT_CONNECTOR_MIXING,
            (),
            "a process_call may not share a root-to-leaf path with a "
            "connector step (process_call_connector_mixing is gated)",
        )
    # The only legal process-call root is the exact singleton, so the offending
    # node is the first step that is not THE call. Written against the first
    # call's INDEX rather than as "the first non-call": an all-call chain has no
    # non-call element, and that spelling raised StopIteration straight out of
    # the validator. This form is total — the singleton returned above, so at
    # least two steps remain and an index other than the first call exists.
    first_call = kinds.index("process_call")
    offending = next(i for i in range(len(kinds)) if i != first_call)
    if offending < first_call:
        # #184: a step BEFORE the root call. A prefix is a placement question —
        # admitted only inside a branch leg or a decision true-arm — not a request
        # to continue past the call.
        return (
            PLACEMENT_ROOT_PREFIX,
            ("steps", offending + entry_offset),
            "a root process_call admits no preceding step — a step prefix before a "
            "call is admitted only in a branch leg or a decision true-arm "
            "(step {0})".format(offending + entry_offset),
        )
    offending += entry_offset
    return (
        PLACEMENT_ROOT_SINGLETON,
        ("steps", offending),
        "a process_call is the terminal of its path — a root sequence "
        "containing one admits no other step, including a trailing stop or "
        "return_documents (step {0})".format(offending),
    )


#: #184. The root node kinds that declare how a process is STARTED — the
#: explicit entries. A root holds at most one, as its first step. Closed and
#: deliberately small: each member is fused with the process start by the
#: compiler's entry policy, which pins the same set from its side.
EXPLICIT_ENTRY_KINDS = frozenset({"listener", "passthrough"})

#: #184. THE reason an explicit entry is misplaced, for every entry kind. #158
#: named it for the listener; the name below is kept as an alias so the listener
#: renderers keep reading the one reason rather than a copy of it.
ENTRY_PLACEMENT_POSITION = "entry_position"

#: #158. The two ways a listener entry can be misplaced, as verdict reasons.
LISTENER_PLACEMENT_POSITION = ENTRY_PLACEMENT_POSITION
LISTENER_PLACEMENT_COMPOSITION = "listener_composition"


def explicit_entry_root_verdict(kinds):
    """THE authority on where an EXPLICIT ENTRY may sit (#158, shared by #184).

    A root may hold one explicit entry — a ``listener`` or a ``passthrough`` —
    and only as its first step. Every misplacement is one reason,
    :data:`ENTRY_PLACEMENT_POSITION`, located at the offending entry step:

    * an entry after any other step;
    * a second entry of the same kind;
    * a listener and a passthrough in one root — whichever comes second is the
      misplaced one, because a process is started exactly one way.

    Same contract as :func:`listener_root_verdict`: ``(reason, at, message)`` or
    ``None``. The listener verdict and the passthrough grammar in the model, and
    ``body_capabilities`` in the compiler, all RENDER this rather than deciding,
    so both public entry points serve one identity for one misplaced entry.
    """
    for index, kind in enumerate(kinds):
        if index == 0 or kind not in EXPLICIT_ENTRY_KINDS:
            continue
        first = kinds[0]
        if first in EXPLICIT_ENTRY_KINDS and first != kind:
            message = (
                "a process has one explicit entry — a listener or a passthrough, "
                "never both (step {0} is a {1} after a {2} entry)".format(
                    index, kind, first
                )
            )
        elif kind == "listener":
            message = (
                "a listener is the entry of its flow — it may appear only as the "
                "first root step, exactly once (step {0})".format(index)
            )
        else:
            message = (
                "a passthrough is the entry of its process — it may appear only as "
                "the first root step, exactly once (step {0})".format(index)
            )
        return (ENTRY_PLACEMENT_POSITION, ("steps", index), message)
    return None

#: Root kinds a listener flow may never contain. The listener is the flow's
#: entry, so a second entry (``source``) is meaningless, and the rest are the
#: constructs the legacy listener builder refused to compose with an inbound
#: entry: reliability wrapping (``try_catch``), fan-out (``branch``/``decision``),
#: ``flow_control`` and ``return_documents``. ``process_call`` and ``exception``
#: were never an audited listener form, so they stay refused rather than
#: admitted on no evidence. ``notify`` and ``continue`` are refused for every
#: root by the shared never-admitted table before this is consulted.
LISTENER_EXCLUDED_ROOT_KINDS = frozenset(
    {
        "source",
        "process_call",
        "try_catch",
        "branch",
        "decision",
        "flow_control",
        "return_documents",
        "exception",
    }
)


def listener_root_verdict(kinds):
    """THE authority on where a ``listener`` may sit and what it composes with.

    Same contract as :func:`process_call_root_verdict`: ``(reason, at, message)``
    for the first rule broken, or ``None`` when the placement is legal (including
    every root with no listener at all). The model validators and the compiler's
    body-capability pass both RENDER this rather than deciding, so the two entry
    points cannot serve different identities for one mistake.

    Position is checked BEFORE composition: a listener after a prefix is a
    misplaced entry whatever follows it, and reporting a composition refusal for
    it would send the caller to remove the wrong step.
    """
    if "listener" not in kinds:
        return None
    # #184: position is the SHARED explicit-entry rule, so a listener beside a
    # passthrough is refused here with the same identity the passthrough grammar
    # serves for the reverse order.
    position = explicit_entry_root_verdict(kinds)
    if position is not None:
        return position
    for index, kind in enumerate(kinds):
        if kind in LISTENER_EXCLUDED_ROOT_KINDS:
            return (
                LISTENER_PLACEMENT_COMPOSITION,
                ("steps", index),
                "a listener flow may not contain {0} (step {1}) — it admits linear "
                "steps followed by a target and stop, or connector_call steps "
                "ending on a call before a stop".format(kind, index),
            )
    return None


def process_call_placement_verdict(
    steps: List[Any], terminal: Any, *, context: str, recovery: bool = False
) -> Optional[Tuple[str, Tuple[Any, ...], str]]:
    """THE authority on how a body's ``process_call`` placement is diagnosed.

    Returns ``(reason, at, message)`` for the first rule this body breaks, or
    ``None`` when the placement is legal. ``at`` is the offending node's position
    relative to the body.

    **Why this exists.** Two public entry points enforce this rule — the model
    validators reached by authoring, and ``body_capabilities`` reached by handing
    a mutated ``ProcessIRV1`` straight to ``compile_process_ir_v1`` — and until
    #175 round 3 each carried its OWN copy of the decision. A sibling sweep found
    the two copies disagreeing on four documents: the prefix pointer
    (``/terminal`` vs ``/steps/0``), the connector-with-call-terminal pointer,
    and two orderings where one path reported mixing and the other reported the
    return-path rule for the same body. Neither copy was wrong in isolation;
    having two was the defect. Both now RENDER this verdict instead of deciding,
    so a divergence is unwritable rather than merely absent.

    **The order is DERIVED, not chosen.** A ``process_call`` is not a member of
    any step-slot union — #175 moved it to the terminal slot — so for a body with
    a call in ``steps`` the parser never reaches a mixing question at all: the
    union rejects the call first, and ``_translate_pydantic_error`` serves the
    return-path code at that step. Step form therefore comes FIRST here, because
    that is what the type system already decides; ordering mixing ahead of it
    would make the compiler contradict the union rather than render it. (Measured:
    ordering mixing first left ``[call, connector]`` and ``[connector, call]``
    disagreeing between the two paths in exactly the way this function exists to
    prevent.)

    Mixing then precedes the PREFIX reason, for a body whose call is the terminal.
    Both reject it, but they have different lifetimes: the prefix reason is a #175
    consequence that #176 lifts once a call can be bound to its child's
    return-document shapes, while ``process_call_connector_mixing`` stays gated
    beyond it. Reporting the prefix on a body that also mixes would tell the caller
    to drop the prefix when the pairing is gated regardless — advice that expires,
    and expires wrong.

    This check is BODY-LOCAL and not sufficient alone: a body cannot see its
    ancestors. ``_walk_controls`` and ``body_capabilities`` enforce the
    cross-nesting half — that no connector sits upstream on the same root-to-leaf
    path — which has no same-body verdict to render.
    """
    call_index = next(
        (i for i, s in enumerate(steps) if getattr(s, "kind", None) == "process_call"),
        None,
    )
    terminal_is_call = getattr(terminal, "kind", None) == "process_call"
    if call_index is None and not terminal_is_call:
        return None
    if call_index is not None:
        # The SHARED constant, not a context-specific rendering. For this reason
        # the parser never reaches this function at all — `process_call` is in no
        # step-slot union, so pydantic rejects the node and
        # `_translate_pydantic_error` serves the message. If the verdict phrased
        # it differently the two entry points would agree on code and pointer and
        # still hand the caller different words, which is what round 5 measured.
        # The step INDEX is deliberately absent: the pointer already carries it,
        # and duplicating a fact into the message is the same mechanism that
        # produced the shared-target defect earlier in this slice.
        return (PLACEMENT_STEP_FORM, ("steps", call_index), PROCESS_CALL_STEP_FORM_MESSAGE)
    connector_index = next(
        (i for i, s in enumerate(steps) if getattr(s, "kind", None) in _CONNECTOR_KINDS),
        None,
    )
    if connector_index is not None:
        return (
            PLACEMENT_CONNECTOR_MIXING,
            ("steps", connector_index),
            "a process_call may not share a root-to-leaf path with a connector "
            "step — a connector runs upstream in this {0} (step {1}; "
            "process_call_connector_mixing is gated)".format(context, connector_index),
        )
    if steps and not recovery:
        # #184 D10. A prefix is admitted in an attested context after an attested
        # direct predecessor — the step that hands the call its documents is the
        # one the platform wiring depends on. The kinds interpolated below are the
        # closed node discriminators, never authored values.
        key = _PROCESS_CALL_CONTEXT_BY_LABEL.get(context)
        predecessor = getattr(steps[-1], "kind", None)
        if key in PROCESS_CALL_PREFIX_CONTEXTS and (key, predecessor) in _ATTESTED_PREFIX_PAIRS:
            return None
        if key not in PROCESS_CALL_PREFIX_CONTEXTS:
            message = (
                "a process_call {0} terminal admits no preceding steps — a step "
                "prefix before a call is admitted only in a branch leg or a "
                "decision true-arm".format(context)
            )
        else:
            message = (
                "a process_call {0} terminal admits a step prefix only after an "
                "attested direct predecessor — {1} immediately before the call is "
                "not attested".format(context, predecessor)
            )
        return (PLACEMENT_PREFIX, ("terminal",), message)
    if recovery:
        # #156 T5. The recovery leg is the ONE place a prefix is attested, and
        # only the notify prefix: the live capture (issue-156 B2) runs
        # `catcherrors -> notify -> processcall` with the call terminal and no
        # trailing Stop. Every other kind stays refused under the SAME reason and
        # pointer as before, so widening the slot did not widen the rule — it
        # named one exception the evidence covers.
        offending = next(
            (i for i, step in enumerate(steps)
             if getattr(step, "kind", None) != "notify"),
            None,
        )
        if offending is not None:
            # #184 A6: the residual refusal points at the terminal, like every
            # other prefix refusal; the message keeps the offending step index.
            return (
                PLACEMENT_PREFIX,
                ("terminal",),
                "a process_call {0} terminal admits only notify steps before it — "
                "a recovery hand-off may log the caught error first, and nothing "
                "else is attested ahead of the call (step {1})".format(
                    context, offending
                ),
            )
        # BY VALUE, never by `model_fields_set`: a defaulted `abort_on_error`
        # survives a dump/reparse identically to an authored one, so a presence
        # rule would reject the document's own round trip. `wait` may rest on its
        # True default; `abort_on_error` defaults to False — the standalone
        # wrapper's default — and on this leg that default is REFUSED rather than
        # silently rewritten, which is the whole point of the rule.
        if getattr(terminal, "wait", None) is not True:
            return (
                PLACEMENT_RECOVERY_FLAGS,
                ("terminal", "wait"),
                "a recovery process_call must run synchronously — author "
                "wait=true so the parent observes the hand-off",
            )
        if getattr(terminal, "abort_on_error", None) is not True:
            return (
                PLACEMENT_RECOVERY_FLAGS,
                ("terminal", "abort_on_error"),
                "a recovery process_call must author abort_on_error=true — the "
                "model default is false, and a recovery hand-off that fails "
                "silently is not a recovery",
            )
    return None


def _check_stop_terminal_has_work(steps: List[Any], terminal: Any, *, context: str) -> None:
    """A leg/arm that ONLY stops does nothing at all.

    Fail-closed: a control connector wired straight to a Stop with no intervening
    work is not live-attested for a Branch leg or a Decision TRUE arm (the capture
    records the empty-leg question as UNPROVEN), so V1 requires at least one step.
    The Decision FALSE arm is the documented exception — capture §2.1 shows
    ``shape16 ->false-> shape38 stop`` with zero intervening steps — and is checked
    by its own arm rules, not here.
    """
    if getattr(terminal, "kind", None) == "stop" and not steps:
        raise _cardinality_error(
            "a {0} whose terminal is a stop must contain at least one step".format(context)
        )


class BranchLegV1(_ProcessIRBase):
    """One Branch leg (#141: rich bodies).

    Steps are the linear vocabulary plus ``connector_call``; the terminal is a
    routed target endpoint, a target-less staging ``cache_put`` (the staging
    pattern), a whole-cache ``cache_remove``, a plain ``stop``, a ``process_call``,
    or a nested ``decision``. Neither cache action hands on documents, so each is
    legal only as the terminal; a later leg does the work that follows.

    A ``process_call`` is a TERMINAL, never a step: a call ends the path it is on,
    because whether execution continues past it is determined by the called
    process's return-document shapes rather than by this document. Authoring
    anything after a call is rejected. Steps before it are admitted only when the
    step immediately before the call is one live captures attest here and the called
    process is a Data Passthrough process in the same request, called with
    ``wait=true``; the ``process_ir_authoring`` entry for ``process_call`` states it.

    A nested ``branch`` is deliberately ABSENT — a Branch is not a legal Branch-leg
    terminal. Only placements with attested evidence are admitted, and this one
    has none; the rule is fail-closed, so absence means rejected.

    The exact admitted set for each slot is published as the
    ``process_ir_authoring`` entries ``placement.branch_path.step`` and
    ``placement.branch_path.terminal``.
    """
    # Evidence: .codex/plans/issue-141-live-captures.md §2.1 attests
    # Branch-leg -> Decision and records no Branch-leg -> Branch anywhere.
    # Kept in a comment: a caller cannot fetch that path.

    steps: List[BranchLegStepV1] = Field(default_factory=list)
    terminal: Annotated[
        Union[
            TargetEndpointV1,
            CachePutNodeV1,
            CacheRemoveNodeV1,
            StopNodeV1,
            ProcessCallNodeV1,
            "DecisionNodeV1",
        ],
        Field(discriminator="kind"),
    ]

    @model_validator(mode="after")
    def _leg_rules(self) -> "BranchLegV1":
        # Before prefix admission: a call after a cache action never runs, so the
        # cache action is the mistake to report, not the call's predecessor.
        _check_terminal_cache_actions(self.steps, followed=True)
        _check_process_call_terminal_form(
            self.steps, self.terminal,
            context=PROCESS_CALL_PLACEMENT_CONTEXT_LABELS["branch_leg"],
        )
        _check_stop_terminal_has_work(self.steps, self.terminal, context="branch leg")
        return self


class BranchNodeV1(_ProcessIRBase):
    """Runs 2–25 legs in the authored order, SEQUENTIALLY.

    Execution is ordered and sequential, one leg fully before the next — never
    parallel. That ordering is load-bearing, not incidental: state written in an
    earlier leg is visible to a later one at execution scope, so authoring a leg
    that reads what a later leg writes is an error the ordering makes real.

    Each leg receives an INDEPENDENT COPY of the document stream, so legs do not
    see each other's document-scoped state and a leg cannot consume the
    documents another leg needs.

    A Branch TERMINALIZES its path: ProcessIR v1 emits no continuation after a
    Branch, and no join or merge of the legs. Work that must happen "after the
    branch" is authored inside every leg instead.

    Nesting is bounded at two control levels — a compiler bound of this contract,
    NOT a Boomi platform limit — and a nested Branch is not a legal leg terminal
    (see ``BranchLegV1``). Deeper routing belongs in a subprocess.

    Published states for the related capabilities live in
    ``process_ir_authoring``: ``capability.continuation_after_branch_or_decision``,
    ``capability.joins``, ``capability.parallel_branch_execution``.
    """

    kind: Literal["branch"]
    legs: List[BranchLegV1] = Field(..., min_length=2, max_length=25)
    label: Optional[str] = None


class DecisionTrueArmV1(_ProcessIRBase):
    """TRUE (success) arm (#141: rich bodies).

    Steps are the linear vocabulary plus ``connector_call``; the terminal is a
    routed target, a plain ``stop``, an ``exception``, a ``process_call``, or a
    nested ``branch``/``decision``.

    A ``process_call`` is a TERMINAL, never a step: a call ends the path it is on,
    because whether execution continues past it is determined by the called
    process's return-document shapes rather than by this document. Authoring
    anything after a call is rejected. Steps before it are admitted only when the
    step immediately before the call is one live captures attest here and the called
    process is a Data Passthrough process in the same request, called with
    ``wait=true``; the ``process_ir_authoring`` entry for ``process_call`` states it.

    This arm admits ``process_call`` and a routed target; the FALSE arm admits
    neither. The asymmetry is deliberate — each placement is admitted only where
    evidence attests it — so a body that is legal here may be rejected there.

    The admitted sets are published as the ``process_ir_authoring`` entries
    ``placement.decision_true_arm.step`` and ``placement.decision_true_arm.terminal``.
    """
    # Evidence: .codex/plans/issue-141-live-captures.md §2.1 (Decision-in-Decision,
    # and ProcessCall on TRUE outcomes only). Comment, not served text.

    steps: List[DecisionTrueArmStepV1] = Field(default_factory=list)
    terminal: Annotated[
        Union[
            TargetEndpointV1,
            StopNodeV1,
            ExceptionNodeV1,
            ProcessCallNodeV1,
            BranchNodeV1,
            "DecisionNodeV1",
        ],
        Field(discriminator="kind"),
    ]

    @model_validator(mode="after")
    def _arm_rules(self) -> "DecisionTrueArmV1":
        _check_terminal_cache_actions(self.steps, followed=True)
        _check_process_call_terminal_form(
            self.steps, self.terminal,
            context=PROCESS_CALL_PLACEMENT_CONTEXT_LABELS["decision_true_arm"],
        )
        _check_stop_terminal_has_work(
            self.steps, self.terminal,
            context=PROCESS_CALL_PLACEMENT_CONTEXT_LABELS["decision_true_arm"],
        )
        return self


class DecisionFalseArmV1(_ProcessIRBase):
    """FALSE (reject) arm (#141: rich bodies).

    Steps are the linear vocabulary plus ``connector_call`` — no ``process_call``,
    and no routed target, both of which the TRUE arm admits. The terminal is a
    ``stop``, an ``exception``, or a nested ``branch``/``decision``.

    Unlike a Branch leg and the TRUE arm, this arm may be EMPTY: a Decision may
    route its false outcome straight to a ``stop`` with zero intervening steps.
    The legacy ``flow_sequence`` surface keeps rejecting that shape; only the
    direct IR accepts it.

    The admitted sets are published as the ``process_ir_authoring`` entries
    ``placement.decision_false_arm.step`` and ``placement.decision_false_arm.terminal``.
    """
    # Evidence: .codex/plans/issue-141-live-captures.md §2.1 shows a real
    # Decision routing false -> stop with no steps, which is why #141 dropped the
    # legacy "reject path is never a bare Stop" builder rule. Comment, not served.

    steps: List[DecisionFalseArmStepV1] = Field(default_factory=list)
    terminal: Annotated[
        Union[StopNodeV1, ExceptionNodeV1, BranchNodeV1, "DecisionNodeV1"],
        Field(discriminator="kind"),
    ]

    @model_validator(mode="after")
    def _arm_rules(self) -> "DecisionFalseArmV1":
        _check_terminal_cache_actions(self.steps, followed=True)
        return self


class DecisionNodeV1(_ProcessIRBase):
    """A two-way conditional: compares ``left`` to ``right`` and takes one arm.

    Exactly one of ``true_arm``/``false_arm`` runs — the arms are mutually
    exclusive, never both, and both are REQUIRED. Seven comparisons are
    authorable: ``equals``, ``greaterthaneq``, ``lessthaneq``, ``greaterthan``,
    ``lessthan``, ``regex``, ``wildcard``.

    The two arms admit DIFFERENT bodies (see ``DecisionTrueArmV1`` and
    ``DecisionFalseArmV1``) — a body that is legal on one is not automatically
    legal on the other.

    Like a Branch, a Decision TERMINALIZES its path: ProcessIR v1 emits no
    continuation after it and no join of the arms, so work that must follow the
    decision is authored inside both arms. Where the arms would conceptually
    converge, only state written on BOTH is treated as established.

    Nesting is bounded at two control levels — a compiler bound of this contract,
    not a Boomi platform limit.
    """

    kind: Literal["decision"]
    comparison: Literal[
        "equals",
        "greaterthaneq",
        "lessthaneq",
        "greaterthan",
        "lessthan",
        "regex",
        "wildcard",
    ]
    left: DecisionOperandV1
    right: DecisionOperandV1
    true_arm: DecisionTrueArmV1
    false_arm: DecisionFalseArmV1
    label: Optional[str] = None


# Resolve the #141 recursion. ``BranchLegV1`` and both Decision arms name
# ``DecisionNodeV1`` as a forward reference because a nested Decision may appear
# in a Branch leg and in either arm, while ``DecisionNodeV1`` is itself built out
# of those arms — a genuine cycle that cannot be broken by reordering. Every
# model in the cycle is rebuilt here, once, at import time; a failure to resolve
# raises now rather than at first validation.
for _model in (
    BranchLegV1,
    BranchNodeV1,
    DecisionTrueArmV1,
    DecisionFalseArmV1,
    DecisionNodeV1,
):
    _model.model_rebuild()
del _model


# ---------------------------------------------------------------------------
# #142 M12.7 — scoped error handling
# ---------------------------------------------------------------------------

# The Try/Catch step vocabulary. Both bodies share ONE step union: a caught
# document is an ordinary document, so anything legal on the protected path is
# legal on the recovery path.
#
# #154 made that union THE shared control-body vocabulary rather than a fourth
# hand-written copy of it. Until then this list omitted ``flow_control`` and
# ``data_process`` "for want of evidence" — but the evidence exists and always
# did: ``process_flow_builder`` hands its COMPLETE linear flow list to
# ``_emit_try_catch_shapes``, and that list carries a ``flowcontrol`` entry
# whenever ``flow_control`` is enabled and a ``dataprocess`` entry whenever the
# transform mode selects one. The legacy builder has therefore been wrapping both
# kinds inside a process-scoped try body all along; the omission was drift in a
# hand-copy, not a fail-closed decision. Both bodies gain the two kinds together,
# because the shared-vocabulary rule above is what decides the recovery path.
#
# ABSENT ON PURPOSE (fail-closed, each for its own reason):
#   * ``branch``/``decision``/``process_call``/nested ``try_catch`` — composing
#     two Try/Catch steps silently rewrites the OUTER step's effective error
#     selection, and the rule differs depending on whether they are adjacent
#     (capture §G6). A single deterministic semantic cannot be derived from the
#     authored fields, so nesting stays out.
#   * ``target``/``source``/``return_documents`` — legacy position-bound
#     placeholders that have no meaning inside an error scope. (``return_documents``
#     is admitted as a try TERMINAL by #154, which is a different slot.)
#
# The connector-SCOPED try body narrows this vocabulary further in
# ``body_capabilities`` — that restriction is a scope rule, not a step-union one,
# and is unaffected by the collapse.
TryCatchBodyStepV1 = ControlBodyStepV1

#: The exact kind set of :data:`TryCatchBodyStepV1`, the PROTECTED body's.
TRY_CATCH_BODY_KINDS: Tuple[str, ...] = _kinds_of(TryCatchBodyStepV1)

# #156 T4. The RECOVERY body's step vocabulary: the shared control-body one, plus
# ``notify``.
#
# The shared union above is deliberately NOT widened. Doing so would admit Notify
# in the try body, both Branch legs and both Decision arms as a side effect —
# five placements with no evidence behind them — because #154 collapsed all of
# those onto one alias precisely so that a kind added there reaches all of them.
# That property is the reason the collapse was correct and the reason it cannot
# carry this kind: Notify's whole content is a caught error, and only the
# recovery path has one.
#
# COMPOSED from the same members tuple, never respelled. This is the same
# discipline `ControlBodyStepV1` itself follows: a linear kind added to
# ``_LINEAR_MEMBERS`` reaches this union by construction, so the catch body
# cannot silently fall behind the shared vocabulary the way the pre-#154
# hand-copy did. A test asserts both directions — that these kinds are exactly
# the shared kinds plus ``notify`` — so neither a missing linear kind nor an
# extra smuggled one is writable.
CatchBodyStepV1 = Annotated[
    Union[_LINEAR_MEMBERS + (ConnectorCallNodeV1, NotifyNodeV1)],
    Field(discriminator="kind"),
]

#: The exact kind set of :data:`CatchBodyStepV1`.
CATCH_BODY_KINDS: Tuple[str, ...] = _kinds_of(CatchBodyStepV1)


#: What a caller accepts when a retried region replays its own document producer.
#:
#: ``forbid`` is the default and the safe reading: replaying a region that
#: contains the producer re-runs the producer, so every document it already
#: emitted is emitted again. ``allow_duplicates`` is an ACKNOWLEDGEMENT, not an
#: optimisation — it says the caller knows duplicates result and accepts them.
#: It never relaxes the write-safety rules, which are checked independently.
SourceReplayPolicyV1 = Literal["forbid", "allow_duplicates"]


class RetryPolicyV1(_ProcessIRBase):
    """Bounded retry intent for a protected region.

    ``count`` is the whole retry SCHEDULE. The platform owns everything else: the
    wait before each attempt is fixed and not authorable, and retries are skipped
    entirely in test runs. Authoring a delay, a backoff curve, or a per-attempt
    policy is therefore not a feature this version withholds — there is no field
    on the wire to carry it.

    ``source_replay_policy`` is not part of the schedule. It records what the
    caller accepts when the retried region contains the producer of its own
    documents, and it is the ONLY thing that lifts the source-isolation refusal.
    Legality is decided BY VALUE, never by whether the field was written: a
    defaulted ``forbid`` survives a dump and reparse, so a presence rule would
    reject the document's own round trip.
    """

    count: StrictInt = Field(
        ...,
        ge=0,
        le=5,
        description="Retry attempts for a failed document (0-5); 0 means no retry",
    )
    source_replay_policy: SourceReplayPolicyV1 = Field(
        "forbid",
        description=(
            "Whether replaying the region's own document producer is accepted; "
            "'allow_duplicates' is legal only on a process-scope region that "
            "retries"
        ),
    )


#: The verified error scopes.
#:
#: ``process`` protects the whole flow from its entry call onward; ``connector``
#: protects one downstream call and its property preparation, leaving the
#: upstream source outside. Both are emitter-verified placements — a third value
#: would have no shape to compile to.
ErrorScopeV1 = Literal["process", "connector"]


class TryCatchTryBodyV1(_ProcessIRBase):
    """The protected path.

    Terminates on a plain ``stop``, on ``return_documents`` when the protected
    flow is a subprocess that hands its results back to its caller, or on
    ``continue`` when another connector-scoped handler follows this one and the
    documents go on to it. An
    ``exception`` here would be caught by this very scope's own recovery path, and
    no evidence covers that loop; a staging ``cache_put`` terminal is a
    recovery-path shape, not a success one.
    """

    steps: List[TryCatchBodyStepV1] = Field(..., min_length=1)
    terminal: Annotated[
        Union[StopNodeV1, ReturnDocumentsNodeV1, ContinueNodeV1],
        Field(discriminator="kind"),
    ]

    @model_validator(mode="after")
    def _try_body_rules(self) -> "TryCatchTryBodyV1":
        _check_terminal_cache_actions(self.steps, followed=True)
        return self


class TryCatchCatchBodyV1(_ProcessIRBase):
    """The recovery path for a caught document.

    MANDATORY and MUST terminate: a caught document that reaches no terminal is
    a document the process silently drops. The terminal set is the recovery
    vocabulary — stop the document, raise it as an explicit failure, stage it for
    a downstream handler, or hand it to a recovery process with a process_call
    (which must be authored to wait for that process and to abort on its
    failure).

    Steps may be empty (a bare terminal is a meaningful recovery), but a bare
    ``stop`` with no work at all is rejected: it recovers nothing.
    """

    steps: List[CatchBodyStepV1] = Field(default_factory=list)
    terminal: Annotated[
        Union[StopNodeV1, ExceptionNodeV1, CachePutNodeV1, ProcessCallNodeV1],
        Field(discriminator="kind"),
    ]

    @model_validator(mode="after")
    def _catch_body_rules(self) -> "TryCatchCatchBodyV1":
        # #184 amendment 3. #154 admitted "stage the caught document, then stop or
        # throw" as steps `[cache_put]` before a stop or exception terminal. Live
        # capture E1-184-01 shows the throw never happens: Add to Cache hands on
        # no documents, the Exception is skipped, and the run reads COMPLETE with
        # the caught error swallowed. Staging now ends the catch path in its
        # terminal slot, and a catch that must raise ends in the exception alone.
        _check_terminal_cache_actions(self.steps, followed=True)
        _check_stop_terminal_has_work(self.steps, self.terminal, context="catch body")
        # #156 T5. The recovery hand-off: a caught document handed to another
        # process. RECOVERY=TRUE is what admits a `notify` prefix before the
        # call and exempts the call from connector ancestry OUTSIDE this body —
        # both scoped here, so no other body gains either.
        _check_process_call_terminal_form(
            self.steps,
            self.terminal,
            context=PROCESS_CALL_PLACEMENT_CONTEXT_LABELS["catch_body"],
            recovery=True,
        )
        return self


class TryCatchNodeV1(_ProcessIRBase):
    """Scoped error handling with bounded retry (#142, M12.7).

    Placement is part of the contract, because scope is not a free-form label —
    each value names a placement the compiler has a verified shape for:

    * ``process`` is the sole root step, and its protected path begins with the
      call that produces the flow's documents;
    * ``connector`` protects exactly one call plus the property steps that
      prepare it, in either of two positions: the terminal step of a call
      sequence, or a member of a SERIALIZED CHAIN of connector-scoped handlers.

    In a chain the handlers are siblings at the root, the FIRST one protects the
    producing call itself (so no call precedes it), an optional map may sit
    between two handlers, and every handler but the last ends its protected path
    in ``continue`` — the terminal that says the documents go on to the next
    region rather than ending here. The last handler ends on a real terminal.

    Nothing else may follow a Try/Catch: apart from the next handler of such a
    chain, both paths terminate independently and there is no join. A recovery
    path always terminates.

    Retry is bounded and additionally CONSTRAINED BY SAFETY, not just by range.
    A positive count is rejected when the protected region would re-run the
    flow's document source — UNLESS ``retry.source_replay_policy`` is set to
    ``allow_duplicates``, which is how a caller states that re-reading the
    source is acceptable for this process and lifts that one refusal. It is
    also rejected when a retried call writes without registry-backed replay
    safety, and that refusal has no such escape. Those checks run before
    anything is emitted.
    """

    kind: Literal["try_catch"]
    scope: ErrorScopeV1
    try_body: TryCatchTryBodyV1
    catch_body: TryCatchCatchBodyV1
    retry: Optional[RetryPolicyV1] = None
    label: Optional[str] = None

    @property
    def retry_count(self) -> int:
        """Absent retry is exactly retry 0 — one normalization, used everywhere.

        Kept as a derived property rather than a defaulted field so the authored
        document keeps the distinction (absent vs explicit 0) while every consumer
        sees one value; the two forms compile to identical output.
        """
        return 0 if self.retry is None else self.retry.count

    @property
    def source_replay_policy(self) -> str:
        """Absent retry is exactly the default policy — the same normalization.

        Derived for the same reason ``retry_count`` is: the authored document
        keeps the distinction between an absent retry and an explicit one, while
        every consumer reads one value.
        """
        return "forbid" if self.retry is None else self.retry.source_replay_policy

    @model_validator(mode="after")
    def _try_catch_rules(self) -> "TryCatchNodeV1":
        steps = self.try_body.steps
        kinds = [step.kind for step in steps]
        if self.scope == "connector":
            # The verified target-local topology: optional property preparation,
            # then exactly the one call being protected.
            if kinds[-1] != "connector_call":
                raise _error_scope_error(
                    "a connector-scoped try body must end with the connector_call it protects"
                )
            if kinds.count("connector_call") != 1:
                raise _error_scope_error(
                    "a connector-scoped try body protects exactly one connector_call"
                )
            for kind in kinds[:-1]:
                if kind not in ("set_ddp", "set_dpp"):
                    raise _error_scope_error(
                        "a connector-scoped try body may contain only set_ddp/set_dpp "
                        "steps before the connector_call it protects"
                    )
        else:  # "process"
            if kinds[0] != "connector_call":
                raise _error_scope_error(
                    "a process-scoped try body must begin with the connector_call that "
                    "produces the flow's documents"
                )
        return self


#: The ProcessIR v1 control-nesting bound (#141).
#:
#: Depth counts ONLY ``branch``/``decision`` nodes on one authored root-to-leaf
#: path: the outermost control is depth 1, a control used as its body terminal is
#: depth 2, and a third is rejected. Linear nodes, ConnectorCall, ProcessCall,
#: Stop, Target, CachePut and Exception do not increment it.
#:
#: This is a COMPILER bound chosen on test cost, NOT a Boomi platform limit — the
#: platform imposes no observed cap and real production processes exceed this one
#: (`.codex/plans/issue-141-live-captures.md` §2.1 records a Decision chain six
#: deep inside a single Branch leg). Raising it multiplies the arm/leg x
#: connector-dataflow x cache x terminal test matrix with no demonstrated
#: authoring need; a later issue may raise it deliberately.
PROCESS_IR_V1_MAX_CONTROL_DEPTH = 2


# ---------------------------------------------------------------------------
# Root sequence
# ---------------------------------------------------------------------------

ProcessNodeV1 = Annotated[
    Union[
        ListenerEntryNodeV1,
        # #184. Root-only, like the listener: a member of THIS union and of no
        # control-body union, so a nested passthrough is a body-slot refusal.
        PassthroughEntryNodeV1,
        SourceEndpointV1,
        TargetEndpointV1,
        ConnectorCallNodeV1,
        FlowControlNodeV1,
        MessageNodeV1,
        MapRefNodeV1,
        DataProcessNodeV1,
        CachePutNodeV1,
        DocumentCacheRetrieveNodeV1,
        CacheGetNodeV1,
        CacheRemoveNodeV1,
        SetDdpNodeV1,
        SetDppNodeV1,
        ProcessCallNodeV1,
        BranchNodeV1,
        DecisionNodeV1,
        TryCatchNodeV1,
        ExceptionNodeV1,
        NotifyNodeV1,
        ContinueNodeV1,
        StopNodeV1,
        ReturnDocumentsNodeV1,
    ],
    Field(discriminator="kind"),
]

# ``notify`` is a member here and admitted NOWHERE at root. Membership in this
# union is what makes a kind DISCOVERABLE — it is what ``_NODE_KIND_TAGS``,
# ``process_ir_v1_node_kinds`` and therefore the served schema and projection are
# derived from — and discovery is not permission. The placement authority is the
# body unions, and every root branch below refuses ``notify`` on its own terms:
# the connector_call branch by the ``_ROOT_LINEAR_KINDS`` allowlist, the legacy
# source/target branch by its own, and a lone ``[notify]`` by having no matching
# root form at all. ``try_catch`` sets the same precedent — a member of this
# union that no root position admits except the two its own rules define.

# ``try_catch`` is deliberately ABSENT here: this set widens the LEGACY
# source/target flow's terminal vocabulary, and #142 adds no legacy dialect. A
# Try/Catch reaches the root only through the two placements its own rules
# define (control-only root, or terminal of a connector_call sequence).
_ROOT_CONTROL_TERMINAL_KINDS = frozenset({"branch", "decision", "exception"})
#: The root sequence's linear vocabulary. DERIVED from :data:`LinearNodeV1`, not
#: hand-listed (#154): the two were byte-identical, which made this a second copy
#: of a fact whose authority is the union — the same duplicate-authority defect
#: class ADR-001 §6 exists to remove. A linear kind added to ``LinearNodeV1`` now
#: reaches the root sequence automatically instead of silently lacking a row.
_ROOT_LINEAR_KINDS = frozenset(LINEAR_BODY_KINDS)

#: #184 D8, amended by amendment 3. The kinds a call-free linear root may start with:
#: the reads the scheduled start's single empty document triggers, which then hand
#: on the cached documents. Read from the document-emission authority, which the
#: connector walk and the lineage controller consult too.
ROOT_ENTRY_READ_KINDS: FrozenSet[str] = TRIGGERED_REPLACEMENT_KINDS


def _is_serialized_region_chain(steps: List[Any]) -> bool:
    """Does this root have the SHAPE of a serialized connector-region chain?

    Recognition only — legality is `_check_serialized_region_chain`'s job, and
    keeping them apart is deliberate: a payload that merely LOOKS like a chain
    must reach the checker and be told what is wrong with it, not fall through to
    a generic refusal that describes a different grammar.

    The shape is: two or more `try_catch` steps, everything between them a single
    optional `map_ref`, and nothing else. Requiring TWO is what makes this branch
    unreachable for every pre-#156 document — a lone handler keeps the
    sole-root-step and connector-terminal rules it always had.
    """
    kinds = [getattr(step, "kind", None) for step in steps]
    if kinds.count("try_catch") < 2:
        return False
    if kinds[-1] != "try_catch":
        return False
    # A root PREFIX before the first handler is legal and stays legal. Requiring
    # the chain to begin AT a handler was an unjustified narrowing: `[call,
    # handler]` is the pre-existing connector-scope shape and `[handler,
    # handler]` is the chain, so `[call, handler, handler]` is both halves
    # composed — and refusing it served an orphan-continuation diagnostic that
    # described neither. The prefix is whatever precedes the FIRST handler; the
    # handler suffix from there on must be `handler (map_ref? handler)*`.
    first = kinds.index("try_catch")
    if set(kinds[first:]) - {"try_catch", "map_ref"}:
        return False
    return True


#: Root-step kinds that NO legal root sequence may contain, in ANY shape. The
#: table is the authority; nothing re-decides it per branch.
#:
#: It exists because the alternative was measured twice in this slice. `notify`
#: was checked after the chain branch, so `[call, notify, handler, handler]`
#: served the generic root refusal while the identical root without the chain
#: served the contracted one (architect evaluation 3). Hoisting that one rule
#: fixed that one kind and left `continue` with exactly the same split — a second
#: instance of one mechanism, which is this repo's trigger for replacing the
#: placement with an invariant rather than patching the instance.
#:
#: The invariant: a kind here is refused BEFORE any branch may return, and the
#: chain grammar consults the same table for its prefix, so no root shape can
#: reach a different identity for the same mistake. A kind is a member only if
#: no legal root may contain it anywhere. `process_call` is deliberately NOT a
#: member — the exact singleton IS a legal root — and its own root authority
#: yields to the control-continuation rule when a handler is present, so the
#: chain's vocabulary refusal is the answer that authority already prescribes.
def _root_kind_never_admitted(kind: Any, index: int):
    """The refusal `kind` carries wherever it appears in a root sequence."""
    if kind == "notify":
        return _body_kind_error(
            "notify is admitted only as a catch-body step — it reports a "
            "caught error, and a root sequence has none",
            at=("steps", index),
        )
    if kind == "continue":
        return _continuation_error(
            "continue is not a root step — it terminates the protected "
            "path of a non-final connector-scoped try_catch"
        )
    return None


def _check_root_kinds_never_admitted(steps: List[Any]) -> None:
    for index, step in enumerate(steps):
        error = _root_kind_never_admitted(getattr(step, "kind", None), index)
        if error is not None:
            raise error


def _check_no_orphan_continue(steps: List[Any]) -> None:
    """A `continue` protected terminal outside a serialized chain."""
    for index, step in enumerate(steps):
        if getattr(step, "kind", None) != "try_catch":
            continue
        if getattr(step.try_body.terminal, "kind", None) == "continue":
            raise _continuation_error(
                "a try_catch may end its protected path in continue only when "
                "another connector-scoped handler follows it — this one has no "
                "next region, so the documents would reach no terminal "
                "(step {0})".format(index)
            )


def _check_serialized_region_chain(steps: List[Any]) -> None:
    """The chain's own grammar. Every rule here is a refusal a caller can act on."""
    kinds = [getattr(step, "kind", None) for step in steps]

    # The never-admitted kinds FIRST, from the shared table above, so a prefix
    # mistake gets its contracted identity here exactly as it does on every other
    # root shape. Placed inside this function rather than beside its caller so the
    # COMPILER mirror — which reaches this grammar through the same helper —
    # inherits it too, instead of needing the rule written a third time.
    _check_root_kinds_never_admitted(steps)

    # The PREFIX before the first handler carries the pre-existing root
    # vocabulary and nothing more: linear steps and the connector calls that
    # produce the documents. Checked explicitly rather than inherited, because
    # this branch returns before the connector_call-sequence rules below run.
    first = kinds.index("try_catch")
    for index, kind in enumerate(kinds[:first]):
        if kind not in _ROOT_LINEAR_KINDS and kind != "connector_call":
            raise _capability_error(
                "a serialized try_catch chain may be preceded only by "
                "connector_call and linear steps (step {0})".format(index)
            )
    # ...and the prefix keeps every rule it had WITHOUT the chain. This branch
    # returns before `_sequence_rules` reaches its own checks, so a rule not
    # re-run here is a rule the chain silently switches off — measured:
    # `[call, cache_put, call, handler]` was refused, and the identical prefix
    # followed by a two-handler chain was accepted, because Add-to-Cache consumes
    # the stream and nothing re-checked it. Widening a grammar must not narrow
    # what the grammar it widened still enforces.
    _check_terminal_cache_actions(steps, followed=False)

    # A map must SEPARATE two handlers — never doubled, never trailing. The
    # captured graph puts exactly one between the guards, and a map with no
    # following handler would have no consumer for its destination profile.
    for i, kind in enumerate(kinds[first:], start=first):
        if kind != "map_ref":
            continue
        if i == 0 or kinds[i - 1] != "try_catch" or kinds[i + 1] != "try_catch":
            raise _cardinality_error(
                "a map_ref between serialized try_catch regions must sit "
                "immediately between two handlers (step {0})".format(i)
            )

    handlers = [(i, step) for i, step in enumerate(steps) if step.kind == "try_catch"]
    for position, (index, handler) in enumerate(handlers):
        is_final = position == len(handlers) - 1
        # EVERY handler in a chain is connector-scoped. A process scope owns the
        # whole flow and is the sole root step by its own rule, so it can neither
        # follow nor precede anything.
        if handler.scope != "connector":
            raise _error_scope_error(
                "every try_catch in a serialized region chain must be "
                "connector-scoped — a process scope is the sole root step "
                "(step {0})".format(index)
            )
        terminal_kind = getattr(handler.try_body.terminal, "kind", None)
        if is_final:
            if terminal_kind == "continue":
                raise _continuation_error(
                    "the last try_catch in a chain may not continue — there is no "
                    "following handler for its protected path to reach "
                    "(step {0})".format(index)
                )
        elif terminal_kind != "continue":
            # The load-bearing half. A non-final handler ending in a REAL
            # terminal emits that shape and then, on the wire, nothing reaches
            # the next handler at all — a silently truncated flow rather than a
            # refused one.
            raise _continuation_error(
                "a try_catch followed by another handler must end its protected "
                "path in continue, not {0} — a real terminal would end the flow "
                "before the next region runs (step {1})".format(
                    terminal_kind, index
                )
            )


def _check_listener_root(steps: List[Any]) -> None:
    """The listener flow's grammar (#158). Every rule is a refusal a caller can act on.

    Two forms are admitted, and they are the two the legacy listener builder and
    the connector-call vocabulary can already express downstream of an entry:

    * ENDPOINT form — ``listener, linear*, target, stop``. Every audited listener
      anchor has this shape, and it is the only way to reach a write action the
      connector-call vocabulary does not publish.
    * CONNECTOR-CALL form — ``listener, (linear | connector_call)*,
      connector_call, stop``, under the ordinary connector-call rules: a map is
      bracketed by calls on BOTH sides, and the sequence ends on a call. The
      listener is an entry, not a call, so it does not bracket a map.

    The shared verdict answers placement and composition FIRST, so a misplaced
    listener or a forbidden construct is never reported as a grammar defect of a
    form the caller was not trying to write.
    """
    kinds = [getattr(step, "kind", None) for step in steps]
    verdict = listener_root_verdict(kinds)
    if verdict is not None:
        reason, at, message = verdict
        if reason == LISTENER_PLACEMENT_POSITION:
            raise _cardinality_error(message, at=at)
        raise _listener_composition_error(message, at=at)

    if kinds[-1] != "stop":
        raise _cardinality_error(
            "a listener flow must end in a stop terminal — after a target, or "
            "after its last connector_call"
        )
    body = kinds[1:-1]

    if "connector_call" in body:
        if "target" in body:
            raise _capability_error(
                "a listener flow may author its outbound steps as connector_call "
                "steps or as a target endpoint, not both"
            )
        for index, kind in enumerate(body, start=1):
            if kind not in _ROOT_LINEAR_KINDS and kind != "connector_call":
                raise _capability_error(
                    "a listener flow with connector_call steps may contain only "
                    "connector_call and linear steps before its stop (step {0})".format(
                        index
                    ),
                    at=("steps", index),
                )
        for i, kind in enumerate(body):
            if kind != "map_ref":
                continue
            if i + 1 >= len(body) or body[i + 1] != "connector_call":
                raise _cardinality_error(
                    "a map_ref in a listener flow must be immediately followed by "
                    "a connector_call (step {0})".format(i + 1),
                    at=("steps", i + 1),
                )
            if i == 0 or body[i - 1] != "connector_call":
                raise _cardinality_error(
                    "a map_ref in a listener flow's connector_call steps must be "
                    "immediately preceded by a connector_call (step {0}) — the "
                    "listener is the entry, not a call".format(i + 1),
                    at=("steps", i + 1),
                )
        if body[-1] != "connector_call":
            raise _capability_error(
                "a listener flow must end on a connector_call before its stop — "
                "linear steps after the last call are unsupported"
            )
        _check_terminal_cache_actions(steps, followed=False)
        return

    if not body or body[-1] != "target":
        raise _cardinality_error(
            "a stop terminal in a listener flow must be immediately preceded by "
            "the target endpoint or a connector_call"
        )
    for index, kind in enumerate(body[:-1], start=1):
        if kind == "target":
            raise _cardinality_error(
                "the target endpoint must be immediately followed by a stop "
                "(step {0})".format(index),
                at=("steps", index),
            )
        if kind not in _ROOT_LINEAR_KINDS:
            raise _capability_error(
                "a listener flow may contain only linear steps before its target "
                "(step {0})".format(index),
                at=("steps", index),
            )
    _check_terminal_cache_actions(steps, followed=False)


#: #184. Root kinds a passthrough process may never contain, as a step or as its
#: terminal. The entry already supplies the documents, so a second entry
#: (``source``) is meaningless and a ``target`` endpoint belongs to the legacy
#: source/target dialect a passthrough root is not written in. ``try_catch`` and
#: ``exception`` were never an evidenced passthrough composition, so they stay
#: refused rather than admitted on no evidence. A ``listener`` is a misplaced
#: ENTRY, refused by :func:`explicit_entry_root_verdict` with its own identity,
#: and ``notify``/``continue`` by the shared never-admitted table.
PASSTHROUGH_EXCLUDED_ROOT_KINDS = frozenset({"source", "target", "try_catch", "exception"})

#: #184. The terminals a passthrough root's step run may end on. A control ends
#: the root by fanning out; ``stop`` and ``return_documents`` end it outright.
PASSTHROUGH_ROOT_TERMINAL_KINDS = frozenset(
    {"stop", "return_documents", "branch", "decision"}
)


def _check_passthrough_root(steps: List[Any]) -> None:
    """The passthrough process's grammar (#184). Every rule is a refusal a caller can act on.

    The entry is a ``passthrough`` node at step 0. After it, exactly one of:

    * PROCESS-CALL form — ``passthrough, process_call``. The entry is fused with
      the process start, so this is the root process call's exact singleton; any
      other step beside the call (a prefix, a suffix, a second call) is refused by
      :func:`process_call_root_verdict` with its existing identity, and a
      connector beside it by the same verdict's mixing reason.
    * CONTROL form — ``passthrough, branch`` or ``passthrough, decision``.
    * LINEAR form — ``passthrough, S*, T`` where every ``S`` is a linear step or a
      ``connector_call`` and ``T`` is ``stop``, ``return_documents``, ``branch``
      or ``decision``. The steps need not begin with a document producer — the
      calling process supplies the documents — so a ``map_ref`` needs no
      bracketing calls here. A ``cache_put`` or ``cache_remove`` hands on no
      documents, so neither may appear before the terminal.

    Refused, in this order, so a caller is told about the mistake they made rather
    than a consequence of it:

    1. ``notify``/``continue`` anywhere — the shared never-admitted table;
    2. a misplaced or second explicit entry, a listener included —
       ``PROCESS_IR_SCHEMA_INVALID_CARDINALITY`` at that entry step;
    3. ``source``, ``target``, ``try_catch`` or ``exception`` —
       ``PROCESS_IR_CAPABILITY_UNSUPPORTED`` at that step;
    4. an entry with nothing after it — ``PROCESS_IR_SCHEMA_INVALID_CARDINALITY``;
    5. any step after a ``branch``/``decision`` — the control-continuation rule,
       with the identity it has on every root;
    6. a ``process_call`` that is not the singleton — the root process-call verdict;
    7. a last step that is not a terminal above — ``PROCESS_IR_SCHEMA_INVALID_CARDINALITY``;
    8. a non-linear, non-``connector_call`` step before the terminal —
       ``PROCESS_IR_CAPABILITY_UNSUPPORTED`` at that step;
    9. the terminal cache-action verdict.

    ``body_capabilities`` runs this same function over a mutated model handed to
    the compiler, so the two public entry points serve one identity per mistake.
    """
    kinds = [getattr(step, "kind", None) for step in steps]
    _check_root_kinds_never_admitted(steps)

    verdict = explicit_entry_root_verdict(kinds)
    if verdict is not None:
        _reason, at, message = verdict
        raise _cardinality_error(message, at=at)

    for index, kind in enumerate(kinds[1:], start=1):
        if kind in PASSTHROUGH_EXCLUDED_ROOT_KINDS:
            raise _capability_error(
                "a passthrough process may not contain {0} (step {1}) — it admits "
                "linear and connector_call steps ending in a stop, return_documents, "
                "branch or decision, or exactly one process_call after the "
                "entry".format(kind, index),
                at=("steps", index),
            )

    if len(kinds) < 2:
        raise _cardinality_error(
            "a passthrough entry must be followed by its process's steps and a "
            "terminal, or by exactly one process_call"
        )

    for kind in kinds[1:-1]:
        if kind in ("branch", "decision"):
            raise _continuation_error(
                "no step may follow a branch or decision — control nodes are "
                "terminal fan-out in ProcessIR v1 "
                "(continuation_after_branch_or_decision is gated)"
            )

    if "process_call" in kinds:
        call_verdict = process_call_root_verdict(kinds)
        if call_verdict is None:
            return
        reason, at, message = call_verdict
        if reason == PLACEMENT_ROOT_CONNECTOR_MIXING:
            raise _capability_error(message)
        if reason == PLACEMENT_ROOT_PREFIX:
            raise _process_call_placement_error(message, at=at)
        raise _return_path_binding_error(message, at=at)

    if kinds[-1] not in PASSTHROUGH_ROOT_TERMINAL_KINDS:
        raise _cardinality_error(
            "a passthrough process must end in a stop, return_documents, branch or "
            "decision terminal, or be the entry followed by exactly one process_call"
        )
    for index, kind in enumerate(kinds[1:-1], start=1):
        if kind not in _ROOT_LINEAR_KINDS and kind != "connector_call":
            raise _capability_error(
                "a passthrough process may contain only linear and connector_call "
                "steps before its terminal (step {0})".format(index),
                at=("steps", index),
            )
    _check_terminal_cache_actions(steps, followed=False)


class SequenceNodeV1(_ProcessIRBase):
    """Ordered root sequence. Local structural rules mirror today's builder:

    - a LEGACY connector flow starts with ``source`` and ends in exactly one of
      ``target``+``stop``, ``target``+``return_documents``, a standalone
      ``return_documents`` terminal, or a terminal control
      (``branch``/``decision``/``exception``). ``target`` is part of the terminal
      SUFFIX, not a movable step: it may appear only immediately before its
      ``stop`` or ``return_documents``;
    - a GENERALIZED ``connector_call`` flow may carry linear steps before and
      between its calls, must contain at least one call, and must end ON a call
      before its terminal — linear work after the last call is unsupported. Each
      ``map_ref`` must be bracketed by calls on BOTH sides. The flow's connector
      entry is its FIRST call, wherever that call sits;
    - a process-call root is EXACTLY one ``process_call`` and nothing else: the
      call ends its own path, so no trailing ``stop``/``return_documents`` and no
      second call may follow it (mixed connector execution stays
      capability-gated, and keeps its own diagnostic);
    - a CONTROL-ONLY root (#141) is exactly one ``branch``/``decision`` and
      nothing else;
    - a LISTENER flow (#158) starts with exactly one ``listener`` and continues
      either with linear steps, a ``target`` and a ``stop``, or with
      ``connector_call`` steps ending on a call before a ``stop``;
    - a PASSTHROUGH process (#184) starts with exactly one ``passthrough`` and
      continues with linear and ``connector_call`` steps ending in ``stop``,
      ``return_documents``, ``branch`` or ``decision``, or with exactly one
      ``process_call``;
    - a cache write or an all-document cache removal ENDS its document path:
      nothing may follow it, and later work reads the cache in a later Branch leg.
    """

    kind: Literal["sequence"]
    steps: List[ProcessNodeV1] = Field(..., min_length=1)

    @model_validator(mode="after")
    def _sequence_rules(self) -> "SequenceNodeV1":
        kinds = [step.kind for step in self.steps]

        # The kinds no legal root may contain, from the shared table, BEFORE every
        # branch below — all of which return early. Architect evaluation 3
        # measured what placing this after them costs: `[call, notify,
        # handler(continue), handler(stop)]` served the generic
        # `PROCESS_IR_CAPABILITY_UNSUPPORTED` at `/body` while the identical root
        # without the chain served the contracted identity at `/body/steps/1`.
        # The table, not this call site, is what keeps the next such rule from
        # landing below a branch again.
        _check_root_kinds_never_admitted(self.steps)

        # #158. A LISTENER root has its own grammar, consulted before every
        # branch below. Each of those returns early and each assumes an entry
        # that is a source or a call, so letting a listener reach one would judge
        # it by a grammar it is not written in — `[listener, target, stop]` would
        # be told a connector flow "must start with the source endpoint".
        if "listener" in kinds:
            _check_listener_root(self.steps)
            return self

        # #184. A PASSTHROUGH root has its own grammar too, for the listener's
        # reason: every branch below assumes an entry that is a source or a call,
        # and would judge `[passthrough, map_ref, stop]` by a grammar it is not
        # written in. After the listener branch, so a root holding both is refused
        # by the shared explicit-entry verdict whichever comes first.
        if "passthrough" in kinds:
            _check_passthrough_root(self.steps)
            return self

        # #156 T5. SERIALIZED CONNECTOR REGIONS, matched exactly and checked
        # FIRST — ahead of every exact-match branch below, all of which return
        # early and would otherwise let a chain (or a misplaced `continue`) past
        # without ever consulting this grammar.
        #
        # The chain is `handler (map_ref? handler)*`: every handler connector-
        # scoped, every non-final protected path ending in `continue`, the final
        # one ending in a real terminal. That is the legacy double-guard shape,
        # whose captured graph runs `catcherrors -> connector -> map ->
        # catcherrors -> connector -> stop` with the two recovery legs forking off
        # and terminating independently.
        #
        # `_is_serialized_region_chain` requires at least TWO handlers, so no
        # single-handler payload reaches this branch and every pre-#156 document
        # keeps its old verdict.
        if _is_serialized_region_chain(self.steps):
            _check_serialized_region_chain(self.steps)
            return self

        # ...and OUTSIDE a chain, a `continue` protected terminal is an orphan:
        # it asserts the flow reaches a following handler, and there is none.
        #
        # Checked here rather than left to the loop below because the two
        # exact-match branches that follow — the control-only try_catch root, and
        # the connector_call sequence ending in a handler — both `return self`
        # without ever inspecting a try TERMINAL. MEASURED (Stage-1 QA
        # QA-156-r1-02, then reproduced): both shapes PARSED, and only a later
        # compiler check refused them, on an unterminated-path code that
        # describes a graph defect rather than the authoring mistake. That is the
        # parser/compiler divergence this slice closed everywhere else.
        _check_no_orphan_continue(self.steps)

        # CONTROL-ONLY root (#141), checked FIRST and matched EXACTLY so no
        # existing payload can reach it: every pre-#141 root either starts with
        # `source`/`connector_call`/`process_call` or has more than one step, and
        # a lone `[branch]`/`[decision]` was rejected outright before. It models
        # the live `start -> branch` shape (capture §2.2), which ProcessIR could
        # not represent at all, and it is what makes a ProcessCall-only leg's
        # root-to-leaf path genuinely connector-free — so
        # `process_call_connector_mixing` stays honestly gated.
        if len(kinds) == 1 and kinds[0] in ("branch", "decision"):
            return self

        # CONTROL-ONLY try_catch root (#142). Same exact-match discipline: a lone
        # `[try_catch]` was rejected outright before, so no existing payload can
        # reach it. Only PROCESS scope may stand alone — a connector scope
        # protects a DOWNSTREAM call, which by definition needs something
        # upstream of it, and allowing it here would make the source-isolation
        # rule vacuous rather than enforced.
        if len(kinds) == 1 and kinds[0] == "try_catch":
            if self.steps[0].scope != "process":
                raise _error_scope_error(
                    "only a process-scoped try_catch may be the sole root step — a "
                    "connector scope protects a downstream call and must follow one"
                )
            return self

        for i, kind in enumerate(kinds):
            if kind == "source" and i != 0:
                raise _cardinality_error("source may appear only as the first step")

        # A control node anywhere but the final position is a CONTINUATION
        # request (#141). Reported with its own capability code rather than the
        # generic cardinality one: the caller has not miscounted a list, they
        # have asked for a feature ProcessIR v1 deliberately does not emit.
        for i, kind in enumerate(kinds[:-1]):
            if kind in ("branch", "decision"):
                raise _continuation_error(
                    "no step may follow a branch or decision — control nodes are "
                    "terminal fan-out in ProcessIR v1 "
                    "(continuation_after_branch_or_decision is gated)"
                )
            # #142: same rule, its own message. A Try/Catch forks into two
            # independently-terminating paths and emits no join, so a step after
            # it has no path to be on.
            if kind == "try_catch":
                raise _continuation_error(
                    "no step may follow a try_catch — both its paths terminate "
                    "independently and ProcessIR v1 emits no join"
                )

        if "process_call" in kinds:
            # PROCESS-CALL ROOT (#141, amended by #175). A call ends its path, so
            # the only supported root shape is the EXACT SINGLETON — matched
            # exactly, like the control-only roots above. Before #175 this branch
            # required a trailing stop/return_documents and accepted a chain; both
            # emitted a call wired onward with no return path declared, which the
            # platform does not honour.
            verdict = process_call_root_verdict(kinds)
            if verdict is None:
                return self
            reason, at, message = verdict
            if reason == PLACEMENT_ROOT_CONNECTOR_MIXING:
                raise _capability_error(message)
            if reason == PLACEMENT_ROOT_PREFIX:
                raise _process_call_placement_error(message, at=at)
            raise _return_path_binding_error(message, at=at)
        # Connector-call flow (#140). Checked BEFORE the source/target branch so
        # the two legacy branches above and the legacy branch below keep their
        # exact behaviour on every payload that contains no connector_call.
        if "connector_call" in kinds:
            if "source" in kinds or "target" in kinds:
                raise _capability_error(
                    "a connector_call sequence may not also author the legacy source/target "
                    "endpoint placeholders — author every call as a connector_call"
                )
            # #154 removed "the first step must BE the call". A linear prefix is
            # ordinary legacy shape — the builder emits Set Properties before the
            # source read, and the flow's first CALL is still its connector entry
            # regardless of how many property steps precede it. What must stay
            # true is that the sequence CONTAINS a call and does not trail off
            # into linear work after the last one; both are checked below, and the
            # entry role is derived from the first call's position rather than
            # from index 0 (``lowering``/``invariants``).
            # #141 widened this terminal set with ``branch``/``decision``. The
            # legacy connector flow below has ALWAYS admitted a terminal control,
            # and without the same allowance here the issue's own acceptance
            # criterion is unbuildable: a divergent fixture whose sibling legs run
            # different connector families needs one shared entry call and then a
            # fan-out, which is exactly the live shape (capture §2.1 — one entry,
            # then a Branch whose legs differ). The alternative is duplicating the
            # entry call into every leg, which is not the same process.
            #
            # ``exception`` is deliberately NOT added: it is a legacy terminal
            # control with no #141 construct behind it, and widening it here would
            # be scope this issue has no evidence for.
            #
            # #142 widened it again with ``try_catch``. This is the CONNECTOR
            # SCOPE placement: one upstream call produces the documents, then the
            # Try/Catch protects the downstream call. That upstream call is
            # exactly what keeps the source OUTSIDE the retried region, so this
            # placement is the one where a positive retry can be safe at all.
            if kinds[-1] not in (
                "stop",
                "return_documents",
                "branch",
                "decision",
                "try_catch",
            ):
                raise _cardinality_error(
                    "a connector_call sequence must end in a stop, return_documents, "
                    "branch, decision, or try_catch terminal"
                )
            # Only a CONNECTOR scope may terminate a call sequence; a process
            # scope owns the whole flow and must be the sole root step.
            if kinds[-1] == "try_catch" and self.steps[-1].scope != "connector":
                raise _error_scope_error(
                    "only a connector-scoped try_catch may terminate a connector_call "
                    "sequence — a process scope must be the sole root step"
                )
            body = kinds[:-1]
            for kind in body:
                if kind not in _ROOT_LINEAR_KINDS and kind != "connector_call":
                    raise _capability_error(
                        "a connector_call sequence may contain only connector_call "
                        "and linear steps before its terminal"
                    )
            # #184: neither half of the old map bracketing, nor the end-on-call
            # rule, holds in general any more. A map's profiles are proved against
            # the stream that actually reaches it (the lineage controller); a map on
            # no stream is refused by the connector walk; and a linear suffix after
            # the last call is ordinary native work. Both old rules are kept
            # VERBATIM for a sequence ending in a connector-scoped try_catch (D11):
            # the error-context compositions stay bounded by what #142 and #156
            # captured, and nothing there is widened.
            if kinds[-1] == "try_catch":
                # Every map must be BRACKETED by calls. A trailing or doubled map has
                # no following call, so the map's destination profile could not be
                # checked against anything — and an unbounded-on-one-side map is
                # exactly the profile-continuity hole this node kind exists to close.
                #
                # #154 made the PREDECESSOR half explicit. It used to be implied by
                # two now-relaxed facts — that step 0 was a call and that the only
                # other admitted kind was ``map_ref`` — so with a linear prefix
                # admitted, ``[set_dpp, map_ref, connector_call]`` would otherwise
                # satisfy the follower rule with nothing bracketing the map's source
                # side.
                for i, kind in enumerate(body):
                    if kind != "map_ref":
                        continue
                    if i + 1 >= len(body) or body[i + 1] != "connector_call":
                        raise _cardinality_error(
                            "a map_ref in a connector_call sequence must be immediately "
                            "followed by a connector_call"
                        )
                    if i == 0 or body[i - 1] != "connector_call":
                        raise _cardinality_error(
                            "a map_ref in a connector_call sequence must be immediately "
                            "preceded by a connector_call"
                        )
                # No "contains at least one call" check appears here, and its absence
                # is derived rather than forgotten (QA-154-r1-06): this branch is
                # entered only when `connector_call` is in `kinds`, and the terminal
                # allowlist above admits no `connector_call` — so a call in `kinds` is
                # necessarily a call in `body`. A guard that cannot fire is not a
                # guard; the terminal check is what actually rejects `[connector_call]`.
                #
                # The sequence must END on a call (before its terminal). #154 admits a
                # linear PREFIX and linear steps BETWEEN calls, but not a linear
                # SUFFIX: the steps after the last call would run on documents no
                # further call consumes, and no evidence covers that shape.
                #
                # ORDERED AFTER the map rules deliberately. ``[call, map_ref, stop]``
                # is a trailing MAP, and it was rejected before this issue with
                # PROCESS_IR_SCHEMA_INVALID_CARDINALITY. It is also, incidentally, a
                # sequence that does not end on a call — so a suffix check placed
                # first would answer for it and silently change a shipped diagnostic
                # for a shape #154 does not widen.
                if body[-1] != "connector_call":
                    raise _capability_error(
                        "a connector_call sequence must end on a connector_call before "
                        "its terminal — linear steps after the last call are unsupported"
                    )
            # #154: this branch returns before the legacy source/target branch,
            # so the cache rule must be checked here too or a linear cache action
            # would be admitted with no rule at all.
            _check_terminal_cache_actions(self.steps, followed=False)
            return self

        # #184 D8. A call-free LINEAR root: a cache read, then linear steps, ending
        # on stop or return_documents. The scheduled start's single empty document
        # triggers the read (measured: a standalone run logs the retrieve executing
        # against the cache), and the read hands on the cached documents. Every
        # other call-free linear root — `[message, stop]` — has nothing supplying
        # payload and keeps the source-endpoint refusal below.
        if (
            kinds[0] in ROOT_ENTRY_READ_KINDS
            and not any(kind in _CONNECTOR_KINDS for kind in kinds)
            and kinds[-1] in ("stop", "return_documents")
        ):
            for kind in kinds[:-1]:
                if kind not in _ROOT_LINEAR_KINDS:
                    raise _capability_error(
                        "a call-free linear sequence may contain only linear steps "
                        "before its terminal"
                    )
            _check_terminal_cache_actions(self.steps, followed=False)
            return self

        # Connector flow: source first.
        if kinds[0] != "source":
            raise _cardinality_error(
                "a connector-flow sequence must start with the source endpoint"
            )

        body = kinds[1:]
        if not body:
            raise _cardinality_error(
                "a connector-flow sequence needs a terminal after the source"
            )

        # Determine the terminal shape. Legacy parity: the success terminal of
        # a linear connector flow is target+stop, OR a standalone Return
        # Documents terminal — with return_documents enabled the builder emits
        # ONLY `returndocuments` after the sequence (_target_terminal_entries);
        # the configured legacy target is dead and is not represented in IR.
        if body[-1] == "stop":
            if len(body) < 2 or body[-2] != "target":
                raise _cardinality_error(
                    "a stop terminal must be immediately preceded by the target endpoint"
                )
            linear = body[:-2]
        elif body[-1] == "return_documents":
            # #154. Return Documents is a terminal in BOTH legacy target shapes:
            # on its own (the builder emits only ``returndocuments`` and the
            # configured target is dead), and immediately after a routed
            # ``target`` — the goldened ``return_documents_terminal`` case. The
            # target keeps its positional meaning either way; it is admitted HERE,
            # in the terminal suffix, rather than by adding it to
            # ``_ROOT_LINEAR_KINDS``, which would make it a freely movable step
            # and silently legalise a target in the middle of a flow.
            linear = body[:-2] if len(body) >= 2 and body[-2] == "target" else body[:-1]
        elif body[-1] in _ROOT_CONTROL_TERMINAL_KINDS:
            # A terminal control is NOT preceded by a target: the control routes
            # its own paths, and each leg carries its own endpoint.
            linear = body[:-1]
        elif body[-1] == "target":
            raise _cardinality_error(
                "the target endpoint must be immediately followed by a stop or "
                "return_documents terminal"
            )
        else:
            raise _cardinality_error(
                "a connector-flow sequence must end in target+stop, return_documents, "
                "or a branch/decision/exception terminal"
            )

        for kind in linear:
            if kind not in _ROOT_LINEAR_KINDS:
                raise _cardinality_error(
                    f"{kind} may appear only in the terminal position of its sequence"
                )

        # A cache action feeding the target, the terminal or a later step hands
        # them nothing.
        _check_terminal_cache_actions(self.steps, followed=False)
        return self


def _control_depth(node: Any) -> int:
    """Deepest chain of ``branch``/``decision`` nodes rooted at ``node``.

    Counts control nodes only; every other kind contributes 0. Recursion follows
    the two authored body shapes — a Branch's legs and a Decision's two arms —
    and looks at the ``terminal`` slot only, because a control node can never be
    a ``step`` (a step is followed by something on its own path, and a control
    terminalizes its path).
    """
    kind = getattr(node, "kind", None)
    if kind == "branch":
        return 1 + max((_control_depth(leg.terminal) for leg in node.legs), default=0)
    if kind == "decision":
        return 1 + max(
            _control_depth(node.true_arm.terminal),
            _control_depth(node.false_arm.terminal),
        )
    return 0


#: Node kinds that execute a connector. A ``process_call`` may not share a
#: root-to-leaf path with any of them while ``process_call_connector_mixing`` is
#: gated.
#: #158: a ``listener`` executes a connector too — the inbound Web Services
#: Server endpoint is bound to its operation — so it is a member.
_CONNECTOR_KINDS = frozenset({"listener", "source", "target", "connector_call"})


class ProcessIRV1(_ProcessIRBase):
    """The semantic root: exactly one per authored process (ADR-001 §3)."""

    version: Literal["1"]
    body: SequenceNodeV1

    # #197: the invariant lives on the MODEL, the one authority every route
    # constructs — the parser, a nested ``process_ir`` field of an integration or
    # authoring unit, and the compile entry's re-parse (CDX-197-17,
    # QA-197-r11-02). It wraps validation and reads only what pydantic itself
    # validated — never the raw input, whose unvalidated keys and depth are the
    # caller's (CDX-197-21/22):
    #
    # * a pydantic-core error that is about an unencodable string (a constrained
    #   field's ``string_unicode``, QA-197-r12-01) is served as this refusal;
    # * a model that validated clean is walked for the strings an unconstrained
    #   field admits.
    @model_validator(mode="wrap")
    @classmethod
    def _check_every_string_is_encodable(cls, data: Any, handler: Any) -> "ProcessIRV1":
        try:
            model = handler(data)
        except ValidationError as exc:
            rebuilt = _with_unencodable_refusals(exc)
            if rebuilt is None:
                raise
            raise rebuilt from None
        loc = _find_unencodable_string(model)
        if loc is not None:
            raise _unencodable_error(loc)
        return model


# ---------------------------------------------------------------------------
# Capability manifest (published, immutable — not an authored field)
# ---------------------------------------------------------------------------

PROCESS_IR_V1_CAPABILITIES: Mapping[str, str] = MappingProxyType(
    {
        # #140 M12.5. ``mixed_connector_execution`` was OVERLOADED across two
        # documents: ADR-001 §8 lists it as "multiple connector calls per path"
        # (which #140 ships), while PROCESS_IR_V1 §3's sequence rules used the
        # same name for mixing ``process_call`` steps with connector execution
        # (which #140 does NOT ship). Rather than silently redefine the flag to
        # whichever meaning happened to still be gated, the two constructs now
        # have two names.
        "generalized_connector_call": "supported",  # #140
        # #158 M12.20. The inbound-HTTP entry: a root-only ``listener`` node the
        # compiler fuses with the process start, and from which it derives the
        # listener process options. Its error scope stays gated below.
        "listener_entry": "supported",  # #158
        # #184. The Data Passthrough entry: a root-only ``passthrough`` node the
        # compiler fuses with the process start, and from which it derives the
        # passthrough process options — the attribute set of a UI-built
        # passthrough process capture.
        "passthrough_entry": "supported",  # #184
        "mixed_connector_execution": "supported",  # #140 — many calls per path
        # Still GATED after #141 and #175: ProcessCall and connector execution may
        # not share one root-to-leaf path. #175 admits ProcessCall as the TERMINAL
        # of a Branch leg / Decision TRUE arm (#184: after an attested prefix), reachable only
        # under a control-only root — so no path ever mixes the two. Sibling legs
        # are independent paths, not a mix. The terminal-slot move is why the gate
        # is now enforced against the terminal as well as the steps.
        "process_call_connector_mixing": "gated",  # process_call x connector
        "connector_call_in_control_body": "supported",  # #141
        # #197 M12.27. A Decision reads a dynamic process property through the
        # ``process`` operand, emitted as the platform's process-parameter form;
        # a ``track`` operand spelling ``process.<name>`` never resolves and is
        # refused with PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED.
        "decision_process_operand": "supported",  # #197
        # #175 M12 defect slice. A process call ends its path: the platform
        # projects a call's outbound connection from the CALLED process's
        # return-document shapes, so a call whose child returns nothing has no
        # outgoing edge. The terminal form is what V1 emits; binding a RETURNING
        # child's return paths needs the child's compiled shapes (a cross-component
        # late binding) and is gated.
        "terminal_process_call": "supported",  # #175
        "process_call_return_path_binding": "gated",  # #175
        "continuation_after_branch_or_decision": "gated",  # #141 — terminal fan-out only
        "rich_branch_decision_bodies": "supported",  # #141
        "scoped_try_catch": "supported",  # #142
        # #156 M12.18. Notify on the recovery path, the terminal recovery
        # hand-off, and serialized connector regions.
        #
        # `recovery_process_call` is SUPPORTED while `process_call_connector_mixing`
        # stays gated above, and the two are consistent: the mixing rule is about
        # a call and a connector on one root-to-leaf SUCCESS path. A catch leg is
        # the fork taken when that path fails, the upstream connector has already
        # run, and its documents are exactly what the hand-off receives. Live
        # capture (issue-156) executed the graph with the child running once per
        # caught document, a success control showing no child run, and an abort
        # control turning the parent ERROR on child failure.
        "catch_notify": "supported",  # #156
        "recovery_process_call": "supported",  # #156 — terminal, wait+abort true
        "serialized_connector_regions": "supported",  # #156
        "bounded_retry": "supported",  # #142 — 0-5, the platform's own bound
        "typed_idempotency_evidence": "supported",  # #142
        # #142 M12.7. Three UNSUPPORTED rows below mean "never", not "not yet" —
        # the same sense as ``caller_authored_cfg_edges``. Marking them gated
        # would promise research that cannot conclude:
        #   * error-type/error-code lists have NO representation on the wire at
        #     all — the emitted error-handling shape carries exactly two settings,
        #     an all-errors flag and a retry count (capture §G2);
        #   * the retry wait schedule is fixed by the platform and has no
        #     authorable field (capture §G1);
        #   * no queue component exists to model, and creating topology is
        #     explicitly out of scope (capture §G5).
        "catch_error_type_lists": "unsupported",  # #142
        "retry_backoff_authoring": "unsupported",  # #142
        "queue_topology": "unsupported",  # #142
        # GATED (a real "not yet"), each blocked on a different missing thing:
        #   * failure-trigger selection: semantics are FULLY known, but the shared
        #     renderer fixes the all-errors form, and changing it would alter
        #     already-shipped output (capture §G2/§G3). A deliberate V1 surface
        #     omission, not an unknown.
        #   * write retry safety: no authoritative classification exists for any
        #     stock write action, so none ships as replay-safe (capture §G4).
        #   * listener error scope: the listener entry is supported (#158), but a
        #     listener flow still refuses reliability composition — the legacy
        #     listener builder refused it and no capture evidences the shape.
        #   * nested try_catch: composition rewrites the outer step's effective
        #     error selection, adjacency-dependently (capture §G6).
        "catch_failure_trigger_selection": "gated",  # #142
        # RENAMED by #146 from ``verified_write_retry_safety``. The old spelling
        # embedded the connector model's own field name, which the served
        # surface may not carry (tests/test_process_ir_compiler_surface.py::
        # FORBIDDEN_NAMES) — and this row is now projected into the public
        # authoring contract. "replay safety" is the public term throughout.
        # Safe to rename: the manifest key had never been served.
        # #155 M12.17 slice F: SUPPORTED, on the third attempt and the first one
        # that is true. Two earlier flips were withdrawn in this same slice
        # because each admission proved a shape I had CONSTRUCTED — a hand-built
        # trusted snapshot, then a component form the authoring surface refuses —
        # and each passed without reaching the evidence question at all. The
        # shape that reaches it is the documented reference-only reuse: a caller
        # names the component that already exists — its `component_id` TOGETHER
        # WITH a `config`, which is either the full one or one carrying
        # `reference_only: true`; a bare `component_id` with no `config` at all is
        # refused by the capability check, measured live at both shapes. The
        # earlier wording said only "names the component that already exists",
        # which reads as the bare form and is exactly the misreading live QA
        # reproduced. Its live identity is then read, the packaged record is
        # placed against it, and a retried write carrying a `key_reference`
        # compiles. Two defects had to go first: the trusted
        # snapshot was not retained past planning, and the materialization plan
        # recompiled the IR against a table with no contracts — so semantic
        # validation passed on evidence the plan build could not see.
        "verified_write_replay_safety": "supported",  # #142, evidenced by #155
        # #155 M12.17. The per-document request path, and the explicit
        # acknowledgement that a retried process-scope region may replay its own
        # document producer. Both are SUPPORTED: authorable through this
        # contract, with an executable admission witness each.
        "dynamic_path": "supported",
        "source_replay_policy": "supported",
        "listener_error_scope": "gated",  # #142
        "nested_try_catch": "gated",  # #142
        "keyed_cache": "gated",  # no live-captured wire shape (#119 census)
        "definedparameter_property_source": "gated",  # no verified wire shape
        # ONE authority for join AND merge. The served contract exposes "merge"
        # as a display ALIAS of this row rather than a second row: two names for
        # one construct is how a state ends up updated in one place and stale in
        # the other, which is the drift #146 exists to remove.
        "joins": "gated",
        "loops": "gated",
        "caller_authored_cfg_edges": "unsupported",
        "xml_or_layout_or_shape_ids": "unsupported",
        "secret_values": "unsupported",
        # #146 amendment. Two rows added so the served authoring contract can
        # PROJECT a state for parallelism instead of inventing one. A caller who
        # asks "do Branch legs run at once?" needs an answer with an authority
        # behind it, and until these existed the honest answer was "the manifest
        # does not say" — which the projection would then have had to decide on
        # its own, exactly the second-authority split ADR-001 §6 forbids.
        #
        # UNSUPPORTED, not gated, and the distinction is deliberate: gated means
        # "not yet", and neither of these is pending research. Branch legs are
        # ordered and sequential by construction — the ordering is what makes
        # execution-scoped state visible from an earlier leg to a later one, so
        # concurrent legs would not be the same feature with more speed, they
        # would be a different semantics. Flow control likewise exposes no
        # authorable parallel field at all.
        #
        # Both rows describe ProcessIR v1, NOT the Boomi platform: the platform
        # has parallel settings this contract does not author.
        "parallel_branch_execution": "unsupported",
        "flow_control_parallel_chunks": "unsupported",
    }
)


# ---------------------------------------------------------------------------
# Parse entry point with deterministic diagnostics
# ---------------------------------------------------------------------------

# Extra keys that map to the NAMED capability gate instead of a generic
# unknown-field (mirrors the legacy cache_get keyed-retrieval gate).
_GATED_EXTRA_KEYS = frozenset({"doc_cache_index", "cache_key_values", "load_all_documents"})
_GATED_UNION_TAGS = frozenset({"definedparameter"})

# #142: extras on a try_catch / connector_call that name a REAL construct this
# version does not author. Without this set they would all report as generic
# unknown fields, which sends a caller to delete a typo rather than to the
# manifest row that explains whether the thing is gated or impossible — and
# "unsupported queue/topology requests return an explicit capability gap" is an
# acceptance criterion, not a nicety.
_GATED_TRY_CATCH_EXTRA_KEYS = frozenset(
    {
        "catch_all",
        "failure_trigger",
        "error_types",
        "error_codes",
        "backoff",
        "retry_backoff",
        "listener_retry",
        "queue_ref",
        "dlq_ref",
        "idempotency_key",
    }
)

# #141: authored loc segments that mean "inside a control body". Used to tell a
# known kind in the WRONG SLOT (a body capability failure) from a genuinely
# unknown discriminator. #142 adds the two Try/Catch body slots.
_BODY_LOC_SEGMENTS = frozenset(
    {"legs", "true_arm", "false_arm", "try_body", "catch_body"}
)

#: Every globally valid node ``kind``, DERIVED from the root union so it cannot
#: drift from the vocabulary it is meant to describe.
_NODE_KIND_TAGS = frozenset(_kinds_of(ProcessNodeV1))

# Discriminator tag values that pydantic injects into error locs for tagged
# unions; stripped so pointers address the AUTHORED JSON.
_DISCRIMINATOR_TAGS = frozenset(
    {
        "sequence",
        "listener",
        "passthrough",
        "source",
        "target",
        "connector_call",
        "flow_control",
        "message",
        "map_ref",
        "data_process",
        "cache_put",
        "document_cache_retrieve",
        "cache_get",
        "cache_remove",
        "set_ddp",
        "set_dpp",
        "process_call",
        "branch",
        "decision",
        "try_catch",
        "verified_action",
        "key_reference",
        "exception",
        "notify",
        "continue",
        "stop",
        "return_documents",
        "static",
        "current",
        "profile",
        "ddp",
        "dpp",
        "track",
        "process",
        "custom_scripting",
        "split_documents",
        "combine_documents",
    }
)

#: #197: the one message the Decision track-process refusal serves. Static, so the
#: custom error and the table cannot drift.
_MESSAGES_DECISION_TRACK_PROCESS = (
    "a Decision track operand cannot read a dynamic process property through its "
    "property_id"
)


#: The one message a process-call placement refusal serves from this table: every prefix
#: and root verdict supplies a message naming its own rule, so only lineage's hand-off check
#: at a call (which passes none) serves this one. The remediation quotes it to key its
#: hand-off answer (correction batch 25), so the two cannot drift.
_PLACEMENT_HAND_OFF_MESSAGE = (
    "a process call is placed after a composition ProcessIR v1 does not admit"
)

# Every remediation below is SERVED — it reaches a caller through
# ``build_integration(action="plan"|"compile")`` and through the typed request
# rejection. So none of them may point at a repository artifact: a
# ``docs/`` or ``specs/`` page and the capability manifest's Python name are both
# unfetchable through any MCP tool, and a caller sent there is sent nowhere.
# They cite ``process_ir_authoring`` entry ids instead, which resolve through
# ``get_schema_template``.
_REMEDIATION = {
    # ``category='node'`` was WRONG and shipped: a node entry is categorised by
    # what it does (control, connector, state, terminal, ...), so there is no
    # "node" category to filter on and the remediation was unfollowable. The
    # facets a bare call returns list every valid node_kind, and the code's own
    # entry always resolves — neither needs the caller to guess a value.
    PROCESS_IR_SCHEMA_UNKNOWN_NODE: (
        "Use one of the ProcessIRV1 node kinds published by "
        "get_schema_template(schema_name='ProcessIRV1'). A bare "
        "get_schema_template(schema_name='process_ir_authoring') lists every "
        "valid node_kind in its facets; pass one of those values as node_kind to "
        "read that kind's authoring rules."
    ),
    PROCESS_IR_SCHEMA_UNKNOWN_FIELD: (
        "Remove the unknown field — ProcessIRV1 nodes are strict and reject extras."
    ),
    # Cites its OWN entry id rather than a node_kind the caller has to derive.
    # Two earlier wordings failed here: one shipped a literal '<kind>'
    # placeholder, and the replacement told the caller to read the kind "from
    # the path" — but the path is a JSON pointer of field names and indices, and
    # the kind is recoverable from it in only one of the three shapes this code
    # reports. An exact id needs no derivation and always resolves.
    # The PRIMARY pointer must deliver something the caller does not already
    # have. An earlier wording cited this code's own contract entry, whose only
    # prose was this same sentence — a pointer that resolves and teaches nothing
    # is not better than one that does not resolve. The bounds and the step
    # ordering are structural, so the schema is where they actually live.
    PROCESS_IR_SCHEMA_INVALID_CARDINALITY: (
        "Fix the list bound or step ordering at the referenced path. The exact "
        "bounds are in the node's own definition in "
        "get_schema_template(schema_name='ProcessIRV1'); the behavioural rules of "
        "a control-body slot are at get_schema_template("
        "schema_name='process_ir_authoring', category='placement'), and a "
        "root-sequence rule is on the node kind's own page, which get_schema_template("
        "schema_name='process_ir_authoring') returns when node_kind names that kind."
    ),
    PROCESS_IR_SCHEMA_VERSION_UNSUPPORTED: (
        "Set version to the supported ProcessIR version '1'."
    ),
    PROCESS_IR_SCHEMA_INVALID: (
        "Fix the value type/shape at the referenced path to match the ProcessIRV1 schema."
    ),
    PROCESS_IR_REFERENCE_INVALID_FORMAT: (
        "Use an exact '$ref:KEY' token (non-empty, whitespace-free key) or a literal component id."
    ),
    PROCESS_IR_REFERENCE_IDEMPOTENCY_CONTRACT_INVALID_FORMAT: (
        # SERVED REMEDIATION, and the third copy of a sentence the grammar change
        # falsified. It described a single-segment key and refused "a further
        # structured value" — which is now the only legal form, so a caller who
        # followed this remediation exactly would be refused again. Named here in
        # full because this is the sentence the one-call remediation route hands
        # back; the exact rule stays with the pattern the schema serves.
        # NO ANGLE-BRACKET PLACEHOLDERS. A served-text guard forbids them, and it
        # is right to: this string is read by an LLM caller, and a shape written
        # with brackets is one a caller can copy literally. The rule is stated in
        # words and shown by a concrete example instead.
        "Use the '$ref:' token followed by a canonical contract identifier made "
        "of the literal 'icv1' and four colon-separated segments — family, "
        "action, semantics and revision — where the first three are lower-case "
        "letters, digits or '_', and the revision is a positive integer with no "
        "leading zero. For example "
        "'$ref:icv1:rest:patch:resource_identity_upsert_static_route_same_effect:1'. "
        "A literal component id, a free-form assertion, or an identifier in any "
        "other shape is not idempotency evidence. The exact pattern is served by "
        "get_schema_template(schema_name='ProcessIRV1')."
    ),
    PROCESS_IR_CAPABILITY_UNSUPPORTED: (
        # SELF-184-37. A root sequence's mixing refusal is served under this code
        # (`process_call_root_verdict`), so a sentence names the gate and its
        # remedy. One text, served by both tables. (#189 removed the compiler's
        # listener-source rule under this code; that case is now an action
        # refusal at the endpoint's operation_ref.)
        "The referenced construct is capability-gated or unsupported in ProcessIR v1. "
        "Fetch its published state with "
        "get_schema_template(schema_name='process_ir_authoring', category='capability') — "
        "'gated' means not yet, 'unsupported' means never, and only the latter needs a "
        "different design. "
        "In a root sequence this code also refuses a process_call on one path with a "
        "connector step, because process_call_connector_mixing is gated; to author the "
        "flow now, move the connector work to its own path, or into the called process."
    ),
    PROCESS_IR_SCHEMA_BRANCH_CARDINALITY: (
        "A Branch must declare between 2 and 25 legs (the platform's documented bound)."
    ),
    PROCESS_IR_SEMANTIC_CONTROL_CONTINUATION_UNSUPPORTED: (
        # SELF-184-37: the branch/decision refusal cites its gate by name, so the
        # last sentence names it and where its state is published. Same words as
        # the compiler's table.
        "After a branch or decision, move the steps that followed it into every "
        "leg or arm — ProcessIR v1 emits no continuation after a control node. "
        "After a try_catch the same holds, with one exception: connector-scoped "
        "handlers may run in sequence, and a handler that is followed by another "
        "one ends its protected path in continue instead of a terminal. A "
        "continue anywhere else — on the last handler, on a lone handler, or as a "
        "root step — has no next region to reach and is refused. "
        "Continuation after a branch or decision is the gated capability "
        "continuation_after_branch_or_decision; its published state is at "
        "get_schema_template(schema_name='process_ir_authoring', category='capability')."
    ),
    PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY: (
        # SELF-184-37. TWO rules raise this code: slot admission, and the
        # `process_call_connector_mixing` gate on a root-to-leaf path, which keeps
        # this code by recorded #141/#175 design. The slot-only text told a mixing
        # refusal to use a kind the slot admits, about a kind the slot DOES admit.
        # Worded identically in the compiler's table, because the fact is the same
        # at both layers.
        "Use a node kind this body slot admits. The admitted set for each slot is "
        "published at "
        "get_schema_template(schema_name='process_ir_authoring', category='placement'); "
        "a kind absent from a slot is rejected, so absence is the rule, not an omission. "
        "This code also refuses a process_call and a connector step on one "
        "root-to-leaf path, even where the slot admits both kinds, because "
        "process_call_connector_mixing is gated — its published state is at "
        "get_schema_template(schema_name='process_ir_authoring', category='capability'). "
        "For that refusal, move the connector work to its own path, or into the "
        "called process."
    ),
    PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED: (
        "Author the process call as the TERMINAL of its path and remove whatever "
        "followed it — a call whose child returns no documents ends the path, so a "
        "trailing stop is not needed and cannot be emitted. A call that must hand "
        "control onward needs its child's return-document shapes bound to it; that "
        "capability is published as process_call_return_path_binding at "
        "get_schema_template(schema_name='process_ir_authoring', category='capability')."
    ),
    # Correction batch 25, the sibling sweep of QA-184-s1-r24-01: this text used to key its
    # hand-off answer on "when the refusal names the call itself", and every prefix refusal
    # names the call too (a catch body's recovery prefix is refused at the call's own
    # terminal). What tells the hand-off refusal apart is its MESSAGE: every prefix and root
    # verdict serves a message naming its rule, and only lineage's hand-off check serves this
    # table's own message, which the answer below quotes from the constant it is built from.
    #
    # Correction batch 26 (QA-184-s1-r25-01) fixes the citation that sentence carried, which
    # predates batch 25 and which batch 25 kept: `category='placement'` publishes the node
    # kinds each `(context, slot)` admits AS A STEP — a strict superset that names
    # `connector_call`, never an attested predecessor, and that mentions prefixes nowhere. An
    # author who followed it was refused again, by the connector-mixing gate under a different
    # code. The attested predecessors are named on the `node.process_call` entry's ordering
    # rules, which is the page this text already cites for the hand-off, so it is cited here too.
    PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED: (
        "Follow the rule the message names. In a branch leg or a decision true-arm, the "
        "steps before a process call must end on a direct predecessor that live captures "
        "attest for that context; those attested predecessors are named in the ordering "
        "rules at get_schema_template(schema_name='process_ir_authoring', "
        "node_kind='process_call'). A "
        "catch body's recovery call admits only notify steps before it; a root sequence "
        "admits no step before its call, so move such a prefix into a branch leg; and no "
        "other body admits any. When "
        "the message says only that " + _PLACEMENT_HAND_OFF_MESSAGE + ", the placement "
        "is admitted and the hand-off is what fails: native work on this path before the "
        "call — the step in front of it, or, in a Data Passthrough process, work before "
        "the Branch or Decision around it — is admitted only into a Data Passthrough child "
        "whose ProcessIR this request carries, called wait=true, that states the profile "
        "of everything it consumes; see "
        "get_schema_template(schema_name='process_ir_authoring', node_kind='process_call')."
    ),
    PROCESS_IR_SEMANTIC_NESTING_LIMIT: (
        # QA-184-s1-r17-01: this served the constant's NAME, which no served page
        # resolves, while the message already stated the number. The bound is
        # formatted from the constant when the table is built, so it cannot drift
        # from the rule. Same words as the compiler's table.
        "Reduce Branch/Decision nesting to at most {0} levels, or move the deeper "
        "routing into a subprocess. This is a ProcessIR v1 compiler bound, not a "
        "Boomi platform limit.".format(PROCESS_IR_V1_MAX_CONTROL_DEPTH)
    ),
    PROCESS_IR_SCHEMA_RETRY_COUNT: (
        "Use an integer from 0 through 5 for the retry count (the platform's own "
        "documented bound), or omit retry entirely for no retry."
    ),
    PROCESS_IR_CAPABILITY_ERROR_SCOPE_UNSUPPORTED: (
        # SELF-184-37: the try-body shape rules raise this code at both layers and
        # the text named none of them; the compiler also raises it when a step
        # follows a try_catch. One text covers every rule raising the code, and the
        # compiler's table serves the same words.
        "Use a supported error scope in its verified placement: a process scope as "
        "the sole root step, a connector scope as the last step of a "
        "connector-call sequence, or connector scopes throughout a serialized "
        "chain of handlers; outside such a chain, no step may follow a try_catch. "
        "Shape the try body for its scope and end it in its terminal: a "
        "process-scoped body begins with the connector_call that produces the "
        "flow's documents, and a connector-scoped body is optional set_ddp/set_dpp "
        "steps followed by exactly the one connector_call it protects. See "
        "get_schema_template(schema_name='process_ir_authoring', node_kind='try_catch')."
    ),
    PROCESS_IR_SEMANTIC_CATCH_UNTERMINATED: (
        "End the catch body with a stop, an exception, a staging cache_put, or a "
        "process_call that hands the caught document to a recovery process — "
        "every caught document must reach a terminal."
    ),
    PROCESS_IR_SEMANTIC_RECOVERY_PROCESS_CALL_INVALID: (
        "Author the recovery call with wait=true and abort_on_error=true. abort_on_error defaults to false, so it must be written explicitly: the parent has to observe a failed hand-off rather than complete over it."
    ),
    PROCESS_IR_SCHEMA_LISTENER_CONNECTION_FORBIDDEN: (
        "Remove connection_ref from the listener and author only its operation_ref. "
        "See get_schema_template(schema_name='process_ir_authoring', "
        "node_kind='listener')."
    ),
    PROCESS_IR_CAPABILITY_LISTENER_COMPOSITION_UNSUPPORTED: (
        "Remove the named step from the listener flow. A listener flow admits "
        "linear steps followed by a target and a stop, or connector_call steps "
        "ending on a call before a stop — see "
        "get_schema_template(schema_name='process_ir_authoring', "
        "node_kind='listener')."
    ),
    # Generated from the refused-namespace contract (#197), written inside the table so the
    # served-text census reads it as table text.
    PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED: (
        "Replace this track operand with a process operand (value_type='process'): set "
        "name to the bare process property name and carry over default_value if one was "
        "supplied. A track property_id in the "
        + decision_track_refused_spellings()
        + " namespace, in any letter case, never resolves at runtime. See "
        "get_schema_template(schema_name='process_ir_authoring', "
        "authoring_entry_id='capability.decision_process_operand')."
    ),
}

_CUSTOM_ERROR_CODES = {
    "process_ir_reference_invalid_format": PROCESS_IR_REFERENCE_INVALID_FORMAT,
    # #155 slice D — its own code, so a refusal says WHICH grammar was broken. A
    # bare pattern mismatch would degrade to the generic schema-invalid tail.
    "process_ir_reference_idempotency_contract_invalid_format": (
        PROCESS_IR_REFERENCE_IDEMPOTENCY_CONTRACT_INVALID_FORMAT
    ),
    "process_ir_capability_unsupported": PROCESS_IR_CAPABILITY_UNSUPPORTED,
    "process_ir_schema_invalid_cardinality": PROCESS_IR_SCHEMA_INVALID_CARDINALITY,
    # #141
    "process_ir_semantic_control_continuation_unsupported": (
        PROCESS_IR_SEMANTIC_CONTROL_CONTINUATION_UNSUPPORTED
    ),
    "process_ir_capability_node_not_allowed_in_body": (
        PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY
    ),
    "process_ir_semantic_nesting_limit": PROCESS_IR_SEMANTIC_NESTING_LIMIT,
    # #142
    "process_ir_capability_error_scope_unsupported": (
        PROCESS_IR_CAPABILITY_ERROR_SCOPE_UNSUPPORTED
    ),
    "process_ir_semantic_catch_unterminated": PROCESS_IR_SEMANTIC_CATCH_UNTERMINATED,
    # #156
    "process_ir_semantic_recovery_process_call_invalid": (
        PROCESS_IR_SEMANTIC_RECOVERY_PROCESS_CALL_INVALID
    ),
    "process_ir_schema_invalid": PROCESS_IR_SCHEMA_INVALID,
    # #197: a lone surrogate anywhere in a validated document.
    PROCESS_IR_UNENCODABLE_STRING_ERROR_TYPE: PROCESS_IR_SCHEMA_INVALID,
    # #175
    "process_ir_capability_process_call_return_path_binding_unsupported": (
        PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED
    ),
    # #184
    "process_ir_capability_process_call_placement_unsupported": (
        PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED
    ),
    # #158
    "process_ir_capability_listener_composition_unsupported": (
        PROCESS_IR_CAPABILITY_LISTENER_COMPOSITION_UNSUPPORTED
    ),
    # #197
    "process_ir_capability_decision_track_process_unsupported": (
        PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED
    ),
}

_MESSAGES = {
    PROCESS_IR_SCHEMA_UNKNOWN_NODE: "unknown node kind or discriminator tag",
    PROCESS_IR_SCHEMA_UNKNOWN_FIELD: "unknown field on a strict ProcessIRV1 node",
    PROCESS_IR_SCHEMA_INVALID_CARDINALITY: "list bound or step-ordering rule violated",
    PROCESS_IR_SCHEMA_VERSION_UNSUPPORTED: "unsupported or missing ProcessIR document version",
    PROCESS_IR_SCHEMA_INVALID: "value does not match the strict ProcessIRV1 schema",
    PROCESS_IR_REFERENCE_INVALID_FORMAT: "malformed opaque component reference",
    PROCESS_IR_REFERENCE_IDEMPOTENCY_CONTRACT_INVALID_FORMAT: (
        "malformed idempotency-contract reference"
    ),
    PROCESS_IR_CAPABILITY_UNSUPPORTED: "capability-gated or unsupported construct requested",
    PROCESS_IR_SCHEMA_BRANCH_CARDINALITY: "branch leg count is outside the 2-25 bound",
    PROCESS_IR_SEMANTIC_CONTROL_CONTINUATION_UNSUPPORTED: (
        "continuation after a branch or decision is not supported"
    ),
    PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY: (
        "this node kind is not admitted in this control-body slot"
    ),
    PROCESS_IR_SEMANTIC_NESTING_LIMIT: "control nesting exceeds the ProcessIR v1 depth bound",
    PROCESS_IR_SCHEMA_RETRY_COUNT: "retry count is outside the 0-5 bound or is not an integer",
    PROCESS_IR_CAPABILITY_ERROR_SCOPE_UNSUPPORTED: (
        "unsupported error scope or error-scope placement"
    ),
    PROCESS_IR_SEMANTIC_CATCH_UNTERMINATED: "the catch body does not reach a terminal",
    PROCESS_IR_SEMANTIC_RECOVERY_PROCESS_CALL_INVALID: "a recovery process_call is not authored wait=true and abort_on_error=true",
    PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED: (
        "a process call may not be followed by another node in ProcessIR v1"
    ),
    PROCESS_IR_CAPABILITY_PROCESS_CALL_PLACEMENT_UNSUPPORTED: _PLACEMENT_HAND_OFF_MESSAGE,
    PROCESS_IR_SCHEMA_LISTENER_CONNECTION_FORBIDDEN: (
        "a listener authors only its operation — connection_ref is not accepted"
    ),
    PROCESS_IR_CAPABILITY_LISTENER_COMPOSITION_UNSUPPORTED: (
        "this construct is not admitted in a listener flow"
    ),
    PROCESS_IR_CAPABILITY_DECISION_TRACK_PROCESS_UNSUPPORTED: _MESSAGES_DECISION_TRACK_PROCESS,
}


def _diagnostic(code: str, path: Tuple[Any, ...], *, message: Optional[str] = None) -> ProcessIRDiagnostic:
    return ProcessIRDiagnostic(
        code=code,
        path=_json_pointer(path),
        message=message or _MESSAGES[code],
        remediation=_REMEDIATION[code],
    )


# The non-list union fields whose loc is followed by a discriminator tag.
# ``idempotency`` (#142) is a non-list tagged union field, so its tag element is
# stripped the same way — a diagnostic must point at ``/idempotency``, not at
# ``/idempotency/key_reference``, which does not exist in the authored JSON.
_UNION_FIELD_NAMES = frozenset({"left", "right", "terminal", "idempotency"})


def _loc_to_path(loc: Tuple[Any, ...], *, keep_last: bool = False) -> Tuple[Any, ...]:
    """Strip discriminator-tag loc elements so the pointer matches authored JSON.

    A tag element only ever directly follows a union position — a list index
    (``steps``/``source_values`` items) or a non-list union field (``left``/
    ``right``/``terminal``) — so only those positions are stripped; a FIELD
    that merely shares a tag's name (e.g. ``map_ref.map_ref``) is preserved.
    ``keep_last`` preserves the final element verbatim (the offending key of an
    extra_forbidden error) even when it sits in a strippable position.
    """
    body, tail = (loc[:-1], loc[-1:]) if keep_last and loc else (loc, ())
    kept = []
    for i, part in enumerate(body):
        if (
            isinstance(part, str)
            and part.lower() in _DISCRIMINATOR_TAGS
            and i > 0
            and (isinstance(body[i - 1], int) or body[i - 1] in _UNION_FIELD_NAMES)
        ):
            continue
        kept.append(part)
    return tuple(kept) + tail


def _translate_pydantic_error(error: Mapping[str, Any]) -> ProcessIRDiagnostic:
    """Map one pydantic error dict to a deterministic, secret-free diagnostic.

    Never propagates pydantic 'input'/'ctx'/'msg' content for non-custom
    errors — messages are the static table above.
    """
    err_type = str(error.get("type") or "")
    loc = tuple(error.get("loc") or ())
    path = _loc_to_path(loc, keep_last=err_type == "extra_forbidden")
    last = loc[-1] if loc else None

    if err_type in _CUSTOM_ERROR_CODES:
        code = _CUSTOM_ERROR_CODES[err_type]
        # Custom messages are static strings raised by OUR validators (never
        # authored values), so surfacing them keeps diagnostics actionable.
        message = str(error.get("msg") or _MESSAGES[code])
        # #175: a validator that knows WHICH node offended says so through the
        # error context, because a model-level validator's own loc is the model.
        # The segments are our own literals and integers — never authored values
        # — so appending them cannot leak payload into a pointer.
        offending = (error.get("ctx") or {}).get("offending_path") or ()
        if offending:
            path = _loc_to_path(loc + tuple(offending))
        return _diagnostic(code, path, message=message)

    # #142: the retry bound and the scope literal get their own codes, checked
    # BEFORE the generic tails below so a range/type failure on `/retry/count`
    # never falls through to the catch-all cardinality or invalid-value code.
    # ``_pointer_endswith`` works on the AUTHORED pointer, so a discriminator tag
    # in the raw loc cannot hide the match.
    pointer = _json_pointer(path)
    if pointer.endswith("/retry/count"):
        # Covers ge/le violations, non-integer types, AND a `retry` object with no
        # `count` at all (pydantic reports that as `missing` at .../retry/count).
        return _diagnostic(PROCESS_IR_SCHEMA_RETRY_COUNT, path)
    if err_type == "literal_error" and pointer.endswith("/scope"):
        return _diagnostic(PROCESS_IR_CAPABILITY_ERROR_SCOPE_UNSUPPORTED, path)
    # #178: ABSENT and EXPLICITLY NULL are the same defect — the catch body does
    # not reach a terminal — but pydantic reports them differently, and only the
    # absent form was matched here. That mattered once the compile entry started
    # re-parsing a dumped model: `model_dump` renders a mutated-away terminal as
    # `"terminal": null` with the key PRESENT, so the error arrives as
    # `model_attributes_type` and this branch never fired, degrading a named
    # served code to the generic `PROCESS_IR_SCHEMA_INVALID`. Measured.
    #
    # The discriminator is the INPUT, not the error type: `"terminal": 42`
    # reports the SAME `model_attributes_type` and is a different defect — a
    # wrong-typed terminal, not a missing one — so it must keep its schema error
    # rather than be relabelled "does not reach a terminal". Measured both ways.
    if (
        err_type == "missing"
        or (err_type == "model_attributes_type" and error.get("input") is None)
    ) and (
        pointer.endswith("/catch_body") or pointer.endswith("/catch_body/terminal")
    ):
        return _diagnostic(PROCESS_IR_SEMANTIC_CATCH_UNTERMINATED, path)

    if err_type == "extra_forbidden":
        # #158: a connection on a listener is a named mistake, not an unknown
        # field. Matched on the IMMEDIATE OWNER tag, as the gated keys below are,
        # so a `connection_ref` on any other node keeps its own diagnosis.
        if last == "connection_ref" and len(loc) >= 2 and loc[-2] == "listener":
            return _diagnostic(PROCESS_IR_SCHEMA_LISTENER_CONNECTION_FORBIDDEN, path)
        if (
            isinstance(last, str)
            and last in _GATED_EXTRA_KEYS
            and "cache_get" in loc
        ):
            return _diagnostic(
                PROCESS_IR_CAPABILITY_UNSUPPORTED,
                path,
                message="keyed/indexed cache retrieval is capability-gated in ProcessIR v1",
            )
        # #142: a named construct this version does not author, on an error-scope
        # or connector-call node. Report the capability gate, not "unknown field".
        #
        # Matched against the IMMEDIATE OWNER — the discriminator tag directly
        # preceding the offending key — not against the whole loc. A membership
        # test would also fire for a node NESTED inside a try_catch: a catch-body
        # `message` carrying a stray `backoff` has `try_catch` in its loc as an
        # ancestor, and would then be told to consult the capability manifest
        # about a field that is simply an unknown field on a Message.
        #
        # ``retry`` is an owner too, and NOT an afterthought: the natural way to
        # ask for a backoff is ``retry: {"count": 1, "backoff": 10}``, whose
        # owner is the retry policy object rather than the handler. Recognising
        # only the handler would send the single most likely authoring attempt to
        # the generic unknown-field code, which is precisely the path that most
        # needs to name the capability gate. ``retry`` is unambiguous here — it
        # exists only as a Try/Catch's policy object.
        if (
            isinstance(last, str)
            and last in _GATED_TRY_CATCH_EXTRA_KEYS
            and len(loc) >= 2
            and loc[-2] in ("try_catch", "connector_call", "retry")
        ):
            return _diagnostic(
                PROCESS_IR_CAPABILITY_UNSUPPORTED,
                path,
                message=(
                    "this error-handling construct is capability-gated or unsupported "
                    "in ProcessIR v1"
                ),
            )
        return _diagnostic(PROCESS_IR_SCHEMA_UNKNOWN_FIELD, path)

    if err_type in ("union_tag_invalid", "union_tag_not_found"):
        ctx = error.get("ctx") or {}
        tag = str(ctx.get("tag") or "")
        if tag in _GATED_UNION_TAGS:
            return _diagnostic(
                PROCESS_IR_CAPABILITY_UNSUPPORTED,
                path,
                message="the requested discriminator tag is capability-gated in ProcessIR v1",
            )
        # #141: a KNOWN node kind rejected inside a control body is a body-slot
        # capability failure, not an unknown node. Telling a caller that
        # ``process_call`` is an "unknown node kind" when it is a documented kind
        # they used in the wrong slot sends them to fix the wrong thing. A
        # genuinely unknown tag keeps the unknown-node code.
        # #142: ``idempotency`` is a tagged union that is NOT a body slot, so a
        # failure beneath it must be excluded here. Its tag vocabulary
        # (``verified_action``/``key_reference``) is disjoint from the node kinds,
        # but a caller who writes ``{"kind": "message"}`` there hits a tag that IS
        # a node kind while sitting inside a try/catch body loc — and would be
        # told "message is not admitted in this control-body slot", which is both
        # the wrong diagnosis and, since Message IS admitted there, self-
        # contradictory.
        if (
            tag in _NODE_KIND_TAGS
            and "idempotency" not in loc
            and any(part in _BODY_LOC_SEGMENTS for part in loc)
        ):
            # #175: ``process_call`` in a body STEP slot is the pre-#175 authoring
            # of a continuation, not a caller reaching for a kind this slot never
            # admitted. It IS admitted here — in the terminal slot — so the
            # generic body-placement message ("not admitted in this slot") would
            # be actively misleading, and its remediation would send the caller to
            # the placement table to discover the kind is listed after all. Give
            # it the dedicated code, whose remediation says the actual fix: make
            # the call the terminal and drop what followed it.
            #
            # Checked here rather than in a `mode="before"` validator because the
            # discriminated union rejects the tag before any model validator runs,
            # so this translation is the only place that still knows the tag.
            #
            # Scoped to the bodies that actually admit a terminal call — a Branch
            # leg and a Decision TRUE arm. The INNERMOST enclosing body decides,
            # so this reads the LAST body segment rather than asking whether one
            # appears anywhere: a Branch nested under a FALSE arm is still a
            # Branch leg. A Decision FALSE arm and the Try/Catch bodies admit no
            # call in any slot, so they keep the body-placement code, which for
            # them is the true diagnosis.
            innermost = next(
                (part for part in reversed(loc) if part in _BODY_LOC_SEGMENTS), None
            )
            if (
                tag == "process_call"
                and loc[-2:-1] == ("steps",)
                # #156 added `catch_body` to this set for the same reason the
                # first two are here: the slot now ADMITS a process_call (in its
                # terminal), so a call authored in `steps` is a caller who chose
                # the wrong SLOT, not a caller who chose a kind the body refuses.
                # Serving the body-placement code there told them the kind was
                # inadmissible, which is no longer true and pointed at no fix.
                # A Decision FALSE arm and the TRY body still admit no call in
                # any slot, so they keep the body-placement code.
                and innermost in ("legs", "true_arm", "catch_body")
            ):
                return _diagnostic(
                    PROCESS_IR_CAPABILITY_PROCESS_CALL_RETURN_PATH_BINDING_UNSUPPORTED,
                    path,
                    message=PROCESS_CALL_STEP_FORM_MESSAGE,
                )
            return _diagnostic(
                PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY,
                path,
                message="this node kind is not admitted in this control-body slot",
            )
        return _diagnostic(PROCESS_IR_SCHEMA_UNKNOWN_NODE, path)

    if err_type in ("too_short", "too_long"):
        # #141: a Branch's 2-25 leg bound gets its own code. Keyed on the LAST
        # authored token being ``legs`` so only the Branch bound is re-pointed —
        # every other list bound (``steps``, ``source_values``, ...) keeps
        # PROCESS_IR_SCHEMA_INVALID_CARDINALITY exactly as before.
        if last == "legs":
            return _diagnostic(PROCESS_IR_SCHEMA_BRANCH_CARDINALITY, path)
        return _diagnostic(PROCESS_IR_SCHEMA_INVALID_CARDINALITY, path)

    return _diagnostic(PROCESS_IR_SCHEMA_INVALID, path)


def _walk_controls(node: Any, path: Tuple[Any, ...], depth: int, connector_above: bool) -> None:
    """One walk enforcing both whole-document control rules, with exact paths.

    * control depth <= ``PROCESS_IR_V1_MAX_CONTROL_DEPTH`` on any root-to-leaf path;
    * no ``process_call`` sharing a path with a connector.

    Both are PATH properties, so both need the walk; doing them together keeps a
    single traversal and one definition of "on this path".
    """
    kind = getattr(node, "kind", None)
    # ``try_catch`` (#142) is deliberately NOT walked here, and that is a
    # consequence of its unions rather than an oversight: it admits no control
    # node in either body and cannot nest, so it can neither deepen a control
    # chain nor put a ProcessCall on a connector's path. Both invariants this
    # walk enforces are therefore unreachable through it.
    if kind not in ("branch", "decision"):
        return
    depth += 1
    if depth > PROCESS_IR_V1_MAX_CONTROL_DEPTH:
        raise ProcessIRValidationError([
            _diagnostic(
                PROCESS_IR_SEMANTIC_NESTING_LIMIT,
                path,
                message=(
                    "branch/decision nesting exceeds the ProcessIR v1 maximum control "
                    "depth of {0} (a compiler bound, not a Boomi platform limit)".format(
                        PROCESS_IR_V1_MAX_CONTROL_DEPTH
                    )
                ),
            )
        ])

    if kind == "branch":
        bodies = [
            (leg.steps, leg.terminal, path + ("legs", index))
            for index, leg in enumerate(node.legs)
        ]
    else:
        bodies = [
            (node.true_arm.steps, node.true_arm.terminal, path + ("true_arm",)),
            (node.false_arm.steps, node.false_arm.terminal, path + ("false_arm",)),
        ]

    for steps, terminal, body_path in bodies:
        kinds = [step.kind for step in steps]
        # #175: the call moved to the TERMINAL slot, so the ancestor half of the
        # mixing gate has to look there too. Checking only ``steps`` would leave
        # `source -> branch -> leg(terminal=process_call)` accepted — a connector
        # genuinely upstream of a call on the same root-to-leaf path, which is
        # exactly what this gate exists to refuse.
        if connector_above:
            if "process_call" in kinds:
                offending = body_path + ("steps", kinds.index("process_call"))
            elif getattr(terminal, "kind", None) == "process_call":
                offending = body_path + ("terminal",)
            else:
                offending = None
            if offending is not None:
                raise ProcessIRValidationError([
                    _diagnostic(
                        PROCESS_IR_CAPABILITY_NODE_NOT_ALLOWED_IN_BODY,
                        offending,
                        message=(
                            "a process_call may not share a root-to-leaf path with a "
                            "connector step — a connector runs upstream of this body "
                            "(process_call_connector_mixing is gated)"
                        ),
                    )
                ])
        connector_here = (
            connector_above
            or any(k in _CONNECTOR_KINDS for k in kinds)
            or getattr(terminal, "kind", None) in _CONNECTOR_KINDS
        )
        _walk_controls(terminal, body_path + ("terminal",), depth, connector_here)


def _check_whole_document_rules(ir: "ProcessIRV1") -> None:
    root_kinds = [step.kind for step in ir.body.steps]
    connector_at_root = any(k in _CONNECTOR_KINDS for k in root_kinds)
    for index, step in enumerate(ir.body.steps):
        _walk_controls(step, ("body", "steps", index), 0, connector_at_root)


def assert_process_ir_v1_type_faithful(ir: "ProcessIRV1") -> None:
    """Refuse a model whose RUNTIME values contradict its own declared types.

    #178. ``ProcessIRV1`` is exported, mutable, and NOT validate-on-assignment
    (``model_config`` sets only ``extra="forbid"``), so ``node.text = datetime(...)``
    succeeds and leaves a ``str`` field holding a ``datetime``.

    That matters because ``model_dump(mode="json")`` is COERCIVE: it renders the
    ``datetime`` as an ISO string and ``bytes`` as text, so the document handed to
    the parser is already repaired and the parser accepts it — while the same raw
    value passed to ``parse_and_compile_process_ir_v1`` is refused. Two public
    entry points, two answers, which is exactly the class #178 exists to close.
    Measured at `818e0da`: `datetime` -> ``'2020-01-01T00:00:00'`` and
    `bytes` -> ``'abc'``, both accepted after the json dump.

    The check is the PARSER ITSELF, run against the RAW state — never a stricter
    rule of this function's own. An earlier revision used
    ``model_validate(..., strict=True)`` here, and QA measured the consequence: it
    refused ``bytes``, which ``parse_process_ir_v1`` ACCEPTS (pydantic lax-coerces
    ``bytes`` to ``str``). That made the two public entry points disagree on
    ``bytes`` where they had previously agreed — a second copy of a rule diverging
    from its authority, which is the DC-175-E mechanism this whole slice exists to
    remove. Mirroring the parser is the point; exceeding it reintroduces the defect
    in a new place.

    So: ``datetime`` is refused because the parser refuses it, and ``bytes`` is
    accepted because the parser accepts it. Measured both ways at `818e0da`.
    Diagnostics are the parser's own, carrying a real JSON pointer
    (``/body/steps/1/text``) rather than a bare refusal.
    """
    parse_process_ir_v1(raw_process_ir_payload(ir))


def raw_process_ir_payload(ir: "ProcessIRV1") -> Any:
    """The model's RAW state as a payload, with no JSON coercion.

    ``mode="python"`` deliberately: a ``mode="json"`` dump REPAIRS a wrong-typed
    value (a ``datetime`` in a ``str`` field renders as an ISO string) and hands
    the parser an already-valid document, which is how a mutated model slipped
    past the compile-entry re-parse. ``warnings=False`` keeps the serializer from
    interpolating the authored value into a warning (AR2-01).

    A dump failure is NOT caught here, and that is deliberate. It is not a
    document defect the parser could name — it is an unexpected internal failure,
    and the caller is the layer that knows how to classify it. An earlier revision
    converted every dump exception into ``PROCESS_IR_SCHEMA_INVALID``, so the
    compile entry then served it as an ordinary parser refusal and a caller could
    not tell "your document is wrong" from "we broke". The compile entry now wraps
    this call and raises the value-free ``PROCESS_IR_COMPILE_INTERNAL`` instead.
    """
    return ir.model_dump(mode="python", warnings=False)


def parse_process_ir_v1(payload: Any) -> ProcessIRV1:
    """Parse an authored payload into a validated :class:`ProcessIRV1`.

    Raises :class:`ProcessIRValidationError` with deterministic, sorted,
    secret-free diagnostics on any failure. Order of gates: payload shape →
    secret scan → version → strict model validation.
    """
    if not isinstance(payload, dict):
        raise ProcessIRValidationError(
            [_diagnostic(PROCESS_IR_SCHEMA_INVALID, (), message="payload must be a JSON object")]
        )

    secret_path = _find_secret_shaped_key(payload)
    if secret_path is not None:
        raise ProcessIRValidationError(
            [
                _diagnostic(
                    PROCESS_IR_CAPABILITY_UNSUPPORTED,
                    secret_path,
                    message="secret-shaped key rejected — ProcessIR carries only opaque references",
                )
            ]
        )

    if payload.get("version") != PROCESS_IR_VERSION:
        raise ProcessIRValidationError(
            [_diagnostic(PROCESS_IR_SCHEMA_VERSION_UNSUPPORTED, ("version",))]
        )

    try:
        ir = ProcessIRV1.model_validate(payload)
    except ValidationError as exc:
        diagnostics = [_translate_pydantic_error(err) for err in exc.errors()]
        raise ProcessIRValidationError(diagnostics) from None

    # #141: whole-document rules that a per-model validator cannot state with a
    # useful pointer. A pydantic ``model_validator`` on ``ProcessIRV1`` attaches
    # its error to the MODEL, so a nesting or mixing failure anywhere in the tree
    # reported the document ROOT — true, and useless for finding the offending
    # node. Run here instead, walking with the authored path in hand.
    _check_whole_document_rules(ir)
    return ir


# ---------------------------------------------------------------------------
# Canonical serialization + schema
# ---------------------------------------------------------------------------


def _canonical_json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


def canonical_process_ir_json(ir: ProcessIRV1) -> str:
    """Canonical JSON: defaults and Nones included, keys sorted, list order kept.

    ``warnings=False`` for the AR2-01 reason (#178, QA round 2). This dumped a
    possibly-mutated model under pydantic's DEFAULT ``warnings=True``, so a
    wrong-typed value rendered the caller's authored content — measured, a planted
    secret verbatim — into a serializer warning on a path that also feeds artifact
    fingerprints. The flag changes no emitted byte; it only stops the warning.
    """
    return _canonical_json(ir.model_dump(mode="json", warnings=False))


def process_ir_v1_json_schema() -> dict:
    """The generated JSON Schema for :class:`ProcessIRV1` (closed unions)."""
    return ProcessIRV1.model_json_schema()


def canonical_process_ir_schema_json() -> str:
    return _canonical_json(process_ir_v1_json_schema())


# ---------------------------------------------------------------------------
# Sanitized accessors for the #146 authoring projection
# ---------------------------------------------------------------------------
#
# The projection in ``boomi_mcp.authoring.process_ir_projection`` reads these to
# build the served ``process_ir_authoring`` contract. They return plain immutable
# data — never a translator, a discriminator table, or a pydantic internal — so
# the projector cannot reach anything the schema itself does not already
# publish, and so a change here shows up in ``compiler_revision``.


def process_ir_v1_node_kinds() -> Tuple[str, ...]:
    """Every authorable node kind, plus the ``sequence`` root, sorted.

    DERIVED from the root union rather than listed, for the same reason
    ``_NODE_KIND_TAGS`` is: a hand-kept list is a second vocabulary that drifts
    from the one the models actually accept. ``sequence`` is added because it is
    a real authored kind that is not a member of ``ProcessNodeV1`` — it is the
    body, not a step — and a caller still has to author one.
    """
    return tuple(sorted(_NODE_KIND_TAGS | {"sequence"}))


def _models_reachable_from(annotation) -> Tuple[Any, ...]:
    """Every model class an annotation can hold, unwrapping containers and unions."""
    found: List[Any] = []
    pending = [annotation]
    while pending:
        current = pending.pop()
        if isinstance(current, type) and issubclass(current, BaseModel):
            found.append(current)
            continue
        args = get_args(current)
        if args:
            pending.extend(arg for arg in args if arg is not type(None))
    return tuple(found)


def _is_branchy(annotation) -> bool:
    """Could this edge be absent, or hold one of several shapes?

    A path through such an edge cannot be promised on every document of the kind,
    so a reference beneath it is reported as not-always-required.
    """
    origin = get_origin(annotation)
    if origin is Union:
        return True
    if origin in (list, tuple, set, frozenset):
        return True
    return len(_models_reachable_from(annotation)) > 1


def process_ir_v1_node_reference_paths():
    """Per node kind, the COMPONENT REFERENCES it can carry, as ``(path, required)``.

    DERIVED from the annotations, for the reason the kind list above is: the
    served contract used to carry a hand-written table of these, and a
    hand-written table is a second statement of a fact the models already own.
    It went stale exactly as predicted — #155 added an optional profile
    reference to the connector path binding and the table said nothing about it,
    so the served answer was silently incomplete about that slice's own feature.

    ``path`` is dotted from the node root with list indices elided
    (``path_binding.request_profile_ref``, ``source_values.profile_ref``), so a
    top-level reference keeps the bare field name it has always been served as.

    The walk STOPS at any nested node or body: a Branch leg's steps are their own
    kinds with their own entries, and attributing their references to the Branch
    would tell a caller that authoring a Branch requires a process reference.
    Without that rule the branch entry alone gains 22 paths. A ``seen`` guard
    rides alongside because a Branch can nest a Branch through its terminal.

    ``required`` means every valid document of this kind must carry it. It is
    False as soon as any edge on the path is optional, repeated, or one of
    several shapes — a caller who supplies such a reference is never wrong, and
    one who omits a required one always is.
    """
    models = {}
    for member in get_args(get_args(ProcessNodeV1)[0]):
        models[get_args(member.model_fields["kind"].annotation)[0]] = member
    models["sequence"] = SequenceNodeV1
    boundary = set(_NODE_KIND_TAGS) | {"sequence"}

    def walk(model, prefix, required, seen):
        for name, field_info in model.model_fields.items():
            if _is_component_ref_field(field_info):
                here = "{0}{1}".format(prefix, name)
                still = required and field_info.is_required() and not _is_branchy(
                    field_info.annotation
                )
                yield here, still
                continue
            edge_required = required and field_info.is_required() and not _is_branchy(
                field_info.annotation
            )
            for child in _models_reachable_from(field_info.annotation):
                kind_field = child.model_fields.get("kind")
                if kind_field is not None:
                    tags = get_args(kind_field.annotation)
                    if tags and tags[0] in boundary:
                        continue  # a nested node owns its own entry
                if child in seen:
                    continue
                yield from walk(
                    child, "{0}{1}.".format(prefix, name), edge_required, seen + (child,)
                )

    out = {}
    for kind, model in models.items():
        collected = {}
        for path, required in walk(model, "", True, (model,)):
            collected[path] = collected.get(path, True) and required
        out[kind] = tuple(sorted(collected.items()))
    return out


def _complete_spec_rows(messages, remediation, layer):
    """(code, message, remediation) rows, or a hard failure — never a blank field.

    #177 invariant 1. Every one of these three accessors used
    ``_MESSAGES.get(code, "")`` and served a blank field when a code was
    registered in one table and not the other, on the reasoning that "a caller
    comparing the served set against the codes they actually receive has to be
    able to see the gap". Seven compiler codes sat in that gap for four slices
    and nobody looked; three of them reached the authoring projection's summary
    slot carrying their remediation instead of a description.

    Failing closed is safe here in a way that raising from ``diagnostic()`` is
    NOT: this is the SERVING path, and its caller
    (``collect_projection_sources``) is deliberately unguarded so a source
    failure degrades to a selector reported ``unavailable`` one layer up. An
    honest "unavailable" beats a served blank. The error names offending CODES
    only — never authored content.
    """
    missing_message = sorted(set(remediation) - set(messages))
    missing_remediation = sorted(set(messages) - set(remediation))
    if missing_message or missing_remediation:
        raise ValueError(
            "{0} diagnostic registry is asymmetric: no message for {1}, "
            "no remediation for {2}".format(layer, missing_message, missing_remediation)
        )
    blank = sorted(
        code
        for code in messages
        if not (messages[code] or "").strip() or not (remediation[code] or "").strip()
    )
    if blank:
        raise ValueError(
            "{0} diagnostic registry serves a blank message or remediation "
            "for {1}".format(layer, blank)
        )
    return tuple(
        MappingProxyType(
            {
                "code": code,
                "message": messages[code],
                "remediation": remediation[code],
            }
        )
        for code in sorted(messages)
    )


def process_ir_v1_parse_diagnostic_specs() -> Tuple[Mapping[str, str], ...]:
    """(code, message, remediation) for every parse diagnostic, sorted by code.

    The messages and remediations here are STATIC strings selected by code —
    nothing is interpolated from an authored payload — which is what makes them
    safe to publish. Since #177 a code registered in one table and not the other
    is a hard failure rather than a served blank; see ``_complete_spec_rows``.
    """
    return _complete_spec_rows(_MESSAGES, _REMEDIATION, "parse")
