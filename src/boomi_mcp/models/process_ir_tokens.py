"""Platform tokens the ProcessIR models and the compiler must agree on.

ONE home for a fact both layers need. The models cannot import the compiler —
``models`` is the authoring surface and ``compiler.process_ir`` imports it, so
the dependency runs one way only — and neither may import the legacy builder
package. Before #156 the caught-error property token therefore existed as two
independent literals: ``compiler.process_ir.contracts.CAUGHT_ERROR_PROPERTY_ID``
and ``process_emitters.rendering._NOTIFY_CAUGHT_ERROR_TOKEN``. Nothing pinned
them to each other; they agreed by inspection.

#156 needs a THIRD reader — ``NotifyNodeV1`` validates that an authored message
template carries the token — and a third hand-copy of a fact whose authority is
the platform is the duplicate-authority defect class ADR-001 §6 removes. This
module is that authority: an import-safe leaf with no dependencies, which both
directions import instead of respelling.

The renderer keeps its own name for the token (it is legacy-facing and its
spelling is part of a frozen golden), but a test pins the two to equality in
both directions, so a divergence is caught rather than merely absent.
"""

#: The platform property that carries a caught error's message on a Try/Catch
#: recovery path. Boomi exposes it as a tracked property, and both the Exception
#: parameter binding and the Notify message substitution key on it.
CAUGHT_ERROR_PROPERTY_ID = "meta.base.catcherrorsmessage"

#: The display name the platform pairs with :data:`CAUGHT_ERROR_PROPERTY_ID`.
CAUGHT_ERROR_PROPERTY_NAME = "Base - Try/Catch Message"

#: The Notify message levels the platform accepts, in the platform's own order.
#:
#: A TUPLE, not a frozenset, because ``Literal[NOTIFY_LEVELS]`` needs a stable
#: order to generate a stable JSON-Schema ``enum`` — and that schema is served.
#: Readers that want set semantics build their own frozenset from it.
#:
#: This is the SECOND fact in this module, and it is here for the reason the
#: structural-fix rule gives rather than by preference. The caught-error token
#: above was one hand-copy of a platform fact; adding a canonical ``level``
#: vocabulary beside the legacy builder's ``_SUPPORTED_NOTIFY_LEVELS`` would have
#: been a second instance of the same (mechanism, runtime-authority) pair — an
#: unpinned hand-model of a Boomi contract. So both consumers now import this
#: instead of spelling the set twice.
NOTIFY_LEVELS = ("INFO", "WARNING", "ERROR")

#: The wire prefix of a dynamic PROCESS property's id (``process.<name>``).
#:
#: #197: the prefix was hand-copied in the bare-name rule, lowering, the emitter
#: registry and lineage, and the Decision refusal needs it again. The platform
#: writes a process property under this id, but a Decision reads it only through
#: the process-parameter form — a ``track`` operand carrying this prefix never
#: resolves at runtime. One spelling, imported by every reader.
DPP_PROPERTY_PREFIX = "process."


#: The property-id NAMESPACES a Decision ``track`` operand may not read (#197). A
#: CLOSED contract, pinned in both directions by
#: ``tests/test_issue_197_process_decision.py``, and every member is a live
#: measurement on the demo account (outside test mode, with a DDP-mirror control
#: taking its true arm in the same session), never an assumption:
#:
#: * ``process`` — the id the platform WRITES a dynamic process property under.
#:   Read back through a ``track`` operand it resolves to the empty value: the
#:   owner's measurement that opened #197, re-run by QA r1 (cell 4's twin).
#: * ``dynamicprocess`` — measured by #197 QA r1 cell 5: admitted at the time,
#:   always took the false arm with an empty first value.
#:
#: Matched on the text before the first ``.`` after ``strip()``, CASE-INSENSITIVELY:
#: QA r1 measured ``PROCESS.K`` taking the false arm too, so a letter-case variant
#: is the same unresolvable read, not a different id. A dynamic process property is
#: read through the ``process`` operand instead.
#:
#: Deliberately NOT an allowlist of the families that do resolve: the tree has
#: evidence for ``dynamicdocument.`` and ``meta.base.`` Decision reads only, and
#: treating every unmeasured family as unresolvable would refuse on assumption.
DECISION_TRACK_REFUSED_NAMESPACES = ("process", "dynamicprocess")


def decision_track_namespace(property_id: str) -> str:
    """The casefolded namespace of a ``track`` id: the text before its first ``.``,
    or ``""`` for an id with no namespace."""
    stripped = str(property_id or "").strip()
    head, dot, _rest = stripped.partition(".")
    return head.casefold() if dot else ""


def is_decision_track_process_id(property_id: str) -> bool:
    """Whether a Decision ``track`` operand id names a dynamic process property.

    Such an operand is refused (#197): the runtime does not resolve it, so the
    Decision never compares the property's value (measured without a
    ``default_value``: it compared as an empty value). See
    :data:`DECISION_TRACK_REFUSED_NAMESPACES` for the measured members.
    """
    return decision_track_namespace(property_id) in DECISION_TRACK_REFUSED_NAMESPACES


def decision_track_refused_spellings() -> str:
    """The refused namespaces as served text: ``'process.' or 'dynamicprocess.'``."""
    return " or ".join("'{0}.'".format(name) for name in DECISION_TRACK_REFUSED_NAMESPACES)


__all__ = (
    "CAUGHT_ERROR_PROPERTY_ID",
    "CAUGHT_ERROR_PROPERTY_NAME",
    "DECISION_TRACK_REFUSED_NAMESPACES",
    "DPP_PROPERTY_PREFIX",
    "NOTIFY_LEVELS",
    "decision_track_namespace",
    "decision_track_refused_spellings",
    "is_decision_track_process_id",
)
