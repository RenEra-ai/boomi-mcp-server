"""The closed golden-case registry: manifest row -> the bytes its producer emits.

Not a test module (underscore-prefixed), so pytest does not collect it.

WHY A REGISTRY AT ALL
---------------------
``scripts/wave_gate.py`` must render every ACTIVE golden-manifest entry TWICE,
in isolated child processes, and compare the bytes.  A pytest node id cannot
express that: the test that owns a golden may be deleted by #159/#160 while the
golden itself is still an ACTIVE ``transitional_oracle``.  Binding a manifest
row to a callable rather than to a test keeps the gate meaningful across that
transition — which is the entire point of the ``disposition`` axis.

WHO OWNS THE CASE DEFINITIONS (#165)
------------------------------------
This module OWNS every case definition, and the golden-producing test modules
consume them from here (each keeps a small alias block so its own assertions
and non-golden tests are untouched).  The direction used to be inverted — the
registry imported the producer test modules and called their helpers — which
meant deleting an owning test module made an otherwise-active golden
unrenderable: exactly the removal the ``transitional_oracle`` (#159) and
``deletion_only`` (#160) dispositions must survive.

The invariant, stated so it stays true as modules come and go: **no case input
is defined in a test module.**  Deliberately NOT stated as a module count —
#165's own issue text says "thirteen", which was the pre-inversion registry's
twelve direct imports plus one transitive, and no hand-typed tally survives the
next slice that adds or retires a module.  The checkable forms are: this file
imports zero test modules, and ``test_wave_gate_goldens.py`` renders every
active golden in a child where every ``test_*`` module is unimportable.

Where a case input already lives in a committed JSON fixture
(``tests/fixtures/process_ir/sync_pipeline_emitter_parity_cases.json``, the
``process_ir/rich_control`` and ``process_ir/error_handling`` documents, the
``recipe_parity`` baseline spec dumps, ``examples/m11``), the JSON is the
definition and this module is its sole Python binding; a test module's
in-Python copy is a WITNESS, pinned by that module's own fixture-equality
test.  Import cost is measured, not estimated: see MEASURED-IMPORT-COST below.

MEASURED-IMPORT-COST
--------------------
Bare ``import _wave_gate_golden_corpus`` in a fresh child process: 0.02-0.03 s
wall (three runs; ~0.010 s of it is the import itself per ``-X importtime``).
All production imports are lazy inside the case factories, so the bare import
stays flat.  A full ``--render`` of every case active at the time in one child
(60 of them): 0.43 s wall, production builders included.  Measured 2026-08-16
on CPython 3.12 — a MEASUREMENT, so it keeps its count and its date; raw
outputs in ``docs/architecture/evidence/issue-165/measurements/``.

CONTRACT
--------
* ``CASE_REGISTRY`` is CLOSED: a manifest row names a key in this dict, never an
  arbitrary module or callable.  A row naming an unknown case is a hard error.
* ``render_golden_case`` returns RAW bytes.  No newline normalisation, no XML
  re-parse/re-serialise, no canonicalisation, and it never reads the expected
  file — a renderer that peeked at its own answer would prove nothing.
* No renderer hands a module-level container — or a container nested inside one
  — to production code by reference: shared inputs are COPIED first (deeply
  where they nest; a flat dict of scalars is equivalently served by
  ``dict(...)`` / ``{**...}``), so one case cannot perturb another through a
  mutated module-level fixture. Both halves are asserted rather than described,
  in ``test_wave_gate_goldens.py``: the ANTECEDENT (every argument a corpus
  function receives AND every value it returns during a full render is checked,
  by identity, against every container reachable from module state) and the
  CONSEQUENCE (rendering every case leaves module state unchanged). The
  consequence alone was green with the copies removed, which is why the
  antecedent exists. The antecedent's bound, measured rather than assumed: it
  sees the corpus's own function boundary (since #159 S2 the three ``recipe:*``
  cases cross it too: their typed requests are built by corpus functions from
  copied module constants), and state reaching
  production without crossing that boundary — or becoming module state during a
  render — is out of its reach. That is an accepted limitation, not tracked work:
  no such leak exists today, and every in-tree protective copy is individually pinned.
* Per-section import SPELLING is load-bearing.  This repo has a bare/``src.``
  dual-module hazard: importing the other spelling yields a DIFFERENT class
  object.  Each section below imports its builders with the SAME spelling the
  owning test module uses, so the golden pins the object the tests exercise.
"""

from __future__ import annotations

import argparse
import base64
import copy
import hashlib
import json
import sys
from pathlib import Path

_HERE = Path(__file__).resolve().parent
_ROOT = _HERE.parent


def _bootstrap_sys_path():
    """Make the repo importable exactly the way pytest makes it importable.

    pytest (rootdir mode, no ``__init__.py`` in ``tests/``) prepends each test
    file's own directory to ``sys.path``.  The render child runs OUTSIDE
    pytest, so it reproduces that itself: ``src`` for the bare spelling,
    the repo root for the ``src.``-prefixed spelling.
    """
    for candidate in (_ROOT / "src", _ROOT, _HERE, _HERE / "patterns"):
        text = str(candidate)
        if text not in sys.path:
            sys.path.insert(0, text)


_bootstrap_sys_path()

RENDERERS = ("process-component-v1", "process-xml-v1", "component-xml-v1")


# ---------------------------------------------------------------------------
# A. ProcessFlowBuilder cases (consumed by tests/test_process_flow_builder.py)
# ---------------------------------------------------------------------------

PFB_DB_CONN_ID = "11111111-1111-1111-1111-111111111111"
PFB_DB_OP_ID = "22222222-2222-2222-2222-222222222222"
PFB_REST_CONN_ID = "33333333-3333-3333-3333-333333333333"
PFB_REST_OP_ID = "44444444-4444-4444-4444-444444444444"

PFB_DATAPROCESS_GROOVY_SCRIPT = (
    "import java.util.Properties;\n"
    "import java.io.InputStream;\n"
    "\n"
    "for( int i = 0; i < dataContext.getDataCount(); i++ ) {\n"
    "    InputStream is = dataContext.getStream(i);\n"
    "    Properties props = dataContext.getProperties(i);\n"
    "    dataContext.storeStream(is, props);\n"
    "}"
)

PFB_JSON_PROFILE_ID = "55555555-5555-5555-5555-555555555555"
PFB_XML_PROFILE_ID = "66666666-6666-6666-6666-666666666666"
PFB_JSON_LINK_NAME = "ArrayElement1 (Root/Object/samplearray/samplearray/ArrayElement1)"
PFB_XML_LINK_NAME = "Group (Envelope/Body/Groups/Group)"

PFB_DOCCACHE_ID = "8540619c-9f1e-4832-9b1a-5128c399aa52"

PFB_REST_CONN_ID_2 = "55555555-5555-5555-5555-555555555555"
PFB_REST_OP_ID_2 = "66666666-6666-6666-6666-666666666666"

PFB_REST_B_CONN_ID = "55555555-5555-5555-5555-555555555555"
PFB_REST_B_OP_ID = "66666666-6666-6666-6666-666666666666"
PFB_SEQ_GROOVY = "dataContext.storeStream(is, props);"


def pfb_base_config(**overrides):
    cfg = {
        "process_kind": "database_to_api_sync",
        "source": {
            "connector_type": "database",
            "connection_id": PFB_DB_CONN_ID,
            "operation_id": PFB_DB_OP_ID,
            "action_type": "Get",
        },
        "transform": {"mode": "passthrough"},
        "target": {
            "connector_type": "rest",
            "connection_id": PFB_REST_CONN_ID,
            "operation_id": PFB_REST_OP_ID,
            "action_type": "POST",
        },
    }
    cfg.update(overrides)
    return cfg


def pfb_dataprocess_config(steps=None, label="Tag documents", **overrides):
    transform = {"mode": "dataprocess", "label": label}
    transform["steps"] = (
        steps
        if steps is not None
        else [{"operation": "custom_scripting", "script": PFB_DATAPROCESS_GROOVY_SCRIPT}]
    )
    return pfb_base_config(transform=transform, **overrides)


def pfb_split_step(profile_type="json", profile_id=None, key=None, name=None, **extra):
    step = {
        "operation": "split_documents",
        "profile_type": profile_type,
        "profile_id": profile_id
        or (PFB_JSON_PROFILE_ID if profile_type == "json" else PFB_XML_PROFILE_ID),
        "link_element_key": key or ("9" if profile_type == "json" else "4"),
        "link_element_name": name
        or (PFB_JSON_LINK_NAME if profile_type == "json" else PFB_XML_LINK_NAME),
    }
    step.update(extra)
    return step


def pfb_combine_step(profile_type="json", profile_id=None, key=None, name=None, **extra):
    step = {
        "operation": "combine_documents",
        "profile_type": profile_type,
        "profile_id": profile_id
        or (PFB_JSON_PROFILE_ID if profile_type == "json" else PFB_XML_PROFILE_ID),
        "link_element_key": key or ("9" if profile_type == "json" else "4"),
        "link_element_name": name
        or (PFB_JSON_LINK_NAME if profile_type == "json" else PFB_XML_LINK_NAME),
    }
    step.update(extra)
    return step


def pfb_doccacheretrieve_config(label="Get Status Updates From Cache", **overrides):
    transform = {"mode": "doccacheretrieve", "document_cache_id": PFB_DOCCACHE_ID}
    if label is not None:
        transform["label"] = label
    transform.update(overrides.pop("transform_extra", {}))
    return pfb_base_config(transform=transform, **overrides)


def pfb_doccacheremove_config(label="Clear Status Cache", **overrides):
    transform = {"mode": "doccacheremove", "document_cache_id": PFB_DOCCACHE_ID}
    if label is not None:
        transform["label"] = label
    transform.update(overrides.pop("transform_extra", {}))
    return pfb_base_config(transform=transform, **overrides)


def pfb_branch_leg(connection_id=PFB_REST_CONN_ID_2, operation_id=PFB_REST_OP_ID_2,
                   action_type="PUT", **extra):
    leg = {
        "connector_type": "rest",
        "connection_id": connection_id,
        "operation_id": operation_id,
        "action_type": action_type,
    }
    leg.update(extra)
    return leg


def pfb_branch_config(targets=None, enabled=True, **overrides):
    branch = {"enabled": enabled,
              "targets": targets if targets is not None else [pfb_branch_leg()]}
    return pfb_base_config(branch=branch, **overrides)


def pfb_decision_block(**overrides):
    decision = {
        "comparison": "equals",
        "label": "Check Status",
        "left": {
            "value_type": "track",
            "property_id": "dynamicdocument.DDP_STATUS",
            "default_value": "",
            "property_name": "Dynamic Document Property - DDP_STATUS",
        },
        "right": {"value_type": "static", "static_value": "active"},
        "false_notify": "Decision false path: status was not active",
    }
    decision.update(overrides)
    return decision


def pfb_decision_config(decision=None, **overrides):
    return pfb_base_config(
        decision=decision if decision is not None else pfb_decision_block(), **overrides
    )


def pfb_flow_control_config(label="Batch by 10", for_each_count=10, **overrides):
    flow_control = {"enabled": True, "for_each_count": for_each_count}
    if label is not None:
        flow_control["label"] = label
    flow_control.update(overrides.pop("flow_control_extra", {}))
    return pfb_base_config(flow_control=flow_control, **overrides)


def pfb_rest_target(conn=PFB_REST_CONN_ID, op=PFB_REST_OP_ID, label="t", verb="POST"):
    return {
        "connector_type": "rest",
        "connection_id": conn,
        "operation_id": op,
        "action_type": verb,
        "label": label,
    }


def pfb_seq_config(flow_sequence, **overrides):
    return pfb_base_config(flow_sequence=flow_sequence, **overrides)


def pfb_decision_branch_config():
    """The canonical acceptance graph: Decision + Data Process on the true leg
    (-> top-level target) and a Branch whose legs each carry a Map (issue #117)."""
    return pfb_seq_config(
        [
            {
                "kind": "decision",
                "comparison": "equals",
                "left": {"value_type": "track", "property_id": "dynamicdocument.DDP_STATUS"},
                "right": {"value_type": "static", "static_value": "ACTIVE"},
                "label": "Status check",
                "true_steps": [
                    {
                        "kind": "dataprocess",
                        "label": "Tag",
                        "steps": [{"operation": "custom_scripting", "script": PFB_SEQ_GROOVY}],
                    }
                ],
                "false_steps": [
                    {
                        "kind": "branch",
                        "legs": [
                            {
                                "steps": [{"kind": "map_ref", "map_ref": "MAP-A", "label": "Map A"}],
                                "target": pfb_rest_target(label="Leg A"),
                            },
                            {
                                "steps": [{"kind": "map_ref", "map_ref": "MAP-B", "label": "Map B"}],
                                "target": pfb_rest_target(PFB_REST_B_CONN_ID, PFB_REST_B_OP_ID, "Leg B"),
                            },
                        ],
                    }
                ],
            }
        ]
    )


def pfb_cache_crud_config():
    return pfb_seq_config(
        [
            {"kind": "doccacheload", "document_cache_id": "CACHE-1", "label": "Add to cache"},
            {"kind": "doccacheretrieve", "document_cache_id": "CACHE-1", "label": "Read cache"},
            {"kind": "doccacheremove", "document_cache_id": "CACHE-1", "label": "Clear cache"},
        ]
    )


def pfb_exception_terminal_config():
    return pfb_seq_config(
        [
            {"kind": "message", "message_text": "processing", "label": "Log"},
            {
                "kind": "exception",
                "title": "Halt",
                "message_template": "halted: {1}",
                "parameter_source": "caught_error",
            },
        ]
    )


def pfb_set_properties_seq_config():
    """One set_ddp (static+profile+ddp sources) + one set_dpp (current+dpp,
    persisted) — the #121 golden graph."""
    return pfb_seq_config(
        [
            {
                "kind": "set_ddp",
                "name": "DDP_ORDER_PATH",
                "label": "Build order path",
                "source_values": [
                    {"value_type": "static", "value": "/orders/"},
                    {
                        "value_type": "profile",
                        "element_id": "7",
                        "element_name": "id (Root/Object/id)",
                        "profile_id": "77777777-7777-7777-7777-777777777777",
                        "profile_type": "profile.json",
                    },
                    {"value_type": "ddp", "property_name": "DDP_SUFFIX", "default_value": "0"},
                ],
            },
            {
                "kind": "set_dpp",
                "name": "DPP_LAST_PAYLOAD",
                "label": "Carry payload",
                "persist": True,
                "source_values": [
                    {"value_type": "current"},
                    {"value_type": "dpp", "property_name": "DPP_RUN_ID", "default_value": ""},
                ],
            },
        ]
    )


def pfb_cache_put_get_config():
    return pfb_seq_config(
        [
            {"kind": "cache_put", "document_cache_id": "CACHE-1", "label": "Stage rows"},
            {"kind": "cache_get", "document_cache_id": "CACHE-1", "label": "Read staged rows"},
        ]
    )


def _pfb_builder():
    # The ``src.`` spelling — the one tests/test_process_flow_builder.py uses.
    from src.boomi_mcp.categories.components.builders import ProcessFlowBuilder

    return ProcessFlowBuilder


def _pfb_build(config, **kwargs):
    return _pfb_builder().build(config, **kwargs)


def _case_dataprocess_groovy():
    return _pfb_build(pfb_dataprocess_config(), name="DataProcess Groovy Sync")


def _case_dataprocess_split_json():
    return _pfb_build(
        pfb_dataprocess_config(steps=[pfb_split_step("json")], label="Split orders JSON"),
        name="DataProcess Split JSON Sync",
    )


def _case_dataprocess_split_xml():
    return _pfb_build(
        pfb_dataprocess_config(steps=[pfb_split_step("xml")], label="Split groups XML"),
        name="DataProcess Split XML Sync",
    )


def _case_dataprocess_combine_json():
    return _pfb_build(
        pfb_dataprocess_config(steps=[pfb_combine_step("json")], label="Combine orders JSON"),
        name="DataProcess Combine JSON Sync",
    )


def _case_dataprocess_combine_xml():
    return _pfb_build(
        pfb_dataprocess_config(steps=[pfb_combine_step("xml")], label="Combine groups XML"),
        name="DataProcess Combine XML Sync",
    )


def _case_document_cache_retrieve():
    return _pfb_build(pfb_doccacheretrieve_config(), name="DocumentCacheRetrieve Sync")


def _case_document_cache_remove():
    return _pfb_build(pfb_doccacheremove_config(), name="DocumentCacheRemove Sync")


def _case_return_documents_terminal():
    return _pfb_build(
        pfb_base_config(return_documents={"enabled": True}),
        name="Return Documents Subprocess",
    )


def _case_branch_fanout():
    return _pfb_build(
        pfb_branch_config(), name="Branch Fanout", folder_name="Golden/Fixtures"
    )


def _case_decision_conditional():
    return _pfb_build(
        pfb_decision_config(), name="Decision Conditional", folder_name="Golden/Fixtures"
    )


def _case_flow_control_batching():
    return _pfb_build(pfb_flow_control_config(), name="FlowControl Batching Sync")


def _case_flow_sequence_decision_branch_map():
    return _pfb_build(
        pfb_decision_branch_config(), name="Flow Sequence Decision Branch Map"
    )


def _case_flow_sequence_cache_crud():
    return _pfb_build(
        pfb_cache_crud_config(), name="Flow Sequence Cache Load Retrieve Remove"
    )


def _case_flow_sequence_exception_terminal():
    return _pfb_build(
        pfb_exception_terminal_config(), name="Flow Sequence Exception Terminal"
    )


def _case_set_properties_sequence():
    return _pfb_build(
        pfb_set_properties_seq_config(), name="Flow Sequence Set Properties DDP DPP"
    )


def _case_cache_put_get_sequence():
    return _pfb_build(pfb_cache_put_get_config(), name="Flow Sequence Cache Put Get")


# ---------------------------------------------------------------------------
# B. Dynamic path (consumed by tests/test_process_flow_builder_dynamic_path.py)
# ---------------------------------------------------------------------------

def dynpath_dynamic_path():
    return {
        "ddp_name": "DDP_PATH_CLIENTS",
        "request_profile_id": "PROFILE-UUID",
        "profile_type": "profile.json",
        "segments": [
            {"type": "static", "value": "/admin/cdscm/api/v1/clients/"},
            {
                "type": "profile",
                "element_id": 3,
                "element_name": "clientId (Root/Object/clientId)",
            },
        ],
    }


def dynpath_ddp_dynamic_path():
    # A ddp/dpp-only dynamic path: no profile segment -> no request_profile_id.
    return {
        "ddp_name": "DDP_PATH_ITEMS",
        "request_profile_id": None,
        "profile_type": None,
        "segments": [
            {"type": "static", "value": "/v1/items/"},
            {"type": "ddp", "property_name": "client_id"},
            {"type": "static", "value": "/notes/"},
            {"type": "dpp", "property_name": "run_id"},
        ],
    }


def dynpath_config(*, dynamic_path=None, reliability=None):
    target = {
        "connector_type": "rest",
        "action_type": "PATCH",
        "connection_id": "CONN-UUID",
        "operation_id": "OP-UUID",
    }
    if dynamic_path is not None:
        target["dynamic_path"] = dynamic_path
    cfg = {
        "process_kind": "database_to_api_sync",
        "source": {
            "connector_type": "database",
            "action_type": "Get",
            "connection_id": "DBCONN",
            "operation_id": "DBOP",
        },
        "transform": {"mode": "map_ref", "map_ref": "MAP-UUID"},
        "target": target,
    }
    if reliability is not None:
        cfg["reliability"] = reliability
    return cfg


def dynpath_source_role_config(source_dynamic_path=None):
    """The SOURCE-role dynamic path (#96 M5.4a): a REST GET entry carrying the path binding.

    Both #100 goldens (``dynamic_path:target_profile``, ``dynamic_path:source_ddp``) are
    TARGET-side PATCH shapes — "source" in the latter names the DDP *segment* source, not the
    connector role. So no golden pinned the source ROLE, whose emitted spine differs: the Set
    Properties shape precedes the source ``connectoraction`` and the Path property rides the GET
    (``process_flow_builder.py:931-961``). #155 freezes it here, before touching the compiler, as
    the legacy-oracle parity target for the canonical source-role binding and as the #160
    differential oracle.

    Defaults to the profile-bearing path, so the frozen bytes carry BOTH the ``Path``
    ``dynamicProperties`` body and the ``parameter-profile`` attribute on a source-role shape.
    """
    if source_dynamic_path is None:
        source_dynamic_path = dynpath_dynamic_path()
    return {
        "process_kind": "database_to_api_sync",
        "source": {
            "connector_type": "rest",
            "action_type": "GET",
            "connection_id": "RCONN",
            "operation_id": "ROP",
            "dynamic_path": source_dynamic_path,
        },
        "transform": {"mode": "map_ref", "map_ref": "MAP-UUID"},
        "target": {
            "connector_type": "rest",
            "action_type": "PATCH",
            "connection_id": "CONN-UUID",
            "operation_id": "OP-UUID",
        },
    }


def _dynpath_builder():
    # The bare spelling — the one tests/test_process_flow_builder_dynamic_path.py uses.
    from boomi_mcp.categories.components.builders.process_flow_builder import (
        ProcessFlowBuilder,
    )

    return ProcessFlowBuilder


def _case_dynamic_path_target_profile():
    return _dynpath_builder().build(
        dynpath_config(dynamic_path=dynpath_dynamic_path()),
        name="Dynamic Path Profile Golden",
        folder_name="Golden/Fixtures",
    )


def _case_dynamic_path_source_ddp():
    return _dynpath_builder().build(
        dynpath_config(dynamic_path=dynpath_ddp_dynamic_path()),
        name="Dynamic Path DDP Golden",
        folder_name="Golden/Fixtures",
    )


def _case_dynamic_path_source_role_profile():
    return _dynpath_builder().build(
        dynpath_source_role_config(),
        name="Dynamic Path Source Role Golden",
        folder_name="Golden/Fixtures",
    )


def dynpath_both_sides_config():
    """The MAPPED both-sides spine (#184 A8, `EVAL-155-02`): a REST GET source and a REST PATCH
    target that BOTH carry a per-document path, with a map between them.

    Read from the committed JSON under ``tests/fixtures/process_ir/issue184/`` rather than spelled
    as a Python literal here, so the input the oracle was captured from is one file: its provenance
    (``tests/fixtures/process_ir/issue184/PROVENANCE.md``) records that it is byte-identical to the
    pre-baseline capture input. The source path composes from the run-supplied process property
    ``seed_id``; the target path reads a profile element of the MAPPED document, so its request
    profile is the map's output profile rather than the GET's.
    """
    return json.loads(
        (_HERE / "fixtures" / "process_ir" / "issue184" / "legacy_both_sides_config.json")
        .read_text(encoding="utf-8")
    )


def _case_dynamic_path_both_sides():
    return _dynpath_builder().build(
        dynpath_both_sides_config(),
        name="Dynamic Path Both Sides Golden",
        folder_name="Golden/Fixtures",
    )


# ---------------------------------------------------------------------------
# C. Scoped Try/Catch + DLQ (consumed by tests/test_process_flow_builder_trycatch_dlq.py)
# ---------------------------------------------------------------------------

DLQ_DB_CONN_ID = "11111111-1111-1111-1111-111111111111"
DLQ_DB_OP_ID = "22222222-2222-2222-2222-222222222222"
DLQ_REST_CONN_ID = "33333333-3333-3333-3333-333333333333"
DLQ_REST_OP_ID = "44444444-4444-4444-4444-444444444444"
DLQ_CACHE_ID = "55555555-5555-5555-5555-555555555555"
DLQ_PROC_ID = "66666666-6666-6666-6666-666666666666"
DLQ_MAP_ID = "88888888-8888-8888-8888-888888888888"

# Issue #89: placeholder Notify config (references the caught-error property by
# its token; the builder substitutes it for the {1} placeholder + track param).
DLQ_NOTIFY_TOKEN = "meta.base.catcherrorsmessage"
DLQ_NOTIFY_TEMPLATE = (
    "Integration catch path failed. Caught error: " + DLQ_NOTIFY_TOKEN
)
DLQ_CATCH_NOTIFY = {"level": "ERROR", "message_template": DLQ_NOTIFY_TEMPLATE}


def dlq_config(dlq, transform=None, catch_notify=None):
    cfg = {
        "process_kind": "database_to_api_sync",
        "source": {
            "connector_type": "database",
            "connection_id": DLQ_DB_CONN_ID,
            "operation_id": DLQ_DB_OP_ID,
            "action_type": "Get",
            "label": "DB extract",
        },
        "transform": transform or {"mode": "passthrough"},
        "target": {
            "connector_type": "rest",
            "connection_id": DLQ_REST_CONN_ID,
            "operation_id": DLQ_REST_OP_ID,
            "action_type": "POST",
            "label": "REST send",
        },
        "reliability": {"retry_count": 0, "dlq": dlq},
    }
    if catch_notify is not None:
        cfg["reliability"]["catch_notify"] = catch_notify
    return cfg


def dlq_connector_config(retry_count=2, transform=None, catch_notify=None, dlq=None):
    cfg = dlq_config(
        dlq or {"mode": "document_cache_ref", "document_cache_id": DLQ_CACHE_ID},
        transform=transform or {"mode": "map_ref", "map_ref": DLQ_MAP_ID},
        catch_notify=catch_notify,
    )
    cfg["reliability"]["retry_count"] = retry_count
    cfg["reliability"]["try_catch_scope"] = "connector"
    return cfg


def dlq_exc_config(catch_exception, dlq=None, catch_notify=None, retry_count=0,
                   scope="process"):
    cfg = {
        "process_kind": "database_to_api_sync",
        "source": {
            "connector_type": "database",
            "connection_id": DLQ_DB_CONN_ID,
            "operation_id": DLQ_DB_OP_ID,
            "action_type": "Get",
        },
        "transform": {"mode": "passthrough"},
        "target": {
            "connector_type": "rest",
            "connection_id": DLQ_REST_CONN_ID,
            "operation_id": DLQ_REST_OP_ID,
            "action_type": "POST",
        },
        "reliability": {
            "retry_count": retry_count,
            "try_catch_scope": scope,
            "catch_exception": catch_exception,
        },
    }
    if dlq is not None:
        cfg["reliability"]["dlq"] = dlq
    if catch_notify is not None:
        cfg["reliability"]["catch_notify"] = catch_notify
    return cfg


def _dlq_builder():
    # The ``src.`` spelling — the one tests/test_process_flow_builder_trycatch_dlq.py uses.
    from src.boomi_mcp.categories.components.builders import ProcessFlowBuilder

    return ProcessFlowBuilder


def _case_try_catch_dlq_document_cache():
    cfg = dlq_config({"mode": "document_cache_ref", "document_cache_id": DLQ_CACHE_ID})
    return _dlq_builder().build(
        cfg, name="TryCatch DLQ Golden", folder_name="Golden/Fixtures"
    )


def _case_try_catch_dlq_retry_count_2():
    cfg = dlq_retry2_case_config()
    return _dlq_builder().build(
        cfg, name="TryCatch DLQ Retry2 Golden", folder_name="Golden/Fixtures"
    )


def dlq_retry2_case_config():
    """The retry_count=2 variant — ONE definition, consumed by both the corpus
    case above and the owning test's golden assertion."""
    cfg = dlq_config({"mode": "document_cache_ref", "document_cache_id": DLQ_CACHE_ID})
    cfg["reliability"]["retry_count"] = 2
    return cfg


def _case_try_catch_dlq_error_subprocess():
    cfg = dlq_config({"mode": "error_subprocess_ref", "process_id": DLQ_PROC_ID})
    return _dlq_builder().build(
        cfg, name="TryCatch Error Subprocess Golden", folder_name="Golden/Fixtures"
    )


#: The ENVELOPE inputs for the two Notify survivor fixtures, named once.
#:
#: `name` and `folder_name` are the only envelope values that are NOT derivable
#: from the IR document — the execution profile is derived, the option bytes come
#: from it, and everything else is emitted. So they are the one place a
#: complete-file byte comparison could quietly disagree with the corpus about
#: what it is comparing against. #156's full-envelope pins read these constants
#: rather than retyping the strings, which is the difference between a shared
#: authority and the hand-copied-fact defect this repository's structural-fix
#: rule exists to stop.
NOTIFY_DLQ_GOLDEN_NAME = "TryCatch Notify DLQ Golden"
CONNECTOR_SCOPE_NOTIFY_GOLDEN_NAME = "Connector Scope DLQ Golden"
NOTIFY_GOLDEN_FOLDER_NAME = "Golden/Fixtures"


#: #159 S0 (ARCH-156-r2-06a): the two Notify survivors render through the
#: COMPILE-GATED canonical route — parse -> unit envelope ->
#: ``build_materialization_plan`` (which owns ``compile_process_ir_v1``) -> late
#: binding -> ``materialize_canonical_process_xml`` — not the legacy builder.
#:
#: The documents and symbols live HERE, not in the test module that used to own
#: them: every active golden must render with all ``test_*`` modules unimportable
#: (``test_every_active_golden_renders_with_all_test_modules_unimportable``).
#: ``tests/test_process_ir_notify_recovery.py`` imports them back.
#:
#: The frozen files are NOT regenerated from this route. They are the #184
#: recorded byte transforms of legacy-builder output frozen before #156's
#: baseline (``tests/fixtures/process_ir/issue184/PROVENANCE.md``), which is what
#: keeps each comparison an oracle.
DLQ_DB_PROFILE_ID = "aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaaa"
DLQ_REST_PROFILE_ID = "bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbbb"

#: The only published REST POST idempotency semantics id (packaged replay
#: registry ``semantics_definitions``, revision 1). Held as a literal so the
#: corpus imports nothing at module load; a test pins it equal to
#: ``connector_replay.ids.authored_contract_ref(...)``.
NOTIFY_REST_POST_CONTRACT_REF = (
    "$ref:icv1:rest:post:resource_identity_upsert_static_route_same_effect:1"
)

_DLQ_NOTIFY_CATCH_BODY = {
    "steps": [
        {"kind": "notify", "level": "ERROR", "message_template": DLQ_NOTIFY_TEMPLATE},
    ],
    "terminal": {"kind": "cache_put", "cache_ref": "$ref:CACHE",
                 "label": "Route caught errors to DLQ cache"},
}

#: golden-000087 (``issue184_cache_notify_terminal.xml``): ONE process-scoped
#: handler around DB Get -> REST POST; the catch leg notifies and terminates in
#: the DLQ cache write (#184 amendment 3: Add to Cache hands on zero documents,
#: so it is the catch body's TERMINAL). Every label is authored — the legacy
#: builder hard-defaulted the DLQ cache label; the canonical emitter reads it.
NOTIFY_DLQ_DOCUMENT = {
    "version": "1",
    "body": {
        "kind": "sequence",
        "steps": [
            {
                "kind": "try_catch",
                "scope": "process",
                "retry": {"count": 0},
                "try_body": {
                    "steps": [
                        {"kind": "connector_call", "operation_ref": "$ref:DBOP",
                         "action": "get", "label": "DB extract"},
                        {"kind": "connector_call", "operation_ref": "$ref:RESTOP",
                         "label": "REST send"},
                    ],
                    "terminal": {"kind": "stop"},
                },
                "catch_body": copy.deepcopy(_DLQ_NOTIFY_CATCH_BODY),
            }
        ],
    },
}

#: golden-000086 (``issue184_cache_notify_connector_terminal.xml``): the
#: connector-scoped DOUBLE guard. Region 1 protects the DB read and continues;
#: the map sits between the handlers; region 2 protects the REST write with
#: retryCount=2 — exactly ONE retried region. A retried POST is
#: ``conditionally_idempotent`` (derived), so it carries authored
#: ``key_reference`` evidence; the map boundary is proven through the operation
#: symbols' profile refs (``connector_scope_notify_symbols``).
CONNECTOR_SCOPE_NOTIFY_DOCUMENT = {
    "version": "1",
    "body": {
        "kind": "sequence",
        "steps": [
            {
                "kind": "try_catch", "scope": "connector", "retry": {"count": 0},
                "try_body": {
                    "steps": [{"kind": "connector_call", "operation_ref": "$ref:DBOP",
                               "action": "get", "label": "DB extract"}],
                    "terminal": {"kind": "continue"},
                },
                "catch_body": copy.deepcopy(_DLQ_NOTIFY_CATCH_BODY),
            },
            {"kind": "map_ref", "map_ref": "$ref:MAP"},
            {
                "kind": "try_catch", "scope": "connector", "retry": {"count": 2},
                "try_body": {
                    "steps": [{"kind": "connector_call", "operation_ref": "$ref:RESTOP",
                               "label": "REST send",
                               "idempotency": {
                                   "kind": "key_reference",
                                   "contract_ref": NOTIFY_REST_POST_CONTRACT_REF,
                               }}],
                    "terminal": {"kind": "stop"},
                },
                "catch_body": copy.deepcopy(_DLQ_NOTIFY_CATCH_BODY),
            },
        ],
    },
}


def notify_dlq_components():
    """golden-000087's supporting components, as a caller authors them: DB Get ->
    REST POST, cache. A FRESH list on every call. The renderer normalizes these
    through the authoring workflow itself — the public typed plan
    ``plan_authoring_request_v1`` — so every symbol fact (family, action, connection edge)
    is derived, and every component id starts as a placeholder that late binding
    must replace."""
    return [
        # A connection the database builder's own preflight accepts (driver,
        # host, auth; the credential is an opaque vault reference, never a secret).
        {"key": "DBCONN", "type": "connector-settings", "name": "DB conn", "action": "create",
         "config": {"connector_type": "database", "component_name": "DB conn",
                    "driver_id": "sqlserver", "host": "dlq-db.example.invalid", "port": 1433,
                    "dbname": "dlq", "auth_mode": "username_password",
                    "username": "dlq_reader",
                    "credential_ref": "credential://vault/dlq/password"}},
        {"key": "DBOP", "type": "connector-action", "name": "DB op", "action": "create",
         "depends_on": ["DBCONN"],
         "config": {"connector_type": "database", "operation_mode": "get",
                    "component_name": "DB extract op", "connection_ref_key": "DBCONN"}},
        {"key": "RESTCONN", "type": "connector-settings", "name": "REST conn", "action": "create",
         "config": {"connector_type": "rest", "component_name": "REST conn",
                    "base_url": "https://dlq.example.invalid", "auth": "NONE"}},
        {"key": "RESTOP", "type": "connector-action", "name": "REST op", "action": "create",
         "depends_on": ["RESTCONN"],
         "config": {"connector_type": "rest", "operation_mode": "execute",
                    "component_name": "REST send op", "connection_ref_key": "RESTCONN",
                    "method": "POST", "path": "/v1/dlq"}},
        # The DLQ cache is an EXISTING component the process references, not a
        # create: a created cache must be profiled (`document_cache_builder`), and
        # golden-000086 routes DB-profile AND REST-profile documents into the one
        # cache, which a single profile cannot admit (measured:
        # PROCESS_IR_SEMANTIC_PROFILE_MISMATCH at its catch terminal).
        {"key": "CACHE", "type": "documentcache", "name": "DLQ cache", "action": "create",
         "config": {"reference_only": True, "component_id": DLQ_CACHE_ID}},
    ]


def connector_scope_notify_components():
    """golden-000086's supporting components. The map boundary is DERIVED from
    the operations' own builder fields (``read_profile_id`` on the DB Get,
    ``request_profile_id`` on the REST POST) and the map's
    ``source_profile_id``/``target_profile_id`` — not hand-set on symbols."""
    components = notify_dlq_components()
    by_key = {component["key"]: component for component in components}
    by_key["DBOP"]["config"]["read_profile_id"] = "$ref:DBP"
    by_key["DBOP"]["depends_on"].append("DBP")
    by_key["RESTOP"]["config"]["request_profile_id"] = "$ref:RESTP"
    by_key["RESTOP"]["depends_on"].append("RESTP")
    return components + [
        {"key": "DBP", "type": "profile.db", "name": "DB profile", "action": "create",
         "config": {"component_name": "DB profile"}},
        {"key": "RESTP", "type": "profile.json", "name": "REST profile", "action": "create",
         "config": {"component_name": "REST profile"}},
        {"key": "MAP", "type": "transform.map", "name": "DLQ map", "action": "create",
         "depends_on": ["DBP", "RESTP"],
         "config": {"component_name": "DLQ map", "source_profile_id": "$ref:DBP",
                    "target_profile_id": "$ref:RESTP"}},
    ]


def connector_scope_notify_contracts():
    """The retried POST's key-reference evidence. A symbol-table contract, not a
    component: no POST operation record exists in the packaged registry, so this
    is offline compile parity, not an apply-time grant. Attached to the
    normalized table; nothing else in it is hand-set."""
    from boomi_mcp.compiler.process_ir.contracts import IdempotencyContractSymbolV1

    return (
        IdempotencyContractSymbolV1(ref=NOTIFY_REST_POST_CONTRACT_REF, operation_ref="$ref:RESTOP"),
    )


def plan_diagnostic_keys(plan_result):
    """Every diagnostic a typed plan reported, as ``(bucket, canonical JSON)``.

    DERIVED from the diagnostic model, not enumerated: every field
    ``AuthoringDiagnosticV1`` serves is in the key — a field added or changed
    moves it — plus the BUCKET it arrived in (``errors`` or ``warnings``), since
    ``compile_authoring_request_v1`` refuses any non-empty ``errors`` whatever the
    diagnostic's severity. Two fields are left out: ``message`` (prose), and the
    ``remediation`` of a diagnostic that HAS cause codes (the causes, path and
    contract entries identify it; copying served remediation here would be a
    hand copy of it). A causeless diagnostic keeps its remediation, the only
    field telling the offline "lint did not run" advisory from the "component
    plan could not be built from the account" one. Keys are strings, so a
    mismatch always sorts and reports.
    """
    return {
        _plan_diagnostic_key(bucket, d.model_dump(mode="json"))
        for bucket, group in (("errors", plan_result.errors), ("warnings", plan_result.warnings))
        for d in group
    }


def _plan_diagnostic_key(bucket, fields):
    fields = dict(fields)
    fields.pop("message", None)
    if fields.get("cause_codes"):
        fields.pop("remediation", None)
    return (bucket, json.dumps(fields, sort_keys=True))


def _expected_plan_keys(expected):
    """``plan_diagnostic_keys`` form of an expected ``((bucket, fields), ...)``."""
    return {_plan_diagnostic_key(bucket, fields) for bucket, fields in expected}


def _offline_lint_not_run():
    return {
        "authoring_contract_entry_ids": [], "cause_codes": [],
        "code": "AUTHORING_COMPILE_BLOCKED", "evidence": [], "node_identity": "",
        "path": "", "severity": "advisory", "subject_id": "", "subject_kind": "component_plan",
        "remediation": "Re-plan with an authenticated profile.",
    }


#: The plan diagnostic every OFFLINE plan carries: the component-plan lint (where
#: builder preflight runs) needs an authenticated profile, so without an account
#: the plan states that it did not run rather than reporting zero warnings.
NOTIFY_OFFLINE_LINT_NOT_RUN = ("warnings", _offline_lint_not_run())

#: golden-000087's EXACT offline plan diagnostics: nothing but the lint statement.
NOTIFY_DLQ_OFFLINE_DIAGNOSTICS = (("warnings", _offline_lint_not_run()),)

#: golden-000086's EXACT offline plan diagnostics — an allowlist, nothing else
#: may appear. The error is the offline-contract limit: the key-reference contract
#: is a symbol-table fact (no POST operation record in the packaged registry),
#: attached after planning, so the plan cannot resolve it. The map warning: it has
#: no typed effect declaration (``lineage.py``).
CONNECTOR_SCOPE_NOTIFY_OFFLINE_DIAGNOSTICS = (
    ("errors", {
        "authoring_contract_entry_ids": ["diagnostic.process_ir_semantic_idempotency_evidence_missing"],
        "cause_codes": ["PROCESS_IR_SEMANTIC_IDEMPOTENCY_EVIDENCE_MISSING"],
        "code": "AUTHORING_COMPILE_BLOCKED", "evidence": [],
        "node_identity": "/body/steps/2/try_body/steps/0",
        "path": "/body/steps/2/try_body/steps/0/idempotency", "severity": "error",
        "subject_id": "notify_dlq", "subject_kind": "process",
    }),
    ("warnings", {
        "authoring_contract_entry_ids": ["diagnostic.process_ir_semantic_lineage_effect_unknown"],
        "cause_codes": ["PROCESS_IR_SEMANTIC_LINEAGE_EFFECT_UNKNOWN"],
        "code": "AUTHORING_COMPILE_BLOCKED", "evidence": [{"key": "effect_kind", "value": "map"}],
        "node_identity": "/body/steps/1", "path": "/body/steps/1", "severity": "warning",
        "subject_id": "notify_dlq", "subject_kind": "process",
    }),
    ("warnings", _offline_lint_not_run()),
)


def _notify_request(document, components, *, name, folder_name, process_extensions=None):
    from boomi_mcp.models.authoring_workflow import (
        AuthoringRequestV1,
        ProcessIRAuthoringIntentV1,
    )
    from boomi_mcp.models.process_component import (
        ProcessAuthoringUnitV1,
        ProcessComponentEnvelopeV1,
    )
    from boomi_mcp.models.process_ir import parse_process_ir_v1

    envelope = {
        "component_key": "notify_dlq", "name": name, "action": "create",
        "folder_name": folder_name,
        "depends_on": tuple(component["key"] for component in components),
    }
    if process_extensions is not None:
        # The TYPED extension bindings, validated by the envelope model itself
        # (``ProcessExtensionBindingsV1``); omitted, the envelope keeps its default.
        envelope["process_extensions"] = process_extensions
    unit = ProcessAuthoringUnitV1(
        envelope=ProcessComponentEnvelopeV1(**envelope),
        process_ir=parse_process_ir_v1(document),
    )
    return AuthoringRequestV1(
        intent=ProcessIRAuthoringIntentV1(
            integration_name="Notify DLQ", units=(unit,), components=tuple(components),
        )
    )


def _normalized_notify_case(document, components, *, name, folder_name, contracts=None,
                            expected_diagnostics=None, process_extensions=None):
    """``(unit, symbols)`` from the PUBLIC typed plan (``plan_authoring_request_v1``,
    offline): normalization, the request-local connector-resolution snapshot,
    semantic validation and the component-plan lint — the workflow's own unit
    and symbol table, never re-assembled here, so its ids are PLACEHOLDERS and
    every fact on it is the workflow's.

    ``expected_diagnostics`` (when given) is the EXACT set of plan diagnostics
    the case may carry; anything else is refused — an unexpected error raises the
    same ``AuthoringWorkflowError(AUTHORING_COMPILE_BLOCKED)`` the public compile
    raises. ``None`` skips the check (the emit-only derivations, which must see a
    mutant's table). ``contracts`` (idempotency evidence, which no component
    carries) are the only facts attached afterwards.
    """
    from boomi_mcp.authoring.workflow import AuthoringWorkflowError, plan_authoring_request_v1
    from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1
    from boomi_mcp.errors import AUTHORING_COMPILE_BLOCKED

    plan_result, internals = plan_authoring_request_v1(
        _notify_request(document, components, name=name, folder_name=folder_name,
                        process_extensions=process_extensions),
        profile="golden", account_id="golden",
    )
    if expected_diagnostics is not None:
        expected = _expected_plan_keys(expected_diagnostics)
        unexpected_errors = tuple(
            d for d in plan_result.errors
            if _plan_diagnostic_key("errors", d.model_dump(mode="json")) not in expected
        )
        if unexpected_errors:
            raise AuthoringWorkflowError(AUTHORING_COMPILE_BLOCKED, unexpected_errors)
        seen = plan_diagnostic_keys(plan_result)
        if seen != expected:
            raise AssertionError(
                "the notify plan's diagnostics changed: {0!r}, expected {1!r}".format(
                    sorted(seen), sorted(expected)))
    symbols = internals.symbols
    if symbols is None:
        raise AssertionError("the workflow composed no symbol table for the notify case")
    if contracts:
        # Through the constructor, carrying every field (as ``rebinding`` does),
        # so the contract validators run and nothing the table carries is lost.
        carried = {field: getattr(symbols, field) for field in type(symbols).model_fields}
        carried["idempotency_contracts"] = tuple(symbols.idempotency_contracts) + tuple(contracts)
        symbols = SymbolTableV1(**carried)
    return internals.normalized.integration_spec.processes[0], symbols


def _frozen_id_symbols(symbols, id_registry):
    """The normalized table with each placeholder replaced by its frozen id —
    the input the EMIT-ONLY tests hand the emitter directly. Derived from the
    same normalization, so it cannot drift from what the factories compile."""
    from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1

    return SymbolTableV1.rebinding(
        symbols,
        (
            symbol.model_copy(update={"component_id": id_registry[symbol.ref[len("$ref:"):]]})
            if symbol.ref[len("$ref:"):] in id_registry else symbol
            for symbol in symbols.symbols
        ),
    )


def _notify_frozen_ids(include_map=False):
    ids = notify_id_registry(include_map=include_map)
    if include_map:
        ids.update({"DBP": DLQ_DB_PROFILE_ID, "RESTP": DLQ_REST_PROFILE_ID})
    return ids


def notify_dlq_symbols():
    """golden-000087's table for the emit-only path: normalized, frozen ids."""
    _unit, symbols = _normalized_notify_case(
        copy.deepcopy(NOTIFY_DLQ_DOCUMENT), notify_dlq_components(),
        name=NOTIFY_DLQ_GOLDEN_NAME, folder_name=NOTIFY_GOLDEN_FOLDER_NAME,
    )
    return _frozen_id_symbols(symbols, _notify_frozen_ids())


def connector_scope_notify_symbols():
    """golden-000086's table for the emit-only path: normalized, frozen ids,
    plus the key-reference contract."""
    _unit, symbols = _normalized_notify_case(
        copy.deepcopy(CONNECTOR_SCOPE_NOTIFY_DOCUMENT), connector_scope_notify_components(),
        name=CONNECTOR_SCOPE_NOTIFY_GOLDEN_NAME, folder_name=NOTIFY_GOLDEN_FOLDER_NAME,
        contracts=connector_scope_notify_contracts(),
    )
    return _frozen_id_symbols(symbols, _notify_frozen_ids(include_map=True))


def notify_id_registry(include_map=False):
    """The applied ids late binding writes — a FRESH dict on every call. The
    frozen files carry the connection AND operation ids (and no componentId),
    so both are pinned, not left on their placeholders."""
    registry = {
        "DBCONN": DLQ_DB_CONN_ID,
        "DBOP": DLQ_DB_OP_ID,
        "RESTCONN": DLQ_REST_CONN_ID,
        "RESTOP": DLQ_REST_OP_ID,
        "CACHE": DLQ_CACHE_ID,
    }
    if include_map:
        registry["MAP"] = DLQ_MAP_ID
    return registry


def render_notify_canonical_case(document, components, *, name, folder_name, id_registry,
                                 contracts=None, expected_diagnostics,
                                 process_extensions=None):
    """The compile-gated canonical route for one Notify survivor.

    authored unit + supporting components ->
    ``plan_authoring_request_v1`` (its unit and table, placeholder ids, exact diagnostics) -> ``build_materialization_plan``
    (compiles through ``compile_process_ir_v1``) -> ``materialize_canonical_process_xml``
    (late binding of the placeholders to ``id_registry``, the #180 effect-channel
    recompile, the complete component file). The caller hands COPIES; nothing
    here aliases corpus module state. ``process_extensions`` (optional) are the
    unit envelope's typed extension bindings; their ``$ref`` connection ids are
    late-bound through the same ``id_registry``.
    """
    from boomi_mcp.authoring.contract import get_authoring_revisions
    from boomi_mcp.authoring.process_materialization import build_materialization_plan
    from boomi_mcp.categories.components.canonical_process_apply import (
        materialize_canonical_process_xml,
    )
    from boomi_mcp.categories.integration_builder import _materializer_revision
    from boomi_mcp.compiler.process_ir.emitter_registry import emitter_revision

    unit, symbols = _normalized_notify_case(
        document, components, name=name, folder_name=folder_name, contracts=contracts,
        expected_diagnostics=expected_diagnostics, process_extensions=process_extensions,
    )
    plan = build_materialization_plan(
        envelope=unit.envelope,
        process_ir=unit.process_ir,
        symbols=symbols,
        conflict_policy="reuse",
        compiler_revision=get_authoring_revisions()["compiler_revision"],
        emitter_revision=emitter_revision(),
        materializer_revision=_materializer_revision(),
    )
    return materialize_canonical_process_xml(
        plan=plan, id_registry=dict(id_registry), symbols=symbols
    )


def legacy_notify_dlq_terminal_xml():
    """The LEGACY builder's rendering of golden-000087's graph — NOT registered.

    The live differential (A6) for the migrated case: with the corpus case now
    rendering canonically, comparing against ``CASE_REGISTRY`` would compare
    canonical to canonical. This keeps a freshly-run legacy builder on the other
    side until #160 deletes it. The registry/manifest bijection compares keys
    only, so an unregistered helper is legal.
    """
    cfg = dlq_config(
        {"mode": "document_cache_ref", "document_cache_id": DLQ_CACHE_ID},
        catch_notify=copy.deepcopy(DLQ_CATCH_NOTIFY),
    )
    return _dlq_builder().build(
        cfg,
        name=NOTIFY_DLQ_GOLDEN_NAME,
        folder_name=NOTIFY_GOLDEN_FOLDER_NAME,
    )


def _case_try_catch_notify_dlq_document_cache():
    return render_notify_canonical_case(
        copy.deepcopy(NOTIFY_DLQ_DOCUMENT),
        notify_dlq_components(),
        name=NOTIFY_DLQ_GOLDEN_NAME,
        folder_name=NOTIFY_GOLDEN_FOLDER_NAME,
        id_registry=notify_id_registry(),
        expected_diagnostics=copy.deepcopy(NOTIFY_DLQ_OFFLINE_DIAGNOSTICS),
    )


def _case_connector_scoped_trycatch_notify():
    return render_notify_canonical_case(
        copy.deepcopy(CONNECTOR_SCOPE_NOTIFY_DOCUMENT),
        connector_scope_notify_components(),
        name=CONNECTOR_SCOPE_NOTIFY_GOLDEN_NAME,
        folder_name=NOTIFY_GOLDEN_FOLDER_NAME,
        id_registry=notify_id_registry(include_map=True),
        contracts=connector_scope_notify_contracts(),
        expected_diagnostics=copy.deepcopy(CONNECTOR_SCOPE_NOTIFY_OFFLINE_DIAGNOSTICS),
    )


#: #159 S2: the ``ConnectionOverride`` SURVIVOR's typed extension bindings.
#:
#: The two archetype-path goldens retiring in S3 (golden-000056 and golden-000088)
#: are the corpus's only carriers of a ``<ConnectionOverride>`` block, and both
#: carry the SAME one: the DB connection's ``username``/``password`` fields,
#: XPath-keyed under ``DatabaseConnectionSettings``. Field ids, labels and XPaths
#: are the platform's (the #92 transcription of a UI-authored exemplar,
#: ``tests/fixtures/process_overrides/database_connection_fields_process_overrides.xml``);
#: the connection is the case's own DB connection by ``$ref``, so late binding
#: supplies its frozen id exactly as it does for the shapes.
#:
#: The expected file is NOT a render of this route. It is golden-000087's frozen
#: bytes with its one empty ``<bns:processOverrides/>`` replaced by the block cut
#: verbatim from the retiring goldens (recorded transform and hashes:
#: ``tests/fixtures/process_ir/issue159/PROVENANCE.md``).
NOTIFY_DLQ_CONNECTION_OVERRIDE_EXTENSIONS = {
    "connections": [
        {
            "connection_id": "$ref:DBCONN",
            "connector_type": "database",
            "fields": [
                {"id": "username", "label": "User",
                 "xpath": "DatabaseConnectionSettings/@username"},
                {"id": "password", "label": "Password",
                 "xpath": "DatabaseConnectionSettings/@password"},
            ],
        }
    ]
}


def render_notify_connection_override_case(process_extensions):
    """golden-000087's graph and envelope, plus ``process_extensions`` on the unit.

    The ONE varying input is the typed extension binding, so the negative control
    in ``test_wave_gate_goldens.py`` can remove or change a binding and watch byte
    parity fail. The caller hands a COPY."""
    return render_notify_canonical_case(
        copy.deepcopy(NOTIFY_DLQ_DOCUMENT),
        notify_dlq_components(),
        name=NOTIFY_DLQ_GOLDEN_NAME,
        folder_name=NOTIFY_GOLDEN_FOLDER_NAME,
        id_registry=notify_id_registry(),
        expected_diagnostics=copy.deepcopy(NOTIFY_DLQ_OFFLINE_DIAGNOSTICS),
        process_extensions=process_extensions,
    )


def _case_try_catch_notify_dlq_connection_override():
    return render_notify_connection_override_case(
        copy.deepcopy(NOTIFY_DLQ_CONNECTION_OVERRIDE_EXTENSIONS)
    )


DLQ_EXCEPTION_CATCH = {
    "title": "Stopping - Throw Uncaught POST Error",
    "message_template": "Stopping process - uncaught error: {1}",
    "stop_single_document": False,
    "parameter_source": "caught_error",
}


def _case_exception_catch_path():
    cfg = dlq_exc_config(dict(DLQ_EXCEPTION_CATCH))
    return _dlq_builder().build(
        cfg, name="Exception Catch Path", folder_name="Golden/Fixtures"
    )


# ---------------------------------------------------------------------------
# D. Listener start (consumed by tests/test_process_flow_builder_listener.py)
# ---------------------------------------------------------------------------

def listener_pipeline_config(**listener_overrides):
    listener_config = {"primitive": "wss_listen", "operation_id": "WSSOP-1"}
    listener_config.update(listener_overrides)
    return {
        "process_kind": "sync_pipeline",
        "pipeline": {
            "stages": [
                {"key": "listen", "kind": "listener", "config": listener_config},
                {
                    "key": "map",
                    "kind": "map",
                    "config": {"primitive": "map", "map_ref": "MAP-1"},
                },
                {
                    "key": "send",
                    "kind": "send",
                    "config": {
                        "primitive": "rest_send",
                        "action_type": "POST",
                        "connection_id": "CONN-1",
                        "operation_id": "OP-1",
                    },
                },
            ],
            "dependencies": [
                {"from_stage": "listen", "to_stage": "map"},
                {"from_stage": "map", "to_stage": "send"},
            ],
        },
    }


def _sync_pipeline_builder():
    # The bare spelling — shared by the listener, adapter-cutover and parity tests.
    from boomi_mcp.categories.components.builders.process_flow_builder import (
        SyncPipelineBuilder,
    )

    return SyncPipelineBuilder


def _case_listener_wss_start():
    return _sync_pipeline_builder().build(
        listener_pipeline_config(),
        name="Listener WSS Start Golden",
        folder_name="Golden/Fixtures",
    )


# ---------------------------------------------------------------------------
# E. M11 composed examples (definitions live in examples/m11/*.json)
# ---------------------------------------------------------------------------

def load_m11_example(name):
    payload = json.loads(
        (_ROOT / "examples" / "m11" / name).read_text(encoding="utf-8")
    )
    assert payload["example_not_template"] is True
    assert payload["template_status"] == "example_only_not_reusable_template"
    return payload["integration_spec"]


#: golden-000023 (``m11_cache_property_basic.xml``): the frozen ids the legacy builder
#: read from the example's literal config. The migrated example names its supporting
#: components by key, so late binding maps each key onto the SAME frozen id.
M11_BASIC_ID_REGISTRY = {
    "demo_db_connection": "11111111-1111-1111-1111-111111111111",
    "demo_db_get_operation": "22222222-2222-2222-2222-222222222222",
    "demo_rest_connection": "33333333-3333-3333-3333-333333333333",
    "demo_rest_operation": "44444444-4444-4444-4444-444444444444",
    "demo_order_profile": "55555555-5555-5555-5555-555555555555",
}


def _case_m11_cache_property_basic():
    """Render the migrated example's TYPED process unit through the canonical chain.

    ``plan_authoring_request_v1`` (the unit and the request-local symbol table) ->
    ``build_materialization_plan`` -> late binding to the frozen ids ->
    ``materialize_canonical_process_xml`` (the complete component file). The expected
    bytes were frozen from the legacy builder BEFORE the example migrated.
    """
    from boomi_mcp.authoring.contract import get_authoring_revisions
    from boomi_mcp.authoring.process_materialization import build_materialization_plan
    from boomi_mcp.authoring.workflow import plan_authoring_request_v1
    from boomi_mcp.categories.components.canonical_process_apply import (
        materialize_canonical_process_xml,
    )
    from boomi_mcp.categories.integration_builder import _materializer_revision
    from boomi_mcp.compiler.process_ir.emitter_registry import emitter_revision
    from boomi_mcp.models.authoring_workflow import (
        AuthoringRequestV1,
        ProcessIRAuthoringIntentV1,
    )

    spec = load_m11_example("cache_property_authoring_basic.integration.json")
    request = AuthoringRequestV1(
        intent=ProcessIRAuthoringIntentV1(
            integration_name=spec["naming"]["integration_name"],
            units=tuple(copy.deepcopy(spec["processes"])),
            components=tuple(copy.deepcopy(spec["components"])),
        )
    )
    _result, internals = plan_authoring_request_v1(
        request, profile="golden", account_id="golden"
    )
    unit = internals.normalized.integration_spec.processes[0]
    symbols = internals.symbols
    plan = build_materialization_plan(
        envelope=unit.envelope,
        process_ir=unit.process_ir,
        symbols=symbols,
        conflict_policy="reuse",
        compiler_revision=get_authoring_revisions()["compiler_revision"],
        emitter_revision=emitter_revision(),
        materializer_revision=_materializer_revision(),
    )
    return materialize_canonical_process_xml(
        plan=plan, id_registry=dict(M11_BASIC_ID_REGISTRY), symbols=symbols
    )


def _case_m11_processproperty_map_function():
    # The SAME import path the owning test uses (the bare/``src.`` dual-module
    # hazard: the other spelling is a DIFFERENT class object).
    from src.boomi_mcp.categories.components.builders.process_property_builder import (
        ProcessPropertyBuilder,
    )

    spec = load_m11_example("process_property_map_function.integration.json")
    prop = next(c for c in spec["components"] if c["type"] == "processproperty")
    return ProcessPropertyBuilder().build(**prop["config"])


# ---------------------------------------------------------------------------
# F. Wrapper subprocess (consumed by tests/test_wrapper_subprocess_builder.py)
# ---------------------------------------------------------------------------

WRAPPER_CHILD_ID = "11111111-1111-1111-1111-111111111111"


def wrapper_parent_case_config():
    return {
        "process_kind": "wrapper_subprocess",
        "process_calls": [
            {"subprocess_ref": WRAPPER_CHILD_ID, "wait": True, "abort_on_error": False,
             "label": "Run main-logic subprocess"},
        ],
    }


def _case_processcall_standalone_parent():
    # The ``src.`` spelling — the one tests/test_wrapper_subprocess_builder.py uses.
    from src.boomi_mcp.categories.components.builders import WrapperSubprocessBuilder

    return WrapperSubprocessBuilder.build(
        wrapper_parent_case_config(),
        name="Wrapper Parent Golden",
        folder_name="Golden/Fixtures",
    )


# ---------------------------------------------------------------------------
# G. ProcessIR rich control bodies (definitions live in
#    tests/fixtures/process_ir/rich_control/*.json; the owning test module's
#    Python literals are witnesses pinned by its fixture-equality tests)
# ---------------------------------------------------------------------------

def rich_symbol(ref, component_type, **extra):
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1

    return ComponentSymbolV1(
        ref=ref, component_id="id_" + ref, component_type=component_type, **extra
    )


def rich_symbols():
    """Two connector families, each with its own map boundary."""
    from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1

    return SymbolTableV1(
        symbols=(
            rich_symbol("conn_rest", "connector-settings", connector_type="rest"),
            rich_symbol("conn_soap", "connector-settings", connector_type="soap_client"),
            rich_symbol("conn_db", "connector-settings", connector_type="database"),
            rich_symbol("prof_rest_out", "profile.json"),
            rich_symbol("prof_soap_in", "profile.xml"),
            rich_symbol("prof_soap_out", "profile.xml"),
            rich_symbol("prof_db_write", "profile.db"),
            rich_symbol("prof_patch_in", "profile.json"),
            rich_symbol("prof_patch_out", "profile.json"),
            rich_symbol(
                "op_rest_get",
                "connector-action",
                connector_type="rest",
                action_type="GET",
                connection_ref="conn_rest",
                output_profile_ref="prof_rest_out",
            ),
            rich_symbol(
                "map_rest_to_soap",
                "transform.map",
                input_profile_ref="prof_rest_out",
                output_profile_ref="prof_soap_in",
            ),
            rich_symbol(
                "map_rest_to_patch",
                "transform.map",
                input_profile_ref="prof_rest_out",
                output_profile_ref="prof_patch_in",
            ),
            rich_symbol(
                "op_soap_execute",
                "connector-action",
                connector_type="soap_client",
                action_type="EXECUTE",
                connection_ref="conn_soap",
                input_profile_ref="prof_soap_in",
                output_profile_ref="prof_soap_out",
            ),
            rich_symbol(
                "op_rest_patch",
                "connector-action",
                connector_type="rest",
                action_type="PATCH",
                connection_ref="conn_rest",
                input_profile_ref="prof_patch_in",
                output_profile_ref="prof_patch_out",
            ),
            rich_symbol(
                "op_db_send",
                "connector-action",
                connector_type="database",
                action_type="Send",
                connection_ref="conn_db",
                input_profile_ref="prof_db_write",
            ),
            rich_symbol("child_process", "process"),
            # A real document cache. The one cache_get in this file used to name
            # `child_process` — a PROCESS component — which nothing checked until
            # #143 gated the compiler on the unified report.
            rich_symbol("doc_cache", "documentcache"),
        )
    )


def rich_compile_doc(doc, symbols=None, capabilities=None):
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1
    from boomi_mcp.models.process_ir import parse_process_ir_v1

    table = symbols or rich_symbols()
    return (
        compile_process_ir_v1(
            parse_process_ir_v1(doc), table, capabilities=capabilities
        ),
        table,
    )


def _canonical_envelope_case():
    """#153 (§6 review AR1-10): the canonical FULL COMPONENT ENVELOPE golden.

    Rendered through the PUBLIC chain — normalize -> build_materialization_plan
    (which owns compilation) -> late binding -> emit -> neutral materializer —
    with deterministic ids, so the frozen bytes pin the whole path and not just
    the emitter. The plan's golden-manifest requirement names exactly this
    artifact; the semantic-only ProcessIR goldens stay as they are.
    """
    def render():
        from boomi_mcp.authoring.contract import get_authoring_revisions
        from boomi_mcp.authoring.process_materialization import (
            build_materialization_plan,
        )
        from boomi_mcp.authoring.workflow import plan_authoring_request_v1
        from boomi_mcp.categories.components.canonical_process_apply import (
            materialize_canonical_process_xml,
        )
        from boomi_mcp.categories.integration_builder import _materializer_revision
        from boomi_mcp.compiler.process_ir.emitter_registry import emitter_revision
        from boomi_mcp.models.authoring_workflow import (
            AuthoringRequestV1,
            ProcessIRAuthoringIntentV1,
        )
        from boomi_mcp.models.process_component import (
            ProcessAuthoringUnitV1,
            ProcessComponentEnvelopeV1,
        )
        from boomi_mcp.models.process_ir import parse_process_ir_v1

        # Inlined rather than imported from a test module: goldens must render
        # with every test module unimportable, and the corpus is the ONE
        # permitted exception. Mirrors tests/_m12_11_support's appliable
        # fixture; the two are pinned together by the goldens themselves — a
        # drift changes these bytes.
        conn = {
            "key": "conn", "type": "connector-settings", "name": "M12.15 conn",
            "action": "create",
            "config": {"connector_type": "rest", "component_name": "M12.15 conn",
                       "base_url": "https://orders.example.invalid", "auth": "NONE"},
        }
        op = {
            "key": "op", "type": "connector-action", "name": "M12.15 op",
            "action": "create", "depends_on": ["conn"],
            "config": {"connector_type": "rest", "operation_mode": "execute",
                       "component_name": "M12.15 op", "connection_ref_key": "conn",
                       "method": "GET", "path": "/v1/things"},
        }
        unit = ProcessAuthoringUnitV1(
            envelope=ProcessComponentEnvelopeV1(
                component_key="proc", name="M12.15 Process", action="create",
                depends_on=("conn", "op"),
            ),
            process_ir=parse_process_ir_v1({
                "version": "1",
                "body": {"kind": "sequence", "steps": [
                    {"kind": "source", "connection_ref": "$ref:conn",
                     "operation_ref": "$ref:op"},
                    {"kind": "message", "text": "hello"},
                    {"kind": "return_documents"},
                ]},
            }),
        )
        request = AuthoringRequestV1(
            intent=ProcessIRAuthoringIntentV1(
                integration_name="M12.15 Integration",
                units=(unit,),
                components=(conn, op),
            )
        )
        # The public typed plan's own unit and symbol table (normalization, the
        # request-local connector-resolution snapshot, semantic validation) — not
        # a re-assembly, so a fact the workflow derives cannot drift from it. Its
        # diagnostics must be exactly the offline lint statement.
        plan_result, internals = plan_authoring_request_v1(
            request, profile="golden", account_id="golden")
        diagnostics = plan_diagnostic_keys(plan_result)
        if diagnostics != _expected_plan_keys(copy.deepcopy((NOTIFY_OFFLINE_LINT_NOT_RUN,))):
            raise AssertionError("the M12.15 plan reported " + repr(sorted(diagnostics)))
        unit = internals.normalized.integration_spec.processes[0]
        symbols = internals.symbols
        plan = build_materialization_plan(
            envelope=unit.envelope,
            process_ir=unit.process_ir,
            symbols=symbols,
            conflict_policy="reuse",
            compiler_revision=get_authoring_revisions()["compiler_revision"],
            emitter_revision=emitter_revision(),
            materializer_revision=_materializer_revision(),
        )
        return materialize_canonical_process_xml(
            plan=plan,
            id_registry={"conn": "golden-conn-id", "op": "golden-op-id"},
            symbols=symbols,
        )
    return render


def _rich_case(fixture_name):
    def render():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        doc = json.loads(
            (_HERE / "fixtures" / "process_ir" / "rich_control" / fixture_name)
            .read_text(encoding="utf-8")
        )
        (_cfg, plan), table = rich_compile_doc(doc)
        return emit_process(plan, table).process_xml
    return render


# ---------------------------------------------------------------------------
# H. ProcessIR error handling anchors (definitions live in
#    tests/fixtures/process_ir/error_handling/*.json; the owning test module's
#    `_ANCHORS` literals are witnesses pinned by its fixture-equality test)
# ---------------------------------------------------------------------------

def error_symbols(*extra, contracts=()):
    from boomi_mcp.compiler.process_ir import connector_capabilities as CC
    from boomi_mcp.compiler.process_ir.contracts import (
        ComponentSymbolV1,
        SymbolTableV1,
    )

    rest = CC.REST_FAMILY
    db = CC.DATABASE_FAMILY
    base = (
        # #156: the recovery child a catch leg may hand documents to. Part of the
        # BASE set rather than an per-case extra, because #151's reachability
        # freeze compiles every committed error-handling specimen with exactly
        # this table — a symbol supplied only at one call site would leave the
        # recovery anchor unresolvable there. An unreferenced symbol resolves
        # nothing, so no existing golden moves.
        ComponentSymbolV1(
            ref="$ref:SUBPROC",
            component_id="66666666-6666-6666-6666-666666666666",
            component_type="process",
        ),
        ComponentSymbolV1(
            ref="$ref:GETOP",
            component_id="op-get",
            component_type="connector-action",
            connector_type=rest,
            action_type="GET",
            connection_ref="$ref:CONN",
            output_profile_ref="$ref:P1",
        ),
        ComponentSymbolV1(
            ref="$ref:GETOP2",
            component_id="op-get-2",
            component_type="connector-action",
            connector_type=rest,
            action_type="GET",
            connection_ref="$ref:CONN",
            output_profile_ref="$ref:P2",
        ),
        ComponentSymbolV1(
            ref="$ref:PATCHOP",
            component_id="op-patch",
            component_type="connector-action",
            connector_type=rest,
            action_type="PATCH",
            connection_ref="$ref:CONN",
            input_profile_ref="$ref:P1",
            output_profile_ref="$ref:P2",
        ),
        ComponentSymbolV1(
            ref="$ref:DBSEND",
            component_id="op-db-send",
            component_type="connector-action",
            connector_type=db,
            action_type="Send",
            connection_ref="$ref:DBCONN",
            input_profile_ref="$ref:P1",
        ),
        ComponentSymbolV1(
            ref="$ref:CONN",
            component_id="conn-1",
            component_type="connector-settings",
            connector_type=rest,
        ),
        ComponentSymbolV1(
            ref="$ref:DBCONN",
            component_id="conn-db",
            component_type="connector-settings",
            connector_type=db,
        ),
        ComponentSymbolV1(ref="$ref:P1", component_id="prof-1", component_type="profile.json"),
        ComponentSymbolV1(ref="$ref:P2", component_id="prof-2", component_type="profile.json"),
        ComponentSymbolV1(ref="$ref:CACHE", component_id="cache-1", component_type="documentcache"),
    )
    return SymbolTableV1(symbols=base + tuple(extra), idempotency_contracts=tuple(contracts))


def error_compile(doc, symbols=None):
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1
    from boomi_mcp.models.process_ir import parse_process_ir_v1

    return compile_process_ir_v1(parse_process_ir_v1(doc), symbols or error_symbols())


#: #154 M12.16 — the six grammar shapes this slice makes expressible. The case
#: documents live in ``tests/fixtures/process_ir/issue154/*.json`` and their
#: per-shape oracle provenance is recorded in
#: ``tests/fixtures/process_ir/issue154/PROVENANCE.md``. They reuse
#: ``error_symbols`` because every shape is a connector flow with an
#: error-handling or terminal variation, which is exactly that table's subject.
def _issue154_case(name):
    def render():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        doc = json.loads(
            (_HERE / "fixtures" / "process_ir" / "issue154" / (name + ".json"))
            .read_text(encoding="utf-8")
        )
        symbols = error_symbols()
        _cfg, plan = error_compile(doc, symbols)
        return emit_process(plan, symbols).process_xml
    return render


def issue155_symbols():
    """Symbols for the #155 dynamic-path cases, with the LEGACY goldens' ids.

    A separate table rather than an extension of ``error_symbols``: two of these
    cases are byte-parity oracles against the #100 legacy goldens, whose emitted
    XML carries those goldens' component ids verbatim (``DBCONN``, ``MAP-UUID``,
    ``CONN-UUID``, ``OP-UUID``, ``PROFILE-UUID``). Widening the shared table to
    carry them would change ids other cases already pin, and renaming theirs
    would break the parity this whole set exists to prove.
    """
    from boomi_mcp.compiler.process_ir import connector_capabilities as CC
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1, SymbolTableV1

    rest = CC.REST_FAMILY
    return SymbolTableV1(
        symbols=[
            ComponentSymbolV1(ref="$ref:DBCONN", component_id="DBCONN",
                              component_type="connector-settings", connector_type="database"),
            ComponentSymbolV1(ref="$ref:DBOP", component_id="DBOP",
                              component_type="connector-action", connector_type="database",
                              action_type="Get", connection_ref="$ref:DBCONN",
                              output_profile_ref="$ref:PROF"),
            ComponentSymbolV1(ref="$ref:RCONN", component_id="RCONN",
                              component_type="connector-settings", connector_type=rest),
            ComponentSymbolV1(ref="$ref:ROP", component_id="ROP",
                              component_type="connector-action", connector_type=rest,
                              action_type="GET", connection_ref="$ref:RCONN",
                              output_profile_ref="$ref:PROF"),
            ComponentSymbolV1(ref="$ref:CONN", component_id="CONN-UUID",
                              component_type="connector-settings", connector_type=rest),
            ComponentSymbolV1(ref="$ref:OP", component_id="OP-UUID",
                              component_type="connector-action", connector_type=rest,
                              action_type="PATCH", connection_ref="$ref:CONN",
                              input_profile_ref="$ref:PROF"),
            ComponentSymbolV1(ref="$ref:MAP", component_id="MAP-UUID",
                              component_type="transform.map",
                              input_profile_ref="$ref:PROF", output_profile_ref="$ref:PROF"),
            ComponentSymbolV1(ref="$ref:PROF", component_id="PROFILE-UUID",
                              component_type="profile.json"),
        ]
    )


def _issue155_case(name):
    def render():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        doc = json.loads(
            (_HERE / "fixtures" / "process_ir" / "issue155" / (name + ".json"))
            .read_text(encoding="utf-8")
        )
        symbols = issue155_symbols()
        _cfg, plan = error_compile(doc, symbols)
        return emit_process(plan, symbols).process_xml

    return render


def issue184_symbols():
    """Symbols for the #184 A8 canonical case, with the frozen legacy oracle's ids.

    A separate table on purpose: the mapped both-sides spelling needs the GET's
    response profile and the PATCH's request profile to be DIFFERENT identities, with
    the map transforming one into the other. ``issue155_symbols()`` binds every call
    and the map to one profile, which would let a wrong map read the right profile
    and pass. The component ids are the ones the oracle's config names (`RCONN`/`ROP`,
    `CONN-UUID`/`OP-UUID`, `MAP-UUID`, `PROFILE-REQUEST`), so the canonical render
    can be byte-compared with the legacy one.
    """
    from boomi_mcp.compiler.process_ir import connector_capabilities as CC
    from boomi_mcp.compiler.process_ir.contracts import ComponentSymbolV1, SymbolTableV1

    rest = CC.REST_FAMILY
    return SymbolTableV1(
        symbols=[
            ComponentSymbolV1(ref="$ref:RCONN", component_id="RCONN",
                              component_type="connector-settings", connector_type=rest),
            ComponentSymbolV1(ref="$ref:ROP", component_id="ROP",
                              component_type="connector-action", connector_type=rest,
                              action_type="GET", connection_ref="$ref:RCONN",
                              output_profile_ref="$ref:PREAD"),
            ComponentSymbolV1(ref="$ref:CONN", component_id="CONN-UUID",
                              component_type="connector-settings", connector_type=rest),
            ComponentSymbolV1(ref="$ref:OP", component_id="OP-UUID",
                              component_type="connector-action", connector_type=rest,
                              action_type="PATCH", connection_ref="$ref:CONN",
                              input_profile_ref="$ref:PREQ"),
            ComponentSymbolV1(ref="$ref:MAP", component_id="MAP-UUID",
                              component_type="transform.map",
                              input_profile_ref="$ref:PREAD", output_profile_ref="$ref:PREQ"),
            ComponentSymbolV1(ref="$ref:PREAD", component_id="PROFILE-READ",
                              component_type="profile.json"),
            ComponentSymbolV1(ref="$ref:PREQ", component_id="PROFILE-REQUEST",
                              component_type="profile.json"),
        ]
    )


def _issue197_case(name):
    """#197 canonical case: a Decision on a dynamic process property.

    Connector-free, so it resolves through an empty symbol table. The expected
    bytes were frozen at the step-0 baseline from the canonical render with the
    then-only ``track`` spelling, the operand element spliced in verbatim from the
    UI capture (``tests/fixtures/process_ir/issue197/PROVENANCE.md``).
    """
    def render():
        from boomi_mcp.compiler.process_ir.contracts import SymbolTableV1
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        doc = json.loads(
            (_HERE / "fixtures" / "process_ir" / "issue197" / (name + ".json"))
            .read_text(encoding="utf-8")
        )
        symbols = SymbolTableV1()
        _cfg, plan = error_compile(doc, symbols)
        return emit_process(plan, symbols).process_xml

    return render


def _issue184_case(name, symbols_factory=None):
    """#184 canonical cases, rendered exactly as the #155 ones are.

    ``issue155_symbols()`` on purpose: the replacement survivor's expected bytes are
    cut from the live #155 capture with its platform ids substituted by THESE symbol
    ids (``RCONN``/``ROP`` on the GET, ``CONN-UUID``/``OP-UUID`` on the PATCH —
    ``tests/fixtures/boomi/process_ir/issue184/oracle/source_dynamic_path_dpp.MANIFEST.json``),
    so the case must resolve through the same table.
    """
    def render():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        doc = json.loads(
            (_HERE / "fixtures" / "process_ir" / "issue184" / (name + ".json"))
            .read_text(encoding="utf-8")
        )
        symbols = (symbols_factory or issue155_symbols)()
        _cfg, plan = error_compile(doc, symbols)
        return emit_process(plan, symbols).process_xml

    # Read by the #151 reachability freeze, which lowers every registered #184 IR
    # fixture as a direct-route specimen against the SAME table its golden renders
    # through, so a specimen never needs a second, hand-kept symbols mapping.
    render.fixture_name = name
    render.symbols_factory = symbols_factory or issue155_symbols
    return render


def _issue180_effect_case(case):
    """#180: an effect-declaration golden, rendered through the PUBLIC chain.

    The three cases here are the only goldens in the corpus whose subject is a
    DECLARATION. Each root is chosen so that it cannot compile at all without
    one: a map whose write a later step reads, a Branch leg that reads what an
    earlier leg's `process_call` established, and a `cache_get` over a cache
    nothing in the request writes. Remove the declaration and there are no bytes
    to freeze — which is what makes these goldens about the effect channel
    rather than about the emitter.

    Rendered `request -> compile_authoring_request_v1 -> materialize` so the
    frozen bytes pin the whole public path, including the apply-time recompile
    that #180 found was never given the trusted context at all. The fixture is
    inlined for the same reason `_canonical_envelope_case` inlines its own: a
    golden must render with every `test_*` module unimportable.
    """
    def render():
        from boomi_mcp.authoring.workflow import compile_authoring_request_v1
        from boomi_mcp.categories.components.canonical_process_apply import (
            materialize_canonical_process_xml,
        )
        from boomi_mcp.models.authoring_workflow import (
            AuthoringRequestV1,
            ProcessIRAuthoringIntentV1,
            ProcessIREffectDeclarationsV1,
            ProcessIRExternalWriterDeclarationV1,
            ProcessIRMapEffectDeclarationV1,
            ProcessIRStateEffectDeclarationV1,
            ProcessIRStateReferenceV1,
            ProcessIRSubprocessEffectDeclarationV1,
        )
        from boomi_mcp.models.process_component import (
            ProcessAuthoringUnitV1,
            ProcessComponentEnvelopeV1,
        )
        from boomi_mcp.models.process_ir import parse_process_ir_v1

        # REST-only by necessity: the database connection in the sibling
        # fixtures is refused by the builder's own preflight, so a plan built on
        # it never reaches the canonical apply arm this golden renders through.
        conn = {
            "key": "conn", "type": "connector-settings", "name": "M12.16 conn",
            "action": "create",
            "config": {"connector_type": "rest", "component_name": "M12.16 conn",
                       "base_url": "https://orders.example.invalid", "auth": "NONE"},
        }
        op = {
            "key": "op", "type": "connector-action", "name": "M12.16 op",
            "action": "create", "depends_on": ["conn"],
            "config": {"connector_type": "rest", "operation_mode": "execute",
                       "component_name": "M12.16 op", "connection_ref_key": "conn",
                       "method": "GET", "path": "/v1/things"},
        }

        def profile(key):
            return {
                "key": key, "type": "profile.json", "name": key, "action": "create",
                "config": {"component_type": "profile.json",
                           "profile_type": "json.generated", "component_name": key,
                           "root": {"name": "root", "kind": "object", "children": [
                               {"name": "a", "kind": "simple",
                                "data_type": "character"}]}},
            }

        def unit(key, name, document, depends_on):
            return ProcessAuthoringUnitV1(
                envelope=ProcessComponentEnvelopeV1(
                    component_key=key, name=name, action="create",
                    depends_on=depends_on),
                process_ir=parse_process_ir_v1(document))

        def writes(scope, name, replay_safe):
            return ProcessIRStateEffectDeclarationV1(
                reads=(),
                writes=(ProcessIRStateReferenceV1(scope=scope, name=name),),
                replay_safe=replay_safe)

        source = {"kind": "source", "connection_ref": "$ref:conn",
                  "operation_ref": "$ref:op"}
        read_out = {"kind": "set_dpp", "name": "ECHO", "source_values": [
            {"value_type": "dpp", "property_name": "OUT"}]}

        if case == "map_declared_effect":
            components = (conn, op, {
                "key": "map", "type": "transform.map", "name": "M12.16 map",
                "action": "create", "depends_on": ["sp", "tp"],
                "config": {"component_name": "M12.16 map", "map_type": "function",
                           "source_profile_id": "$ref:sp",
                           "source_profile_type": "profile.json",
                           "target_profile_id": "$ref:tp",
                           "target_profile_type": "profile.json",
                           "function_mappings": [{
                               "function_type": "dynamic_process_property_set",
                               "inputs": ["root/a"],
                               "parameters": {"property_name": "OUT"}}]},
            }, profile("sp"), profile("tp"))
            units = (unit("proc", "M12.16 Effect Map", {
                "version": "1", "body": {"kind": "sequence", "steps": [
                    source, {"kind": "map_ref", "map_ref": "$ref:map"}, read_out,
                    {"kind": "return_documents"}]}},
                ("conn", "map", "op", "sp", "tp")),)
            declarations = ProcessIREffectDeclarationsV1(map_effects=(
                ProcessIRMapEffectDeclarationV1(
                    map_ref="$ref:map", effect=writes("dpp", "OUT", True)),))
            registry = {"conn": "golden-conn-id", "op": "golden-op-id",
                        "map": "golden-map-id", "sp": "golden-sp-id",
                        "tp": "golden-tp-id"}
        elif case == "subprocess_declared_effect":
            components = (conn, op)
            units = (
                unit("proc", "M12.16 Effect Caller", {
                    "version": "1", "body": {"kind": "sequence", "steps": [
                        {"kind": "branch", "label": "b", "legs": [
                            {"steps": [], "terminal": {
                                "kind": "process_call",
                                "process_ref": "$ref:child"}},
                            {"steps": [read_out],
                             "terminal": {"kind": "stop"}}]}]}},
                    ("child",)),
                unit("child", "M12.16 Effect Child", {
                    "version": "1", "body": {"kind": "sequence", "steps": [
                        source,
                        {"kind": "set_dpp", "name": "OUT", "source_values": [
                            {"value_type": "static", "value": "v"}]},
                        {"kind": "return_documents"}]}},
                    ("conn", "op")),
            )
            # The child carries a connector, so its derived summary is
            # replay-UNSAFE; a declaration claiming otherwise is refused.
            declarations = ProcessIREffectDeclarationsV1(subprocess_effects=(
                ProcessIRSubprocessEffectDeclarationV1(
                    process_ref="$ref:child",
                    effect=writes("dpp", "OUT", False)),))
            registry = {"conn": "golden-conn-id", "op": "golden-op-id",
                        "child": "golden-child-id"}
        elif case == "external_writer_declared_effect":
            # The cache config is the shape frozen in
            # `tests/fixtures/recipe_parity/compose_all_cache.json` (committed
            # 2026-07-29, long before this slice's baseline) — `indexes` plus a
            # top-level profile, NOT a per-key `profile_ref`. QA-180-r1-02
            # measured the difference live: the invented shape plans clean and
            # is then refused by the platform with
            # `error_generated_profile_validation`, so a golden built on it
            # would freeze bytes no account would accept.
            components = (conn, op, profile("cp"), {
                "key": "cache", "type": "documentcache", "name": "M12.16 cache",
                "action": "create", "depends_on": ["cp"],
                "config": {"component_name": "M12.16 cache",
                           "component_type": "documentcache",
                           "profile_id": "$ref:cp",
                           "profile_type": "profile.json",
                           "indexes": [{"index_id": 1, "index_name": "by a",
                                        "keys": [{"element_key": "1", "id": 1,
                                                  "name": "a (root/a)"}]}]},
            })
            units = (unit("proc", "M12.16 Effect Writer", {
                "version": "1", "body": {"kind": "sequence", "steps": [
                    source,
                    {"kind": "cache_get", "cache_ref": "$ref:cache",
                     "external_writer": True},
                    {"kind": "return_documents"}]}},
                ("cache", "conn", "cp", "op")),)
            declarations = ProcessIREffectDeclarationsV1(external_writers=(
                ProcessIRExternalWriterDeclarationV1(cache_ref="$ref:cache"),))
            registry = {"conn": "golden-conn-id", "op": "golden-op-id",
                        "cache": "golden-cache-id", "cp": "golden-cp-id"}
        else:  # pragma: no cover - the registry is closed
            raise UnknownCase(case)

        request = AuthoringRequestV1(
            intent=ProcessIRAuthoringIntentV1(
                integration_name="M12.16 Effect Integration",
                units=units, components=components,
                # `fail` is load-bearing: under `reuse` the plan may substitute
                # an existing component, so derivation declines to speak for the
                # authored config and every map declaration goes inert.
                conflict_policy="fail"),
            effect_declarations=declarations)
        _result, internals = compile_authoring_request_v1(
            request, profile="golden", account_id="golden")
        # The compile's own symbol table — the one its materialization plans
        # were compiled against — never rebuilt for materialization.
        symbols = internals.symbols
        return materialize_canonical_process_xml(
            plan=internals.materialization_plans["proc"],
            id_registry=registry,
            symbols=symbols,
        )
    return render


def _recovery_case(anchor):
    """#156 T5: a catcherrors leg that hands the caught document to a subprocess.

    LIVE-ANCHORED. The shape is not inferred from the compiler — it was captured
    on the disposable `renera` account from the FROZEN legacy builder before this
    slice's lowering existed, deployed, and executed: the protected step was
    forced to fail, the recovery child ran once carrying its run nonce, a success
    control showed the child did NOT run, and an abort control showed a failing
    child turning the PARENT to ERROR under `wait=true`/`abort=true`. The archive
    is `tests/fixtures/boomi/process_ir/issue156/captures/`, and
    `test_process_ir_notify_recovery.py` pins this graph's emitted shapes against
    that capture with component ids blinded.
    """
    def render():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        doc = json.loads(
            (_HERE / "fixtures" / "process_ir" / "error_handling" / (anchor + ".json"))
            .read_text(encoding="utf-8")
        )
        symbols = error_symbols()
        _cfg, plan = error_compile(doc, symbols)
        return emit_process(plan, symbols).process_xml
    return render


def _error_case(anchor):
    def render():
        from boomi_mcp.compiler.process_ir.emitter_registry import emit_process

        doc = json.loads(
            (_HERE / "fixtures" / "process_ir" / "error_handling" / (anchor + ".json"))
            .read_text(encoding="utf-8")
        )
        symbols = error_symbols()
        _cfg, plan = error_compile(doc, symbols)
        return emit_process(plan, symbols).process_xml
    return render


# ---------------------------------------------------------------------------
# I. Recipe goldens (#159 S2: pinned fan-out 2.0.0 and a direct canonical unit;
#    their frozen values come from tests/fixtures/recipe_parity/*.json — the
#    baseline-captured IntegrationSpec dumps the owning test module pins
#    byte-identically with its L1 oracle)
# ---------------------------------------------------------------------------

#: Which canonical route renders each ``recipe:*`` golden. Dispatch below is TOTAL —
#: an unknown arm raises rather than falling through to a default. An
#: `if arm == "fanout": … else: …` shape was the first cut and it made only one
#: spelling load-bearing: mutating the other to any string left every golden
#: byte-identical.
#:
#: #159 S2: none of these routes through the legacy recipe bridge any more. The
#: case keys, golden ids, ``process-xml-v1`` artifact kind and frozen bytes are
#: unchanged; only the producer moved:
#:
#: * the two fan-out cases are PINNED ``boomi.compose.db_rest_fanout@2.0.0``
#:   invocations (secret-free recipe input + closed component material);
#: * ``api_to_api_sync_0`` is a DIRECT canonical unit (source -> map -> target ->
#:   stop), since the API->API preset's executable registration retires in S3.
RECIPE_GOLDEN_ARMS = {
    "compose_stream": "fanout_v2",
    "compose_all_cache": "fanout_v2",
    "api_to_api_sync_0": "direct_unit",
}

FANOUT_V2_RECIPE_ID = "boomi.compose.db_rest_fanout"
FANOUT_V2_RECIPE_VERSION = "2.0.0"


def _recipe_parity_spec(name):
    """The frozen ``recipe_parity`` spec dump a ``recipe:*`` case was captured
    against (060dabad), read fresh on every call."""
    return json.loads(
        (_HERE / "fixtures" / "recipe_parity" / (name + ".json")).read_text(encoding="utf-8")
    )


#: The fan-out 2.0.0 invocation for golden-000004 (``recipe:compose_stream``).
#:
#: PROVENANCE: the values are the frozen ``recipe_parity/compose_stream.json``
#: spec's own (component prefix ``DEMO``; DB driver, host, database, username and
#: credential reference; the read statement and its single ``source_a`` field; the
#: one direct mapping to ``Root/target_a``; the ``target_a`` payload profile; the
#: Orders and Billing base URLs and paths), re-expressed in the v2 split exactly as
#: ``tests/_fanout_v2_support.py::v2_from_compose_request`` re-expresses a legacy
#: compose request. The one re-spelling is the credential reference under the
#: opaque ``credential://`` scheme fan-out 2.0.0 requires. A test in
#: ``test_wave_gate_goldens.py`` pins the components this invocation prepares to
#: the frozen spec's, so the provenance is checked, not asserted.
FANOUT_V2_GOLDEN_RAW_INPUT = {
    "version": "2",
    "process_key": "main_process",
    "naming": {"component_prefix": "DEMO"},
    "source": {"part_key": "db", "binding_mode": "create", "auth_mode": "username_password"},
    "transform": {"part_key": "shape"},
    "targets": [
        {"part_key": "orders", "label": "Orders", "binding_mode": "create", "method": "POST"},
        {"part_key": "billing", "label": "Billing", "binding_mode": "create", "method": "POST"},
    ],
}

FANOUT_V2_GOLDEN_MATERIAL = {
    "version": "2",
    "source": {
        "connection": {
            "mode": "create",
            "driver": "microsoft_jdbc",
            "host": "db.example.invalid",
            "database": "AppDB",
            "username": "<<db user>>",
            "credential_ref": "credential://<<opaque credential reference>>",
        },
        "read": {
            "sql": "<<user-authored DB read statement>>",
            "result_fields": [{"name": "source_a", "data_type": "character"}],
        },
    },
    "transform": {
        "operations": [
            {"operation_type": "direct", "source_field": "source_a",
             "target_path": "Root/target_a"},
        ]
    },
    "payload_profile": {
        "format": "json",
        "root": {
            "name": "Root",
            "kind": "object",
            "children": [{"name": "target_a", "kind": "simple", "data_type": "character"}],
        },
    },
    "targets": [
        {"part_key": "orders",
         "connection": {"mode": "create", "base_url": "https://orders.example.invalid"},
         "operation": {"path": "/v1/orders", "query_parameters": []}},
        {"part_key": "billing",
         "connection": {"mode": "create", "base_url": "https://billing.example.invalid"},
         "operation": {"path": "/v1/billing", "query_parameters": []}},
    ],
}

#: golden-000003 (``recipe:compose_all_cache``): the same invocation with BOTH
#: targets on a ``document_cache`` handoff — the explicit star the frozen spec was
#: composed with, which yields the target-less staging leg and one cache read per
#: target over the one ``handoff_document_cache``.
FANOUT_V2_ALL_CACHE_LINKS = [
    {"from_part": "db", "to_part": "shape"},
    {"from_part": "shape", "to_part": "orders", "handoff": {"mode": "document_cache"}},
    {"from_part": "shape", "to_part": "billing", "handoff": {"mode": "document_cache"}},
]

FANOUT_V2_GOLDEN_LINKS = {
    "compose_stream": None,
    "compose_all_cache": FANOUT_V2_ALL_CACHE_LINKS,
}


def fanout_v2_golden_request(name):
    """The typed ``AuthoringRequestV1`` carrying one PINNED fan-out 2.0.0
    invocation for a ``recipe:compose_*`` case. Deep copies throughout."""
    from boomi_mcp.models.authoring_workflow import AuthoringRequestV1

    raw_input = copy.deepcopy(FANOUT_V2_GOLDEN_RAW_INPUT)
    links = FANOUT_V2_GOLDEN_LINKS[name]
    if links is not None:
        raw_input["links"] = copy.deepcopy(links)
    return AuthoringRequestV1.model_validate(
        {
            "intent": {
                "intent_kind": "recipe",
                "integration_name": "demo-composed-fanout",
                "invocations": [
                    {
                        "recipe_id": FANOUT_V2_RECIPE_ID,
                        "recipe_version": FANOUT_V2_RECIPE_VERSION,
                        "invocation_id": "fanout",
                        "raw_input": raw_input,
                        "component_material": copy.deepcopy(FANOUT_V2_GOLDEN_MATERIAL),
                    }
                ],
            }
        }
    )


#: golden-000001 (``recipe:api_to_api_sync_0``): the DIRECT canonical root the
#: retired sync-preset arm produced — source -> map -> target -> stop, no labels
#: (the sync dialect authored none, so every ``userlabel`` in the frozen file is
#: empty). PROVENANCE: the references are the frozen
#: ``recipe_parity/api_to_api_sync_0.json`` process's own ``$ref`` symbols, and
#: the supporting components and envelope are read from that same spec below,
#: never re-typed. The shape order is the frozen file's.
API_TO_API_SYNC_GOLDEN_PROCESS_IR = {
    "version": "1",
    "body": {
        "kind": "sequence",
        "steps": [
            {"kind": "source", "connection_ref": "$ref:source_rest_source_connection",
             "operation_ref": "$ref:source_rest_source_operation"},
            {"kind": "map_ref", "map_ref": "$ref:transform_transform_map"},
            {"kind": "target", "connection_ref": "$ref:target_rest_connection",
             "operation_ref": "$ref:target_rest_operation"},
            {"kind": "stop"},
        ],
    },
}


def api_to_api_sync_golden_request():
    """The typed direct ``process_ir`` request for golden-000001: the frozen
    spec's supporting components and process envelope (name, action, dependency
    set) with ``API_TO_API_SYNC_GOLDEN_PROCESS_IR`` as the unit."""
    from boomi_mcp.models.authoring_workflow import AuthoringRequestV1

    spec = _recipe_parity_spec("api_to_api_sync_0")
    process = spec["components"][-1]
    if process["type"] != "process":
        raise AssertionError("the frozen api_to_api_sync_0 spec no longer ends in its process")
    return AuthoringRequestV1.model_validate(
        {
            "intent": {
                "intent_kind": "process_ir",
                "integration_name": spec["name"],
                "components": [c for c in spec["components"] if c["type"] != "process"],
                "units": [
                    {
                        "envelope": {
                            "component_key": process["key"],
                            "name": process["name"],
                            "action": process["action"],
                            "depends_on": process["depends_on"],
                        },
                        "process_ir": copy.deepcopy(API_TO_API_SYNC_GOLDEN_PROCESS_IR),
                    }
                ],
            }
        }
    )


def plan_recipe_golden_request(request):
    """``(unit, placeholder-backed symbols, internals)`` from the PUBLIC typed plan.

    Offline. Any plan ERROR is refused exactly as the public compile refuses it;
    warnings (the offline "lint did not run" advisory, recipe leg provenance) are
    not part of the ``process-xml-v1`` artifact and are not pinned here.
    The symbols are rebound to ``placeholder_component_id`` — the ``id-<key>``
    spellings the frozen ``process-xml-v1`` files carry — by the same helper the
    materialization plan compiles with.
    """
    from boomi_mcp.authoring.process_materialization import placeholder_backed_symbols
    from boomi_mcp.authoring.workflow import AuthoringWorkflowError, plan_authoring_request_v1
    from boomi_mcp.errors import AUTHORING_COMPILE_BLOCKED

    plan_result, internals = plan_authoring_request_v1(
        request, profile="golden", account_id="golden"
    )
    if plan_result.errors:
        raise AuthoringWorkflowError(AUTHORING_COMPILE_BLOCKED, plan_result.errors)
    (unit,) = internals.normalized.integration_spec.processes
    return unit, placeholder_backed_symbols(internals.symbols), internals


def render_recipe_golden_process_xml(request):
    """Plan -> compile -> emit: the ``process-xml-v1`` bytes, placeholder ids."""
    from boomi_mcp.compiler.process_ir.emitter_registry import emit_process
    from boomi_mcp.compiler.process_ir.pipeline import compile_process_ir_v1

    unit, symbols, _internals = plan_recipe_golden_request(request)
    _cfg, plan = compile_process_ir_v1(unit.process_ir, symbols)
    return emit_process(plan, symbols).process_xml


def recipe_golden_request(name):
    arms = {
        "fanout_v2": fanout_v2_golden_request,
        "direct_unit": lambda _name: api_to_api_sync_golden_request(),
    }
    arm = RECIPE_GOLDEN_ARMS[name]
    if arm not in arms:
        raise KeyError(
            "case {0!r} names recipe arm {1!r}, which is not one of {2}".format(
                name, arm, sorted(arms)
            )
        )
    return arms[arm](name)


def _recipe_case(name):
    def render():
        return render_recipe_golden_process_xml(recipe_golden_request(name))
    return render


# ---------------------------------------------------------------------------
# J. Archetype-path DLQ goldens (consumed by
#    tests/patterns/test_database_to_api_sync_dlq.py)
# ---------------------------------------------------------------------------

# Fixed ids for the archetype-path golden (mirror the builder golden's ids so
# the only structural delta is the archetype's map shape).
ARCH_DB_CONN_ID = "11111111-1111-1111-1111-111111111111"
ARCH_DB_OP_ID = "22222222-2222-2222-2222-222222222222"
ARCH_REST_CONN_ID = "33333333-3333-3333-3333-333333333333"
ARCH_REST_OP_ID = "44444444-4444-4444-4444-444444444444"
ARCH_CACHE_ID = "55555555-5555-5555-5555-555555555555"
ARCH_MAP_ID = "66666666-6666-6666-6666-666666666666"

# Issue #89: placeholder catch_notify (references the caught-error property).
ARCH_CATCH_NOTIFY = {
    "level": "ERROR",
    "message_template": "Sync failed; caught error: meta.base.catcherrorsmessage",
}

ARCH_WIRED_DC = {
    "enabled": True,
    "target": {"mode": "document_cache_ref", "document_cache_id": ARCH_CACHE_ID},
}


def arch_params(dlq=None, retry=None, catch_notify=None):
    """Smallest executable create/create payload; DLQ/retry/notify overridable."""
    reliability = {
        "retry": retry or {"max_attempts": 1},
        "dlq": dlq if dlq is not None else {"enabled": False},
        "error_classifier": {},
    }
    if catch_notify is not None:
        reliability["catch_notify"] = catch_notify
    return {
        "naming": {"integration_name": "demo-sync", "component_prefix": "DEMO"},
        "source": {
            "binding": {
                "mode": "create",
                "settings": {
                    "driver": "microsoft_jdbc",
                    "auth_mode": "username_password",
                    "host": "db.internal",
                    "database": "AppDB",
                    "username": "svc_sync",
                    "credential_ref": "secrets/db/svc_sync",
                },
            },
            "read_operation": {
                "sql": "<<user-authored DB read statement>>",
                "result_schema": {"fields": [{"name": "source_a", "data_type": "character"}]},
            },
        },
        "target": {
            "binding": {"mode": "create", "settings": {"base_url": "https://api.example.com", "auth_mode": "none"}},
            "send_request": {"method": "POST", "path": "/v1/items"},
            "payload_profile": {
                "format": "json",
                "root": {
                    "name": "Root",
                    "kind": "object",
                    "children": [{"name": "target_a", "kind": "simple", "data_type": "character"}],
                },
            },
        },
        "transform": {
            "operations": [
                {"operation_type": "direct", "source_field": "source_a", "target_path": "Root/target_a"}
            ]
        },
        "execution": {"trigger": {"mode": "manual"}},
        "reliability": reliability,
    }


def arch_result(dlq=None, retry=None, catch_notify=None):
    from boomi_mcp.categories.integration_authoring import build_from_archetype_action

    result = build_from_archetype_action(
        "database_to_api_sync", arch_params(dlq, retry, catch_notify)
    )
    assert result["_success"] is True, result
    return result


def arch_emit(dlq=None, retry=None, catch_notify=None):
    return arch_result(dlq, retry, catch_notify)["integration_spec"]


def arch_main_process(spec):
    return next(c for c in spec["components"] if c["type"] == "process")


def arch_build_archetype_process_xml(spec, name="Archetype DLQ Golden"):
    from boomi_mcp.categories.components.builders import ProcessFlowBuilder
    from boomi_mcp.categories.integration_builder import _resolve_dependency_tokens

    cfg = arch_main_process(spec)["config"]

    def _rk(token):
        return token[len("$ref:"):]

    registry = {
        _rk(cfg["source"]["connection_id"]): ARCH_DB_CONN_ID,
        _rk(cfg["source"]["operation_id"]): ARCH_DB_OP_ID,
        _rk(cfg["transform"]["map_ref"]): ARCH_MAP_ID,
        _rk(cfg["target"]["connection_id"]): ARCH_REST_CONN_ID,
        _rk(cfg["target"]["operation_id"]): ARCH_REST_OP_ID,
    }
    resolved = _resolve_dependency_tokens(cfg, registry)
    return ProcessFlowBuilder.build(resolved, name=name, folder_name="Golden/Fixtures")


# ---------------------------------------------------------------------------
# K. WSS listener chains (consumed by tests/test_sync_pipeline_adapter_cutover.py)
#
# Canonical since #158. The chains themselves are DEFINED in the JSON parity
# corpus (section L) — the cases carrying a `listener_chain:*` golden identity —
# and `LISTENER_CHAINS` below is read from there, so there is one definition.
# The stage helpers stay: the cut-over tests build their own variants with them.
# ---------------------------------------------------------------------------

CHAIN_TGT = {"connection_id": "TGT-CONN", "operation_id": "TGT-OP"}


def chain_stage(key, kind, defaults, over):
    """A stage whose config defaults every caller may override key-by-key."""
    config = dict(defaults)
    config.update(over)
    return {"key": key, "kind": kind, "config": config}


def chain_listen(key="s", **cfg):
    return chain_stage(
        key, "listener", {"primitive": "wss_listen", "operation_id": "WSSOP-1"}, cfg
    )


def chain_map(key="m", **cfg):
    return chain_stage(key, "map", {"primitive": "map", "map_ref": "MAP-1"}, cfg)


def chain_rest_send(key="t", **cfg):
    return chain_stage(
        key, "send", {"primitive": "rest_send", "action_type": "POST", **CHAIN_TGT}, cfg
    )


def chain_db_write(key="t", **cfg):
    return chain_stage(key, "write", {"primitive": "db_write", **CHAIN_TGT}, cfg)


_LISTENER_CHAIN_CASE_PREFIX = "listener_chain:"


def _listener_chains_from_parity_corpus():
    """``{chain name: stages}`` for every corpus case owning a listener golden.

    READ, not restated (#158): the JSON corpus is the one definition of these
    chains, so the cut-over tests and the golden manifest cannot disagree about
    what a listener chain is.
    """
    corpus = json.loads(
        (_HERE / "fixtures" / "process_ir" / "sync_pipeline_emitter_parity_cases.json")
        .read_text(encoding="utf-8")
    )["cases"]
    chains = {}
    for case in corpus.values():
        identity = case.get("golden_input_case") or ""
        if identity.startswith(_LISTENER_CHAIN_CASE_PREFIX):
            chains[identity[len(_LISTENER_CHAIN_CASE_PREFIX):]] = copy.deepcopy(
                case["config"]["pipeline"]["stages"]
            )
    return dict(sorted(chains.items()))


# All six WSS listener chains — REST/DB/SOAP targets, each with and without a map.
LISTENER_CHAINS = _listener_chains_from_parity_corpus()


def listener_pipeline(stages, **top):
    keys = [s["key"] for s in stages]
    return {
        "process_kind": "sync_pipeline",
        "pipeline": {
            "stages": stages,
            "dependencies": [
                {"from_stage": a, "to_stage": b} for a, b in zip(keys, keys[1:])
            ],
        },
        **top,
    }


def listener_chain_golden_name(chain):
    """The ONE derivation of a listener chain's golden component name."""
    return (
        "Sync Listener "
        + chain.replace("listener_", "").replace("_", " ").title()
        + " Golden"
    )


# ---------------------------------------------------------------------------
# L. The JSON-driven sync-pipeline parity corpus
# ---------------------------------------------------------------------------

def sync_parity_case(case_name):
    """One committed parity case: {config, name, folder_name, anchor}.

    The JSON corpus file is the definition; this accessor is its one Python
    binding, shared by the registry factory below and by
    ``tests/test_sync_pipeline_builder.py``'s golden assertions.  The config is
    deep-copied so no caller can perturb another through the parsed file.
    """
    corpus = json.loads(
        (_HERE / "fixtures" / "process_ir" / "sync_pipeline_emitter_parity_cases.json")
        .read_text(encoding="utf-8")
    )["cases"]
    return copy.deepcopy(corpus[case_name])


def _sync_parity_case(case_name):
    def render():
        case = sync_parity_case(case_name)
        return _sync_pipeline_builder().build(
            case["config"],
            name=case["name"],
            folder_name=case["folder_name"],
        )
    return render


def _sync_parity_entries():
    """One entry per ANCHORED case in the committed parity corpus.

    Derived from the corpus file rather than hand-listed: the corpus already
    records which case owns which anchor, and a second hand-maintained copy of
    that mapping is precisely the drift this programme keeps finding.
    """
    corpus = json.loads(
        (_HERE / "fixtures" / "process_ir" / "sync_pipeline_emitter_parity_cases.json")
        .read_text(encoding="utf-8")
    )["cases"]
    entries = {}
    for case_name in sorted(corpus):
        if not corpus[case_name].get("anchor"):
            continue
        # #158: a case may keep the golden identity its anchor already had. The
        # listener anchors were registered as `listener_chain:*` before they
        # became corpus cases, and re-keying them would move golden-manifest rows.
        input_case = corpus[case_name].get("golden_input_case") or (
            "sync_parity:" + case_name
        )
        entries[input_case] = ("process-component-v1", _sync_parity_case(case_name))
    return entries


# ---------------------------------------------------------------------------
# The registry
# ---------------------------------------------------------------------------

def _build_registry():
    registry = {
        # A — ProcessFlowBuilder, complete Process components
        "process_flow:dataprocess_groovy": ("process-component-v1", _case_dataprocess_groovy),
        "process_flow:dataprocess_split_json": ("process-component-v1", _case_dataprocess_split_json),
        "process_flow:dataprocess_split_xml": ("process-component-v1", _case_dataprocess_split_xml),
        "process_flow:dataprocess_combine_json": ("process-component-v1", _case_dataprocess_combine_json),
        "process_flow:dataprocess_combine_xml": ("process-component-v1", _case_dataprocess_combine_xml),
        "process_flow:document_cache_retrieve": ("process-component-v1", _case_document_cache_retrieve),
        # #184 amendment 3 retired `process_flow:document_cache_remove` (golden-000012):
        # its target, wired after the Remove from Cache, never runs. The terminal
        # removal is registered below as `issue184:cache_remove_terminal_branch`.
        "process_flow:return_documents_terminal": ("process-component-v1", _case_return_documents_terminal),
        "process_flow:branch_fanout": ("process-component-v1", _case_branch_fanout),
        "process_flow:decision_conditional": ("process-component-v1", _case_decision_conditional),
        "process_flow:flow_control_batching": ("process-component-v1", _case_flow_control_batching),
        "process_flow:flow_sequence_decision_branch_map": ("process-component-v1", _case_flow_sequence_decision_branch_map),
        # #184 amendment 3 retired `process_flow:flow_sequence_cache_load_retrieve_remove`
        # (golden-000018) and `process_flow:flow_sequence_cache_put_get` (golden-000019):
        # a read wired straight after Add to Cache never runs. The ordered-leg staging
        # graphs replace them below.
        "process_flow:flow_sequence_exception_terminal": ("process-component-v1", _case_flow_sequence_exception_terminal),
        "process_flow:set_properties_ddp_dpp": ("process-component-v1", _case_set_properties_sequence),
        # B — dynamic path
        "dynamic_path:target_profile": ("process-component-v1", _case_dynamic_path_target_profile),
        "dynamic_path:source_ddp": ("process-component-v1", _case_dynamic_path_source_ddp),
        "dynamic_path:source_role_profile": ("process-component-v1", _case_dynamic_path_source_role_profile),
        "dynamic_path:both_sides": ("process-component-v1", _case_dynamic_path_both_sides),
        # C — scoped try/catch + DLQ
        "trycatch_dlq:document_cache": ("process-component-v1", _case_try_catch_dlq_document_cache),
        "trycatch_dlq:document_cache_retry2": ("process-component-v1", _case_try_catch_dlq_retry_count_2),
        "trycatch_dlq:error_subprocess": ("process-component-v1", _case_try_catch_dlq_error_subprocess),
        # #184 amendment 3: the same builder configurations, now emitted with the DLQ
        # cache write as the catch leg's end (golden-000059 and golden-000005 retired
        # with their dead synthetic Stops).
        "trycatch_dlq:notify_document_cache_terminal": ("process-component-v1", _case_try_catch_notify_dlq_document_cache),
        "trycatch_dlq:connector_scope_notify_terminal": ("process-component-v1", _case_connector_scoped_trycatch_notify),
        "trycatch_dlq:exception_catch_path": ("process-component-v1", _case_exception_catch_path),
        # #159 S2: the ConnectionOverride survivor, through the canonical typed route,
        # before S3 retires the two archetype-path goldens that carried the block.
        "trycatch_dlq:notify_document_cache_connection_override": (
            "process-component-v1", _case_try_catch_notify_dlq_connection_override
        ),
        # D — listener start
        "sync_pipeline:listener_wss_start": ("process-component-v1", _case_listener_wss_start),
        # E — M11 composed examples
        "m11:cache_property_basic": ("process-component-v1", _case_m11_cache_property_basic),
        "m11:processproperty_map_function": ("component-xml-v1", _case_m11_processproperty_map_function),
        # F — wrapper subprocess
        "wrapper_subprocess:standalone_parent": ("process-component-v1", _case_processcall_standalone_parent),
        # G0 — #153 canonical full component envelope, via the PUBLIC chain
        "canonical_envelope:appliable_rest": ("process-component-v1", _canonical_envelope_case()),
        # G — ProcessIR rich control bodies
        "process_ir_rich:branch_mixed_connectors": ("process-xml-v1", _rich_case("branch_mixed_connectors.json")),
        "process_ir_rich:decision_nested_bare_false_stop": ("process-xml-v1", _rich_case("decision_nested_bare_false_stop.json")),
        "process_ir_rich:branch_process_call": ("process-xml-v1", _rich_case("branch_process_call.json")),
        # H — ProcessIR error-handling anchors
        "process_ir_error:process_retry0_exception": ("process-xml-v1", _error_case("scoped_try_catch_process_retry0_exception")),
        "process_ir_error:notify_terminal_process_call": ("process-xml-v1", _recovery_case("scoped_try_catch_notify_terminal_process_call")),
        "process_ir_error:serialized_connector_regions": ("process-xml-v1", _error_case("serialized_connector_regions_notify_dlq")),
        "process_ir_error:connector_read_retry5_cache_catch": ("process-xml-v1", _error_case("scoped_try_catch_connector_read_retry5_cache_catch")),
        "process_ir_error:connector_read_to_connector_catch": ("process-xml-v1", _error_case("scoped_try_catch_connector_read_to_connector_catch")),
        # H2 — #154 M12.16 grammar widenings
        "issue154:try_flow_control": ("process-xml-v1", _issue154_case("try_flow_control")),
        "issue154:try_data_process": ("process-xml-v1", _issue154_case("try_data_process")),
        "issue154:try_return_documents": ("process-xml-v1", _issue154_case("try_return_documents")),
        "issue154:source_target_return_documents": ("process-xml-v1", _issue154_case("source_target_return_documents")),
        # #184 amendment 3 retired `issue154:catch_cache_put_exception` (golden-000066):
        # the Exception after the catch-body cache write never throws.
        "issue154:connector_linear_interleave": ("process-xml-v1", _issue154_case("connector_linear_interleave")),
        # H4 — #155 the canonical per-document request path, both connector roles
        # #184 amendment 2 §5: `issue155:source_dynamic_path_profile` (golden-000072) is
        # retired — its first writer reads a profile element off the empty scheduled
        # entry, which #184 refuses. Its safe replacement keeps the source role and
        # composes the path from a run-supplied process property instead.
        "issue184:source_dynamic_path_dpp": ("process-xml-v1", _issue184_case("source_dynamic_path_dpp")),
        # #184 A8: the canonical mapped both-sides dynamic path, byte-compared with the
        # legacy oracle `dynamic_path:both_sides` (golden-000079) it retires.
        "issue184:both_sides_dynamic_path": (
            "process-xml-v1", _issue184_case("both_sides_dynamic_path", symbols_factory=issue184_symbols)
        ),
        # #184 amendment 3 §6: the safe replacements for the retired cache-successor
        # goldens. Expected bytes come from the pristine branch-point compiler, each
        # cache and Exception shape checked against an executed or platform-authored
        # capture (`tests/fixtures/boomi/process_ir/issue184/oracle/terminal_cache_canonical.MANIFEST.json`).
        "issue184:cache_remove_terminal_branch": (
            "process-xml-v1", _issue184_case("cache_remove_terminal_branch", symbols_factory=error_symbols)
        ),
        "issue184:cache_stage_read_remove": (
            "process-xml-v1", _issue184_case("cache_stage_read_remove", symbols_factory=error_symbols)
        ),
        "issue184:cache_stage_read": (
            "process-xml-v1", _issue184_case("cache_stage_read", symbols_factory=error_symbols)
        ),
        "issue184:catch_exception_without_cache_put": (
            "process-xml-v1", _issue184_case("catch_exception_without_cache_put", symbols_factory=error_symbols)
        ),
        # #197 — a Decision reading a dynamic process property (capture-spliced golden)
        "issue197:process_decision": ("process-xml-v1", _issue197_case("process_decision")),
        "issue155:target_dynamic_path_profile": ("process-xml-v1", _issue155_case("target_dynamic_path_profile")),
        "issue155:target_dynamic_path_ddp": ("process-xml-v1", _issue155_case("target_dynamic_path_ddp")),
        # H3 — #180 the effect-declaration channel, through the PUBLIC chain
        "issue180:map_declared_effect": ("process-component-v1", _issue180_effect_case("map_declared_effect")),
        "issue180:subprocess_declared_effect": ("process-component-v1", _issue180_effect_case("subprocess_declared_effect")),
        "issue180:external_writer_declared_effect": ("process-component-v1", _issue180_effect_case("external_writer_declared_effect")),
        # I — recipe goldens: pinned fan-out 2.0.0 and a direct canonical unit (#159 S2)
        "recipe:compose_stream": ("process-xml-v1", _recipe_case("compose_stream")),
        "recipe:compose_all_cache": ("process-xml-v1", _recipe_case("compose_all_cache")),
        "recipe:api_to_api_sync_0": ("process-xml-v1", _recipe_case("api_to_api_sync_0")),
        # J — archetype-path DLQ: retired. golden-000060 (#184 amendment 3, dead
        # synthetic Stops); golden-000056 and golden-000088 (#159 S3, with the
        # archetype route that rendered them — their DLQ bytes are re-homed onto the
        # L1 preset as recorded digests in tests/patterns/test_database_to_api_sync_dlq.py).
        # K — the six WSS listener chains register from the parity corpus below
        # under their `listener_chain:*` identities (#158).
    }
    registry.update(_sync_parity_entries())
    return registry


CASE_REGISTRY = _build_registry()


class UnknownCase(KeyError):
    """The manifest names an input_case this registry does not define."""


class RendererMismatch(ValueError):
    """The manifest's renderer disagrees with the case's declared renderer."""


def declared_renderer(input_case):
    try:
        return CASE_REGISTRY[input_case][0]
    except KeyError:
        raise UnknownCase(input_case)


def render_golden_case(input_case, renderer):
    """Render one case and return its RAW bytes.

    Never reads the expected file, never normalises, never re-serialises.
    """
    try:
        declared, factory = CASE_REGISTRY[input_case]
    except KeyError:
        raise UnknownCase(input_case)
    if renderer != declared:
        raise RendererMismatch(
            "case {0!r} is a {1} case; the manifest says {2}".format(
                input_case, declared, renderer
            )
        )
    if renderer not in RENDERERS:  # pragma: no cover - closed by declared_renderer
        raise RendererMismatch("unknown renderer {0!r}".format(renderer))
    try:
        emitted = factory()
    except BaseException as exc:  # noqa: BLE001 - Skipped derives from BaseException
        # A renderer must RENDER. If a producer module's helper reaches
        # `pytest.skip()`, the per-commit golden test would report "skipped" and
        # the suite would stay green with that golden never rendered or
        # graph-verified — within the skip cap, invisibly. Converting it into a
        # hard failure keeps "every active golden ran" true in the ordinary suite
        # and not only under the explicit `wave` command.
        # Match the whole MRO, not the exact class: `pytest.xfail()` raises
        # `XFailed`, a SUBCLASS of `Failed`, which an exact-name comparison
        # misses — and an xfailed golden test is green, so the golden would go
        # unrendered with CI none the wiser. Checked by name rather than by
        # importing pytest, because this module also runs in a plain child
        # process outside pytest.
        # `unittest.SkipTest` too: pytest honours it as a skip, so re-raising it
        # left a golden unrendered while the run stayed green under the cap.
        _outcomes = {"Skipped", "SkipTest", "Failed", "XFailed", "OutcomeException",
                     "Exit"}
        if _outcomes.intersection(base.__name__ for base in type(exc).__mro__):
            raise RendererMismatch(
                "case {0!r} raised {1} instead of rendering; a golden renderer may "
                "not opt out — retire the row if the case is gone".format(
                    input_case, type(exc).__name__
                )
            )
        raise
    if isinstance(emitted, bytes):
        return emitted
    if not isinstance(emitted, str):
        raise RendererMismatch(
            "case {0!r} produced {1}, not text".format(input_case, type(emitted).__name__)
        )
    return emitted.encode("utf-8")


# ---------------------------------------------------------------------------
# Child-process entry point used by scripts/wave_gate.py
# ---------------------------------------------------------------------------

def _main(argv=None):
    parser = argparse.ArgumentParser(description="render golden cases (machine use)")
    parser.add_argument(
        "--render", metavar="REQUEST_JSON", required=True,
        help="path to a JSON list of {id, input_case, renderer} objects",
    )
    args = parser.parse_args(argv)
    with open(args.render, "rb") as handle:
        request = json.loads(handle.read().decode("utf-8"))

    out = sys.stdout
    for item in request:
        payload = render_golden_case(item["input_case"], item["renderer"])
        out.write(json.dumps({
            "id": item["id"],
            "len": len(payload),
            "sha256": hashlib.sha256(payload).hexdigest(),
            "b64": base64.b64encode(payload).decode("ascii"),
        }, sort_keys=True) + "\n")
    out.flush()
    return 0


if __name__ == "__main__":  # pragma: no cover
    sys.exit(_main())
