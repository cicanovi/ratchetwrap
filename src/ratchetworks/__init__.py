"""Public API for RatchetWrap's native statechart runtime."""
from .context import Context, TransitionEvidence
from ._durable import SQLiteStore, DurableRunError
from ._reconcile import Reconciliation, ReconciliationReceipt, MISSING_RESULT
from .exceptions import DefinitionError
from .nodes.agent import Agent, AgentProfile
from .nodes.function import Function
from .outcomes import AgentReceipt, Outcome, RunResult, CleanupStatus
from .runtime import Runtime, Run, RunStatus, RunState, ApplicationState
from .nodes.gate import Gate
from .budget import Budget
from .policy import Policy, Rule, PolicyDecision
from .approval import ApprovalRequest, ApprovalDecision
from .capabilities import Requirement
from .contracts import EffectContract, EffectObservation, EffectStatus, Operation, Assessment, SessionIntent
from .events import Event, Settlement, ValueRecord
from .workflow import Workflow

__all__ = ["Agent", "AgentProfile", "AgentReceipt", "Context", "DefinitionError", "Function", "Outcome", "RunResult", "Runtime", "Workflow"]

__all__ += ["Run", "RunStatus", "RunState", "ApplicationState", "CleanupStatus", "SessionIntent", "Gate", "Budget", "Policy", "Rule", "PolicyDecision",
            "ApprovalRequest", "ApprovalDecision", "Requirement", "EffectContract",
            "EffectObservation", "EffectStatus", "Operation", "Assessment", "Event", "Settlement", "ValueRecord"]

__all__ += ["SQLiteStore", "DurableRunError", "TransitionEvidence"]

__all__ += ["Reconciliation", "ReconciliationReceipt", "MISSING_RESULT"]

from .plan import Plan, Task, Criterion, WorkOrder, EvidenceRef, Judgment, PlanError, SelectionView, default_selector
from .nodes.schedule import Schedule, OrderResult, Return
from ._plan_state import Disposition
from ._scheduled import BatchStatus
__all__ += ["Plan", "Task", "Criterion", "WorkOrder", "EvidenceRef", "Judgment", "PlanError", "SelectionView", "default_selector", "Schedule", "Return", "OrderResult", "Disposition", "BatchStatus"]

from .plan import (ReferenceLimits, BindingRule, HistoryRule, CurrentRule, SelectProposal,
                   RepeatProposal, RebaseProposal, CompleteProposal, AbstainProposal)
__all__ += ["ReferenceLimits", "BindingRule", "HistoryRule", "CurrentRule", "SelectProposal",
            "RepeatProposal", "RebaseProposal", "CompleteProposal", "AbstainProposal"]

from .profile import Scope, Preferences, Caps, EffectiveScope
from ._cases import Choice, CaseEvidence, RecoveryAction, RecoveryView
from ._isolation import Footprint, RecipientLimit
from .nodes.agent import TransportLimits
from ._custody import ChildObservation, observe_child
from ._inspection import InspectionLimits
from ._store import StoreError, StoreBusy
from ._codec import CodecError

__all__ += ["Scope", "Preferences", "Caps", "EffectiveScope", "Choice", "CaseEvidence",
            "RecoveryAction", "RecoveryView", "Footprint", "RecipientLimit", "TransportLimits",
            "ChildObservation", "observe_child", "InspectionLimits", "StoreError", "StoreBusy", "CodecError"]

from .composition import Composition, Subworkflow, Region, ParallelGroup, Claims, Member
from .topology import (GraphLimits, GraphSpec, GraphBuilder, Component, Condition,
                       Registry, Checkpoint, Arrival, Resolved, EditPolicy, Route)
__all__ += ['Composition','Subworkflow','Region','ParallelGroup','Claims','Member',
            'GraphLimits','GraphSpec','GraphBuilder','Component','Condition',
            'Registry','Checkpoint','Arrival','Resolved','EditPolicy','Route']
from ._family_audit import audit_family
__all__ += ['audit_family']


from .nodes.agent import RetireSession
__all__ += ["RetireSession"]

# The optional protocol SDK is deliberately absent from the public import path.
def __getattr__(name):
    if name == "WireOptions":
        from .integrations._acp_options import WireOptions
        return WireOptions
    if name in {"Communication", "Packet", "Block", "ArtifactStore", "ArtifactRef", "ContentError"}:
        from . import communication
        return getattr(communication, name)
    raise AttributeError(name)

__all__ += ["WireOptions", "Communication", "Packet", "Block", "ArtifactStore", "ArtifactRef", "ContentError"]
