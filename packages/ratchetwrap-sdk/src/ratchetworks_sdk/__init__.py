"""Compose workflow declarations. Native runtime ownership stays explicit."""
from importlib import import_module
from . import kernel
from .kernel import *

_COMPONENTS = {
    "AdaptiveRegion": "components.organization",
    "AgentTurn": "components.lifecycle",
    "ApprovalGate": "components.lifecycle",
    "AttemptRecord": "utilities.candidates",
    "Basis": "utilities.candidates",
    "BlueprintTemplate": "components.recipes",
    "Candidate": "utilities.candidates",
    "ClaimSet": "components.organization",
    "ConsentPath": "components.lifecycle",
    "Consider": "components.recipes",
    "Deliberate": "components.recipes",
    "Diagnostic": "utilities.candidates",
    "Disclosure": "utilities.packets",
    "Factory": "components.lifecycle",
    "FanOut": "components.organization",
    "ForEach": "components.organization",
    "Gather": "components.recipes",
    "Generated": "components.organization",
    "IssueArtifact": "utilities.packets",
    "ParameterChain": "components.organization",
    "Preference": "utilities.candidates",
    "Ranked": "components.organization",
    "Recover": "components.lifecycle",
    "Refine": "components.recipes",
    "Retention": "utilities.candidates",
    "ReviewQueue": "components.recipes",
    "RosterChoice": "components.organization",
    "RunView": "components.lifecycle",
    "SelectOrEscalate": "components.recipes",
    "Selection": "utilities.candidates",
    "SessionScope": "components.lifecycle",
    "WorkQueue": "components.organization",
    "choose": "utilities.candidates",
    "plan_packet": "utilities.packets",
    "submit_decision": "components.lifecycle"
}
__all__ = [*kernel.__all__, *_COMPONENTS]


def __getattr__(name):
    if name in _COMPONENTS:
        return getattr(import_module("." + _COMPONENTS[name],__name__),name)
    raise AttributeError(name)

# Explicit opt-in names keep the historical wildcard namespace exact.
_COMPONENTS.update({name: "components.systems" for name in
                    "Assembly Scope Cell Revision Refinement Eligible SubjectReview Batch Quota Allowance Retain".split()})
_COMPONENTS.update({name: "components.managed" for name in
                    "Deployment Specialization Managed RunSnapshot Operator".split()})
_COMPONENTS["LocalReview"] = "components.local_review"
_COMPONENTS.update({name: "kernel" for name in ("structure", "Structural")})
_COMPONENTS.update({name: "components.trial" for name in ("Projection", "Trial")})
