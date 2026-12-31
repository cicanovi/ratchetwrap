from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class Requirement:
    property: str
    restriction: str
    scope: str = "channel"

    def __post_init__(self):
        if any(
            not isinstance(s, str) or not s.strip()
            for s in (self.property, self.restriction, self.scope)
        ):
            raise ValueError("invalid requirement")


_CLIENT = {
    ("acp.client.fs.read", "denied", "channel"),
    ("acp.client.fs.read", "unavailable", "channel"),
    ("acp.client.fs.write", "denied", "channel"),
    ("acp.client.fs.write", "unavailable", "channel"),
    ("acp.client.terminal", "denied", "channel"),
    ("acp.client.terminal", "unavailable", "channel"),
    ("acp.client.permission", "denied", "channel"),
}


def host_satisfies(req, kind):
    if kind != "agent":
        return False
    if req.property.startswith("acp.feature:"):
        return req.restriction == "supported" and req.scope == "peer"
    return (req.property, req.restriction, req.scope) in _CLIENT


def negotiated_satisfies(req, capabilities):
    from .integrations._acp_options import peer_support

    return peer_support(req.property.removeprefix("acp.feature:"), capabilities)
