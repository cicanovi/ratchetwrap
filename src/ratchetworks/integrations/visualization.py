import json

from ..workflow import Definition


def to_dot(definition: Definition) -> str:
    quote = lambda value: json.dumps(value, ensure_ascii=False)
    lines = ["digraph " + quote(definition.name) + " {"]
    for state in (*definition.actions, *definition.terminals):
        shape = "doublecircle" if state in definition.terminals else "box"
        lines.append(f"  {quote(state)} [shape={shape}];")
    for edge in definition.edges:
        label = edge.event
        if edge.guard is not None:
            label += " [guard]"
        lines.append(f"  {quote(edge.source)} -> {quote(edge.target)} [label={quote(label)}];")
    lines.append("}")
    return "\n".join(lines) + "\n"
