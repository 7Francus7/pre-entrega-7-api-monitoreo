from langgraph.types import interrupt


def approval(state):
    decision = interrupt({
        "reason": "Publicar un informe requiere aprobación humana.",
        "report": state["report"],
    })
    return {"approved": decision is True}
