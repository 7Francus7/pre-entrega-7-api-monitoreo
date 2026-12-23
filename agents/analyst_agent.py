from langchain_core.messages import AIMessage
from langchain_core.tools import tool

from state import Analysis, AnalystInput


@tool
def compare(before: int, after: int) -> Analysis:
    """Calcula la variación en unidades y en porcentaje sobre la base."""
    delta = after - before
    return Analysis(
        delta=delta, percent=round(100 * delta / before, 2) if before else None
    )


def analyze(state: AnalystInput):
    before, after = (state["evidence"][m]["units"] for m in state["periods"])
    result = compare.invoke({"before": before, "after": after})
    if (
        not isinstance(result, dict)
        or type(result.get("delta")) is not int
        or "percent" not in result
        or (
            result["percent"] is not None
            and type(result["percent"]) not in (int, float)
        )
    ):
        return {
            "analysis": None,
            "messages": [
                AIMessage(
                    name="Analista",
                    content="La herramienta devolvió un esquema inválido.",
                )
            ],
        }
    pct = result["percent"]
    relative = (
        f"{pct:+.2f} %" if pct is not None else "porcentaje indefinido (base cero)"
    )
    text = f"Diferencia de {result['delta']:+d} unidades, {relative}."
    return {"analysis": result, "messages": [AIMessage(name="Analista", content=text)]}
