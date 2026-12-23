import asyncio
import re
import sys
from typing import Literal

from langchain_core.messages import AIMessage
from langgraph.graph import END, START, MessagesState, StateGraph

from agents.analyst_agent import analyze
from agents.research_agent import research
from state import Route, State

MAX_STEPS = 4
EXAMPLE = "Investigá las ventas de 2025-01 y 2026-01 y calculá la variación porcentual."


def validation(state: State):
    """Admite evidencia trazable y contrasta el cálculo con los datos aprobados."""
    if state["next_agent"] == "Investigador":
        evidence = state["evidence"].copy()
        source = "archivo" if state["archive"] else "actual"
        for month, row in state.get("batch", {}).items():
            if not isinstance(row, dict):
                continue
            units = row.get("units")
            if (
                month in state["pending"]
                and row.get("source") == source
                and type(units) is int
                and units >= 0
            ):
                evidence[month] = row
        missing = [m for m in state["periods"] if m not in evidence]
        reason = (
            "Faltan registros válidos para " + ", ".join(missing)
            if missing
            else "Fuentes completas."
        )
        return {
            "evidence": evidence,
            "pending": missing,
            "batch": {},
            "analysis": None,
            "reason": reason,
        }

    a, b = (state["evidence"][m]["units"] for m in state["periods"])
    result = state.get("analysis")
    valid = bool(
        result
        and result.get("delta") == b - a
        and "percent" in result
        and result["percent"] == (round((b - a) * 100 / a, 2) if a else None)
    )
    return {
        "analysis": result if valid else None,
        "task_completed": valid,
        "reason": "Cálculos verificados."
        if valid
        else "El cálculo no coincide con las ventas."
        if result
        else "El resultado está incompleto.",
    }


def supervisor(state: State):
    steps = state.get("steps", 0)
    init = {}

    def decide(target: Route, reason: str):
        return {
            **init,
            "next_agent": target,
            "reason": reason,
            "steps": steps + int(target != "Sintesis"),
            "messages": [AIMessage(name="Supervisor", content=f"{target} - {reason}")],
        }

    if steps == 0:
        query = state["messages"][-1].content
        months = re.findall(r"\b[0-9]{4}-(?:0[1-9]|1[0-2])\b", query)
        init.update(
            periods=months,
            pending=months,
            evidence={},
            archive=False,
            task_completed=False,
        )
        if (
            len(months) != 2
            or months[0] == months[1]
            or not re.search(r"\bventas?\b", query, re.IGNORECASE)
        ):
            return decide(
                "Sintesis", "Indicá ventas y dos meses distintos en formato AAAA-MM."
            )
        return decide("Investigador", "Buscá ambos meses en el registro actual.")

    if state["task_completed"]:
        return decide("Sintesis", state["reason"])
    if steps >= MAX_STEPS:
        return decide("Sintesis", f"Límite de delegaciones. {state['reason']}")
    if state["pending"]:
        if state["archive"]:
            return decide("Sintesis", state["reason"])
        init["archive"] = True
        return decide("Investigador", state["reason"] + ". Consultá el archivo.")
    if state["next_agent"] == "Analista":
        return decide(
            "Analista", state["reason"] + " Recalculá desde los datos aprobados."
        )
    return decide(
        "Analista", state["reason"] + " Calculá la diferencia y el porcentaje."
    )


def route(state: State) -> Literal["Investigador", "Analista", "Sintesis"]:
    return state["next_agent"]


def synthesis(state: State):
    if not state["task_completed"]:
        text = "Comparación incompleta. " + state["reason"]
    else:
        result = state["analysis"]
        values = [
            f"{m} ({state['evidence'][m]['source']}): {state['evidence'][m]['units']}"
            for m in state["periods"]
        ]
        pct = result["percent"]
        change = (
            f"{pct:+.2f} %"
            if pct is not None
            else "porcentaje indefinido porque la base es cero"
        )
        text = f"Ventas simuladas en unidades. {' | '.join(values)}. Variación: {result['delta']:+d} unidades ({change})."
    return {"messages": [AIMessage(name="Sintesis", content=text)]}


def build_graph():
    builder = StateGraph(State, input_schema=MessagesState)
    builder.add_node("Supervisor", supervisor)
    builder.add_node("Investigador", research)
    builder.add_node("Analista", analyze)
    builder.add_node("Validation", validation)
    builder.add_node("Sintesis", synthesis)
    builder.add_edge(START, "Supervisor")
    builder.add_conditional_edges("Supervisor", route)
    for name in ("Investigador", "Analista"):
        builder.add_edge(name, "Validation")
    builder.add_edge("Validation", "Supervisor")
    builder.add_edge("Sintesis", END)
    return builder.compile()


graph = build_graph()


async def run(query: str):
    state = await graph.ainvoke({"messages": [("user", query)]})
    for msg in state["messages"]:
        print(f"{msg.name or 'Usuario'}: {msg.content}")
    return state


if __name__ == "__main__":
    asyncio.run(run(" ".join(sys.argv[1:]) or EXAMPLE))
