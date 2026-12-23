import sqlite3
from contextlib import closing
from pathlib import Path
from typing import Literal

from langchain_core.messages import AIMessage
from langchain_core.tools import tool

from state import Evidence, ResearchInput

DATA = Path(__file__).resolve().parents[1] / "data" / "ventas.sql"


@tool
def search_sales(
    periods: list[str], source: Literal["actual", "archivo"]
) -> dict[str, Evidence]:
    """Consulta exclusivamente los meses solicitados en una fuente."""
    with closing(sqlite3.connect(":memory:")) as db:
        db.executescript(DATA.read_text(encoding="utf-8-sig"))
        placeholders = ",".join("?" for _ in periods)
        rows = db.execute(
            f"SELECT mes, unidades FROM ventas WHERE fuente = ? AND mes IN ({placeholders})",
            (source, *periods),
        )
        return {month: Evidence(units=n, source=source) for month, n in rows}


async def research(state: ResearchInput):
    source = "archivo" if state["archive"] else "actual"
    found = await search_sales.ainvoke({"periods": state["pending"], "source": source})
    if not isinstance(found, dict):
        found = {}
    detail = (
        ", ".join(
            f"{m} = {v.get('units')}" for m, v in found.items() if isinstance(v, dict)
        )
        or "sin registros"
    )
    return {
        "batch": found,
        "messages": [
            AIMessage(name="Investigador", content=f"Ventas ({source}): {detail}.")
        ],
    }
