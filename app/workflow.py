from typing import Literal

from langchain_google_genai import ChatGoogleGenerativeAI
from langgraph.graph import END, START, StateGraph
from typing_extensions import TypedDict

from app.config import Settings
from app.hitl import approval
from graph import graph as specialists


class JobState(TypedDict, total=False):
    query: str
    action: Literal["analyze", "publish"]
    report: str
    approved: bool
    summary: str
    published: bool
    completed: bool


def build_workflow(checkpointer, config: Settings):
    async def analyze(state: JobState):
        result = await specialists.ainvoke({"messages": [("user", state["query"])]})
        return {"report": result["messages"][-1].content,
                "completed": result["task_completed"]}

    def choose(state: JobState) -> Literal["approval", "finish"]:
        return "approval" if state["action"] == "publish" and state["completed"] else "finish"

    async def finish(state: JobState):
        summary = state["report"]
        if config.enable_llm and state["completed"]:
            model = ChatGoogleGenerativeAI(model=config.gemini_model, api_key=config.google_api_key,
                                           max_output_tokens=1024, timeout=30)
            response = await model.ainvoke([
                ("system", "Resumí en español el informe. Conservá todas las cifras."),
                ("human", state["report"]),
            ])
            summary = response.text
        return {"summary": summary, "published": False}

    def after_approval(state: JobState) -> Literal["publish", "reject"]:
        return "publish" if state["approved"] else "reject"

    async def publish(state: JobState):
        result = await finish(state)
        # El worker persiste el informe publicado junto con el resultado del job.
        return {**result, "published": True}

    def reject(state: JobState):
        return {"published": False, "summary": "Publicación rechazada."}

    builder = StateGraph(JobState)
    builder.add_node("analyze", analyze)
    builder.add_node("approval", approval)
    builder.add_node("finish", finish)
    builder.add_node("publish", publish)
    builder.add_node("reject", reject)
    builder.add_edge(START, "analyze")
    builder.add_conditional_edges("analyze", choose)
    builder.add_conditional_edges("approval", after_approval)
    builder.add_edge("finish", END)
    builder.add_edge("publish", END)
    builder.add_edge("reject", END)
    return builder.compile(checkpointer=checkpointer)
