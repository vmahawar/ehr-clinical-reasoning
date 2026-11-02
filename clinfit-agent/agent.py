from databricks_openai import AsyncDatabricksOpenAI
from databricks.sdk import WorkspaceClient
import json
import mlflow
import os
import re
import traceback

from ehr_tools import TOOL_REGISTRY

# --- Databricks OpenAI client (AI Gateway) -----------------------------
client = AsyncDatabricksOpenAI(use_ai_gateway=True)

mlflow.set_tracking_uri("databricks")

# Read environment variables injected by the DAB
SERVING_ENDPOINT_NAME = os.getenv("SERVING_ENDPOINT_NAME")
experiment_id = os.getenv("MLFLOW_EXPERIMENT_ID")

if experiment_id:
    try:
        mlflow.set_experiment(experiment_id=experiment_id)
    except Exception:
        pass

ws = WorkspaceClient()

# Injected by app.yaml (rendered from config.yaml by notebook 2) — falls back
# for local/offline runs where the app.yaml env is not present.
AGENT_NAME = os.getenv("APP_NAME", "clinfit-agent")

# --- Build tool descriptions for the system prompt ----------------------
_tool_lines = []
for _name, _meta in TOOL_REGISTRY.items():
    _params = ", ".join(f"{p}: {t}" for p, t in _meta["params"].items())
    _tool_lines.append(f"  - {_name}({_params}) -- {_meta['description']}")
TOOL_LIST_TEXT = "\n".join(_tool_lines)

# --- Build the system prompt --------------------------------------------
_BASE_INSTRUCTIONS = (
    f"You are {AGENT_NAME}, an autonomous clinical reasoning assistant\n"
    "for longitudinal patient fitness assessment and health deterioration\n"
    "prediction from MIMIC-IV electronic health records.\n\n"
    "Your capabilities:\n"
    "1. QUERY CLINICAL DATA - Use your tools to retrieve patient demographics,\n"
    "   encounter timelines, diagnoses (ICD-10), medications, procedures,\n"
    "   vital signs, and lab results across general, ED, and ICU settings.\n"
    "2. BUILD CLINICAL CONTEXT - Use build_clinical_context for a comprehensive\n"
    "   structured summary of a patient clinical trajectory.\n"
    "3. ASSESS FITNESS - Evaluate physiological fitness based on vital sign\n"
    "   trends, multi-morbidity patterns, and medication complexity.\n"
    "4. IDENTIFY DETERIORATION - Detect health deterioration from rising\n"
    "   emergency visits, worsening vitals, and accumulating conditions.\n\n"
    "Guidelines:\n"
    "- Always start by listing available tables or patients.\n"
    "- When analyzing a specific patient, use build_clinical_context first.\n"
    "- Present findings in a structured format with citations from the data.\n"
    "- Flag potential concerns that warrant clinical attention.\n"
)

# Tool-call format: the model wraps a JSON object in 10100 ... 10101 markers
# We use numeric markers to avoid confusion with markdown code fences
_TOOL_FORMAT = (
    "\n\n## AVAILABLE TOOLS\n\n"
    "You have access to the following tools. When you need to call a tool,\n"
    "output ONLY a tool-call block in this exact format with no other text:\n\n"
    "10100\n"
    '{"name": "tool_name", "arguments": {"param": "value"}}\n'
    "10101\n\n"
    "After you output a tool call, the system will execute it and return\n"
    "the result. Then continue your analysis. You can call multiple tools\n"
    "in sequence. When you have all the information you need, provide your\n"
    "final clinical assessment WITHOUT any tool-call blocks.\n\n"
    "Tools:\n"
)

SYSTEM_PROMPT = _BASE_INSTRUCTIONS + _TOOL_FORMAT + TOOL_LIST_TEXT + "\n"

# Regex to detect tool-call blocks (10100 ... 10101)
_TOOL_CALL_RE = re.compile(r'10100\s*(\{.*?\})\s*10101', re.DOTALL)


@mlflow.trace(name="execute_tool", span_type="TOOL")
def _execute_tool(name: str, arguments: dict) -> str:
    if name not in TOOL_REGISTRY:
        return json.dumps({"error": f"Unknown tool: {name}"})
    func = TOOL_REGISTRY[name]["func"]
    try:
        return func(**arguments)
    except Exception as exc:
        return json.dumps({"error": f"Tool '{name}' failed: {exc}"})


@mlflow.trace(name="llm_chat", span_type="LLM")
async def _llm_chat(messages):
    return await client.chat.completions.create(
        model=SERVING_ENDPOINT_NAME,
        messages=messages,
        max_tokens=4096,
        temperature=0.3,
    )


@mlflow.trace(
    name=f"{AGENT_NAME.replace('-', '_')}_run",
    span_type="AGENT",
    attributes={"agent_name": AGENT_NAME},
)
async def run_agent(messages: list[dict]) -> str:
    try:
        with mlflow.start_run(nested=True):
            mlflow.log_param("agent_name", AGENT_NAME)
            mlflow.log_param("model_endpoint", SERVING_ENDPOINT_NAME)
            mlflow.log_param("num_messages", len(messages))
            mlflow.log_text(json.dumps(messages, indent=2), "inputs/messages.json")
    except Exception:
        pass

    conversation = [{"role": "system", "content": SYSTEM_PROMPT}]
    for msg in messages:
        conversation.append({"role": msg["role"], "content": msg["content"]})

    MAX_TOOL_ROUNDS = 8
    for _ in range(MAX_TOOL_ROUNDS):
        try:
            response = await _llm_chat(conversation)
        except Exception as exc:
            return f"Error contacting model endpoint: {exc}"

        content = response.choices[0].message.content or ""
        tool_calls = _TOOL_CALL_RE.findall(content)

        if not tool_calls:
            try:
                mlflow.log_text(content, "outputs/final_output.txt")
            except Exception:
                pass
            return content

        conversation.append({"role": "assistant", "content": content})

        for tc_json in tool_calls:
            try:
                tc = json.loads(tc_json)
                tool_name = tc.get("name", "")
                tool_args = tc.get("arguments", {})
                result = _execute_tool(tool_name, tool_args)
            except json.JSONDecodeError:
                result = json.dumps({"error": "Invalid JSON in tool call"})
            except Exception as exc:
                result = json.dumps({"error": f"Tool execution error: {exc}"})

            conversation.append({
                "role": "user",
                "content": (
                    f"<tool_result>{result}</tool_result>\n\n"
                    "Continue your analysis using this data. "
                    "If you need more information, call another tool. "
                    "Otherwise, provide your final assessment."
                ),
            })

    # Exhausted tool rounds -- ask for a summary
    conversation.append({
        "role": "user",
        "content": (
            "You have reached the maximum number of tool calls. "
            "Please provide your final clinical assessment based on "
            "all the data gathered so far."
        ),
    })
    try:
        response = await _llm_chat(conversation)
        final_output = response.choices[0].message.content or ""
    except Exception:
        final_output = "I reached the maximum number of tool calls."

    try:
        mlflow.log_text(final_output, "outputs/final_output.txt")
    except Exception:
        pass
    return final_output