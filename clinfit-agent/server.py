import uvicorn
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel

from agent import run_agent

app = FastAPI()

CHAT_UI = Path(__file__).parent / "chat.html"
# Thumbnail ships inside the app folder (clinfit-agent/images/) so it is
# included in SNAPSHOT deployments — the workspace-level ../images folder
# is NOT part of the deployed app. Served at both /thumbnail and
# /images/clinfit-agent-thumbnail.png (the path chat.html references).
THUMBNAIL = Path(__file__).parent / "images" / "clinfit-agent-thumbnail.png"


class ChatRequest(BaseModel):
    input: list[dict]


@app.get("/", response_class=HTMLResponse)
async def root():
    return CHAT_UI.read_text()


@app.get("/thumbnail")
@app.get("/images/clinfit-agent-thumbnail.png")
async def thumbnail():
    return FileResponse(THUMBNAIL, media_type="image/png")


@app.post("/invocations")
async def invocations(request: ChatRequest):
    reply = await run_agent(request.input)
    return {"output": reply}


def main():
    uvicorn.run("server:app", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()