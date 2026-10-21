import uvicorn
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, FileResponse
from pydantic import BaseModel

from agent import run_agent

app = FastAPI()

CHAT_UI = Path(__file__).parent / "chat.html"
THUMBNAIL = Path(__file__).parent.parent / "images" / "agent-thumbnail.jpg"


class ChatRequest(BaseModel):
    input: list[dict]


@app.get("/", response_class=HTMLResponse)
async def root():
    return CHAT_UI.read_text()


@app.get("/thumbnail")
async def thumbnail():
    return FileResponse(THUMBNAIL, media_type="image/jpeg")


@app.post("/invocations")
async def invocations(request: ChatRequest):
    reply = await run_agent(request.input)
    return {"output": reply}


def main():
    uvicorn.run("server:app", host="0.0.0.0", port=8000)


if __name__ == "__main__":
    main()