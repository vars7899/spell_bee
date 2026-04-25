import logging
import os

from dotenv import load_dotenv
from fastapi import FastAPI, Request, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

from .bot import run_spell_bee_bot
from .words import get_words

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)


def _fresh_state(first_word: str = "", total_rounds: int = 5) -> dict:
    """Create a clean game state dict. Called on every new game."""
    return {
        "status": "idle",
        "transcript": "",
        "score": 0,
        "round": 1,
        "total_rounds": total_rounds,
        "current_word": first_word,
        "current_word_display": "?" * len(first_word) if first_word else "",
        "feedback": "",
        "last_result": "",
        "game_over": False,
    }


active_state: dict = _fresh_state()

game_config: dict = {
    "genre": "Everyday",
    "level": "Beginner",
    "limit": 5,
    "words": [],
}

app = FastAPI(title="Spell Bee Voice Bot")
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])
app.mount("/static", StaticFiles(directory="app/static"), name="static")


@app.get("/", include_in_schema=False)
async def root():
    return FileResponse("app/static/index.html")


@app.post("/start")
async def start_game(request: Request):
    """Configure a new game. Body: { genre, level, limit }"""
    global active_state

    body = await request.json()
    genre = body.get("genre", "Everyday")
    level = body.get("level", "Beginner")
    limit = int(body.get("limit", 5))

    words = get_words(genre, level, limit)
    first_word = words[0] if words else ""
    game_config.update({"genre": genre, "level": level, "limit": limit, "words": words})

    active_state = _fresh_state(first_word, limit)
    active_state["feedback"] = "Connect your microphone to start!"

    logger.info("Game configured — genre=%s level=%s rounds=%d", genre, level, limit)
    return JSONResponse({"status": "configured", "words_loaded": len(words)})


@app.get("/state")
async def get_state():
    """Return game state for frontend polling. Strips the actual word."""
    return JSONResponse({k: v for k, v in active_state.items() if k != "current_word"})


@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    """Bidirectional audio WebSocket. Each connection runs one full game pipeline."""
    global active_state
    await ws.accept()
    logger.info("WebSocket connected — launching pipeline")

    words = game_config.get("words") or get_words("Everyday", "Beginner", 5)
    total = game_config.get("limit", 5)
    session_state = active_state

    try:
        await run_spell_bee_bot(websocket=ws, game_state=session_state,
                                words=words, total_rounds=total)
    except WebSocketDisconnect:
        logger.info("WebSocket disconnected by client")
    except Exception as exc:
        logger.exception("Pipeline error: %s", exc)
    finally:
        session_state["status"] = "idle"
        logger.info("Session ended — score=%d/%d",
                    session_state["score"], session_state["total_rounds"])
