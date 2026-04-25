# Spell Bee — Voice Spelling Game

A real-time voice-powered spelling bee game. The bot speaks a word, you spell it back letter by letter using your microphone. Built with [Pipecat](https://github.com/pipecat-ai/pipecat), [Deepgram](https://deepgram.com/) (STT + TTS), and [FastAPI](https://fastapi.tiangolo.com/).

## How it works

```
Browser mic → WebSocket → Deepgram STT → Game Logic → Deepgram TTS → WebSocket → Browser speakers
```

The frontend sends raw audio over a WebSocket. Pipecat runs a pipeline that transcribes speech, processes it through the spelling bee game logic, generates spoken responses, and streams audio back.

## Prerequisites

- Python 3.11+
- A [Deepgram API key](https://console.deepgram.com/) (free tier works)

## Setup

```bash
python -m venv venv
source venv/bin/activate
pip install -r requirements.txt
```

Create a `.env` file in the project root:

```
DEEPGRAM_API_KEY=your_deepgram_api_key_here
```

## Run

```bash
uvicorn app.main:app --host 0.0.0.0 --port 8000
```

Open [http://localhost:8000](http://localhost:8000) in your browser.

## Playing

1. Pick a genre, difficulty, and number of rounds
2. Click **Start Game**
3. Click **Connect mic** and allow microphone access
4. Listen to the word, then spell it out loud letter by letter
5. Say **repeat** anytime to hear the word again

You can spell using individual letters ("B, O, O, K"), NATO alphabet ("bravo, oscar, oscar, kilo"), or letter names ("bee, oh, oh, kay").

## Project structure

```
app/
├── main.py          FastAPI server, REST + WebSocket endpoints
├── bot.py           Pipecat pipeline, game processor, spelling parser
├── words.py         Word lists by genre and difficulty
└── static/
    └── index.html   Frontend (single-file SPA)
```
