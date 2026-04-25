import asyncio
import os
import re
import logging
import time
from typing import List

from pipecat.pipeline.pipeline import Pipeline
from pipecat.pipeline.runner import PipelineRunner
from pipecat.pipeline.task import PipelineTask, PipelineParams
from pipecat.processors.frame_processor import FrameProcessor, FrameDirection
from pipecat.frames.frames import (
    Frame, TranscriptionFrame, TTSSpeakFrame, EndFrame,
    UserStartedSpeakingFrame, UserStoppedSpeakingFrame,
    BotStartedSpeakingFrame, BotStoppedSpeakingFrame,
)
from pipecat.services.deepgram.stt import DeepgramSTTService
from pipecat.services.deepgram.tts import DeepgramTTSService
from pipecat.audio.vad.silero import SileroVADAnalyzer
from pipecat.audio.vad.vad_analyzer import VADParams
from pipecat.transports.websocket.fastapi import (
    FastAPIWebsocketTransport, FastAPIWebsocketParams,
)
from pipecat.serializers.protobuf import ProtobufFrameSerializer

logger = logging.getLogger(__name__)

NATO = {
    "alpha": "a", "bravo": "b", "charlie": "c", "delta": "d",
    "echo": "e", "foxtrot": "f", "golf": "g", "hotel": "h",
    "india": "i", "juliet": "j", "kilo": "k", "lima": "l",
    "mike": "m", "november": "n", "oscar": "o", "papa": "p",
    "quebec": "q", "romeo": "r", "sierra": "s", "tango": "t",
    "uniform": "u", "victor": "v", "whiskey": "w", "xray": "x",
    "yankee": "y", "zulu": "z",
}

LETTER_SOUNDALIKES = {
    "ay": "a", "aye": "a", "be": "b", "bee": "b",
    "see": "c", "sea": "c", "si": "c", "de": "d", "dee": "d",
    "ee": "e", "ef": "f", "eff": "f", "gee": "g", "ji": "g",
    "aitch": "h", "haitch": "h", "ach": "h", "eye": "i", "ai": "i",
    "jay": "j", "jae": "j", "kay": "k", "el": "l", "ell": "l",
    "em": "m", "en": "n", "oh": "o", "owe": "o",
    "pee": "p", "pe": "p", "queue": "q", "cue": "q", "ku": "q",
    "ar": "r", "are": "r", "es": "s", "ess": "s",
    "tee": "t", "ti": "t", "you": "u", "yoo": "u",
    "vee": "v", "ve": "v", "double you": "w", "doubleyou": "w",
    "ex": "x", "why": "y", "wi": "y", "wye": "y",
    "zee": "z", "zed": "z",
}

FILLER_WORDS = {"and", "then", "um", "uh", "like", "so", "the", "is", "it", "as", "in", "for"}


def extract_spelling(transcript: str) -> str:
    """Parse a spelling attempt from raw STT text into lowercase letters."""
    t = transcript.strip().lower()
    cleaned = re.sub(r"[^\w\s-]", " ", t)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()

    if re.fullmatch(r"[a-z](-[a-z])+", cleaned):
        return cleaned.replace("-", "")

    if re.fullmatch(r"[a-z]+", cleaned) and " " not in cleaned:
        return cleaned

    tokens = cleaned.split()
    result = []
    i = 0
    while i < len(tokens):
        tok = tokens[i]

        if len(tok) == 1 and tok.isalpha():
            result.append(tok)
        elif tok in NATO:
            result.append(NATO[tok])
        elif tok in LETTER_SOUNDALIKES:
            result.append(LETTER_SOUNDALIKES[tok])
        elif i + 1 < len(tokens) and (tok + " " + tokens[i + 1]) in LETTER_SOUNDALIKES:
            result.append(LETTER_SOUNDALIKES[tok + " " + tokens[i + 1]])
            i += 2
            continue
        elif tok in FILLER_WORDS:
            pass
        elif len(tok) <= 3 and tok[0].isalpha():
            result.append(tok[0])

        i += 1

    return "".join(result) if result else cleaned


def word_spelled_aloud(word: str) -> str:
    """Format a word for TTS letter-by-letter: 'B, O, O, K'."""
    return ", ".join(word.upper())


PHASE_ANNOUNCING = "announcing"
PHASE_WAITING    = "waiting"
PHASE_SPELLING   = "spelling"
PHASE_JUDGING    = "judging"


class SpellingBeeProcessor(FrameProcessor):
    """Pipecat frame processor that runs the spelling bee game loop.

    Manages turn-taking between bot (announcing words) and user (spelling them).
    Uses a phase state machine: ANNOUNCING → WAITING → SPELLING → JUDGING → repeat.
    """

    def __init__(self, words: List[str], total_rounds: int,
                 game_state: dict, task_ref: list):
        super().__init__()
        self._words = words
        self._total_rounds = min(total_rounds, len(words))
        self._state = game_state
        self._task_ref = task_ref
        self._idx = 0
        self._score = 0
        self._phase = PHASE_ANNOUNCING
        self._pending_evaluation = False
        self._accept_after: float = 0.0

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        await super().process_frame(frame, direction)

        if isinstance(frame, BotStartedSpeakingFrame):
            self._phase = PHASE_ANNOUNCING
            self._state["status"] = "speaking"
            await self.push_frame(frame, direction)

        elif isinstance(frame, BotStoppedSpeakingFrame):
            if self._phase == PHASE_ANNOUNCING:
                self._phase = PHASE_WAITING
                self._state["status"] = "listening"
                self._accept_after = time.monotonic() + 1.5
            await self.push_frame(frame, direction)

        elif isinstance(frame, UserStartedSpeakingFrame):
            if self._phase == PHASE_WAITING:
                self._phase = PHASE_SPELLING
            self._state["status"] = "listening"
            await self.push_frame(frame, direction)

        elif isinstance(frame, UserStoppedSpeakingFrame):
            if self._phase == PHASE_SPELLING:
                self._pending_evaluation = True
            await self.push_frame(frame, direction)

        elif isinstance(frame, TranscriptionFrame):
            await self._route_transcript(frame.text)

        else:
            await self.push_frame(frame, direction)

    async def _route_transcript(self, raw: str):
        raw = raw.strip()
        if not raw:
            return

        self._state["transcript"] = raw

        if self._state.get("game_over"):
            return
        if self._phase == PHASE_ANNOUNCING:
            return
        if time.monotonic() < self._accept_after:
            return

        if self._phase in (PHASE_WAITING, PHASE_SPELLING):
            if self._phase == PHASE_WAITING:
                self._phase = PHASE_SPELLING
            await self._handle_transcript(raw)

    async def _handle_transcript(self, raw: str):
        lower = raw.lower()

        repeat_triggers = [
            "repeat", "again", "say again", "say it again",
            "can you repeat", "please repeat", "what was the word",
            "what's the word", "pardon",
        ]
        if any(trigger in lower for trigger in repeat_triggers):
            await self._announce_current_word(prefix="Sure, the word is")
            return

        if "sentence" in lower or "use it" in lower:
            word = self._words[self._idx]
            await self._say(
                f"Here is the word in a sentence. "
                f"The word {word} is used as follows. "
                f"Now please spell {word}."
            )
            self._phase = PHASE_WAITING
            return

        if self._phase not in (PHASE_WAITING, PHASE_SPELLING):
            return

        await self._judge_spelling(raw)

    async def _judge_spelling(self, raw: str):
        current_word = self._words[self._idx]
        spelled = extract_spelling(raw)
        correct = spelled.lower() == current_word.lower()

        logger.info("Word=%s | Heard=%r | Extracted=%r | Correct=%s",
                    current_word, raw, spelled, correct)

        self._phase = PHASE_JUDGING

        if correct:
            self._score += 1
            self._state["score"] = self._score
            self._state["feedback"] = f"Correct — {current_word.upper()}"
            self._state["last_result"] = "correct"
            reply = "That is correct. Well done."
        else:
            self._state["feedback"] = f"Wrong — it was {current_word.upper()}"
            self._state["last_result"] = "wrong"
            reply = (
                f"I'm sorry, that is incorrect. "
                f"The correct spelling of {current_word} is: {word_spelled_aloud(current_word)}."
            )

        self._idx += 1
        self._state["round"] = self._idx + 1

        if self._idx >= self._total_rounds:
            await self._end_game(reply)
        else:
            await self._next_round(reply)

    async def _end_game(self, reply: str):
        self._state["status"] = "speaking"
        self._state["current_word_display"] = ""
        self._phase = PHASE_JUDGING

        pct = (self._score / self._total_rounds) * 100 if self._total_rounds else 0
        closing = self._closing_message(pct)

        await self._say(f"{reply} The game is over. {closing}")
        await asyncio.sleep(12)

        self._state["game_over"] = True
        self._state["status"] = "idle"
        task = self._task_ref[0]
        if task:
            await task.queue_frames([EndFrame()])

    def _closing_message(self, pct: float) -> str:
        s, t = self._score, self._total_rounds
        if pct == 100:
            return (f"A perfect score. {s} out of {t}. "
                    f"You didn't miss a single one. That was truly impressive spelling. "
                    f"Thank you for playing Spell Bee.")
        if pct >= 80:
            return (f"You scored {s} out of {t}. "
                    f"That's outstanding. You clearly have a strong command of spelling. "
                    f"Thank you for playing Spell Bee.")
        if pct >= 60:
            return (f"You scored {s} out of {t}. "
                    f"That's a solid effort. You got more right than wrong. "
                    f"Thank you for playing Spell Bee.")
        if pct >= 40:
            return (f"You scored {s} out of {t}. "
                    f"Some of those words were tricky, but you hung in there. "
                    f"Thank you for playing Spell Bee.")
        return (f"You scored {s} out of {t}. "
                f"Those were tough words. Don't worry, spelling takes practice. "
                f"Thank you for playing Spell Bee.")

    async def _next_round(self, reply: str):
        next_word = self._words[self._idx]
        self._state["current_word_display"] = "?" * len(next_word)
        self._state["last_result"] = ""
        self._state["feedback"] = ""
        self._state["transcript"] = ""
        self._phase = PHASE_ANNOUNCING

        await self._say(
            f"{reply} "
            f"Round {self._idx + 1}. Your next word is: {next_word}. "
            f"Please spell: {next_word}."
        )

    async def _announce_current_word(self, prefix: str = "Your word is"):
        word = self._words[self._idx]
        self._state["current_word_display"] = "?" * len(word)
        self._phase = PHASE_ANNOUNCING
        await self._say(f"{prefix}: {word}. Please spell: {word}.")

    async def _say(self, text: str):
        await self.push_frame(TTSSpeakFrame(text=text))


async def run_spell_bee_bot(websocket, game_state: dict,
                            words: List[str], total_rounds: int):
    """Build and run the Pipecat pipeline for one game session.

    Pipeline: WebSocket input → Deepgram STT → SpellingBeeProcessor → Deepgram TTS → WebSocket output
    The processor sits in the middle, receiving transcriptions and emitting TTS speak frames.
    """
    deepgram_key = os.getenv("DEEPGRAM_API_KEY")

    transport = FastAPIWebsocketTransport(
        websocket=websocket,
        params=FastAPIWebsocketParams(
            audio_in_enabled=True,
            audio_out_enabled=True,
            add_wav_header=False,
            audio_out_sample_rate=16000,
            audio_out_channels=1,
            vad_enabled=True,
            vad_analyzer=SileroVADAnalyzer(
                params=VADParams(
                    confidence=0.5,
                    start_secs=0.2,
                    stop_secs=4.0,   # long pause tolerance for slow spellers
                    min_volume=0.4,
                )
            ),
            serializer=ProtobufFrameSerializer(),
        ),
    )

    stt = DeepgramSTTService(
        api_key=deepgram_key,
        settings=DeepgramSTTService.Settings(model="nova-2", language="en-US"),
    )

    tts = DeepgramTTSService(
        api_key=deepgram_key,
        voice="aura-2-athena-en",
        sample_rate=16000,
    )

    task_ref = [None]
    game_proc = SpellingBeeProcessor(
        words=words,
        total_rounds=total_rounds,
        game_state=game_state,
        task_ref=task_ref,
    )

    pipeline = Pipeline([
        transport.input(), stt, game_proc, tts, transport.output(),
    ])

    task = PipelineTask(pipeline, params=PipelineParams(allow_interruptions=False))
    task_ref[0] = task

    first_word = words[0] if words else "apple"
    game_state["current_word_display"] = "?" * len(first_word)
    game_state["status"] = "speaking"

    await task.queue_frames([
        TTSSpeakFrame(text=(
            f"Welcome to Spell Bee. "
            f"I will say a word and you spell it back to me letter by letter. "
            f"You can say repeat at any time to hear the word again. "
            f"Round 1. Your first word is: {first_word}. "
            f"Please spell: {first_word}."
        ))
    ])

    runner = PipelineRunner(handle_sigint=False)
    await runner.run(task)
