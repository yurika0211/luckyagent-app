# Native voice calls (protocol 1)

`GET /api/v1/voice` upgrades to WebSocket on the existing protected HTTP mux. Android uses the computer endpoint, an existing server session, and its usual Authorization Bearer or X-API-Key header. Deploy behind HTTPS with WebSocket upgrade support and the same access controls as the chat API. The handler rejects Origin and query parameters. API access and session visibility follow this server's normal trust boundary. A second call cannot take over the same session. No new listener, chat provider or client-side speech key is needed.

## Enable on a test server

Use a launcher built with this version of luckyagent-app. The default is **off**. Enable only after confirming the selected services' audio retention, privacy and billing terms. The following example expects compatible services already running on the server host.

```sh
export LUCKYAGENT_VOICE=1
export LUCKYAGENT_VOICE_ASR_BASE=http://127.0.0.1:8001/v1
export LUCKYAGENT_VOICE_ASR_MODEL=whisper-1
export LUCKYAGENT_VOICE_TTS_BASE=http://127.0.0.1:8002/v1
export LUCKYAGENT_VOICE_TTS_MODEL=tts-1
export LUCKYAGENT_VOICE_TTS_VOICE=alloy
lh serve
```

- ASR and TTS require separate destinations. Only loopback bases from `multimodal.api_base` and `tts.api_base` can be inherited (`localhost` or a literal loopback IP). Each external service requires its own explicit HTTPS URL in `LUCKYAGENT_VOICE_ASR_BASE` or `LUCKYAGENT_VOICE_TTS_BASE`. Configuring local ASR alone cannot select a default public TTS provider. A missing or disallowed destination returns HTTP 503 before WebSocket upgrade.
- Defaults for models and voice come from `multimodal.transcription_model`, `tts.model` and `tts.voice`. A loopback service can inherit the matching section's `api_key` when its base is inherited. The call provider protocol is fixed. A service with a different protocol needs a compatible endpoint.
- Use HTTPS except for direct loopback. Any explicit voice base clears the inherited key, even for the same URL. Set `LUCKYAGENT_VOICE_ASR_KEY` or `LUCKYAGENT_VOICE_TTS_KEY` on the server only if required. Requests use Bearer auth. Redirects are disabled. Never put keys into URLs.
- ASR accepts multipart POST `/audio/transcriptions` with model, response_format=json and file (mono 16 kHz PCM WAV), returning JSON with string `text`. It receives an utterance at endpoint. Set `LUCKYAGENT_VOICE_PREVIEW=1` for tentative captions using additional snapshots every 1.5 seconds. This can increase costs. A preview never submits a turn.
- TTS accepts POST `/audio/speech` with model, voice, input and response_format=pcm, returning a streaming 24 kHz mono signed PCM16LE body as audio/pcm, audio/raw or application/octet-stream. Synthesis starts after the Agent's final answer and stream closure. Empty/odd-length audio, upstream errors or answers above 4096 characters fall back to text. The app never speaks raw tool arguments, approval payloads or reasoning events.
- Turn off `LUCKYAGENT_VOICE` and restart to roll back. A missing configuration or disabled route returns 503 before any capture. Previous clients continue using their chat and voice-message paths.

## Connection and media

The first text frame, within 8 seconds, is `{"type":"start","version":1,"session_id":"existing-id"}`. Wait for `{"type":"ready"}` before opening the microphone. An unavailable session yields `fatal` with code `session_missing` or `session_busy`. A new connection always starts a fresh sequence and never replays old submissions.

| Direction | Payload |
| --- | --- |
| Android → server | Binary uint32 BE seq starting at zero, then exactly 640 bytes (20 ms) of 16 kHz mono PCM16LE. Capture continues throughout downlink. Muting sends a `mute` event to discard the incomplete segment, then zero samples. |
| Server → Android | Binary uint32 BE generation, uint32 BE seq starting at zero per playback, then 2–960 bytes of 24 kHz mono PCM16LE, paced every 20 ms. |
| Android → server | JSON `{"type":"interrupt","generation":1}` targets exactly that turn. `played` with generation acknowledges that the hardware playback cursor reached the end. Closing the socket hangs up. |
| Server → Android | JSON fields `type`, optional `generation`, `run_id`, `text`, `code`. The socket scopes all generations. The random run ID correlates Agent events. |

1. Two voiced frames (40 ms) emit `pause`. Short transients resume the same playback after five quiet frames. Nine voiced frames (180 ms) confirm barge-in. The server invalidates old work, sends `stop` for the old generation and `speech` for the new one. Android flushes queued and hardware audio immediately on stop, drops stale generations or duplicates and ends the call on a gap. Native communication AEC is primary. A short correlation buffer rejects strong frame-aligned residual echo. Energy VAD cannot distinguish every noise, cough or quiet speaker.
2. After 22 quiet frames (440 ms), `recognizing` starts final ASR. A newer confirmed onset cancels unfinished recognition. Each nonempty `final` identifies an acknowledged transcript, which may still be waiting for the previous stream to close. Oversized utterances (30 s including the quiet tail) fail as a whole. `partial` is UI-only.
3. `thinking`, `delta`, `progress` and `approval_required` come from the normal Agent session stream. Query `GET /api/v1/approvals?session_id=…` and resolve using the existing approvals API. Voice never auto-approves. The prompt is the final transcript alone. The normal session store owns history. Cancellation cannot undo completed side effects or remove already persisted answers. Background tasks have separate lifetimes.
4. `reply` carries final text. `play` precedes PCM. `end` only signals the end of transport, and `played` acknowledges actual drain. Text remains useful on `tts_failed`. A transient `error` can report `asr_failed`, `too_long`, `agent_failed`, `cancelled` or `session_busy`. Provider error bodies are never relayed.
5. A dedicated context targets the current run even before the first token. The old stream drains before the next submission. A stale `cancelled` only acknowledges its own generation. A missing close after five seconds causes `fatal/cancel_timeout` and no retry. Disconnect and server shutdown cancel workers. Successful session deletion cancels that call and closes its socket, including during ASR or idle listening. It invalidates outstanding writes. Failed deletion leaves the call alone. A surviving session stays reserved until cleanup finishes. ASR has a 15 s timeout, synthesis 120 s, and each Agent run 10 minutes. Media reads expire after 12 s of silence on the wire. The uplink is bounded and writes have a 1 s deadline. Congestion ends the connection. The server keeps no raw audio files.

## Finals waiting for cancellation

The server serializes voice runs and cancellation writes. A `final` acknowledges recognition. A `thinking` event signals the start of turn admission. If another chat owns the session, the client receives `error/session_busy`. An interrupted active generation receives `stop`, then `cancelled` after the run drains. Only a current generation can produce replies and audio.

If A is draining and B already has a final transcript, brief noise pauses B and then resumes it. A confirmed C stops B immediately with `code=superseded_before_dispatch`. An explicit interrupt of B uses `interrupted_before_dispatch`. After A closes, B's original text and a cancellation explanation are saved together in history with matching IDs and `status=cancelled`. B never starts a model, tool or speech request. A `cancelled` event for B acknowledges the write, even if C's recognition failed. Only then may C run. A late acknowledgement cannot alter playback for C.

A hangup also ends recognition and playback immediately. Queued finals are saved as cancelled after existing writers finish, unless the session was deleted. This includes cancellation during admission before the Agent obtains its slot. The server never retries an interrupted instruction. The waiting queue allows up to 16 entries. Overflow sends `fatal/queue_full` before acknowledging another final. A failed history write sends `fatal/history_failed` if still connected and logs no transcript.

## Verification

Run `GOWORK=off go test -mod=readonly -race -count=1 -p 2 ./apiapp -run '^TestVoice' -v`. The loopback tests use generated PCM, temporary authentication and HTTP fakes upstream of the real session and Agent. For native client pairing, set `VOICE_FIXTURE_FILE` to a fresh absolute path outside the repo in both shells. Run `go test -count=1 -v ./apiapp -run '^TestVoiceFixture$'`, then run the Android `VoiceCallTest.pairedGoLoopback` JVM test. Create a file at the same path with `.stop` appended to shut down. Do not publish the transient handshake file. The tests verify protocol and timing boundaries. Recognition quality, hardware AEC, Bluetooth and human conversation latency need separate device testing.
