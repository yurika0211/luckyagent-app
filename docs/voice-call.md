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

- When not overridden, ASR reads `multimodal.api_base`, `api_key` and `transcription_model`. TTS reads `tts.api_base`, `api_key`, `model` and `voice`. The call provider protocol is fixed. A service with a different protocol needs a compatible endpoint.
- Use HTTPS except for direct loopback. Changing a base via environment clears its inherited key. Set `LUCKYAGENT_VOICE_ASR_KEY` or `LUCKYAGENT_VOICE_TTS_KEY` on the server only if required. Requests use Bearer auth. Redirects are disabled. Never put keys into URLs.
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
2. After 22 quiet frames (440 ms), `recognizing` starts final ASR. A newer confirmed onset discards outstanding work. Only the latest nonempty `final` can be submitted once. Oversized utterances (30 s including the quiet tail) fail as a whole. `partial` is UI-only.
3. `thinking`, `delta`, `progress` and `approval_required` come from the normal Agent session stream. Query `GET /api/v1/approvals?session_id=…` and resolve using the existing approvals API. Voice never auto-approves. The prompt is the final transcript alone. The normal session store owns history. Cancellation cannot undo completed side effects or remove already persisted answers. Background tasks have separate lifetimes.
4. `reply` carries final text. `play` precedes PCM. `end` only signals the end of transport, and `played` acknowledges actual drain. Text remains useful on `tts_failed`. A transient `error` can report `asr_failed`, `too_long`, `agent_failed`, `cancelled` or `session_busy`. Provider error bodies are never relayed.
5. A dedicated context targets the current run even before the first token. The old stream drains before the next submission. A stale `cancelled` only acknowledges its own generation. A missing close after five seconds causes `fatal/cancel_timeout` and no retry. Disconnect and server shutdown cancel workers. A session stays reserved until cleanup finishes. ASR has a 15 s timeout, synthesis 120 s, and each Agent run 10 minutes. Media reads expire after 12 s of silence on the wire. The uplink is bounded and writes have a 1 s deadline. Congestion ends the connection rather than silently dropping words. The server keeps no raw audio files.

## Verification

Run `GOWORK=off go test -mod=readonly -race -count=1 -p 2 ./apiapp -run '^TestVoice' -v`. The loopback tests use generated PCM, temporary authentication and HTTP fakes upstream of the real session and Agent. For native client pairing, set `VOICE_FIXTURE_FILE` to a fresh absolute path outside the repo in both shells. Run `go test -count=1 -v ./apiapp -run '^TestVoiceFixture$'`, then run the Android `VoiceCallTest.pairedGoLoopback` JVM test. Create a file at the same path with `.stop` appended to shut down. Do not publish the transient handshake file. This validates protocol and timing boundaries, not recognition quality, hardware AEC, Bluetooth or human conversation latency.
