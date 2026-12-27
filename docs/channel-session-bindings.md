# Channel session bindings

A Telegram or QQ handler serializes snapshot capture and same-directory replacement of chat_sessions.json. The on-disk object retains the chat_sessions key and existing scope identifiers. Concurrent lookups that miss the in-memory binding wait for creation and then check the map again. Readers of established bindings do not wait on disk persistence. Each handler owns one file. Multiple independent processes sharing a file still need external coordination.
