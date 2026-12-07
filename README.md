---
title: Firebase SSE Supabase Archiver
emoji: 🔥
colorFrom: indigo
colorTo: green
sdk: docker
app_port: 7860
pinned: false
---

# Firebase SSE → Supabase SMS Archiver

Streams live SMS from Firebase RTDBs via SSE (`text/event-stream`), filters out spam (`@RORINDIANRAT`, `@OTPPANELSHUB`, `@luckypanel`, `cosmic_pin`), and archives messages into Supabase PostgreSQL (`firebase_sms_archive`) before bots can wipe them.
