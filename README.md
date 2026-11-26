# Meeting storyboard & whiteboard

A static page with a high-level meeting recap, a storyboard and a shared sticky-note board.

Notes sync through the free public MQTT relay `broker.emqx.io` as retained messages, one topic per note.
The board is **open and not private**: anyone can read, write or delete. Length (200) and count (80) limits
are enforced by the page, not by the relay. Persistence is not guaranteed. Do not post confidential information.
