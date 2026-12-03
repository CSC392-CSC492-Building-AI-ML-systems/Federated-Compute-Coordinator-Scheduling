"""Record the tour from the real coordinator + harness into demo/tour.js.

Usage: python -m demo.record

The page plays this recording when no demo server is reachable (opened as a file,
or as a shared link), so even then everything on screen came from the real code.
Run it again after coordinator or harness changes to refresh the recording.
"""

import asyncio
import json
from datetime import datetime, timezone
from pathlib import Path

from demo.engine import TOUR_LEN, new_engine


async def record():
    engine = await new_engine(tour=True)
    frames = [engine.frame()]
    for _ in range(TOUR_LEN):
        await engine.tick()
        frames.append(engine.frame())
    await engine.close()
    data = {
        "recorded_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
        "frames": frames,
    }
    out = Path(__file__).resolve().parent / "tour.js"
    out.write_text("window.TOUR_RECORDING = " + json.dumps(data, separators=(",", ":")) + ";\n")
    print(f"Wrote {len(frames)} frames to {out} ({out.stat().st_size // 1024} KB)")


if __name__ == "__main__":
    asyncio.run(record())
