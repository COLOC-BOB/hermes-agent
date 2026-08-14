#!/usr/bin/env python3
"""Run one bounded Arbor Trading Control Plane pulse for Hermes cron."""

from __future__ import annotations

import json
import sys


def main() -> int:
    from hermes_cli.trading_control_plane_ops import PulseAlreadyRunning, run_pulse

    try:
        result = run_pulse()
    except PulseAlreadyRunning as exc:
        # A concurrent pulse is healthy deduplication, not a scheduler failure.
        print(json.dumps({"ok": True, "skipped": True, "reason": str(exc)}, sort_keys=True))
        return 0
    except Exception as exc:
        print(json.dumps({"ok": False, "error": f"{type(exc).__name__}: {exc}"}, sort_keys=True))
        return 1
    print(
        json.dumps(
            {
                "ok": True,
                "board": result.get("board"),
                "revision": result.get("revision"),
                "recovery_actions": len(result.get("recovery_plan", ())),
                "subscription_actions": len(result.get("subscriptions", ())),
            },
            sort_keys=True,
        )
    )
    return 0


if __name__ == "__main__":
    sys.exit(main())
