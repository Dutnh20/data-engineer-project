"""R40 check (T51): chat with a kagent agent through https://agents.<domain> (NGINX basic auth) in a real browser.

    UI_PW=<basic-auth password> python loadtest/agents_ui_check.py <namespace>/<agent> "<question>" <expected> [shot.png]

Drives the installed Microsoft Edge headless with Playwright (`pip install playwright`, no browser download).
Opens a new chat, sends the question, waits up to 4 minutes for a reply. Exit 1 if the reply lacks <expected>.
"""

import os
import sys
import time

from playwright.sync_api import sync_playwright


def main(agent: str, question: str, expected: str, shot: str | None = None) -> int:
    """Open the agent UI with Playwright, ask one question and check the answer contains `expected`; exit code."""
    base = os.environ.get("UI_URL", "https://agents.edai.localhost")
    with sync_playwright() as p:
        browser = p.chromium.launch(channel="msedge", headless=True)
        # shortcut: the local CA is not in the Windows trust store, so TLS errors are ignored; drop this on cloud.
        context = browser.new_context(ignore_https_errors=True, viewport={"width": 1400, "height": 900},
                                      http_credentials={"username": os.environ.get("UI_USER", "admin"),
                                                        "password": os.environ["UI_PW"]})
        page = context.new_page()
        page.goto(f"{base}/agents/{agent}/new", wait_until="load")
        page.get_by_placeholder("Ask the agent something").fill(question)
        page.get_by_role("button", name="Send").click()
        start, reply = time.monotonic(), ""
        while time.monotonic() - start < 240:
            page.wait_for_timeout(2000)
            reply = page.inner_text("main").split(question)[-1]
            if expected in reply or "could not finish" in reply:
                break
        page.wait_for_timeout(1000)
        if shot:
            page.screenshot(path=shot)
        browser.close()
    ok = expected in reply
    print(f"{'PASS' if ok else 'FAIL'} after {time.monotonic() - start:.0f} s, reply: {' '.join(reply.split())[:300]}")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main(*sys.argv[1:]))
