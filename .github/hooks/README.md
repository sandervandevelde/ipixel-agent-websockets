# iPixel Copilot hooks

Shows the state of the Copilot agent as a word on an iPixel display:

| Word | Color | Meaning |
| --- | --- | --- |
| `waiting` | orange | A question or permission request needs your answer |
| `running` | blue | The agent is working on a prompt |
| `ready` | green | The agent has finished its turn, or a session was started or resumed |
| `idle` | white | The session ended or the chat was cancelled |

Change the colors in `COLOR_BY_STATE` in `ipixel_daemon.py`.
`ready` (the internal `completed` state) and `idle` use static text (`animation=0`); `waiting` and `running`
scroll left (`animation=1`).

## Install

On Windows, install Python and install the pypixelcolor server before controlling
the iPixel display:

```powershell
pip install "pypixelcolor[server]"
```

Then install the project's full dependencies from the workspace root (this also
installs the pypixelcolor server):

```powershell
python -m pip install -r .github\hooks\requirements.txt
```

## Configure your display

In [ipixel_daemon.py](ipixel_daemon.py), replace
`ADDRESS = "63:76:4F:28:4D:98"` with the Bluetooth address of your own iPixel
LED display.

When running multiple projects side by side on the same machine, give each
project its own fixed, unused WebSocket server `PORT` (default `4444`) and
daemon `DAEMON_PORT` (default `45679`) in that project's `ipixel_daemon.py`.
Both ports must differ between projects; otherwise a project may connect to
another project's daemon or WebSocket server. The WebSocket client URL and
server startup use `PORT` automatically, and the hook imports `DAEMON_PORT`.
Use the corresponding daemon port in the status command below.

Stop any existing daemon and WebSocket server processes for the project after
changing these settings. The next hook starts them with the new configuration.

Restart the Copilot session after changing `ipixel.json`.

Run the tests from the workspace root with:

```powershell
python -m unittest discover -s .github\tests -v
```

## How it works

The approach follows
[github-copilot-hook-lights](https://github.com/sandervandevelde/github-copilot-hook-lights).
Display communication uses [pypixelcolor by lucagoc](https://github.com/lucagoc/pypixelcolor);
see the [pypixelcolor documentation](https://lucagoc.fr/pypixelcolor/latest/).

```mermaid
flowchart LR
    A[Copilot hook] --> B[ipixel_hook.py]
    B -- "POST /state" --> C[ipixel_daemon.py]
    D[Session log] --> E[session_observer.py]
    E --> C
    C -- "send_text" --> F[pypixelcolor WebSocket server]
    F -- Bluetooth --> G[iPixel display]
```

- `ipixel.json` maps each hook event to a state.
- `ipixel_hook.py` forwards the state and the location of the session log to the
  daemon, and starts the daemon if needed. It never blocks Copilot on failure;
  errors go to standard error. Subagent hooks are ignored.
- `ipixel_daemon.py` listens on `127.0.0.1:45679` and keeps the current state. It
  starts the WebSocket server if needed and retries until the display accepts
  the latest word. A word that is already shown is not sent again.
- `session_observer.py` follows the session log, because hooks alone cannot tell
  that Copilot is waiting for you. An `ask_user` question or permission request
  that is open for 150 milliseconds shows `waiting`, including those from
  subagents. When all are answered the display returns to `running`.

If there is no session log, a tool that is busy for 1.5 seconds shows `waiting`.
That fallback cannot distinguish a permission request from a slow tool.

Only the session that most recently triggered a hook is tracked. The session log
format is not a stable public API, so Copilot updates can require changes to
`session_observer.py`. Log contents are not sent anywhere.

## Troubleshooting

Both background processes have no window and keep running after the session ends.
Inspect the daemon with:

```powershell
Invoke-RestMethod http://127.0.0.1:45679/status
```

Output goes to `ipixel-daemon.log` and `ipixel-server.log` in this directory. The
daemon restarts itself when `ipixel_daemon.py` or `session_observer.py` changes.
The WebSocket server does not: stop its process manually after changing the
address, host or port.

## Security

The WebSocket server listens on **all network interfaces** and has no
authentication, so anyone who can reach port 4444 can control the display. Use a
firewall or change `HOST` to `127.0.0.1` in `ipixel_daemon.py` if remote access is
not needed.
