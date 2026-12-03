# Shared local MCP transport for Codex

`local_http_service.py` runs one authenticated VivaMem HTTP service for local
Codex clients. It imports the existing `server.mcp` and calls its native
`streamable_http_app()`, preserving the tool catalogue and separate SDK
sessions. Other clients can continue using stdio with their own namespaces.
One idle process is the availability tradeoff for avoiding a backend per chat.

## Runtime contract

- Endpoint: `http://127.0.0.1:8765/mcp`. Bind only to loopback and run one
  service on this port.
- Attribution: `VIVAMEM_NAMESPACE=codex`. Explicit tool `agent` arguments keep
  their existing meaning. Namespaces label data; they are not access control.
- Startup: a minimal environment replaces inherited values before importing
  MCP packages. Home and account names come from the current OS user, not the
  shell environment. This dedicated entrypoint uses the default
  `~/.vivamem` data paths and intentionally ignores inherited VivaMem and
  embedding configuration.
- Authentication: a random bearer token at `~/.config/vivamem/http.token`.
  Its directory must be owned by the user with mode 0700 and its regular file
  with mode 0600. The helper rejects token-file symlinks, wrong ownership, broad
  permissions, and tokens shorter than 32 characters. Comparison is constant
  time, including malformed non-ASCII request bytes.
- Network: native SDK Host and Origin checks allow only this loopback
  endpoint (`127.0.0.1` or `localhost`, port 8765). Proxy headers and request
  access logging are disabled.

This component uses Python because it hosts the existing FastMCP application
directly. It does not add an HTTP-to-stdio relay, tool reimplementation, or
second supervisor. The project lockfile includes the SDK and HTTP dependencies.

## Credential and client setup

Create the credential locally without displaying its value. Never overwrite an
existing token during routine setup. Keep credentials, client configuration,
LaunchAgent definitions, logs, databases, and rollback copies outside this repo.
`local_http_headers.py` returns an Authorization header as JSON for the client's
`http_headers_helper`; its stdout is credential material and must not be printed
or archived. Configure the client with the endpoint above and invoke this helper
using the named interpreter described below. Use absolute paths in the actual
configuration and preserve the tool namespace `vivamem`.

The portable source shebangs are conveniences. The managed macOS deployment
must invoke the named executables explicitly, with `-E`, rather than relying
on those shebangs:

```text
"/ABSOLUTE/PATH/vivamem/.venv/bin/VivaMem HTTP" -E "/ABSOLUTE/PATH/vivamem/local_http_service.py"
"/ABSOLUTE/PATH/vivamem/.venv/bin/VivaMem-Headers" -E "/ABSOLUTE/PATH/vivamem/local_http_headers.py"
```

Rotate the token only during an intentional credential change, then restart
the service so it reads the new value. Reconnect clients so they reload helper
headers. Keep the previous client registration privately for rollback.

## macOS process identity and launchd

Use actual executables named `VivaMem HTTP` and `VivaMem-Headers` inside the
existing venv. Renaming a script or symlink alone does not establish the kernel
process identity. With a framework CPython build, separate copies of the
framework's `Resources/Python.app/Contents/MacOS/Python` executable in the same
venv preserve its prefix and packages. Do not rename or replace the shared
interpreter. Confirm that this packaging fits the installed Python build before
using it; no executable binary is distributed in this repository.

The LaunchAgent must execute `VivaMem HTTP` directly with these ProgramArguments:

```xml
<key>ProgramArguments</key>
<array>
  <string>/ABSOLUTE/PATH/vivamem/.venv/bin/VivaMem HTTP</string>
  <string>-E</string>
  <string>/ABSOLUTE/PATH/vivamem/local_http_service.py</string>
</array>
```

Use a stable project-specific reverse-DNS label, `RunAtLoad` and `KeepAlive`,
and set the working directory to the checkout. Store stdout and stderr under
`~/Library/Logs/VivaMem/` as `vivamem-http.stdout.log` and
`vivamem-http.stderr.log`; expand the home directory in the actual plist. The
credential must be ready before bootstrap. Updating an existing deployment
must retain its label and update its existing job, not install a duplicate.
The header helper needs no separate startup job.

Verify the actual executable path and `VivaMem HTTP` name with macOS process
APIs, then inspect the Background Items record using `sfltool dumpbtm`. Check
its name, executable path, enabled/allowed state and matching launchd label.
These checks establish system registration; they do not prove the Login Items
GUI appearance or startup after a real login/reboot.

After upgrading or removing the framework Python runtime, refresh both separate
copies from the new framework executable. Verify venv prefix, dependency
imports and kernel process names, then repeat the transport checks before
retiring the previous runtime.

## Verification and operations

The deployment checks should compare complete initialize, tool, resource,
resource-template and prompt metadata with stdio, including every tool page.
Use concurrent independent sessions and read-only `memory_stats`; close one
session and confirm the other still works, then confirm native DELETE cleanup.
Verify missing, wrong and malformed credentials, disallowed Host and Origin,
and graceful service stop/restart. Do not call memory write tools for this
transport check. Keep machine-specific results and original configuration
backups privately outside the repository.

Do not replace an established HTTP registration with `python server.py`
during routine setup. Existing stdio clients remain valid until their owner
closes them; this service is not a reason to kill them. The source
`server.py --http` entrypoint remains a separate transport and does not provide
this bearer-token wrapper.

Inspect launchd status through a parser that omits inherited environment values;
raw status output may expose unrelated credentials. Stop the existing job with
`launchctl bootout gui/$(id -u)/<label>`. Uninstall only its matching plist after
clients close. For rollback, restore the previous client block and existing job
definition, preserving logs and data. Never start both registrations on the
same port.
