# Startup Scripts

Startup scripts that run when a virtual machine (VM) instance boots:

* `install.sh` : Install Docker and GitHub Actions runner during custom image creation

## Optional Node tool cache for an existing x64 image

Use `cache-node.sh` as the startup script on a temporary builder made from a **clean,
unregistered** runner image. It expects a runner user, a writable `/actions-runner/_diag`
and the default `_work/_tool` directory layout. Do not run it on a registered or used VM.
The script verifies the GitHub release asset checksum and tests both binaries as the runner
user before marking the tool cache entry complete and powering down.

The builder needs outbound HTTPS access, no cloud credentials. Capture its stopped disk
outside the serving family and boot a fresh VM to check the runner, Node, npm and Docker.
Promote that exact image only after validation. Keep the previous image for rollback.
For a future manual refresh, update the pinned versions, release ID and SHA-256 together.
The workflow should keep using `actions/setup-node` with its version file so a different
requested version can download normally. No build schedule is installed.
