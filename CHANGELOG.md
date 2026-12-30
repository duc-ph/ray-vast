# Changelog

## Unreleased

- Workers with Python 3.13 can connect to the head. The cluster certificates now pass the strict checks of Python 3.13. An existing cluster keeps its old certificates. To get new certificates, run `ray-vast down` and then `ray-vast up`.
- `ray-vast dashboard` prints the command that shows the token for the browser.
- `ray-vast up` prints a line before each long step: the boot of the head, the pull and build of the head image, and the start of Ray. The first line says that the head image installs ray-vast.

## 0.3.0

The first public release.

- Two workers on one public IP reach each other through hairpin NAT. Each worker tests hairpin NAT before it enrolls. An IP without hairpin NAT takes one worker only. The provider logs the IPs that it skips for this reason.
