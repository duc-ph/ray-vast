# Changelog

## Unreleased

- Workers with Python 3.13 can connect to the head. The cluster certificates now pass the strict checks of Python 3.13. An existing cluster keeps its old certificates. To get new certificates, run `ray-vast down` and then `ray-vast up`.

## 0.3.0

The first public release.

- Two workers on one public IP reach each other through hairpin NAT. Each worker tests hairpin NAT before it enrolls. An IP without hairpin NAT takes one worker only. The provider logs the IPs that it skips for this reason.
