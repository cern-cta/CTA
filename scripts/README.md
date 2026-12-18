# Repository scripts

These scripts help developers and CI jobs build CTA and maintain the checkout.
For the local development workflow, see the [cta-dev reference](../docs/content/dev/guides/tools-and-environment/cta-dev.md).

| Directory | Contents |
| --- | --- |
| [build/](build/) | Build native packages, Python wheels and container images. `cta_version.py` supplies version information for these builds. |
| [git/](git/) | List remote branches by author, clean up local branches whose upstream is gone and merge the detect-secrets baseline. |
| [lib/](lib/) | Shared Bash functions. Source [log_utils.sh](lib/log_utils.sh) for consistent logging. |
| [project-json/](project-json/) | Validate [project.json](../project.json) and generate build requirements, version constraints and RPM version locks. |

Keep component-specific generators in the owning component’s `scripts/` directory.
Installed command-line tools belong in [tools/](../tools/).
Pipeline checks and automation belong in [ci/](../ci/).
