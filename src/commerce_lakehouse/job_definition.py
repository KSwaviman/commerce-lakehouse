"""Lakeflow job definition: intentionally unimplemented RED contract."""


def build_job(git_commit: str, *, catalog: str = "commerce") -> dict:
    """Return the validated, serverless, commit-pinned Jobs API definition."""
    raise NotImplementedError("RED phase: job definition not implemented")


def main(argv=None):
    """Render a job request to a new local JSON file."""
    raise NotImplementedError("RED phase: job definition not implemented")
