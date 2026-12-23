"""The loader's own errors."""


class Refused(Exception):
    """The loader must not load this (exit 2). Nothing was written."""


class LoadFailed(Exception):
    """The load went wrong and was rolled back (exit 1). Nothing was written."""
