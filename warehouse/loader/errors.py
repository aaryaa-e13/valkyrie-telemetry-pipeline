"""The loader's own errors."""


class Refused(Exception):
    """The loader must not load this (exit 2). Nothing was written."""


class Busy(Exception):
    """Somebody else is at work (exit 1, status "busy"). Nothing was written, and trying again
    helps: that is the difference to Refused (D7.2b)."""


class LoadFailed(Exception):
    """The load went wrong and was rolled back (exit 1). Nothing was written."""
