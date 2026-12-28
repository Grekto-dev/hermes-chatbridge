"""Entry point of the Hermes ``chatbridge`` plugin.

This directory is what Hermes sees at ``~/.hermes/plugins/chatbridge`` (symlink). All the code lives in
the project's ``chatbridge`` package, next to it; this file only makes sure the package is importable and
that a plugin reload (``hermes plugins disable/enable chatbridge``) picks up the new code.
"""
import os
import sys

PROJECT = os.path.dirname(os.path.dirname(os.path.realpath(__file__)))


def register(ctx):
    if PROJECT not in sys.path:
        sys.path.insert(0, PROJECT)
    for name in [m for m in sys.modules if m == "chatbridge" or m.startswith("chatbridge.")]:
        del sys.modules[name]  # reload: drop the previous version of the modules
    from chatbridge import plugin
    plugin.register(ctx)
