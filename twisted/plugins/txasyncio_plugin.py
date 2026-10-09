# Copyright (c) Twisted Matrix Laboratories.
# Copyright (c) 2024 Patrick Cloke.
# See LICENSE.txt for details.

"""
Plugin registration for the txasyncio reactor.

This module makes the txasyncio reactor available through Twisted's plugin system,
allowing it to be used with commands like ``twist -r txasyncio`` and tested
with trial using ``-r txasyncio``.
"""

import asyncio

from twisted.application.reactors import IReactorInstaller
from twisted.internet.main import installReactor
from twisted.plugin import IPlugin
from zope.interface import implementer

from txasyncio.asyncioreactor import AsyncioReactor


@implementer(IPlugin, IReactorInstaller)
class AsyncioReactorInstaller:
    """
    Installs the txasyncio reactor.

    This class implements ``IReactorInstaller`` so that it can be discovered
    by Twisted's plugin system and used to install the txasyncio reactor.
    """

    shortName = "txasyncio"
    description = "asyncio native event loop based reactor"

    # This is provided by twisted.application.reactors.Reactor, not declared on
    # the interface. It is assumed Reactor installers use that as the base-class.
    moduleName = "txasyncio"

    def install(self) -> None:
        """
        Install the txasyncio reactor.

        This installs the txasyncio reactor as the default reactor for the
        duration of the process.
        """

        event_loop = asyncio.new_event_loop()

        installReactor(AsyncioReactor(event_loop))  # type: ignore[no-untyped-call]
        print(f"Installing {self.shortName} reactor...")


txasyncio = AsyncioReactorInstaller()
